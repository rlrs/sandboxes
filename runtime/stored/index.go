package main

import (
	"container/list"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

const (
	layerClaimSeconds   = 30 * 60
	chunkReserveSeconds = 10 * 60
	reserveReserved     = byte(0)
	reserveKnown        = byte(1)
	reserveBusy         = byte(2)
	maxIndexJSON        = 1 << 20
	metaCacheBytes      = 64 << 20
	tailCacheIDs        = 250000
	slowRequestLog      = 10 * time.Second
)

const indexSchema = `
CREATE TABLE IF NOT EXISTS chunks (id BLOB PRIMARY KEY, pack INTEGER, off INTEGER, clen INTEGER,
    ulen INTEGER, flags INTEGER, condemned INTEGER DEFAULT 0) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS packs (pack INTEGER PRIMARY KEY, digest BLOB UNIQUE, bytes INTEGER, chunks INTEGER,
    origin_root BLOB, created INTEGER, state TEXT);
CREATE TABLE IF NOT EXISTS layers (diff_id BLOB, converter TEXT, bootstrap BLOB, created INTEGER,
    claimed_until INTEGER, owner TEXT, PRIMARY KEY (diff_id, converter)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS roots (component BLOB PRIMARY KEY, chunk_map BLOB, bootstrap BLOB,
    registered INTEGER, epoch INTEGER) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS root_packs (component BLOB, pack INTEGER, bytes INTEGER,
    PRIMARY KEY (component, pack)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS reservations (id BLOB PRIMARY KEY, owner TEXT, until INTEGER) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS locators (component BLOB, epoch INTEGER, payload BLOB,
    PRIMARY KEY (component, epoch)) WITHOUT ROWID;
`

var (
	errUnknownRoot   = errors.New("component is not registered")
	errMissingChunks = errors.New("chunks are unknown or condemned")
	errBadInput      = errors.New("invalid request")
	rootLocatorRe    = regexp.MustCompile(`^/v1/roots/(sha256:[0-9a-f]{64})/locator$`)
)

// --- Weighted LRU cache (matching chunk_index._ByteCache) ---

type lruCache[K comparable, V any] struct {
	mu    sync.Mutex
	limit int64
	size  int64
	order *list.List
	byKey map[K]*list.Element
}

type lruItem[K comparable, V any] struct {
	key    K
	val    V
	weight int64
}

func newLRUCache[K comparable, V any](limit int64) *lruCache[K, V] {
	return &lruCache[K, V]{
		limit: limit,
		order: list.New(),
		byKey: map[K]*list.Element{},
	}
}

func (c *lruCache[K, V]) get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem := c.byKey[key]; elem != nil {
		c.order.MoveToBack(elem)
		return elem.Value.(*lruItem[K, V]).val, true
	}
	var zero V
	return zero, false
}

func (c *lruCache[K, V]) put(key K, val V, weight int64) {
	if weight > c.limit {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem := c.byKey[key]; elem != nil {
		item := elem.Value.(*lruItem[K, V])
		c.size += weight - item.weight
		item.val = val
		item.weight = weight
		c.order.MoveToBack(elem)
	} else {
		elem = c.order.PushBack(&lruItem[K, V]{key: key, val: val, weight: weight})
		c.byKey[key] = elem
		c.size += weight
	}
	for c.size > c.limit && c.order.Len() > 0 {
		front := c.order.Front()
		item := front.Value.(*lruItem[K, V])
		c.order.Remove(front)
		delete(c.byKey, item.key)
		c.size -= item.weight
	}
}

// --- SQLite ChunkIndex ---

type chunkLocation struct {
	packDigest string
	offset     int64
	clen       int64
	flags      uint8
}

type commitPack struct {
	digest  string
	size    int64
	entries []packEntry
}

type commitLayer struct {
	diffID    string
	converter string
	bootstrap string
}

type chunkIndexDB struct {
	path    string
	writeMu sync.Mutex
	writer  *sql.DB
	reader  *sql.DB
}

func openChunkIndexDB(path string) (*chunkIndexDB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=cache_size(-8000)&_pragma=busy_timeout(30000)", path)
	writer, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	writer.SetMaxOpenConns(1)
	if _, err := writer.Exec(indexSchema); err != nil {
		writer.Close()
		return nil, err
	}
	reader, err := sql.Open("sqlite", dsn)
	if err != nil {
		writer.Close()
		return nil, err
	}
	reader.SetMaxOpenConns(16)
	return &chunkIndexDB{path: path, writer: writer, reader: reader}, nil
}

func (db *chunkIndexDB) Close() error {
	e1 := db.reader.Close()
	e2 := db.writer.Close()
	if e1 != nil {
		return e1
	}
	return e2
}

func uniqueChunkIDs(ids [][32]byte) [][32]byte {
	seen := make(map[[32]byte]struct{}, len(ids))
	out := make([][32]byte, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	return out
}

func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.Repeat("?,", n-1) + "?"
}

func (db *chunkIndexDB) locate(ids [][32]byte) ([]*chunkLocation, error) {
	uniq := uniqueChunkIDs(ids)
	found := make(map[[32]byte]*chunkLocation, len(uniq))
	for start := 0; start < len(uniq); start += 900 {
		batch := uniq[start:min(start+900, len(uniq))]
		args := make([]any, len(batch))
		for i, id := range batch {
			args[i] = id[:]
		}
		q := "SELECT c.id, p.digest, c.off, c.clen, c.flags, c.condemned FROM chunks c " +
			"JOIN packs p ON p.pack = c.pack WHERE c.id IN (" + placeholders(len(batch)) + ")"
		rows, err := db.reader.Query(q, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var rawID, rawDigest []byte
			var off, clen int64
			var flags uint8
			var condemned int
			if err := rows.Scan(&rawID, &rawDigest, &off, &clen, &flags, &condemned); err != nil {
				rows.Close()
				return nil, err
			}
			if condemned != 0 || len(rawID) != 32 {
				continue
			}
			var k [32]byte
			copy(k[:], rawID)
			found[k] = &chunkLocation{
				packDigest: hex.EncodeToString(rawDigest),
				offset:     off,
				clen:       clen,
				flags:      flags,
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}
	out := make([]*chunkLocation, len(ids))
	for i, id := range ids {
		out[i] = found[id]
	}
	return out, nil
}

func (db *chunkIndexDB) reserve(ids [][32]byte, owner string, now int64, seconds int64) ([]byte, error) {
	uniq := uniqueChunkIDs(ids)
	states := make(map[[32]byte]byte, len(uniq))

	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	if _, err := db.writer.Exec("BEGIN IMMEDIATE"); err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = db.writer.Exec("ROLLBACK")
		}
	}()

	known := map[[32]byte]int{}
	heldOwner := map[[32]byte]string{}
	heldUntil := map[[32]byte]int64{}

	for start := 0; start < len(uniq); start += 900 {
		batch := uniq[start:min(start+900, len(uniq))]
		args := make([]any, len(batch))
		for i, id := range batch {
			args[i] = id[:]
		}
		ph := placeholders(len(batch))
		rows, err := db.writer.Query("SELECT id, condemned FROM chunks WHERE id IN ("+ph+")", args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var rawID []byte
			var cond int
			if err := rows.Scan(&rawID, &cond); err != nil {
				rows.Close()
				return nil, err
			}
			var k [32]byte
			copy(k[:], rawID)
			known[k] = cond
		}
		rows.Close()

		r2, err := db.writer.Query("SELECT id, owner, until FROM reservations WHERE id IN ("+ph+")", args...)
		if err != nil {
			return nil, err
		}
		for r2.Next() {
			var rawID []byte
			var own string
			var until int64
			if err := r2.Scan(&rawID, &own, &until); err != nil {
				r2.Close()
				return nil, err
			}
			var k [32]byte
			copy(k[:], rawID)
			heldOwner[k] = own
			heldUntil[k] = until
		}
		r2.Close()
	}

	stmt, err := db.writer.Prepare(
		"INSERT INTO reservations (id, owner, until) VALUES (?, ?, ?) ON CONFLICT(id) DO UPDATE " +
			"SET owner = excluded.owner, until = excluded.until")
	if err != nil {
		return nil, err
	}
	defer stmt.Close()

	for _, id := range uniq {
		if cond, ok := known[id]; ok && cond == 0 {
			states[id] = reserveKnown
		} else if until, ok := heldUntil[id]; ok && heldOwner[id] != owner && until > now {
			states[id] = reserveBusy
		} else {
			states[id] = reserveReserved
			if _, err := stmt.Exec(id[:], owner, now+seconds); err != nil {
				return nil, err
			}
		}
	}
	if _, err := db.writer.Exec("COMMIT"); err != nil {
		return nil, err
	}
	committed = true

	out := make([]byte, len(ids))
	for i, id := range ids {
		out[i] = states[id]
	}
	return out, nil
}

func (db *chunkIndexDB) claimLayer(diffID, converter, owner string, now, seconds int64) (map[string]any, error) {
	hexDigest, err := requireDigest(diffID)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBadInput, err)
	}
	key, _ := hex.DecodeString(hexDigest)

	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	if _, err := db.writer.Exec("BEGIN IMMEDIATE"); err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = db.writer.Exec("ROLLBACK")
		}
	}()

	var bootstrap []byte
	var claimedUntil sql.NullInt64
	var curOwner sql.NullString
	err = db.writer.QueryRow(
		"SELECT bootstrap, claimed_until, owner FROM layers WHERE diff_id = ? AND converter = ?",
		key, converter,
	).Scan(&bootstrap, &claimedUntil, &curOwner)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if err == nil && len(bootstrap) > 0 {
		if _, err := db.writer.Exec("COMMIT"); err != nil {
			return nil, err
		}
		committed = true
		return map[string]any{"state": "complete", "bootstrap": "sha256:" + hex.EncodeToString(bootstrap)}, nil
	}
	if err == nil && claimedUntil.Valid && claimedUntil.Int64 > now && curOwner.String != owner {
		if _, err := db.writer.Exec("COMMIT"); err != nil {
			return nil, err
		}
		committed = true
		retryAfter := min(int64(30), claimedUntil.Int64-now)
		return map[string]any{"state": "busy", "retry_after": retryAfter}, nil
	}
	if _, err := db.writer.Exec(
		"INSERT INTO layers (diff_id, converter, created, claimed_until, owner) VALUES (?, ?, ?, ?, ?) "+
			"ON CONFLICT(diff_id, converter) DO UPDATE SET claimed_until = excluded.claimed_until, owner = excluded.owner",
		key, converter, now, now+seconds, owner,
	); err != nil {
		return nil, err
	}
	if _, err := db.writer.Exec("COMMIT"); err != nil {
		return nil, err
	}
	committed = true
	return map[string]any{"state": "claimed"}, nil
}

func (db *chunkIndexDB) commit(packs []commitPack, layer *commitLayer, now int64, supersede map[[32]byte]struct{}) (int64, error) {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	if _, err := db.writer.Exec("BEGIN IMMEDIATE"); err != nil {
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = db.writer.Exec("ROLLBACK")
		}
	}()

	insChunk, err := db.writer.Prepare(
		"INSERT INTO chunks (id, pack, off, clen, ulen, flags) VALUES (?, ?, ?, ?, ?, ?) " +
			"ON CONFLICT(id) DO UPDATE SET pack = excluded.pack, off = excluded.off, clen = excluded.clen, " +
			"ulen = excluded.ulen, flags = excluded.flags, condemned = 0 WHERE chunks.condemned != 0")
	if err != nil {
		return 0, err
	}
	defer insChunk.Close()

	supChunk, err := db.writer.Prepare(
		"UPDATE chunks SET pack = ?, off = ?, clen = ?, ulen = ?, flags = ?, condemned = 0 WHERE id = ?")
	if err != nil {
		return 0, err
	}
	defer supChunk.Close()

	delRes, err := db.writer.Prepare("DELETE FROM reservations WHERE id = ?")
	if err != nil {
		return 0, err
	}
	defer delRes.Close()

	var inserted int64
	for _, p := range packs {
		dBytes, _ := hex.DecodeString(p.digest)
		if _, err := db.writer.Exec(
			"INSERT OR IGNORE INTO packs (digest, bytes, chunks, created, state) VALUES (?, ?, ?, ?, 'live')",
			dBytes, p.size, len(p.entries), now,
		); err != nil {
			return 0, err
		}
		var packID int64
		if err := db.writer.QueryRow("SELECT pack FROM packs WHERE digest = ?", dBytes).Scan(&packID); err != nil {
			return 0, err
		}
		for _, e := range p.entries {
			res, err := insChunk.Exec(e.id[:], packID, e.offset, e.clen, e.ulen, e.flags)
			if err != nil {
				return 0, err
			}
			if n, _ := res.RowsAffected(); n > 0 {
				inserted += n
			}
			if _, ok := supersede[e.id]; ok {
				if _, err := supChunk.Exec(packID, e.offset, e.clen, e.ulen, e.flags, e.id[:]); err != nil {
					return 0, err
				}
			}
			if _, err := delRes.Exec(e.id[:]); err != nil {
				return 0, err
			}
		}
	}
	if _, err := db.writer.Exec("DELETE FROM reservations WHERE until <= ?", now); err != nil {
		return 0, err
	}
	if layer != nil {
		diffHex, err := requireDigest(layer.diffID)
		if err != nil {
			return 0, fmt.Errorf("%w: %v", errBadInput, err)
		}
		bootHex, err := requireDigest(layer.bootstrap)
		if err != nil {
			return 0, fmt.Errorf("%w: %v", errBadInput, err)
		}
		diffB, _ := hex.DecodeString(diffHex)
		bootB, _ := hex.DecodeString(bootHex)
		if _, err := db.writer.Exec(
			"INSERT INTO layers (diff_id, converter, bootstrap, created, claimed_until) VALUES (?, ?, ?, ?, 0) "+
				"ON CONFLICT(diff_id, converter) DO UPDATE SET bootstrap = excluded.bootstrap, claimed_until = 0",
			diffB, layer.converter, bootB, now,
		); err != nil {
			return 0, err
		}
	}
	if _, err := db.writer.Exec("COMMIT"); err != nil {
		return 0, err
	}
	committed = true
	return inserted, nil
}

func (db *chunkIndexDB) register(component, chunkMapDigest, bootstrapDigest string, ids [][32]byte, now int64) (int64, error) {
	compHex, err := requireDigest(component)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", errBadInput, err)
	}
	cmHex, err := requireDigest(chunkMapDigest)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", errBadInput, err)
	}
	bootHex, err := requireDigest(bootstrapDigest)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", errBadInput, err)
	}
	compB, _ := hex.DecodeString(compHex)
	cmB, _ := hex.DecodeString(cmHex)
	bootB, _ := hex.DecodeString(bootHex)
	uniq := uniqueChunkIDs(ids)

	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	if _, err := db.writer.Exec("BEGIN IMMEDIATE"); err != nil {
		return 0, err
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = db.writer.Exec("ROLLBACK")
		}
	}()

	var existingMap []byte
	var existingEpoch int64
	err = db.writer.QueryRow("SELECT chunk_map, epoch FROM roots WHERE component = ?", compB).Scan(&existingMap, &existingEpoch)
	if err == nil {
		if hex.EncodeToString(existingMap) != cmHex {
			return 0, fmt.Errorf("%w: component is registered with another chunk map", errBadInput)
		}
		if _, err := db.writer.Exec("COMMIT"); err != nil {
			return 0, err
		}
		committed = true
		return existingEpoch, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}

	type rowInfo struct {
		pack      int64
		clen      int64
		condemned int
	}
	found := make(map[[32]byte]rowInfo, len(uniq))
	for start := 0; start < len(uniq); start += 900 {
		batch := uniq[start:min(start+900, len(uniq))]
		args := make([]any, len(batch))
		for i, id := range batch {
			args[i] = id[:]
		}
		rows, err := db.writer.Query("SELECT id, pack, clen, condemned FROM chunks WHERE id IN ("+placeholders(len(batch))+")", args...)
		if err != nil {
			return 0, err
		}
		for rows.Next() {
			var rawID []byte
			var info rowInfo
			if err := rows.Scan(&rawID, &info.pack, &info.clen, &info.condemned); err != nil {
				rows.Close()
				return 0, err
			}
			var k [32]byte
			copy(k[:], rawID)
			found[k] = info
		}
		rows.Close()
	}
	missing := 0
	usage := map[int64]int64{}
	for _, id := range uniq {
		info, ok := found[id]
		if !ok || info.condemned != 0 {
			missing++
			continue
		}
		usage[info.pack] += info.clen
	}
	if missing > 0 {
		return 0, fmt.Errorf("%w: %d chunks of this map are unknown or condemned; reconvert", errMissingChunks, missing)
	}
	if _, err := db.writer.Exec("INSERT INTO roots VALUES (?, ?, ?, ?, 1)", compB, cmB, bootB, now); err != nil {
		return 0, err
	}
	stmt, err := db.writer.Prepare("INSERT INTO root_packs VALUES (?, ?, ?)")
	if err != nil {
		return 0, err
	}
	defer stmt.Close()
	for packID, sz := range usage {
		if _, err := stmt.Exec(compB, packID, sz); err != nil {
			return 0, err
		}
	}
	if _, err := db.writer.Exec("COMMIT"); err != nil {
		return 0, err
	}
	committed = true
	return 1, nil
}

func (db *chunkIndexDB) root(component string) (chunkMapDigest, bootstrapDigest string, epoch int64, ok bool, err error) {
	compHex, err := requireDigest(component)
	if err != nil {
		return "", "", 0, false, fmt.Errorf("%w: %v", errBadInput, err)
	}
	compB, _ := hex.DecodeString(compHex)
	var cmB, bootB []byte
	err = db.reader.QueryRow("SELECT chunk_map, bootstrap, epoch FROM roots WHERE component = ?", compB).Scan(&cmB, &bootB, &epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", 0, false, nil
	}
	if err != nil {
		return "", "", 0, false, err
	}
	return "sha256:" + hex.EncodeToString(cmB), "sha256:" + hex.EncodeToString(bootB), epoch, true, nil
}

func (db *chunkIndexDB) getStoredLocator(component string, epoch int64) ([]byte, bool, error) {
	compHex, err := requireDigest(component)
	if err != nil {
		return nil, false, err
	}
	compB, _ := hex.DecodeString(compHex)
	var payload []byte
	err = db.reader.QueryRow("SELECT payload FROM locators WHERE component = ? AND epoch = ?", compB, epoch).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return payload, true, nil
}

func (db *chunkIndexDB) putStoredLocator(component string, epoch int64, payload []byte) error {
	compHex, err := requireDigest(component)
	if err != nil {
		return err
	}
	compB, _ := hex.DecodeString(compHex)
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	_, err = db.writer.Exec("INSERT OR REPLACE INTO locators VALUES (?, ?, ?)", compB, epoch, payload)
	return err
}

// --- ChunkIndexService ---

type locatorCacheEntry struct {
	expires time.Time
	payload []byte
}

type chunkIndexService struct {
	db         *chunkIndexDB
	s3         s3Backend
	prefix     string
	storeURL   string
	urlSeconds int

	metaCache    *lruCache[string, []byte]
	mapsCache    *lruCache[string, *parsedChunkMap]
	locatorCache *lruCache[string, locatorCacheEntry]
	tailsCache   *lruCache[string, [][32]byte]
	layoutsCache *lruCache[string, bool]
}

func newChunkIndexService(db *chunkIndexDB, s3 s3Backend, prefix, storeURL string, urlSeconds int) *chunkIndexService {
	if urlSeconds <= 0 {
		urlSeconds = 86400
	}
	return &chunkIndexService{
		db:           db,
		s3:           s3,
		prefix:       strings.Trim(prefix, "/"),
		storeURL:     strings.TrimRight(storeURL, "/"),
		urlSeconds:   urlSeconds,
		metaCache:    newLRUCache[string, []byte](metaCacheBytes),
		mapsCache:    newLRUCache[string, *parsedChunkMap](16),
		locatorCache: newLRUCache[string, locatorCacheEntry](16),
		tailsCache:   newLRUCache[string, [][32]byte](tailCacheIDs * 32),
		layoutsCache: newLRUCache[string, bool](1 << 16),
	}
}

func (s *chunkIndexService) workerURL(key string) string {
	if s.storeURL == "" {
		return s.s3.PresignGet(key, s.urlSeconds)
	}
	rel := key
	if s.prefix != "" {
		rel = strings.TrimPrefix(key, s.prefix+"/")
	}
	return s.storeURL + "/v1/objects/" + rel
}

func (s *chunkIndexService) getImmutable(ctx context.Context, key string, maxBytes int64) ([]byte, error) {
	if cached, ok := s.metaCache.get(key); ok && int64(len(cached)) <= maxBytes {
		return cached, nil
	}
	data, err := s.s3.Get(ctx, key, maxBytes)
	if err != nil {
		return nil, err
	}
	s.metaCache.put(key, data, int64(len(data)))
	return data, nil
}

func (s *chunkIndexService) chunkMap(ctx context.Context, digest string, expectedSize int64) (*parsedChunkMap, error) {
	if cached, ok := s.mapsCache.get(digest); ok {
		return cached, nil
	}
	hexD, err := requireDigest(digest)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBadInput, err)
	}
	limit := int64(maxChunkMapBytes)
	if expectedSize > 0 {
		limit = expectedSize
	}
	payload, err := s.getImmutable(ctx, chunkMapKey(s.prefix, hexD), limit)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(payload)
	if (expectedSize > 0 && int64(len(payload)) != expectedSize) || ("sha256:"+hex.EncodeToString(sum[:])) != digest {
		return nil, fmt.Errorf("%w: chunk map identity mismatch", errBadInput)
	}
	parsed, err := decodeChunkMap(payload)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBadInput, err)
	}
	s.mapsCache.put(digest, parsed, 1)
	return parsed, nil
}

func (s *chunkIndexService) packEntries(ctx context.Context, digest string, size int64) ([]packEntry, error) {
	key := packKey(s.prefix, digest)
	actual, exists, err := s.s3.Stat(ctx, key)
	if err != nil {
		return nil, err
	}
	if !exists || actual != size {
		return nil, fmt.Errorf("%w: pack is not durable in the object store", errBadInput)
	}
	readLen := min(size, int64(256*1024))
	tail, err := s.s3.GetRange(ctx, key, 0, readLen, true)
	if err != nil {
		return nil, err
	}
	entries, need, err := parsePackTail(tail, size)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBadInput, err)
	}
	if entries == nil {
		tail, err = s.s3.GetRange(ctx, key, 0, need, true)
		if err != nil {
			return nil, err
		}
		entries, _, err = parsePackTail(tail, size)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", errBadInput, err)
		}
	}
	return entries, nil
}

func (s *chunkIndexService) blobTails(ctx context.Context, bootstrapDigest string) ([]struct {
	blobID string
	ids    [][32]byte
}, error) {
	bootHex, err := requireDigest(bootstrapDigest)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBadInput, err)
	}
	compressed, err := s.getImmutable(ctx, bootstrapKey(s.prefix, bootHex), maxBootstrapBytes)
	if err != nil {
		return nil, err
	}
	bootstrap, err := zstdDecompressBounded(compressed, maxBootstrapBytes)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBadInput, err)
	}
	sum := sha256.Sum256(bootstrap)
	if "sha256:"+hex.EncodeToString(sum[:]) != bootstrapDigest {
		return nil, fmt.Errorf("%w: bootstrap identity mismatch", errBadInput)
	}
	devices, err := parseBootstrapDevices(bootstrap)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBadInput, err)
	}
	var out []struct {
		blobID string
		ids    [][32]byte
	}
	for _, blobID := range devices {
		if cached, ok := s.tailsCache.get(blobID); ok {
			out = append(out, struct {
				blobID string
				ids    [][32]byte
			}{blobID: blobID, ids: cached})
			continue
		}
		key := tailKey(s.prefix, blobID)
		sz, exists, err := s.s3.Stat(ctx, key)
		if err != nil {
			return nil, err
		}
		if !exists {
			continue
		}
		if sz > maxTailBytes {
			return nil, fmt.Errorf("%w: nydus blob tail exceeds its bound", errBadInput)
		}
		hdrLen := min(sz, int64(tailHeaderSize))
		hdr, err := s.s3.GetRange(ctx, key, 0, hdrLen, false)
		if err != nil {
			return nil, err
		}
		if len(hdr) < tailHeaderSize {
			return nil, fmt.Errorf("%w: invalid nydus blob tail", errBadInput)
		}
		count := int64(binary.LittleEndian.Uint32(hdr[8:]))
		tableLen := min(sz, tailHeaderSize+count*tailEntrySize)
		table, err := s.s3.GetRange(ctx, key, 0, tableLen, false)
		if err != nil {
			return nil, err
		}
		chunks, _, err := decodeTailTable(table)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", errBadInput, err)
		}
		ids := make([][32]byte, len(chunks))
		for i, ch := range chunks {
			ids[i] = ch.id
		}
		s.tailsCache.put(blobID, ids, 32*max(int64(1), int64(len(ids))))
		out = append(out, struct {
			blobID string
			ids    [][32]byte
		}{blobID: blobID, ids: ids})
	}
	return out, nil
}

// locateRaw implements indexLocator for in-process VirtualBlobs fallback.
func (s *chunkIndexService) locateRaw(ids [][32]byte) ([]string, []locatedChunk, error) {
	rows, err := s.db.locate(ids)
	if err != nil {
		return nil, nil, err
	}
	packs := make([]string, 0)
	pos := map[string]uint32{}
	entries := make([]locatedChunk, len(rows))
	missing := 0
	for i, row := range rows {
		if row == nil {
			missing++
			continue
		}
		pIdx, ok := pos[row.packDigest]
		if !ok {
			pIdx = uint32(len(packs))
			pos[row.packDigest] = pIdx
			packs = append(packs, row.packDigest)
		}
		entries[i] = locatedChunk{pack: pIdx, offset: row.offset, clen: row.clen, flags: row.flags}
	}
	if missing > 0 {
		return nil, nil, fmt.Errorf("%w: %d chunks are unknown or condemned", errMissingChunks, missing)
	}
	return packs, entries, nil
}

func (s *chunkIndexService) locateEncoded(ids [][32]byte, meta map[string]string, epoch int64, useWorkerURL bool) ([]byte, error) {
	packs, entries, err := s.locateRaw(ids)
	if err != nil {
		return nil, err
	}
	packTable := make([][2]string, len(packs))
	for i, digest := range packs {
		key := packKey(s.prefix, digest)
		var u string
		if useWorkerURL {
			u = s.workerURL(key)
		} else {
			u = s.s3.PresignGet(key, s.urlSeconds)
		}
		packTable[i] = [2]string{digest, u}
	}
	return encodeLocator(epoch, packTable, entries, meta)
}

func (s *chunkIndexService) locator(ctx context.Context, component string) ([]byte, error) {
	cmDigest, bootDigest, epoch, ok, err := s.db.root(component)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errUnknownRoot
	}
	cacheKey := fmt.Sprintf("%s:%d", component, epoch)
	if cached, hit := s.locatorCache.get(cacheKey); hit && (cached.expires.IsZero() || time.Now().Before(cached.expires)) {
		return cached.payload, nil
	}
	cmHex := cmDigest[7:]
	bootHex := bootDigest[7:]
	compHex := component[7:]
	meta := map[string]string{
		"bootstrap": s.workerURL(bootstrapKey(s.prefix, bootHex)),
		"chunk_map": s.workerURL(chunkMapKey(s.prefix, cmHex)),
	}
	var encoded []byte
	var storedKey string
	if s.storeURL != "" {
		storedKey = locatorKey(s.prefix, compHex, epoch)
		if local, found, lerr := s.db.getStoredLocator(component, epoch); lerr == nil && found {
			encoded = local
		} else if sz, exists, serr := s.s3.Stat(ctx, storedKey); serr == nil && exists {
			if data, gerr := s.s3.Get(ctx, storedKey, sz); gerr == nil {
				_ = s.db.putStoredLocator(component, epoch, data)
				encoded = data
			}
		}
	}
	if encoded == nil {
		cm, err := s.chunkMap(ctx, cmDigest, 0)
		if err != nil {
			return nil, err
		}
		encoded, err = s.locateEncoded(cm.ids, meta, epoch, true)
		if err != nil {
			return nil, err
		}
		if storedKey != "" {
			if _, err := s.s3.PutBytes(ctx, storedKey, encoded); err != nil {
				return nil, err
			}
			if err := s.db.putStoredLocator(component, epoch, encoded); err != nil {
				return nil, err
			}
		}
	}
	var exp time.Time
	if s.storeURL == "" {
		exp = time.Now().Add(time.Duration(s.urlSeconds/2) * time.Second)
	}
	s.locatorCache.put(cacheKey, locatorCacheEntry{expires: exp, payload: encoded}, 1)
	return encoded, nil
}

// --- Index HTTP Handler ---

type indexHTTPHandler struct {
	svc  *chunkIndexService
	auth tokenAuth
}

func parseChunkIDsBody(body []byte) ([][32]byte, error) {
	if len(body)%32 != 0 || len(body)/32 > maxMapEntries {
		return nil, fmt.Errorf("%w: chunk id batch must be whole 32-byte ids", errBadInput)
	}
	n := len(body) / 32
	ids := make([][32]byte, n)
	for i := 0; i < n; i++ {
		copy(ids[i][:], body[i*32:(i+1)*32])
	}
	return ids, nil
}

func (h *indexHTTPHandler) writeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errMissingChunks):
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
	case errors.Is(err, errUnknownRoot):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
	case errors.Is(err, errBadInput):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
	default:
		log.Printf("chunk index request failed: %v", err)
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "object store unavailable"})
	}
}

func (h *indexHTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	defer func() {
		if elapsed := time.Since(started); elapsed > slowRequestLog {
			log.Printf("slow chunk index %s %s: %.1fs", r.Method, r.URL.Path, elapsed.Seconds())
		}
	}()

	path := r.URL.Path
	if r.Method == http.MethodGet {
		if path == "/healthz" {
			writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
			return
		}
		m := rootLocatorRe.FindStringSubmatch(path)
		if m == nil || r.URL.RawQuery != "" {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown endpoint"})
			return
		}
		if !h.auth.isRead(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		payload, err := h.svc.locator(r.Context(), m[1])
		if err != nil {
			h.writeError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
		return
	}

	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown endpoint"})
		return
	}
	if !h.auth.isWrite(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.URL.RawQuery != "" && path != "/v1/chunks/reserve" {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown endpoint"})
		return
	}

	var limit int64
	switch path {
	case "/v1/chunks/locate", "/v1/chunks/reserve":
		limit = 32 * maxMapEntries
	case "/v1/chunks/commit", "/v1/layers/claim", "/v1/roots/register":
		limit = maxIndexJSON
	default:
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown endpoint"})
		return
	}
	if r.ContentLength > limit {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "chunk index request exceeds its bound"})
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil || int64(len(body)) > limit {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "chunk index request exceeds its bound"})
		return
	}

	switch path {
	case "/v1/chunks/locate":
		ids, err := parseChunkIDsBody(body)
		if err != nil {
			h.writeError(w, err)
			return
		}
		payload, err := h.svc.locateEncoded(ids, nil, 0, false)
		if err != nil {
			h.writeError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)

	case "/v1/chunks/reserve":
		owners := r.URL.Query()["owner"]
		if len(owners) != 1 || !isPrintableNonEmpty(owners[0], 256) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "reserve needs one valid owner"})
			return
		}
		ids, err := parseChunkIDsBody(body)
		if err != nil {
			h.writeError(w, err)
			return
		}
		states, err := h.svc.db.reserve(ids, owners[0], time.Now().Unix(), chunkReserveSeconds)
		if err != nil {
			h.writeError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(states)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(states)

	case "/v1/chunks/commit":
		h.handleCommit(w, r, body)

	case "/v1/layers/claim":
		h.handleClaim(w, body)

	case "/v1/roots/register":
		h.handleRegister(w, r, body)
	}
}

func (h *indexHTTPHandler) handleCommit(w http.ResponseWriter, r *http.Request, body []byte) {
	var req struct {
		Packs []struct {
			Digest string `json:"digest"`
			Size   int64  `json:"size"`
		} `json:"packs"`
		Layer *struct {
			DiffID    string `json:"diff_id"`
			Converter string `json:"converter"`
			Bootstrap string `json:"bootstrap"`
		} `json:"layer"`
		Supersede []string `json:"supersede"`
	}
	if err := json.Unmarshal(body, &req); err != nil || req.Packs == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid commit payload"})
		return
	}
	if len(req.Supersede) > maxMapEntries {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid supersede list"})
		return
	}
	packs := make([]commitPack, 0, len(req.Packs))
	for _, p := range req.Packs {
		digest, err := requireHex64(p.Digest)
		if err != nil || p.Size <= 0 || p.Size > maxPackBytes {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid pack size or digest"})
			return
		}
		entries, err := h.svc.packEntries(r.Context(), digest, p.Size)
		if err != nil {
			h.writeError(w, err)
			return
		}
		packs = append(packs, commitPack{digest: digest, size: p.Size, entries: entries})
	}
	var layer *commitLayer
	if req.Layer != nil {
		if !isPrintableNonEmpty(req.Layer.Converter, 256) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid layer converter identity"})
			return
		}
		bootHex, err := requireDigest(req.Layer.Bootstrap)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if _, exists, err := h.svc.s3.Stat(r.Context(), bootstrapKey(h.svc.prefix, bootHex)); err != nil {
			h.writeError(w, err)
			return
		} else if !exists {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "layer bootstrap is not durable in the object store"})
			return
		}
		layer = &commitLayer{diffID: req.Layer.DiffID, converter: req.Layer.Converter, bootstrap: req.Layer.Bootstrap}
	}
	sup := make(map[[32]byte]struct{}, len(req.Supersede))
	for _, s := range req.Supersede {
		hStr, err := requireHex64(s)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		raw, _ := hex.DecodeString(hStr)
		var k [32]byte
		copy(k[:], raw)
		sup[k] = struct{}{}
	}
	inserted, err := h.svc.db.commit(packs, layer, time.Now().Unix(), sup)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int64{"chunks_inserted": inserted})
}

func (h *indexHTTPHandler) handleClaim(w http.ResponseWriter, body []byte) {
	var req struct {
		DiffID    string `json:"diff_id"`
		Converter string `json:"converter"`
		Owner     string `json:"owner"`
	}
	if err := json.Unmarshal(body, &req); err != nil ||
		!isPrintableNonEmpty(req.Converter, 256) || !isPrintableNonEmpty(req.Owner, 256) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid layer claim payload"})
		return
	}
	res, err := h.svc.db.claimLayer(req.DiffID, req.Converter, req.Owner, time.Now().Unix(), layerClaimSeconds)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (h *indexHTTPHandler) handleRegister(w http.ResponseWriter, r *http.Request, body []byte) {
	var req struct {
		Component string `json:"component"`
		Bootstrap string `json:"bootstrap"`
		ChunkMap  struct {
			Digest string `json:"digest"`
			Size   int64  `json:"size"`
		} `json:"chunk_map"`
	}
	if err := json.Unmarshal(body, &req); err != nil || req.Component == "" || req.Bootstrap == "" || req.ChunkMap.Digest == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid register payload"})
		return
	}
	if _, err := requireDigest(req.Bootstrap); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	cm, err := h.svc.chunkMap(r.Context(), req.ChunkMap.Digest, req.ChunkMap.Size)
	if err != nil {
		h.writeError(w, err)
		return
	}
	tails, err := h.svc.blobTails(r.Context(), req.Bootstrap)
	if err != nil {
		h.writeError(w, err)
		return
	}
	allIDs := make([][32]byte, 0, len(cm.ids))
	allIDs = append(allIDs, cm.ids...)
	for _, t := range tails {
		allIDs = append(allIDs, t.ids...)
	}
	epoch, err := h.svc.db.register(req.Component, req.ChunkMap.Digest, req.Bootstrap, allIDs, time.Now().Unix())
	if err != nil {
		h.writeError(w, err)
		return
	}
	if h.svc.storeURL != "" {
		for _, t := range tails {
			if _, ok := h.svc.layoutsCache.get(t.blobID); ok {
				continue
			}
			lKey := blobLayoutKey(h.svc.prefix, t.blobID)
			_, exists, err := h.svc.s3.Stat(r.Context(), lKey)
			if err != nil {
				h.writeError(w, err)
				return
			}
			if !exists {
				encoded, err := h.svc.locateEncoded(t.ids, nil, 0, true)
				if err != nil {
					h.writeError(w, err)
					return
				}
				if _, err := h.svc.s3.PutBytes(r.Context(), lKey, encoded); err != nil {
					h.writeError(w, err)
					return
				}
			}
			h.svc.layoutsCache.put(t.blobID, true, 1)
		}
		if _, err := h.svc.locator(r.Context(), req.Component); err != nil {
			h.writeError(w, err)
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]int64{"epoch": epoch})
}
