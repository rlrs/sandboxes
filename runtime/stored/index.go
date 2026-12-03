package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	_ "modernc.org/sqlite"
)

const (
	layerClaimSeconds   = 30 * 60
	chunkReserveSeconds = 10 * 60
	reserveReserved     = byte(0)
	reserveKnown        = byte(1)
	reserveBusy         = byte(2)
	maxIndexJSON        = 1 << 20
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
)

type chunkLoc struct {
	packDigest   string
	offset, clen uint32
	flags        uint8
}

type commitPack struct {
	digest  string
	size    int64
	entries []packEntry
}

type commitLayer struct {
	DiffID    string `json:"diff_id"`
	Converter string `json:"converter"`
	Bootstrap string `json:"bootstrap"`
}

type chunkIndexDB struct {
	writeMu sync.Mutex
	writer  *sql.DB
	reader  *sql.DB
}

func openChunkIndexDB(path string) (*chunkIndexDB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=cache_size(-8000)&_pragma=busy_timeout(30000)", path)
	w, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	w.SetMaxOpenConns(1)
	if _, err := w.Exec(indexSchema); err != nil {
		w.Close()
		return nil, err
	}
	r, err := sql.Open("sqlite", dsn)
	if err != nil {
		w.Close()
		return nil, err
	}
	r.SetMaxOpenConns(16)
	return &chunkIndexDB{writer: w, reader: r}, nil
}

func (db *chunkIndexDB) Close() error {
	e1, e2 := db.reader.Close(), db.writer.Close()
	if e1 != nil {
		return e1
	}
	return e2
}

func (db *chunkIndexDB) withTx(fn func() error) error {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	if _, err := db.writer.Exec("BEGIN IMMEDIATE"); err != nil {
		return err
	}
	if err := fn(); err != nil {
		_, _ = db.writer.Exec("ROLLBACK")
		return err
	}
	_, err := db.writer.Exec("COMMIT")
	return err
}

func uniqueIDs(ids [][32]byte) [][32]byte {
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

func queryBatched(conn *sql.DB, tmpl string, ids [][32]byte, scan func(*sql.Rows) error) error {
	for start := 0; start < len(ids); start += 900 {
		batch := ids[start:min(start+900, len(ids))]
		args := make([]any, len(batch))
		for i, id := range batch {
			args[i] = id[:]
		}
		ph := strings.Repeat("?,", len(batch)-1) + "?"
		rows, err := conn.Query(fmt.Sprintf(tmpl, ph), args...)
		if err != nil {
			return err
		}
		for rows.Next() {
			if err := scan(rows); err != nil {
				rows.Close()
				return err
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func (db *chunkIndexDB) locate(ids [][32]byte) ([]*chunkLoc, error) {
	found := map[[32]byte]*chunkLoc{}
	err := queryBatched(db.reader,
		"SELECT c.id, p.digest, c.off, c.clen, c.flags, c.condemned FROM chunks c JOIN packs p ON p.pack = c.pack WHERE c.id IN (%s)",
		uniqueIDs(ids), func(rows *sql.Rows) error {
			var idB, digB []byte
			var off, clen uint32
			var flags uint8
			var cond int
			if err := rows.Scan(&idB, &digB, &off, &clen, &flags, &cond); err != nil {
				return err
			}
			if cond == 0 && len(idB) == 32 {
				var k [32]byte
				copy(k[:], idB)
				found[k] = &chunkLoc{hex.EncodeToString(digB), off, clen, flags}
			}
			return nil
		})
	if err != nil {
		return nil, err
	}
	out := make([]*chunkLoc, len(ids))
	for i, id := range ids {
		out[i] = found[id]
	}
	return out, nil
}

func (db *chunkIndexDB) reserve(ids [][32]byte, owner string, now, seconds int64) ([]byte, error) {
	uniq := uniqueIDs(ids)
	states := make(map[[32]byte]byte, len(uniq))
	err := db.withTx(func() error {
		known := map[[32]byte]int{}
		if err := queryBatched(db.writer, "SELECT id, condemned FROM chunks WHERE id IN (%s)", uniq, func(r *sql.Rows) error {
			var b []byte
			var c int
			if err := r.Scan(&b, &c); err != nil {
				return err
			}
			known[[32]byte(b)] = c
			return nil
		}); err != nil {
			return err
		}
		type hold struct {
			owner string
			until int64
		}
		held := map[[32]byte]hold{}
		if err := queryBatched(db.writer, "SELECT id, owner, until FROM reservations WHERE id IN (%s)", uniq, func(r *sql.Rows) error {
			var b []byte
			var h hold
			if err := r.Scan(&b, &h.owner, &h.until); err != nil {
				return err
			}
			held[[32]byte(b)] = h
			return nil
		}); err != nil {
			return err
		}
		stmt, err := db.writer.Prepare("INSERT INTO reservations (id, owner, until) VALUES (?, ?, ?) ON CONFLICT(id) DO UPDATE SET owner = excluded.owner, until = excluded.until")
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, id := range uniq {
			if c, ok := known[id]; ok && c == 0 {
				states[id] = reserveKnown
			} else if h, ok := held[id]; ok && h.owner != owner && h.until > now {
				states[id] = reserveBusy
			} else {
				states[id] = reserveReserved
				if _, err := stmt.Exec(id[:], owner, now+seconds); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	out := make([]byte, len(ids))
	for i, id := range ids {
		out[i] = states[id]
	}
	return out, nil
}

func (db *chunkIndexDB) claimLayer(diffID, converter, owner string, now, seconds int64) (map[string]any, error) {
	hexD, err := requireDigest(diffID)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBadInput, err)
	}
	key, _ := hex.DecodeString(hexD)
	var result map[string]any
	err = db.withTx(func() error {
		var boot []byte
		var until sql.NullInt64
		var cur sql.NullString
		err := db.writer.QueryRow("SELECT bootstrap, claimed_until, owner FROM layers WHERE diff_id = ? AND converter = ?", key, converter).Scan(&boot, &until, &cur)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err == nil && len(boot) > 0 {
			result = map[string]any{"state": "complete", "bootstrap": "sha256:" + hex.EncodeToString(boot)}
			return nil
		}
		if err == nil && until.Valid && until.Int64 > now && cur.String != owner {
			result = map[string]any{"state": "busy", "retry_after": min(int64(30), until.Int64-now)}
			return nil
		}
		if _, err := db.writer.Exec(
			"INSERT INTO layers (diff_id, converter, created, claimed_until, owner) VALUES (?, ?, ?, ?, ?) "+
				"ON CONFLICT(diff_id, converter) DO UPDATE SET claimed_until = excluded.claimed_until, owner = excluded.owner",
			key, converter, now, now+seconds, owner,
		); err != nil {
			return err
		}
		result = map[string]any{"state": "claimed"}
		return nil
	})
	return result, err
}

func (db *chunkIndexDB) commit(packs []commitPack, layer *commitLayer, now int64, supersede map[[32]byte]struct{}) (int64, error) {
	var inserted int64
	err := db.withTx(func() error {
		ins, err := db.writer.Prepare(
			"INSERT INTO chunks (id, pack, off, clen, ulen, flags) VALUES (?, ?, ?, ?, ?, ?) " +
				"ON CONFLICT(id) DO UPDATE SET pack = excluded.pack, off = excluded.off, clen = excluded.clen, " +
				"ulen = excluded.ulen, flags = excluded.flags, condemned = 0 WHERE chunks.condemned != 0")
		if err != nil {
			return err
		}
		defer ins.Close()
		sup, _ := db.writer.Prepare("UPDATE chunks SET pack = ?, off = ?, clen = ?, ulen = ?, flags = ?, condemned = 0 WHERE id = ?")
		defer sup.Close()
		del, _ := db.writer.Prepare("DELETE FROM reservations WHERE id = ?")
		defer del.Close()

		for _, p := range packs {
			dB, _ := hex.DecodeString(p.digest)
			if _, err := db.writer.Exec("INSERT OR IGNORE INTO packs (digest, bytes, chunks, created, state) VALUES (?, ?, ?, ?, 'live')", dB, p.size, len(p.entries), now); err != nil {
				return err
			}
			var packID int64
			if err := db.writer.QueryRow("SELECT pack FROM packs WHERE digest = ?", dB).Scan(&packID); err != nil {
				return err
			}
			for _, e := range p.entries {
				res, err := ins.Exec(e.ID[:], packID, e.Offset, e.Clen, e.Ulen, e.Flags)
				if err != nil {
					return err
				}
				if n, _ := res.RowsAffected(); n > 0 {
					inserted += n
				}
				if _, ok := supersede[e.ID]; ok {
					if _, err := sup.Exec(packID, e.Offset, e.Clen, e.Ulen, e.Flags, e.ID[:]); err != nil {
						return err
					}
				}
				if _, err := del.Exec(e.ID[:]); err != nil {
					return err
				}
			}
		}
		if _, err := db.writer.Exec("DELETE FROM reservations WHERE until <= ?", now); err != nil {
			return err
		}
		if layer != nil {
			diffH, err := requireDigest(layer.DiffID)
			if err != nil {
				return fmt.Errorf("%w: %v", errBadInput, err)
			}
			bootH, err := requireDigest(layer.Bootstrap)
			if err != nil {
				return fmt.Errorf("%w: %v", errBadInput, err)
			}
			dB, _ := hex.DecodeString(diffH)
			bB, _ := hex.DecodeString(bootH)
			_, err = db.writer.Exec(
				"INSERT INTO layers (diff_id, converter, bootstrap, created, claimed_until) VALUES (?, ?, ?, ?, 0) "+
					"ON CONFLICT(diff_id, converter) DO UPDATE SET bootstrap = excluded.bootstrap, claimed_until = 0",
				dB, layer.Converter, bB, now,
			)
			return err
		}
		return nil
	})
	return inserted, err
}

func (db *chunkIndexDB) register(component, cmDigest, bootDigest string, ids [][32]byte, now int64) (int64, error) {
	cH, err := requireDigest(component)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", errBadInput, err)
	}
	mH, err := requireDigest(cmDigest)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", errBadInput, err)
	}
	bH, err := requireDigest(bootDigest)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", errBadInput, err)
	}
	cB, _ := hex.DecodeString(cH)
	mB, _ := hex.DecodeString(mH)
	bB, _ := hex.DecodeString(bH)
	uniq := uniqueIDs(ids)

	var epoch int64
	err = db.withTx(func() error {
		var existMap []byte
		err := db.writer.QueryRow("SELECT chunk_map, epoch FROM roots WHERE component = ?", cB).Scan(&existMap, &epoch)
		if err == nil {
			if hex.EncodeToString(existMap) != mH {
				return fmt.Errorf("%w: component is registered with another chunk map", errBadInput)
			}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		type info struct {
			pack, clen int64
			cond       int
		}
		found := map[[32]byte]info{}
		if err := queryBatched(db.writer, "SELECT id, pack, clen, condemned FROM chunks WHERE id IN (%s)", uniq, func(r *sql.Rows) error {
			var b []byte
			var in info
			if err := r.Scan(&b, &in.pack, &in.clen, &in.cond); err != nil {
				return err
			}
			found[[32]byte(b)] = in
			return nil
		}); err != nil {
			return err
		}
		usage, missing := map[int64]int64{}, 0
		for _, id := range uniq {
			if in, ok := found[id]; !ok || in.cond != 0 {
				missing++
			} else {
				usage[in.pack] += in.clen
			}
		}
		if missing > 0 {
			return fmt.Errorf("%w: %d chunks unknown or condemned", errMissingChunks, missing)
		}
		if _, err := db.writer.Exec("INSERT INTO roots VALUES (?, ?, ?, ?, 1)", cB, mB, bB, now); err != nil {
			return err
		}
		stmt, _ := db.writer.Prepare("INSERT INTO root_packs VALUES (?, ?, ?)")
		defer stmt.Close()
		for p, sz := range usage {
			if _, err := stmt.Exec(cB, p, sz); err != nil {
				return err
			}
		}
		epoch = 1
		return nil
	})
	return epoch, err
}

func (db *chunkIndexDB) root(component string) (string, string, int64, bool, error) {
	cH, err := requireDigest(component)
	if err != nil {
		return "", "", 0, false, fmt.Errorf("%w: %v", errBadInput, err)
	}
	cB, _ := hex.DecodeString(cH)
	var mB, bB []byte
	var epoch int64
	err = db.reader.QueryRow("SELECT chunk_map, bootstrap, epoch FROM roots WHERE component = ?", cB).Scan(&mB, &bB, &epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", 0, false, nil
	}
	return "sha256:" + hex.EncodeToString(mB), "sha256:" + hex.EncodeToString(bB), epoch, err == nil, err
}

func (db *chunkIndexDB) storedLocator(component string, epoch int64, payload []byte) ([]byte, bool, error) {
	cH, err := requireDigest(component)
	if err != nil {
		return nil, false, err
	}
	cB, _ := hex.DecodeString(cH)
	if payload != nil {
		db.writeMu.Lock()
		_, err = db.writer.Exec("INSERT OR REPLACE INTO locators VALUES (?, ?, ?)", cB, epoch, payload)
		db.writeMu.Unlock()
		return payload, err == nil, err
	}
	var out []byte
	err = db.reader.QueryRow("SELECT payload FROM locators WHERE component = ? AND epoch = ?", cB, epoch).Scan(&out)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	return out, err == nil, err
}

// --- ChunkIndexService ---

type cachedLocator struct {
	expires time.Time
	payload []byte
}

type chunkIndexService struct {
	db         *chunkIndexDB
	s3         *s3Store
	prefix     string
	storeURL   string
	urlSeconds int

	maps     *lru.Cache[string, [][32]byte]
	locators *lru.Cache[string, cachedLocator]
	tails    *lru.Cache[string, [][32]byte]
	layouts  *lru.Cache[string, bool]
}

func newChunkIndexService(db *chunkIndexDB, s3 *s3Store, prefix, storeURL string, urlSeconds int) *chunkIndexService {
	maps, _ := lru.New[string, [][32]byte](16)
	locs, _ := lru.New[string, cachedLocator](16)
	tails, _ := lru.New[string, [][32]byte](256)
	layouts, _ := lru.New[string, bool](1 << 16)
	return &chunkIndexService{
		db: db, s3: s3, prefix: strings.Trim(prefix, "/"), storeURL: strings.TrimRight(storeURL, "/"),
		urlSeconds: max(3600, urlSeconds), maps: maps, locators: locs, tails: tails, layouts: layouts,
	}
}

func (s *chunkIndexService) workerURL(key string) string {
	if s.storeURL == "" {
		return s.s3.presignGet(key, s.urlSeconds)
	}
	return s.storeURL + "/v1/objects/" + strings.TrimPrefix(key, s.prefix+"/")
}

func (s *chunkIndexService) chunkMapIDs(ctx context.Context, digest string, size int64) ([][32]byte, error) {
	if ids, ok := s.maps.Get(digest); ok {
		return ids, nil
	}
	h, err := requireDigest(digest)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBadInput, err)
	}
	limit := int64(maxChunkMapBytes)
	if size > 0 {
		limit = size
	}
	raw, err := s.s3.get(ctx, prefixedKey(s.prefix, objectKey(h, "map")), limit)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(raw)
	if (size > 0 && int64(len(raw)) != size) || "sha256:"+hex.EncodeToString(sum[:]) != digest {
		return nil, fmt.Errorf("%w: chunk map identity mismatch", errBadInput)
	}
	ids, err := decodeChunkMapIDs(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBadInput, err)
	}
	s.maps.Add(digest, ids)
	return ids, nil
}

func (s *chunkIndexService) packEntries(ctx context.Context, digest string, size int64) ([]packEntry, error) {
	key := prefixedKey(s.prefix, objectKey(digest, "pack"))
	if actual, ok, err := s.s3.stat(ctx, key); err != nil {
		return nil, err
	} else if !ok || actual != size {
		return nil, fmt.Errorf("%w: pack is not durable in the object store", errBadInput)
	}
	tail, err := s.s3.getRange(ctx, key, 0, min(size, int64(256*1024)), true)
	if err != nil {
		return nil, err
	}
	entries, need, err := parsePackTail(tail, size)
	if err == nil && entries == nil {
		if tail, err = s.s3.getRange(ctx, key, 0, need, true); err == nil {
			entries, _, err = parsePackTail(tail, size)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBadInput, err)
	}
	return entries, nil
}

func (s *chunkIndexService) blobTails(ctx context.Context, bootDigest string) ([]struct {
	blobID string
	ids    [][32]byte
}, error) {
	h, err := requireDigest(bootDigest)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBadInput, err)
	}
	zst, err := s.s3.get(ctx, prefixedKey(s.prefix, objectKey(h, "boot")), maxBootstrapBytes)
	if err != nil {
		return nil, err
	}
	devices, err := parseBootstrapDevicesZstd(zst, bootDigest)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errBadInput, err)
	}
	var out []struct {
		blobID string
		ids    [][32]byte
	}
	for _, blobID := range devices {
		if ids, ok := s.tails.Get(blobID); ok {
			out = append(out, struct {
				blobID string
				ids    [][32]byte
			}{blobID, ids})
			continue
		}
		key := prefixedKey(s.prefix, objectKey(blobID, "tail"))
		sz, ok, err := s.s3.stat(ctx, key)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		if sz > maxTailBytes {
			return nil, fmt.Errorf("%w: nydus blob tail exceeds bound", errBadInput)
		}
		hdr, err := s.s3.getRange(ctx, key, 0, min(sz, int64(tailHeaderSize)), false)
		if err != nil {
			return nil, err
		}
		count := int64(binary.LittleEndian.Uint32(hdr[8:]))
		table, err := s.s3.getRange(ctx, key, 0, min(sz, tailHeaderSize+count*tailEntrySize), false)
		if err != nil {
			return nil, err
		}
		chunks, _, err := decodeTailTable(table)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", errBadInput, err)
		}
		ids := make([][32]byte, len(chunks))
		for i, ch := range chunks {
			ids[i] = ch.ID
		}
		s.tails.Add(blobID, ids)
		out = append(out, struct {
			blobID string
			ids    [][32]byte
		}{blobID, ids})
	}
	return out, nil
}

func (s *chunkIndexService) locateRaw(ids [][32]byte) ([]string, []locatedChunk, error) {
	rows, err := s.db.locate(ids)
	if err != nil {
		return nil, nil, err
	}
	var packs []string
	pos := map[string]uint32{}
	entries := make([]locatedChunk, len(rows))
	missing := 0
	for i, r := range rows {
		if r == nil {
			missing++
			continue
		}
		idx, ok := pos[r.packDigest]
		if !ok {
			idx = uint32(len(packs))
			pos[r.packDigest] = idx
			packs = append(packs, r.packDigest)
		}
		entries[i] = locatedChunk{idx, r.offset, r.clen, r.flags}
	}
	if missing > 0 {
		return nil, nil, fmt.Errorf("%w: %d chunks unknown or condemned", errMissingChunks, missing)
	}
	return packs, entries, nil
}

func (s *chunkIndexService) locateEncoded(ids [][32]byte, meta map[string]string, epoch int64, worker bool) ([]byte, error) {
	packs, entries, err := s.locateRaw(ids)
	if err != nil {
		return nil, err
	}
	table := make([][2]string, len(packs))
	for i, d := range packs {
		k := prefixedKey(s.prefix, objectKey(d, "pack"))
		if worker {
			table[i] = [2]string{d, s.workerURL(k)}
		} else {
			table[i] = [2]string{d, s.s3.presignGet(k, s.urlSeconds)}
		}
	}
	return encodeLocator(epoch, table, entries, meta)
}

func (s *chunkIndexService) locator(ctx context.Context, component string) ([]byte, error) {
	cmDigest, bootDigest, epoch, ok, err := s.db.root(component)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errUnknownRoot
	}
	ck := fmt.Sprintf("%s:%d", component, epoch)
	if c, hit := s.locators.Get(ck); hit && (c.expires.IsZero() || time.Now().Before(c.expires)) {
		return c.payload, nil
	}
	meta := map[string]string{
		"bootstrap": s.workerURL(prefixedKey(s.prefix, objectKey(bootDigest[7:], "boot"))),
		"chunk_map": s.workerURL(prefixedKey(s.prefix, objectKey(cmDigest[7:], "map"))),
	}
	var encoded []byte
	var storedKey string
	if s.storeURL != "" {
		storedKey = prefixedKey(s.prefix, fmt.Sprintf("meta/%s.%d.loc", component[7:], epoch))
		if local, found, _ := s.db.storedLocator(component, epoch, nil); found {
			encoded = local
		} else if sz, exists, err := s.s3.stat(ctx, storedKey); err == nil && exists {
			if data, gerr := s.s3.get(ctx, storedKey, sz); gerr == nil {
				_, _, _ = s.db.storedLocator(component, epoch, data)
				encoded = data
			}
		}
	}
	if encoded == nil {
		ids, err := s.chunkMapIDs(ctx, cmDigest, 0)
		if err != nil {
			return nil, err
		}
		if encoded, err = s.locateEncoded(ids, meta, epoch, true); err != nil {
			return nil, err
		}
		if storedKey != "" {
			if _, err := s.s3.putBytes(ctx, storedKey, encoded); err != nil {
				return nil, err
			}
			_, _, _ = s.db.storedLocator(component, epoch, encoded)
		}
	}
	var exp time.Time
	if s.storeURL == "" {
		exp = time.Now().Add(time.Duration(s.urlSeconds/2) * time.Second)
	}
	s.locators.Add(ck, cachedLocator{exp, encoded})
	return encoded, nil
}

// --- Index HTTP Handler (Go 1.22 ServeMux) ---

func newIndexHandler(svc *chunkIndexService, auth tokenAuth) http.Handler {
	writeErr := func(w http.ResponseWriter, err error) {
		switch {
		case errors.Is(err, errMissingChunks):
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		case errors.Is(err, errUnknownRoot):
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		case errors.Is(err, errBadInput):
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		default:
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": "object store unavailable"})
		}
	}
	readBody := func(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, bool) {
		if r.ContentLength > limit {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request exceeds bound"})
			return nil, false
		}
		b, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
		if err != nil || int64(len(b)) > limit {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request exceeds bound"})
			return nil, false
		}
		return b, true
	}
	parseIDs := func(b []byte) ([][32]byte, error) {
		if len(b)%32 != 0 || len(b)/32 > maxMapEntries {
			return nil, fmt.Errorf("%w: chunk id batch must be whole 32-byte ids", errBadInput)
		}
		ids := make([][32]byte, len(b)/32)
		for i := range ids {
			copy(ids[i][:], b[i*32:])
		}
		return ids, nil
	}
	writeBin := func(w http.ResponseWriter, b []byte) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(b)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(b)
	}
	reqWrite := func(fn http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if !auth.isWrite(r) {
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
				return
			}
			fn(w, r)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})
	mux.HandleFunc("GET /v1/roots/{component}/locator", func(w http.ResponseWriter, r *http.Request) {
		comp := r.PathValue("component")
		if _, err := requireDigest(comp); err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown endpoint"})
			return
		}
		if !auth.isRead(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		b, err := svc.locator(r.Context(), comp)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeBin(w, b)
	})
	mux.HandleFunc("POST /v1/chunks/locate", reqWrite(func(w http.ResponseWriter, r *http.Request) {
		b, ok := readBody(w, r, 32*maxMapEntries)
		if !ok {
			return
		}
		ids, err := parseIDs(b)
		if err != nil {
			writeErr(w, err)
			return
		}
		out, err := svc.locateEncoded(ids, nil, 0, false)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeBin(w, out)
	}))
	mux.HandleFunc("POST /v1/chunks/reserve", reqWrite(func(w http.ResponseWriter, r *http.Request) {
		owners := r.URL.Query()["owner"]
		if len(owners) != 1 || owners[0] == "" || len(owners[0]) > 256 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "reserve needs one owner"})
			return
		}
		b, ok := readBody(w, r, 32*maxMapEntries)
		if !ok {
			return
		}
		ids, err := parseIDs(b)
		if err != nil {
			writeErr(w, err)
			return
		}
		states, err := svc.db.reserve(ids, owners[0], time.Now().Unix(), chunkReserveSeconds)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeBin(w, states)
	}))
	mux.HandleFunc("POST /v1/layers/claim", reqWrite(func(w http.ResponseWriter, r *http.Request) {
		b, ok := readBody(w, r, maxIndexJSON)
		if !ok {
			return
		}
		var req struct {
			DiffID    string `json:"diff_id"`
			Converter string `json:"converter"`
			Owner     string `json:"owner"`
		}
		if json.Unmarshal(b, &req) != nil || req.Converter == "" || req.Owner == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid layer claim"})
			return
		}
		res, err := svc.db.claimLayer(req.DiffID, req.Converter, req.Owner, time.Now().Unix(), layerClaimSeconds)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, res)
	}))
	mux.HandleFunc("POST /v1/chunks/commit", reqWrite(func(w http.ResponseWriter, r *http.Request) {
		b, ok := readBody(w, r, maxIndexJSON)
		if !ok {
			return
		}
		var req struct {
			Packs []struct {
				Digest string `json:"digest"`
				Size   int64  `json:"size"`
			} `json:"packs"`
			Layer     *commitLayer `json:"layer"`
			Supersede []string     `json:"supersede"`
		}
		if json.Unmarshal(b, &req) != nil || req.Packs == nil || len(req.Supersede) > maxMapEntries {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid commit payload"})
			return
		}
		packs := make([]commitPack, 0, len(req.Packs))
		for _, p := range req.Packs {
			if !hex64Re.MatchString(p.Digest) || p.Size <= 0 || p.Size > maxPackBytes {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid pack"})
				return
			}
			entries, err := svc.packEntries(r.Context(), p.Digest, p.Size)
			if err != nil {
				writeErr(w, err)
				return
			}
			packs = append(packs, commitPack{p.Digest, p.Size, entries})
		}
		if req.Layer != nil {
			bootH, err := requireDigest(req.Layer.Bootstrap)
			if err != nil {
				writeErr(w, fmt.Errorf("%w: %v", errBadInput, err))
				return
			}
			if _, exists, err := svc.s3.stat(r.Context(), prefixedKey(svc.prefix, objectKey(bootH, "boot"))); err != nil {
				writeErr(w, err)
				return
			} else if !exists {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "layer bootstrap is not durable"})
				return
			}
		}
		sup := make(map[[32]byte]struct{}, len(req.Supersede))
		for _, s := range req.Supersede {
			if !hex64Re.MatchString(s) {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid supersede digest"})
				return
			}
			raw, _ := hex.DecodeString(s)
			sup[[32]byte(raw)] = struct{}{}
		}
		n, err := svc.db.commit(packs, req.Layer, time.Now().Unix(), sup)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]int64{"chunks_inserted": n})
	}))
	mux.HandleFunc("POST /v1/roots/register", reqWrite(func(w http.ResponseWriter, r *http.Request) {
		b, ok := readBody(w, r, maxIndexJSON)
		if !ok {
			return
		}
		var req struct {
			Component string `json:"component"`
			Bootstrap string `json:"bootstrap"`
			ChunkMap  struct {
				Digest string `json:"digest"`
				Size   int64  `json:"size"`
			} `json:"chunk_map"`
		}
		if json.Unmarshal(b, &req) != nil || req.Component == "" || req.Bootstrap == "" || req.ChunkMap.Digest == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid register payload"})
			return
		}
		ids, err := svc.chunkMapIDs(r.Context(), req.ChunkMap.Digest, req.ChunkMap.Size)
		if err != nil {
			writeErr(w, err)
			return
		}
		tails, err := svc.blobTails(r.Context(), req.Bootstrap)
		if err != nil {
			writeErr(w, err)
			return
		}
		all := append([][32]byte(nil), ids...)
		for _, t := range tails {
			all = append(all, t.ids...)
		}
		epoch, err := svc.db.register(req.Component, req.ChunkMap.Digest, req.Bootstrap, all, time.Now().Unix())
		if err != nil {
			writeErr(w, err)
			return
		}
		if svc.storeURL != "" {
			for _, t := range tails {
				if _, ok := svc.layouts.Get(t.blobID); ok {
					continue
				}
				k := prefixedKey(svc.prefix, objectKey(t.blobID, "layout"))
				if _, exists, err := svc.s3.stat(r.Context(), k); err != nil {
					writeErr(w, err)
					return
				} else if !exists {
					enc, err := svc.locateEncoded(t.ids, nil, 0, true)
					if err != nil {
						writeErr(w, err)
						return
					}
					if _, err := svc.s3.putBytes(r.Context(), k, enc); err != nil {
						writeErr(w, err)
						return
					}
				}
				svc.layouts.Add(t.blobID, true)
			}
			if _, err := svc.locator(r.Context(), req.Component); err != nil {
				writeErr(w, err)
				return
			}
		}
		writeJSON(w, http.StatusOK, map[string]int64{"epoch": epoch})
	}))
	return mux
}
