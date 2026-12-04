package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxResponseBytes  = 256 << 20
	layoutsCached     = 4096
	maxWarmJobs       = 64
	maxPackBytes      = 64 << 20
	maxMapEntries     = 1 << 20
	maxClen           = 256*1024 + 4096
	maxLocatorJSON    = 16 << 20
	packHeaderSize    = 16
	tailHeaderSize    = 12 // <8sI
	tailEntrySize     = 45 // <QI32s?
	locatorHeaderSize = 24 // <8sQII
	locatorEntrySize  = 13 // <IIIB
)

var (
	tailMagic     = [8]byte{'U', 'C', 'T', 'A', 'I', 'L', 0, 1}
	locatorMagic  = [8]byte{'U', 'C', 'L', 'O', 'C', 0, 0, 1}
	objectKeyRe   = regexp.MustCompile(`^packs/([0-9a-f]{2})/([0-9a-f]{64})\.pack$|^meta/([0-9a-f]{64})\.(boot\.zst|map|tail|layout)$`)
	metaKinds     = map[string]string{"boot.zst": "boot", "map": "map", "tail": "tail", "layout": "layout"}
	errNotObject  = errors.New("not a chunk store object")
	virtualBlobRe = regexp.MustCompile(`^/v2/virtual/([0-9a-f]{64})/blobs/sha256:([0-9a-f]{64})$`)
	byteRangeRe   = regexp.MustCompile(`^bytes=([0-9]{0,15})-([0-9]{0,15})$`)
)

func objectIdentity(rel string) (string, string, error) {
	m := objectKeyRe.FindStringSubmatch(rel)
	if m == nil || (m[1] != "" && m[1] != m[2][:2]) {
		return "", "", errNotObject
	}
	if m[2] != "" {
		return m[2], "pack", nil
	}
	return m[3], metaKinds[m[4]], nil
}

func objectKey(digest, kind string) string {
	switch kind {
	case "pack":
		return fmt.Sprintf("packs/%s/%s.pack", digest[:2], digest)
	case "boot":
		return fmt.Sprintf("meta/%s.boot.zst", digest)
	default:
		return fmt.Sprintf("meta/%s.%s", digest, kind)
	}
}

func prefixedKey(prefix, rel string) string {
	if prefix == "" {
		return rel
	}
	return prefix + "/" + rel
}

type tailEntry struct {
	Offset     uint64
	Size       uint32
	ID         [32]byte
	Compressed uint8
}

func decodeTailTable(payload []byte) ([]tailEntry, int64, error) {
	if len(payload) < tailHeaderSize || [8]byte(payload[:8]) != tailMagic {
		return nil, 0, errors.New("invalid nydus blob tail")
	}
	count := int64(binary.LittleEndian.Uint32(payload[8:]))
	tableEnd := tailHeaderSize + count*tailEntrySize
	if count > maxMapEntries || int64(len(payload)) < tableEnd {
		return nil, 0, errors.New("invalid nydus blob tail")
	}
	entries := make([]tailEntry, count)
	_ = binary.Read(bytes.NewReader(payload[tailHeaderSize:tableEnd]), binary.LittleEndian, entries)
	var end uint64
	for _, e := range entries {
		if e.Offset != end {
			return nil, 0, errors.New("a blob's chunks do not fill it from 0")
		}
		end = e.Offset + uint64(e.Size)
	}
	return entries, tableEnd, nil
}

type locatedChunk struct {
	Pack   uint32
	Offset uint32
	Clen   uint32
	Flags  uint8
}

func decodeLocator(payload []byte) ([]string, []locatedChunk, bool) {
	if len(payload) < locatorHeaderSize || [8]byte(payload[:8]) != locatorMagic {
		return nil, nil, false
	}
	count, jSize := int64(binary.LittleEndian.Uint32(payload[16:])), int64(binary.LittleEndian.Uint32(payload[20:]))
	body := locatorHeaderSize + jSize
	if jSize > maxLocatorJSON || count > maxMapEntries || int64(len(payload)) != body+count*locatorEntrySize {
		return nil, nil, false
	}
	var doc struct {
		Packs [][2]string `json:"packs"`
	}
	if json.Unmarshal(payload[locatorHeaderSize:body], &doc) != nil {
		return nil, nil, false
	}
	packs, seen := make([]string, len(doc.Packs)), make(map[string]bool, len(doc.Packs))
	for i, p := range doc.Packs {
		if !hex64Re.MatchString(p[0]) || seen[p[0]] {
			return nil, nil, false
		}
		packs[i], seen[p[0]] = p[0], true
	}
	entries := make([]locatedChunk, count)
	_ = binary.Read(bytes.NewReader(payload[body:]), binary.LittleEndian, entries)
	for _, c := range entries {
		if int(c.Pack) >= len(packs) || c.Offset < packHeaderSize || c.Clen == 0 || c.Clen > maxClen ||
			uint64(c.Offset)+uint64(c.Clen) > maxPackBytes || c.Flags > 1 {
			return nil, nil, false
		}
	}
	return packs, entries, true
}

type parsedRange struct {
	present, suffix bool
	first, last     int64
}

func parseRange(header string) (parsedRange, bool) {
	if header == "" {
		return parsedRange{}, true
	}
	m := byteRangeRe.FindStringSubmatch(strings.TrimSpace(header))
	if m == nil || (m[1] == "" && m[2] == "") {
		return parsedRange{}, false
	}
	if m[1] == "" {
		n, err := strconv.ParseInt(m[2], 10, 64)
		return parsedRange{present: true, suffix: true, first: n}, err == nil && n > 0
	}
	first, err := strconv.ParseInt(m[1], 10, 64)
	last := int64(-1)
	if m[2] != "" && err == nil {
		last, err = strconv.ParseInt(m[2], 10, 64)
	}
	return parsedRange{present: true, first: first, last: last}, err == nil
}

func (p parsedRange) resolve(total int64) (int64, int64, bool) {
	first, last := p.first, p.last
	switch {
	case p.suffix:
		first, last = max(0, total-p.first), total-1
	case !p.present:
		first, last = 0, total-1
	case last < 0:
		last = total - 1
	default:
		last = min(last, total-1)
	}
	return first, last, first < total && last >= first && last-first+1 <= maxResponseBytes
}

type warmItem struct {
	digest, kind string
	ranges       [][2]int64
}

type warmJob struct {
	id          int64
	items       []warmItem
	concurrency int
	started     time.Time

	mu                                  sync.Mutex
	seconds                             *float64
	state                               string
	extents, done, cached, failed, size int64
	errors                              []string
}

func (j *warmJob) progress() map[string]any {
	j.mu.Lock()
	defer j.mu.Unlock()
	sec := time.Since(j.started).Seconds()
	if j.seconds != nil {
		sec = *j.seconds
	}
	errs := j.errors[:min(len(j.errors), 8)]
	return map[string]any{
		"job": j.id, "state": j.state, "objects": len(j.items), "extents": j.extents,
		"done": j.done, "cached": j.cached, "failed": j.failed, "bytes": j.size,
		"seconds": float64(int64(sec*1000+0.5)) / 1000, "errors": append([]string{}, errs...),
	}
}

type chunkStoreNode struct {
	cache       *extentCache
	s3          *s3Store
	extentBytes int64
	bgSlots     chan struct{}
	warmSlots   chan struct{}
	fills       flightGroup[*extentEntry]

	mu       sync.Mutex
	jobs     map[int64]*warmJob
	jobOrder []int64
	nextJob  int64
	counters map[string]int64
	inflight atomic.Int64

	fillWait, serveRead, serveSend *samples
	served, bytesSent              atomic.Int64
	started                        time.Time
	mirror                         *replicaMirror
}

func newChunkStoreNode(cache *extentCache, s3 *s3Store, extentBytes int64, conc int) *chunkStoreNode {
	return &chunkStoreNode{
		cache: cache, s3: s3, extentBytes: extentBytes,
		bgSlots: make(chan struct{}, max(1, conc/2)), warmSlots: make(chan struct{}, max(1, conc/4)),
		jobs:     map[int64]*warmJob{},
		counters: map[string]int64{"requests": 0, "hits": 0, "misses": 0, "coalesced": 0, "bytes_served": 0, "errors": 0, "fills": 0, "fill_rejects": 0, "warm_jobs": 0},
		fillWait: newSamples(2048), serveRead: newSamples(2048), serveSend: newSamples(2048),
		started: time.Now(),
	}
}

func (n *chunkStoreNode) inc(k string, d int64) { n.mu.Lock(); n.counters[k] += d; n.mu.Unlock() }

func (n *chunkStoreNode) ensureExtent(ctx context.Context, id extentID, background bool) (*extentEntry, error) {
	key := fmt.Sprintf("%s.%s.%d", id.digest, id.kind, id.index)
	e, err, shared := n.fills.Do(key, func() (*extentEntry, error) {
		if existing := n.cache.get(id); existing != nil {
			return existing, nil
		}
		n.inflight.Add(1)
		defer n.inflight.Add(-1)
		if background {
			n.bgSlots <- struct{}{}
			defer func() { <-n.bgSlots }()
		}
		fillCtx, cancel := context.WithTimeout(context.Background(), fillDeadline+5*time.Second)
		defer cancel()
		start := id.index * n.extentBytes
		total, ok := n.cache.total(id.digest, id.kind)
		if ok && start >= total {
			return nil, &errRangeNotSatisfiable{total: total, hasTotal: true}
		}
		length := n.extentBytes
		if ok && total-start < length {
			length = total - start
		}
		rel := objectKey(id.digest, id.kind)
		tmpPath, sha, sz, objTotal, ferr := n.s3.fetchExtent(fillCtx, rel, start, length, n.cache, !background)
		if ferr != nil {
			return nil, ferr
		}
		if start == 0 && sz == objTotal && (id.kind == "pack" || id.kind == "map") && sha != id.digest {
			_ = os.Remove(tmpPath)
			n.inc("fill_rejects", 1)
			return nil, &errS3Status{http.StatusBadGateway, "object identity mismatch"}
		}
		if err := n.cache.reserve(sz); err != nil {
			_ = os.Remove(tmpPath)
			return nil, err
		}
		installed, err := n.cache.install(id, tmpPath, sz, objTotal, sha)
		if err != nil {
			_ = os.Remove(tmpPath)
			return nil, err
		}
		n.inc("fills", 1)
		return installed, nil
	})
	if shared {
		n.inc("coalesced", 1)
	}
	return e, err
}

func (n *chunkStoreNode) readObject(ctx context.Context, rel string, req parsedRange, bg bool) (int64, int64, int64, []piece, error) {
	d, k, err := objectIdentity(rel)
	if err != nil {
		return 0, 0, 0, nil, err
	}
	return n.readByID(ctx, d, k, req, bg)
}

func (n *chunkStoreNode) readByID(ctx context.Context, digest, kind string, req parsedRange, bg bool) (int64, int64, int64, []piece, error) {
	began, filled := time.Now(), false
	total, ok := n.cache.total(digest, kind)
	if !ok {
		probe := int64(0)
		if req.present && !req.suffix {
			probe = req.first / n.extentBytes
		}
		e, err := n.ensureExtent(ctx, extentID{digest, kind, probe}, bg)
		if err != nil {
			n.inc("errors", 1)
			return 0, 0, 0, nil, err
		}
		filled, total = true, e.total
	}
	first, last, ok := req.resolve(total)
	if !ok {
		return 0, 0, 0, nil, &errRangeNotSatisfiable{total: total, hasTotal: true}
	}
	var pieces []piece
	for attempt := 0; attempt < 3; attempt++ {
		var ps []piece
		var missing []int64
		for idx := first / n.extentBytes; idx <= last/n.extentBytes; idx++ {
			f, e := n.cache.open(extentID{digest, kind, idx})
			if f == nil {
				missing = append(missing, idx)
				continue
			}
			low, high := max(first, idx*n.extentBytes), min(last+1, idx*n.extentBytes+e.size)
			if high <= low {
				f.Close()
				missing = append(missing, idx)
				continue
			}
			ps = append(ps, piece{f, low - idx*n.extentBytes, high - low})
		}
		if len(missing) == 0 {
			pieces = ps
			break
		}
		closeAll(ps)
		filled = true
		var wg sync.WaitGroup
		errs := make([]error, len(missing))
		for i, idx := range missing {
			wg.Add(1)
			go func(pos int, extIdx int64) {
				defer wg.Done()
				_, errs[pos] = n.ensureExtent(ctx, extentID{digest, kind, extIdx}, bg)
			}(i, idx)
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				n.inc("errors", 1)
				return 0, 0, 0, nil, err
			}
		}
	}
	if pieces == nil {
		n.inc("errors", 1)
		return 0, 0, 0, nil, errors.New("chunk store extents were evicted while being read")
	}
	length := last - first + 1
	if filled {
		n.fillWait.add(time.Since(began).Seconds())
	}
	n.mu.Lock()
	n.counters["requests"]++
	if filled {
		n.counters["misses"]++
	} else {
		n.counters["hits"]++
	}
	n.counters["bytes_served"] += length
	n.mu.Unlock()
	return total, first, length, pieces, nil
}

func (n *chunkStoreNode) readBytes(ctx context.Context, rel string, req parsedRange) (int64, []byte, error) {
	total, _, length, ps, err := n.readObject(ctx, rel, req, false)
	if err != nil {
		return 0, nil, err
	}
	defer closeAll(ps)
	out := make([]byte, 0, length)
	for _, p := range ps {
		buf := make([]byte, p.count)
		if _, err := p.file.ReadAt(buf, p.offset); err != nil {
			return 0, nil, err
		}
		out = append(out, buf...)
	}
	return total, out, nil
}

func (n *chunkStoreNode) missingKeys(keys []struct {
	key  string
	size int64
}) ([]string, error) {
	out := make([]string, 0)
	for _, it := range keys {
		d, k, err := objectIdentity(it.key)
		if err != nil {
			return nil, err
		}
		total := it.size
		if total <= 0 {
			t, ok := n.cache.total(d, k)
			if !ok {
				out = append(out, it.key)
				continue
			}
			total = t
		}
		exts := max(int64(1), (total+n.extentBytes-1)/n.extentBytes)
		for idx := int64(0); idx < exts; idx++ {
			if !n.cache.contains(extentID{d, k, idx}) {
				out = append(out, it.key)
				break
			}
		}
	}
	return out, nil
}

func (n *chunkStoreNode) startWarm(items []warmItem, conc int) *warmJob {
	conc = max(1, min(64, conc))
	n.mu.Lock()
	n.nextJob++
	job := &warmJob{id: n.nextJob, items: items, concurrency: conc, started: time.Now(), state: "running"}
	n.jobs[job.id] = job
	n.jobOrder = append(n.jobOrder, job.id)
	if len(n.jobOrder) > maxWarmJobs {
		delete(n.jobs, n.jobOrder[0])
		n.jobOrder = n.jobOrder[1:]
	}
	n.counters["warm_jobs"]++
	n.mu.Unlock()
	go n.runWarm(job)
	return job
}

func (n *chunkStoreNode) runWarm(job *warmJob) {
	type task struct {
		whole        bool
		digest, kind string
		index        int64
	}
	var qMu sync.Mutex
	var q []task
	busy := 0
	cond := sync.NewCond(&qMu)
	for _, it := range job.items {
		if it.ranges == nil {
			q = append(q, task{true, it.digest, it.kind, 0})
		} else {
			seen := map[int64]bool{}
			for _, r := range it.ranges {
				for idx := r[0] / n.extentBytes; idx <= (r[0]+r[1]-1)/n.extentBytes; idx++ {
					if !seen[idx] {
						seen[idx] = true
						q = append(q, task{false, it.digest, it.kind, idx})
					}
				}
			}
		}
	}
	var wg sync.WaitGroup
	for i := 0; i < job.concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				qMu.Lock()
				for len(q) == 0 && busy > 0 {
					cond.Wait()
				}
				if len(q) == 0 {
					qMu.Unlock()
					return
				}
				t := q[0]
				q = q[1:]
				busy++
				qMu.Unlock()

				id := extentID{t.digest, t.kind, t.index}
				job.mu.Lock()
				job.extents++
				job.mu.Unlock()
				var terr error
				if n.cache.contains(id) {
					job.mu.Lock()
					job.cached++
					job.mu.Unlock()
				} else {
					n.warmSlots <- struct{}{}
					e, err := n.ensureExtent(context.Background(), id, true)
					<-n.warmSlots
					if err != nil {
						terr = err
					} else {
						job.mu.Lock()
						job.done++
						job.size += e.size
						job.mu.Unlock()
					}
				}
				if terr != nil {
					job.mu.Lock()
					job.failed++
					job.errors = append(job.errors, fmt.Sprintf("%s.%s.%d: %v", t.digest, t.kind, t.index, terr))
					job.mu.Unlock()
				} else if t.whole {
					if total, ok := n.cache.total(t.digest, t.kind); ok {
						if exts := (total + n.extentBytes - 1) / n.extentBytes; exts > 1 {
							qMu.Lock()
							for later := int64(1); later < exts; later++ {
								q = append(q, task{false, t.digest, t.kind, later})
							}
							cond.Broadcast()
							qMu.Unlock()
						}
					}
				}
				qMu.Lock()
				busy--
				cond.Broadcast()
				qMu.Unlock()
			}
		}()
	}
	wg.Wait()
	sec := time.Since(job.started).Seconds()
	job.mu.Lock()
	job.state = "complete"
	if job.failed > 0 {
		job.state = "failed"
	}
	job.seconds = &sec
	job.mu.Unlock()
}

func (n *chunkStoreNode) metrics() map[string]any {
	n.mu.Lock()
	out := make(map[string]any, len(n.counters)+10)
	for k, v := range n.counters {
		out[k] = v
	}
	active := 0
	for _, j := range n.jobs {
		j.mu.Lock()
		if j.state == "running" {
			active++
		}
		j.mu.Unlock()
	}
	n.mu.Unlock()
	cs := n.cache.stats()
	out["inflight_fills"], out["warm_jobs_active"], out["extent_bytes"] = n.inflight.Load(), active, n.extentBytes
	out["fill_wait"], out["cache"], out["s3"] = n.fillWait.summary(), cs, n.s3.stats()
	out["serve"] = map[string]any{"queue": newSamples(1).summary(), "read": n.serveRead.summary(), "send": n.serveSend.summary()}
	if n.mirror != nil {
		out["mirror"] = n.mirror.snapshot()
	}
	out["native"] = map[string]any{
		"served": n.served.Load(), "bytes_sent": n.bytesSent.Load(), "extents": n.cache.count(),
		"verifications": n.cache.verifications.Load(), "verify_failures": cs["verify_failures"],
		"uptime_seconds": int64(time.Since(n.started).Seconds()),
	}
	return out
}

// --- ReplicaMirror ---

type replicaMirror struct {
	node     *chunkStoreNode
	prefix   string
	interval time.Duration
	conc     int
	stopCh   chan struct{}
	mu       sync.Mutex
	state    map[string]any
}

func newReplicaMirror(node *chunkStoreNode, prefix string, interval time.Duration, conc int) *replicaMirror {
	if p := strings.Trim(prefix, "/"); p != "" {
		prefix = p + "/"
	}
	return &replicaMirror{
		node: node, prefix: prefix, interval: interval, conc: conc, stopCh: make(chan struct{}),
		state: map[string]any{"rounds": int64(0), "last_at": nil, "seconds": nil, "listed": 0, "missing": 0, "filled": int64(0), "failed": int64(0), "errors": []string{}},
	}
}

func (m *replicaMirror) start() {
	go func() {
		for {
			m.runRound()
			select {
			case <-m.stopCh:
				return
			case <-time.After(m.interval):
			}
		}
	}()
}

func (m *replicaMirror) stop() {
	select {
	case <-m.stopCh:
	default:
		close(m.stopCh)
	}
}

func (m *replicaMirror) runRound() {
	started := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	objs, err := m.node.s3.listObjects(ctx, m.prefix)
	if err != nil {
		log.Printf("chunk store replica round failed: %v", err)
		m.mu.Lock()
		m.state["errors"] = []string{err.Error()}
		m.mu.Unlock()
		return
	}
	var valid []struct {
		key  string
		size int64
	}
	for _, o := range objs {
		rel := strings.TrimPrefix(o.Key, m.prefix)
		if _, _, err := objectIdentity(rel); err == nil {
			valid = append(valid, struct {
				key  string
				size int64
			}{rel, o.Size})
		}
	}
	missing, _ := m.node.missingKeys(valid)
	var filled, failed int64
	var errs []string
	if len(missing) > 0 {
		items := make([]warmItem, 0, len(missing))
		for _, k := range missing {
			d, kind, _ := objectIdentity(k)
			items = append(items, warmItem{digest: d, kind: kind})
		}
		job := m.node.startWarm(items, m.conc)
		for p := job.progress(); p["state"] == "running"; p = job.progress() {
			select {
			case <-m.stopCh:
				return
			case <-time.After(time.Second):
			}
		}
		p := job.progress()
		filled, failed, errs = p["done"].(int64), p["failed"].(int64), p["errors"].([]string)
	}
	m.mu.Lock()
	m.state["rounds"] = m.state["rounds"].(int64) + 1
	m.state["last_at"] = float64(time.Now().UnixNano()) / 1e9
	m.state["seconds"] = float64(int64(time.Since(started).Seconds()*10+0.5)) / 10
	m.state["listed"], m.state["missing"], m.state["filled"], m.state["failed"] = len(valid), len(missing), filled, failed
	m.state["errors"] = errs[:min(len(errs), 5)]
	m.mu.Unlock()
}

func (m *replicaMirror) snapshot() map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make(map[string]any, len(m.state))
	for k, v := range m.state {
		cp[k] = v
	}
	return cp
}

// --- VirtualBlobs ---

type blobSegment struct {
	offset, length, objectOffset int64
	digest, kind                 string
}

type blobLayout struct {
	size     int64
	segments []blobSegment
}

type remoteIndexLocator struct {
	baseURL, token string
	client         *http.Client
}

func (r *remoteIndexLocator) locateRaw(ids [][32]byte) ([]string, []locatedChunk, error) {
	body := make([]byte, len(ids)*32)
	for i, id := range ids {
		copy(body[i*32:], id[:])
	}
	req, _ := http.NewRequest(http.MethodPost, strings.TrimRight(r.baseURL, "/")+"/v1/chunks/locate", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+r.token)
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil || resp.StatusCode != 200 {
		return nil, nil, fmt.Errorf("index locate failed: status %d", resp.StatusCode)
	}
	packs, locs, ok := decodeLocator(raw)
	if !ok {
		return nil, nil, errors.New("invalid locator from index")
	}
	return packs, locs, nil
}

type virtualBlobs struct {
	node    *chunkStoreNode
	locator *remoteIndexLocator
	cache   *lruCache[string, *blobLayout]
}

func newVirtualBlobs(node *chunkStoreNode, loc *remoteIndexLocator) *virtualBlobs {
	return &virtualBlobs{node: node, locator: loc, cache: newLRUCache[string, *blobLayout](layoutsCached)}
}

func (v *virtualBlobs) getLayout(ctx context.Context, blobID string) (*blobLayout, error) {
	if l, ok := v.cache.Get(blobID); ok {
		return l, nil
	}
	tailRel := objectKey(blobID, "tail")
	tailTotal, hdr, err := v.node.readBytes(ctx, tailRel, parsedRange{present: true, first: 0, last: tailHeaderSize - 1})
	if err != nil {
		return nil, err
	}
	if len(hdr) < tailHeaderSize || [8]byte(hdr[:8]) != tailMagic {
		return nil, errors.New("invalid nydus blob tail")
	}
	count := int64(binary.LittleEndian.Uint32(hdr[8:]))
	tableEnd := tailHeaderSize + count*tailEntrySize
	if count == 0 || count > maxMapEntries || tableEnd > tailTotal {
		return nil, errors.New("invalid nydus blob tail")
	}
	_, tableBytes, err := v.node.readBytes(ctx, tailRel, parsedRange{present: true, first: 0, last: tableEnd - 1})
	if err != nil {
		return nil, err
	}
	chunks, start, err := decodeTailTable(tableBytes)
	if err != nil {
		return nil, err
	}
	matches := func(packs []string, locs []locatedChunk) bool {
		if len(locs) != len(chunks) {
			return false
		}
		for i, ch := range chunks {
			if locs[i].Clen != ch.Size || locs[i].Flags != ch.Compressed || int(locs[i].Pack) >= len(packs) {
				return false
			}
		}
		return true
	}
	var packs []string
	var locs []locatedChunk
	var ok bool
	if _, raw, lerr := v.node.readBytes(ctx, objectKey(blobID, "layout"), parsedRange{}); lerr == nil {
		packs, locs, ok = decodeLocator(raw)
	} else if !errors.Is(lerr, errNotFound) {
		return nil, lerr
	}
	if (!ok || !matches(packs, locs)) && v.locator != nil {
		ids := make([][32]byte, len(chunks))
		for i, ch := range chunks {
			ids[i] = ch.ID
		}
		if packs, locs, err = v.locator.locateRaw(ids); err != nil {
			return nil, err
		}
		ok = true
	}
	if !ok || !matches(packs, locs) {
		return nil, errors.New("a blob layout does not match its tail table")
	}
	var segs []blobSegment
	for i, ch := range chunks {
		d, off, sz := packs[locs[i].Pack], int64(locs[i].Offset), int64(ch.Size)
		if n := len(segs); n > 0 && segs[n-1].kind == "pack" && segs[n-1].digest == d && segs[n-1].objectOffset+segs[n-1].length == off {
			segs[n-1].length += sz
		} else {
			segs = append(segs, blobSegment{int64(ch.Offset), sz, off, d, "pack"})
		}
	}
	end := int64(chunks[len(chunks)-1].Offset) + int64(chunks[len(chunks)-1].Size)
	segs = append(segs, blobSegment{end, tailTotal - start, start, blobID, "tail"})
	res := &blobLayout{end + tailTotal - start, segs}
	v.cache.Add(blobID, res)
	return res, nil
}

func (v *virtualBlobs) read(ctx context.Context, blobID string, req parsedRange, head, bg bool) (int64, int64, int64, []piece, error) {
	l, err := v.getLayout(ctx, blobID)
	if err != nil {
		return 0, 0, 0, nil, err
	}
	if head {
		return l.size, 0, l.size, nil, nil
	}
	first, last, ok := req.resolve(l.size)
	if !ok {
		return 0, 0, 0, nil, &errRangeNotSatisfiable{total: l.size, hasTotal: true}
	}
	startIdx := sort.Search(len(l.segments), func(i int) bool { return l.segments[i].offset+l.segments[i].length > first })
	var pieces []piece
	for i := startIdx; i < len(l.segments) && l.segments[i].offset <= last; i++ {
		seg := l.segments[i]
		low, high := max(first, seg.offset), min(last+1, seg.offset+seg.length)
		if low >= high {
			continue
		}
		_, _, _, ps, rerr := v.node.readByID(ctx, seg.digest, seg.kind, parsedRange{
			present: true, first: seg.objectOffset + low - seg.offset, last: seg.objectOffset + high - seg.offset - 1,
		}, bg)
		if rerr != nil {
			closeAll(pieces)
			return 0, 0, 0, nil, rerr
		}
		pieces = append(pieces, ps...)
	}
	return l.size, first, last - first + 1, pieces, nil
}

// --- Store HTTP Handler (Go 1.22 ServeMux) ---

func newStoreHandler(node *chunkStoreNode, blobs *virtualBlobs, auth tokenAuth) http.Handler {
	requireRead := func(fn http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if !auth.isRead(r) {
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
				return
			}
			fn(w, r)
		}
	}
	requireWrite := func(fn http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if !auth.isWrite(r) {
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
				return
			}
			fn(w, r)
		}
	}
	serveObj := func(w http.ResponseWriter, r *http.Request, rel, blobID string, head bool) {
		spec := r.Header.Get("Range")
		reqRange, ok := parseRange(spec)
		if !ok {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unsupported Range header"})
			return
		}
		bg, t0 := auth.isWrite(r), time.Now()
		var total, first, length int64
		var pieces []piece
		var err error
		if blobID != "" {
			total, first, length, pieces, err = blobs.read(r.Context(), blobID, reqRange, head, bg)
		} else {
			total, first, length, pieces, err = node.readObject(r.Context(), rel, reqRange, bg)
		}
		if err != nil {
			var rns *errRangeNotSatisfiable
			var s3s *errS3Status
			switch {
			case errors.Is(err, errNotFound):
				writeJSON(w, http.StatusNotFound, map[string]string{"error": "no such object"})
			case errors.Is(err, errNotObject):
				writeJSON(w, http.StatusNotFound, map[string]string{"error": "not a chunk store object"})
			case errors.As(err, &rns):
				if rns.hasTotal {
					w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", rns.total))
				}
				writeJSON(w, http.StatusRequestedRangeNotSatisfiable, map[string]string{"error": "range not satisfiable"})
			case errors.As(err, &s3s):
				writeJSON(w, http.StatusBadGateway, map[string]string{"error": "object store refused the fill"})
			default:
				writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "object store unavailable"})
			}
			return
		}
		node.serveRead.add(time.Since(t0).Seconds())
		defer closeAll(pieces)

		t1 := time.Now()
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
		if spec != "" {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, first+length-1, total))
			w.WriteHeader(http.StatusPartialContent)
		} else {
			w.WriteHeader(http.StatusOK)
		}
		node.served.Add(1)
		if head {
			return
		}
		for _, p := range pieces {
			if _, err := p.file.Seek(p.offset, io.SeekStart); err != nil {
				return
			}
			sent, err := io.Copy(w, io.LimitReader(p.file, p.count))
			node.bytesSent.Add(sent)
			if err != nil {
				return
			}
		}
		node.serveSend.add(time.Since(t1).Seconds())
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		s := node.cache.stats()
		s["ok"] = true
		writeJSON(w, http.StatusOK, s)
	})
	mux.HandleFunc("GET /v1/metrics", requireRead(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, node.metrics())
	}))
	mux.HandleFunc("GET /v1/objects/{key...}", requireRead(func(w http.ResponseWriter, r *http.Request) {
		serveObj(w, r, r.PathValue("key"), "", false)
	}))
	mux.HandleFunc("DELETE /v1/objects/{key...}", requireWrite(func(w http.ResponseWriter, r *http.Request) {
		d, k, err := objectIdentity(r.PathValue("key"))
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "not a chunk store object"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]int{"removed_extents": node.cache.remove(d, k)})
	}))
	mux.HandleFunc("GET /v1/warm/{id}", requireWrite(func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "no job"})
			return
		}
		node.mu.Lock()
		job, ok := node.jobs[id]
		node.mu.Unlock()
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "no job"})
			return
		}
		writeJSON(w, http.StatusOK, job.progress())
	}))
	mux.HandleFunc("POST /v1/resident", requireWrite(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Keys []string `json:"keys"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 16<<20)).Decode(&req); err != nil || req.Keys == nil || len(req.Keys) > 100000 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "resident takes up to 100,000 keys"})
			return
		}
		pairs := make([]struct {
			key  string
			size int64
		}, len(req.Keys))
		for i, k := range req.Keys {
			pairs[i].key = k
		}
		missing, err := node.missingKeys(pairs)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"missing": missing})
	}))
	mux.HandleFunc("POST /v1/warm", requireWrite(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Objects []struct {
				Key    string     `json:"key"`
				Ranges [][2]int64 `json:"ranges"`
			} `json:"objects"`
			Concurrency int `json:"concurrency"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 16<<20)).Decode(&req); err != nil || len(req.Objects) == 0 || len(req.Objects) > 100000 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "warm takes 1 to 100,000 objects"})
			return
		}
		if req.Concurrency == 0 {
			req.Concurrency = 8
		}
		items := make([]warmItem, 0, len(req.Objects))
		for _, o := range req.Objects {
			d, k, err := objectIdentity(o.Key)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			for _, rng := range o.Ranges {
				if rng[0] < 0 || rng[1] <= 0 || rng[1] > maxResponseBytes {
					writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid warm range"})
					return
				}
			}
			items = append(items, warmItem{d, k, o.Ranges})
		}
		writeJSON(w, http.StatusAccepted, node.startWarm(items, req.Concurrency).progress())
	}))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawPath != "" {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown endpoint"})
			return
		}
		if blobs != nil && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
			if m := virtualBlobRe.FindStringSubmatch(r.URL.Path); m != nil {
				requireRead(func(w http.ResponseWriter, r *http.Request) {
					serveObj(w, r, "", m[2], r.Method == http.MethodHead)
				})(w, r)
				return
			}
		}
		mux.ServeHTTP(w, r)
	})
}
