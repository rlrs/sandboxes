package main

import (
	"bytes"
	"container/list"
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
	maxResponseBytes = 256 << 20
	layoutsCached    = 4096
)

var (
	virtualBlobRe = regexp.MustCompile(`^/v2/virtual/([0-9a-f]{64})/blobs/sha256:([0-9a-f]{64})$`)
	warmJobRe     = regexp.MustCompile(`^/v1/warm/(\d{1,12})$`)
	byteRangeRe   = regexp.MustCompile(`^bytes=([0-9]{0,15})-([0-9]{0,15})$`)
)

// --- Range parsing (matching chunk_store_node.py & runtime/chunk_serve) ---

type parsedRange struct {
	present bool
	suffix  bool
	first   int64
	last    int64 // < 0 means open-ended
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
		suffix, err := strconv.ParseInt(m[2], 10, 64)
		return parsedRange{present: true, suffix: true, first: suffix}, err == nil && suffix > 0
	}
	first, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return parsedRange{}, false
	}
	last := int64(-1)
	if m[2] != "" {
		last, err = strconv.ParseInt(m[2], 10, 64)
		if err != nil {
			return parsedRange{}, false
		}
	}
	return parsedRange{present: true, first: first, last: last}, true
}

func (p parsedRange) resolve(total int64) (int64, int64, bool) {
	first, last := p.first, p.last
	switch {
	case p.suffix:
		first = max(0, total-p.first)
		last = total - 1
	case !p.present:
		first, last = 0, total-1
	case last < 0:
		last = total - 1
	default:
		last = min(last, total-1)
	}
	return first, last, first < total && last >= first && last-first+1 <= maxResponseBytes
}

// --- Single-flight fill future ---

type inflightFill struct {
	done  chan struct{}
	entry *extentEntry
	err   error
}

// --- WarmJob ---

type warmItem struct {
	digest string
	kind   string
	ranges [][2]int64 // nil means whole object
}

type warmJob struct {
	id          int64
	items       []warmItem
	concurrency int
	started     time.Time

	mu      sync.Mutex
	seconds *float64
	state   string
	extents int64
	done    int64
	cached  int64
	failed  int64
	bytes   int64
	errors  []string
}

func (j *warmJob) progress() map[string]any {
	j.mu.Lock()
	defer j.mu.Unlock()
	sec := time.Since(j.started).Seconds()
	if j.seconds != nil {
		sec = *j.seconds
	}
	errs := j.errors
	if len(errs) > 8 {
		errs = errs[:8]
	}
	outErrs := make([]string, len(errs))
	copy(outErrs, errs)
	return map[string]any{
		"job":     j.id,
		"state":   j.state,
		"objects": len(j.items),
		"extents": j.extents,
		"done":    j.done,
		"cached":  j.cached,
		"failed":  j.failed,
		"bytes":   j.bytes,
		"seconds": float64(int64(sec*1000+0.5)) / 1000,
		"errors":  outErrs,
	}
}

// --- ChunkStoreNode ---

type chunkStoreNode struct {
	cache       *extentCache
	s3          s3Backend
	extentBytes int64
	bgSlots     chan struct{}
	warmSlots   chan struct{}

	mu       sync.Mutex
	inflight map[extentID]*inflightFill
	jobs     *list.List
	jobsByID map[int64]*list.Element
	nextJob  int64
	counters map[string]int64

	fillWait  *samples
	serveRead *samples
	serveSend *samples
	served    atomic.Int64
	bytesSent atomic.Int64
	started   time.Time
	mirror    *replicaMirror
}

func newChunkStoreNode(cache *extentCache, s3 s3Backend, extentBytes int64, s3Concurrency int) *chunkStoreNode {
	if s3Concurrency < 1 {
		s3Concurrency = 64
	}
	bgConc := max(1, s3Concurrency/2)
	warmConc := max(1, s3Concurrency/4)
	return &chunkStoreNode{
		cache:       cache,
		s3:          s3,
		extentBytes: extentBytes,
		bgSlots:     make(chan struct{}, bgConc),
		warmSlots:   make(chan struct{}, warmConc),
		inflight:    map[extentID]*inflightFill{},
		jobs:        list.New(),
		jobsByID:    map[int64]*list.Element{},
		counters: map[string]int64{
			"requests": 0, "hits": 0, "misses": 0, "coalesced": 0,
			"bytes_served": 0, "errors": 0, "fills": 0, "fill_rejects": 0, "warm_jobs": 0,
		},
		fillWait:  newSamples(2048),
		serveRead: newSamples(2048),
		serveSend: newSamples(2048),
		started:   time.Now(),
	}
}

func (n *chunkStoreNode) inc(name string, delta int64) {
	n.mu.Lock()
	n.counters[name] += delta
	n.mu.Unlock()
}

func (n *chunkStoreNode) ensureExtent(ctx context.Context, id extentID, background bool) (*extentEntry, error) {
	n.mu.Lock()
	if f := n.inflight[id]; f != nil {
		n.counters["coalesced"]++
		n.mu.Unlock()
		select {
		case <-f.done:
			return f.entry, f.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	f := &inflightFill{done: make(chan struct{})}
	n.inflight[id] = f
	n.mu.Unlock()

	if existing := n.cache.get(id); existing != nil {
		n.settleFill(id, f, existing, nil)
		return existing, nil
	}

	go n.runFill(id, f, background)

	select {
	case <-f.done:
		return f.entry, f.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (n *chunkStoreNode) settleFill(id extentID, f *inflightFill, entry *extentEntry, err error) {
	n.mu.Lock()
	delete(n.inflight, id)
	n.mu.Unlock()
	f.entry, f.err = entry, err
	close(f.done)
}

func (n *chunkStoreNode) runFill(id extentID, f *inflightFill, background bool) {
	if background {
		n.bgSlots <- struct{}{}
		defer func() { <-n.bgSlots }()
	}
	fillCtx, cancel := context.WithTimeout(context.Background(), fillDeadline+5*time.Second)
	defer cancel()

	start := id.index * n.extentBytes
	total, hasTotal := n.cache.total(id.digest, id.kind)
	if hasTotal && start >= total {
		n.settleFill(id, f, nil, &errRangeNotSatisfiable{total: total, hasTotal: true})
		return
	}
	length := n.extentBytes
	if hasTotal && total-start < length {
		length = total - start
	}
	rel := objectKey(id.digest, id.kind)
	tmpPath, sha, size, objTotal, err := n.s3.FetchExtent(fillCtx, rel, start, length, n.cache, !background)
	if err != nil {
		n.settleFill(id, f, nil, err)
		return
	}
	// Whole packs and chunk maps are named by their sha256.
	if start == 0 && size == objTotal && (id.kind == "pack" || id.kind == "map") && sha != id.digest {
		_ = os.Remove(tmpPath)
		n.inc("fill_rejects", 1)
		n.settleFill(id, f, nil, &errS3Status{status: http.StatusBadGateway, method: "GET", key: rel, body: "object identity mismatch"})
		return
	}
	if err := n.cache.reserve(size); err != nil {
		_ = os.Remove(tmpPath)
		n.settleFill(id, f, nil, err)
		return
	}
	entry, err := n.cache.install(id, tmpPath, size, objTotal, sha)
	if err != nil {
		_ = os.Remove(tmpPath)
		n.settleFill(id, f, nil, err)
		return
	}
	n.inc("fills", 1)
	n.settleFill(id, f, entry, nil)
}

func (n *chunkStoreNode) openPieces(digest, kind string, first, last int64) ([]piece, []int64) {
	var pieces []piece
	var missing []int64
	for idx := first / n.extentBytes; idx <= last/n.extentBytes; idx++ {
		f, e := n.cache.open(extentID{digest: digest, kind: kind, index: idx})
		if f == nil {
			missing = append(missing, idx)
			continue
		}
		low := max(first, idx*n.extentBytes)
		high := min(last+1, idx*n.extentBytes+e.size)
		if high <= low {
			f.Close()
			missing = append(missing, idx)
			continue
		}
		pieces = append(pieces, piece{file: f, offset: low - idx*n.extentBytes, count: high - low})
	}
	if len(missing) > 0 {
		closeAll(pieces)
		return nil, missing
	}
	return pieces, nil
}

func (n *chunkStoreNode) readObject(ctx context.Context, relative string, req parsedRange, background bool) (total, first, length int64, pieces []piece, err error) {
	digest, kind, err := objectIdentity(relative)
	if err != nil {
		return 0, 0, 0, nil, err
	}
	return n.readByID(ctx, digest, kind, req, background)
}

func (n *chunkStoreNode) readByID(ctx context.Context, digest, kind string, req parsedRange, background bool) (total, first, length int64, pieces []piece, err error) {
	began := time.Now()
	filled := false
	total, hasTotal := n.cache.total(digest, kind)
	if !hasTotal {
		probe := int64(0)
		if req.present && !req.suffix {
			probe = req.first / n.extentBytes
		}
		e, ferr := n.ensureExtent(ctx, extentID{digest: digest, kind: kind, index: probe}, background)
		if ferr != nil {
			n.inc("errors", 1)
			return 0, 0, 0, nil, ferr
		}
		filled = true
		total = e.total
	}
	first, last, ok := req.resolve(total)
	if !ok {
		return 0, 0, 0, nil, &errRangeNotSatisfiable{total: total, hasTotal: true}
	}
	for attempt := 0; attempt < 3; attempt++ {
		ps, missing := n.openPieces(digest, kind, first, last)
		if len(missing) == 0 {
			pieces = ps
			break
		}
		filled = true
		var wg sync.WaitGroup
		errs := make([]error, len(missing))
		for i, idx := range missing {
			wg.Add(1)
			go func(pos int, extIdx int64) {
				defer wg.Done()
				_, errs[pos] = n.ensureExtent(ctx, extentID{digest: digest, kind: kind, index: extIdx}, background)
			}(i, idx)
		}
		wg.Wait()
		for _, ferr := range errs {
			if ferr != nil {
				n.inc("errors", 1)
				return 0, 0, 0, nil, ferr
			}
		}
	}
	if pieces == nil {
		n.inc("errors", 1)
		return 0, 0, 0, nil, errors.New("chunk store extents were evicted while being read")
	}
	length = last - first + 1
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

func (n *chunkStoreNode) readBytes(ctx context.Context, relative string, req parsedRange) (int64, []byte, error) {
	total, _, length, pieces, err := n.readObject(ctx, relative, req, false)
	if err != nil {
		return 0, nil, err
	}
	defer closeAll(pieces)
	out := make([]byte, 0, length)
	for _, p := range pieces {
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
	size int64 // <= 0 means unknown
}) ([]string, error) {
	out := make([]string, 0)
	for _, item := range keys {
		digest, kind, err := objectIdentity(item.key)
		if err != nil {
			return nil, err
		}
		total := item.size
		if total <= 0 {
			t, ok := n.cache.total(digest, kind)
			if !ok {
				out = append(out, item.key)
				continue
			}
			total = t
		}
		extCount := (total + n.extentBytes - 1) / n.extentBytes
		if extCount == 0 {
			extCount = 1
		}
		allPresent := true
		for idx := int64(0); idx < extCount; idx++ {
			if !n.cache.contains(extentID{digest: digest, kind: kind, index: idx}) {
				allPresent = false
				break
			}
		}
		if !allPresent {
			out = append(out, item.key)
		}
	}
	return out, nil
}

func (n *chunkStoreNode) startWarm(items []warmItem, concurrency int) *warmJob {
	if concurrency < 1 {
		concurrency = 1
	}
	if concurrency > 64 {
		concurrency = 64
	}
	n.mu.Lock()
	n.nextJob++
	job := &warmJob{
		id:          n.nextJob,
		items:       items,
		concurrency: concurrency,
		started:     time.Now(),
		state:       "running",
	}
	elem := n.jobs.PushBack(job)
	n.jobsByID[job.id] = elem
	for n.jobs.Len() > 64 {
		oldest := n.jobs.Front()
		n.jobs.Remove(oldest)
		delete(n.jobsByID, oldest.Value.(*warmJob).id)
	}
	n.counters["warm_jobs"]++
	n.mu.Unlock()

	go n.runWarm(job)
	return job
}

func (n *chunkStoreNode) getJob(id int64) *warmJob {
	n.mu.Lock()
	defer n.mu.Unlock()
	if elem := n.jobsByID[id]; elem != nil {
		return elem.Value.(*warmJob)
	}
	return nil
}

func (n *chunkStoreNode) runWarm(job *warmJob) {
	type warmTask struct {
		whole  bool
		digest string
		kind   string
		index  int64
	}
	var qMu sync.Mutex
	var queue []warmTask
	busy := 0
	cond := sync.NewCond(&qMu)

	for _, it := range job.items {
		if it.ranges == nil {
			queue = append(queue, warmTask{whole: true, digest: it.digest, kind: it.kind, index: 0})
		} else {
			seen := map[int64]bool{}
			for _, rng := range it.ranges {
				for idx := rng[0] / n.extentBytes; idx <= (rng[0]+rng[1]-1)/n.extentBytes; idx++ {
					seen[idx] = true
				}
			}
			indices := make([]int64, 0, len(seen))
			for idx := range seen {
				indices = append(indices, idx)
			}
			sort.Slice(indices, func(i, j int) bool { return indices[i] < indices[j] })
			for _, idx := range indices {
				queue = append(queue, warmTask{digest: it.digest, kind: it.kind, index: idx})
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
				for len(queue) == 0 && busy > 0 {
					cond.Wait()
				}
				if len(queue) == 0 {
					qMu.Unlock()
					return
				}
				task := queue[0]
				queue = queue[1:]
				busy++
				qMu.Unlock()

				id := extentID{digest: task.digest, kind: task.kind, index: task.index}
				job.mu.Lock()
				job.extents++
				job.mu.Unlock()

				var taskErr error
				if n.cache.contains(id) {
					job.mu.Lock()
					job.cached++
					job.mu.Unlock()
				} else {
					n.warmSlots <- struct{}{}
					ctx, cancel := context.WithTimeout(context.Background(), fillDeadline+5*time.Second)
					e, err := n.ensureExtent(ctx, id, true)
					cancel()
					<-n.warmSlots
					if err != nil {
						taskErr = err
					} else {
						job.mu.Lock()
						job.done++
						job.bytes += e.size
						job.mu.Unlock()
					}
				}
				if taskErr != nil {
					job.mu.Lock()
					job.failed++
					msg := fmt.Sprintf("%s.%s.%d: %v", task.digest, task.kind, task.index, taskErr)
					if len(msg) > 240 {
						msg = msg[:240]
					}
					job.errors = append(job.errors, msg)
					job.mu.Unlock()
				} else if task.whole {
					if total, ok := n.cache.total(task.digest, task.kind); ok {
						extCount := (total + n.extentBytes - 1) / n.extentBytes
						if extCount > 1 {
							qMu.Lock()
							for later := int64(1); later < extCount; later++ {
								queue = append(queue, warmTask{digest: task.digest, kind: task.kind, index: later})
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
	if job.failed > 0 {
		job.state = "failed"
	} else {
		job.state = "complete"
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
	inflight := len(n.inflight)
	active := 0
	for elem := n.jobs.Front(); elem != nil; elem = elem.Next() {
		j := elem.Value.(*warmJob)
		j.mu.Lock()
		if j.state == "running" {
			active++
		}
		j.mu.Unlock()
	}
	n.mu.Unlock()

	out["inflight_fills"] = inflight
	out["warm_jobs_active"] = active
	out["extent_bytes"] = n.extentBytes
	out["fill_wait"] = n.fillWait.summary()
	out["cache"] = n.cache.stats()
	out["serve"] = map[string]any{
		"queue": newSamples(1).summary(),
		"read":  n.serveRead.summary(),
		"send":  n.serveSend.summary(),
	}
	out["s3"] = n.s3.Stats()
	if n.mirror != nil {
		out["mirror"] = n.mirror.snapshot()
	}
	out["native"] = map[string]any{
		"served":          n.served.Load(),
		"bytes_sent":      n.bytesSent.Load(),
		"extents":         n.cache.count(),
		"verifications":   n.cache.verifications.Load(),
		"verify_failures": n.cache.stats()["verify_failures"],
		"uptime_seconds":  int64(time.Since(n.started).Seconds()),
	}
	return out
}

// --- ReplicaMirror ---

type replicaMirror struct {
	node        *chunkStoreNode
	prefix      string
	interval    time.Duration
	concurrency int
	stopCh      chan struct{}

	mu      sync.Mutex
	rounds  int64
	lastAt  *float64
	seconds *float64
	listed  int
	missing int
	filled  int64
	failed  int64
	errors  []string
}

func newReplicaMirror(node *chunkStoreNode, prefix string, interval time.Duration, concurrency int) *replicaMirror {
	p := strings.Trim(prefix, "/")
	if p != "" {
		p += "/"
	}
	return &replicaMirror{
		node:        node,
		prefix:      p,
		interval:    interval,
		concurrency: concurrency,
		stopCh:      make(chan struct{}),
		errors:      []string{},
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
	objs, err := m.node.s3.ListObjects(ctx, m.prefix)
	if err != nil {
		log.Printf("chunk store replica round failed: %v", err)
		msg := err.Error()
		if len(msg) > 200 {
			msg = msg[:200]
		}
		m.mu.Lock()
		m.errors = []string{msg}
		m.mu.Unlock()
		return
	}
	type pair = struct {
		key  string
		size int64
	}
	valid := make([]pair, 0, len(objs))
	for _, o := range objs {
		rel := strings.TrimPrefix(o.Key, m.prefix)
		if _, _, err := objectIdentity(rel); err != nil {
			continue
		}
		valid = append(valid, pair{key: rel, size: o.Size})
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
		job := m.node.startWarm(items, m.concurrency)
		for {
			p := job.progress()
			if p["state"] != "running" {
				filled = p["done"].(int64)
				failed = p["failed"].(int64)
				errs = p["errors"].([]string)
				break
			}
			select {
			case <-m.stopCh:
				return
			case <-time.After(time.Second):
			}
		}
	}
	now := float64(time.Now().UnixNano()) / 1e9
	sec := float64(int64(time.Since(started).Seconds()*10+0.5)) / 10
	if len(errs) > 5 {
		errs = errs[:5]
	}
	m.mu.Lock()
	m.rounds++
	m.lastAt = &now
	m.seconds = &sec
	m.listed = len(valid)
	m.missing = len(missing)
	m.filled = filled
	m.failed = failed
	m.errors = append([]string(nil), errs...)
	m.mu.Unlock()
}

func (m *replicaMirror) snapshot() map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	return map[string]any{
		"rounds":  m.rounds,
		"last_at": m.lastAt,
		"seconds": m.seconds,
		"listed":  m.listed,
		"missing": m.missing,
		"filled":  m.filled,
		"failed":  m.failed,
		"errors":  append([]string(nil), m.errors...),
	}
}

// --- VirtualBlobs (nydusd blobs rebuilt from packs + tail) ---

type blobSegment struct {
	offset       int64
	length       int64
	objectOffset int64
	digest       string
	kind         string
}

type blobLayout struct {
	size     int64
	segments []blobSegment
}

func (l *blobLayout) find(offset int64) int {
	return sort.Search(len(l.segments), func(i int) bool {
		return l.segments[i].offset+l.segments[i].length > offset
	})
}

type indexLocator interface {
	locateRaw(ids [][32]byte) ([]string, []locatedChunk, error)
}

type remoteIndexLocator struct {
	baseURL string
	token   string
	client  *http.Client
}

func (r *remoteIndexLocator) locateRaw(ids [][32]byte) ([]string, []locatedChunk, error) {
	body := make([]byte, len(ids)*32)
	for i, id := range ids {
		copy(body[i*32:], id[:])
	}
	req, err := http.NewRequest(http.MethodPost, strings.TrimRight(r.baseURL, "/")+"/v1/chunks/locate", bytes.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+r.token)
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, nil, fmt.Errorf("index locate failed: status %d", resp.StatusCode)
	}
	packs, located, ok := decodeLocator(payload)
	if !ok {
		return nil, nil, errors.New("invalid locator from index")
	}
	return packs, located, nil
}

type virtualBlobs struct {
	node    *chunkStoreNode
	locator indexLocator

	mu    sync.Mutex
	order *list.List
	byID  map[string]*list.Element
}

type cachedBlobLayout struct {
	blob   string
	layout *blobLayout
}

func newVirtualBlobs(node *chunkStoreNode, locator indexLocator) *virtualBlobs {
	return &virtualBlobs{
		node:    node,
		locator: locator,
		order:   list.New(),
		byID:    map[string]*list.Element{},
	}
}

func (v *virtualBlobs) getLayout(ctx context.Context, blobID string) (*blobLayout, error) {
	v.mu.Lock()
	if elem := v.byID[blobID]; elem != nil {
		v.order.MoveToFront(elem)
		l := elem.Value.(*cachedBlobLayout).layout
		v.mu.Unlock()
		return l, nil
	}
	v.mu.Unlock()

	tailRel := objectKey(blobID, "tail")
	tailTotal, header, err := v.node.readBytes(ctx, tailRel, parsedRange{present: true, first: 0, last: tailHeaderSize - 1})
	if err != nil {
		return nil, err
	}
	if len(header) < tailHeaderSize || !bytes.Equal(header[:8], tailMagic) {
		return nil, errors.New("invalid nydus blob tail")
	}
	count := int64(binary.LittleEndian.Uint32(header[8:]))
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
			wantFlags := flagRaw
			if ch.compressed {
				wantFlags = flagZstd
			}
			if locs[i].clen != ch.size || locs[i].flags != wantFlags || int(locs[i].pack) >= len(packs) {
				return false
			}
		}
		return true
	}

	var packs []string
	var located []locatedChunk
	var ok bool
	if _, rawLayout, lerr := v.node.readBytes(ctx, objectKey(blobID, "layout"), parsedRange{}); lerr == nil {
		packs, located, ok = decodeLocator(rawLayout)
	} else if !errors.Is(lerr, errNotFound) {
		return nil, lerr
	}

	if (!ok || !matches(packs, located)) && v.locator != nil {
		ids := make([][32]byte, len(chunks))
		for i, ch := range chunks {
			ids[i] = ch.id
		}
		packs, located, err = v.locator.locateRaw(ids)
		if err != nil {
			return nil, err
		}
		ok = true
	}
	if !ok || len(located) != len(chunks) {
		return nil, errors.New("a blob layout does not match its tail table")
	}
	if !matches(packs, located) {
		return nil, errors.New("the store holds this chunk re-encoded; convert with --nydusd-blobs")
	}

	var segs []blobSegment
	for i, ch := range chunks {
		loc := located[i]
		digest := packs[loc.pack]
		if n := len(segs); n > 0 && segs[n-1].kind == "pack" && segs[n-1].digest == digest &&
			segs[n-1].objectOffset+segs[n-1].length == loc.offset {
			segs[n-1].length += ch.size
		} else {
			segs = append(segs, blobSegment{
				offset: ch.offset, length: ch.size, objectOffset: loc.offset, digest: digest, kind: "pack",
			})
		}
	}
	end := chunks[len(chunks)-1].offset + chunks[len(chunks)-1].size
	segs = append(segs, blobSegment{
		offset: end, length: tailTotal - start, objectOffset: start, digest: blobID, kind: "tail",
	})
	res := &blobLayout{size: end + tailTotal - start, segments: segs}

	v.mu.Lock()
	if v.byID[blobID] == nil {
		v.byID[blobID] = v.order.PushFront(&cachedBlobLayout{blob: blobID, layout: res})
		for v.order.Len() > layoutsCached {
			oldest := v.order.Back()
			v.order.Remove(oldest)
			delete(v.byID, oldest.Value.(*cachedBlobLayout).blob)
		}
	}
	v.mu.Unlock()
	return res, nil
}

func (v *virtualBlobs) read(ctx context.Context, blobID string, req parsedRange, head, background bool) (total, first, length int64, pieces []piece, err error) {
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
	for i := l.find(first); i < len(l.segments) && l.segments[i].offset <= last; i++ {
		seg := l.segments[i]
		low := max(first, seg.offset)
		high := min(last+1, seg.offset+seg.length)
		if low >= high {
			continue
		}
		_, _, _, ps, rerr := v.node.readByID(ctx, seg.digest, seg.kind, parsedRange{
			present: true,
			first:   seg.objectOffset + low - seg.offset,
			last:    seg.objectOffset + high - seg.offset - 1,
		}, background)
		if rerr != nil {
			closeAll(pieces)
			return 0, 0, 0, nil, rerr
		}
		pieces = append(pieces, ps...)
	}
	return l.size, first, last - first + 1, pieces, nil
}

// --- Store HTTP Handler ---

type storeHTTPHandler struct {
	node  *chunkStoreNode
	blobs *virtualBlobs
	auth  tokenAuth
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	raw, _ := json.Marshal(payload)
	w.Header().Set("Content-Type", "application/json")
	if status >= 400 {
		w.Header().Set("Connection", "close")
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func (h *storeHTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	if r.URL.RawPath != "" {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown endpoint"})
		return
	}
	if r.Method == http.MethodGet && path == "/healthz" {
		resp := h.node.cache.stats()
		resp["ok"] = true
		writeJSON(w, http.StatusOK, resp)
		return
	}
	if r.Method == http.MethodGet && strings.HasPrefix(path, "/v1/objects/") {
		if !h.auth.isRead(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		h.serveObject(w, r, strings.TrimPrefix(path, "/v1/objects/"), "", false)
		return
	}
	if (r.Method == http.MethodGet || r.Method == http.MethodHead) && h.blobs != nil {
		if m := virtualBlobRe.FindStringSubmatch(path); m != nil {
			if !h.auth.isRead(r) {
				writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
				return
			}
			h.serveObject(w, r, "", m[2], r.Method == http.MethodHead)
			return
		}
	}
	if r.Method == http.MethodGet && path == "/v1/metrics" {
		if !h.auth.isRead(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		writeJSON(w, http.StatusOK, h.node.metrics())
		return
	}
	// All remaining endpoints require write token.
	if !h.auth.isWrite(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.Method == http.MethodGet {
		if m := warmJobRe.FindStringSubmatch(path); m != nil {
			id, _ := strconv.ParseInt(m[1], 10, 64)
			job := h.node.getJob(id)
			if job == nil {
				writeJSON(w, http.StatusNotFound, map[string]string{"error": "no job"})
				return
			}
			writeJSON(w, http.StatusOK, job.progress())
			return
		}
	}
	if r.Method == http.MethodPost && path == "/v1/resident" {
		h.handleResident(w, r)
		return
	}
	if r.Method == http.MethodPost && path == "/v1/warm" {
		h.handleWarm(w, r)
		return
	}
	if r.Method == http.MethodDelete && strings.HasPrefix(path, "/v1/objects/") {
		digest, kind, err := objectIdentity(strings.TrimPrefix(path, "/v1/objects/"))
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "not a chunk store object"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]int{"removed_extents": h.node.cache.remove(digest, kind)})
		return
	}
	writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown endpoint"})
}

func (h *storeHTTPHandler) serveObject(w http.ResponseWriter, r *http.Request, relative, blobID string, head bool) {
	spec := r.Header.Get("Range")
	reqRange, ok := parseRange(spec)
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unsupported Range header"})
		return
	}
	background := h.auth.isWrite(r)
	readStart := time.Now()
	var (
		total, first, length int64
		pieces               []piece
		err                  error
	)
	if blobID != "" {
		total, first, length, pieces, err = h.blobs.read(r.Context(), blobID, reqRange, head, background)
	} else {
		total, first, length, pieces, err = h.node.readObject(r.Context(), relative, reqRange, background)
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
			log.Printf("chunk store fill refused: %v", err)
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": "object store refused the fill"})
		default:
			log.Printf("chunk store fill failed: %v", err)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "object store unavailable"})
		}
		return
	}
	h.node.serveRead.add(time.Since(readStart).Seconds())
	defer closeAll(pieces)

	sendStart := time.Now()
	hdr := w.Header()
	hdr.Set("Content-Type", "application/octet-stream")
	hdr.Set("Content-Length", strconv.FormatInt(length, 10))
	status := http.StatusOK
	if spec != "" {
		status = http.StatusPartialContent
		hdr.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, first+length-1, total))
	}
	w.WriteHeader(status)
	h.node.served.Add(1)
	if head {
		return
	}
	for _, p := range pieces {
		if _, err := p.file.Seek(p.offset, io.SeekStart); err != nil {
			return
		}
		sent, err := io.Copy(w, io.LimitReader(p.file, p.count))
		h.node.bytesSent.Add(sent)
		if err != nil {
			return
		}
	}
	h.node.serveSend.add(time.Since(sendStart).Seconds())
}

func (h *storeHTTPHandler) handleResident(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 16<<20+1))
	if err != nil || len(body) > 16<<20 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "request body exceeds its bound"})
		return
	}
	var req struct {
		Keys []string `json:"keys"`
	}
	if err := json.Unmarshal(body, &req); err != nil || req.Keys == nil || len(req.Keys) > 100000 {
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
	missing, err := h.node.missingKeys(pairs)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"missing": missing})
}

func (h *storeHTTPHandler) handleWarm(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 16<<20+1))
	if err != nil || len(body) > 16<<20 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "request body exceeds its bound"})
		return
	}
	var req struct {
		Objects []struct {
			Key    string     `json:"key"`
			Ranges [][2]int64 `json:"ranges"`
		} `json:"objects"`
		Concurrency int `json:"concurrency"`
	}
	if err := json.Unmarshal(body, &req); err != nil || len(req.Objects) == 0 || len(req.Objects) > 100000 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "warm takes 1 to 100,000 objects"})
		return
	}
	if req.Concurrency == 0 {
		req.Concurrency = 8
	}
	items := make([]warmItem, 0, len(req.Objects))
	for _, obj := range req.Objects {
		digest, kind, err := objectIdentity(obj.Key)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		for _, rng := range obj.Ranges {
			if rng[0] < 0 || rng[1] <= 0 || rng[1] > maxResponseBytes {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "warm ranges must be [start, length] pairs within 256 MiB"})
				return
			}
		}
		items = append(items, warmItem{digest: digest, kind: kind, ranges: obj.Ranges})
	}
	job := h.node.startWarm(items, req.Concurrency)
	writeJSON(w, http.StatusAccepted, job.progress())
}
