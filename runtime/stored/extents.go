package main

import (
	"container/list"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
)

// Extent filename layout matching chunk_store_node.py & runtime/chunk_serve:
// <cache_dir>/<digest[:2]>/<digest>.<kind>.<index>.<total>.<sha256>
var extentNameRe = regexp.MustCompile(`^([0-9a-f]{64})\.(pack|boot|map|tail|layout)\.(\d{1,6})\.(\d{1,12})\.([0-9a-f]{64})$`)

type extentID struct {
	digest string
	kind   string
	index  int64
}

type objectID struct {
	digest string
	kind   string
}

type extentEntry struct {
	id       extentID
	path     string
	sha      string
	size     int64
	total    int64
	elem     *list.Element
	vmu      sync.Mutex
	verified bool
	broken   bool
}

type extentCache struct {
	root        string
	tmpDir      string
	budget      int64
	extentBytes int64
	replica     bool

	mu             sync.Mutex
	order          *list.List
	byID           map[extentID]*extentEntry
	totals         map[objectID]int64
	bytes          int64
	reserved       int64
	evictions      int64
	verifyFailures int64
	fullRefusals   int64
	verifications  atomic.Int64
}

func openExtentCache(root string, budget, extentBytes int64, replica bool) (*extentCache, error) {
	if budget < 1<<20 {
		return nil, errors.New("the chunk store cache budget must hold an extent")
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	tmpDir := filepath.Join(root, "tmp")
	_ = os.RemoveAll(tmpDir)
	if err := os.MkdirAll(tmpDir, 0o700); err != nil {
		return nil, err
	}
	c := &extentCache{
		root:        root,
		tmpDir:      tmpDir,
		budget:      budget,
		extentBytes: extentBytes,
		replica:     replica,
		order:       list.New(),
		byID:        map[extentID]*extentEntry{},
		totals:      map[objectID]int64{},
	}

	type scanned struct {
		mtime int64
		entry *extentEntry
	}
	var found []scanned

	dirs, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	for _, d := range dirs {
		if d.Name() == "tmp" || !d.IsDir() {
			continue
		}
		shard := d.Name()
		entries, err := os.ReadDir(filepath.Join(root, shard))
		if err != nil {
			continue
		}
		for _, de := range entries {
			fullPath := filepath.Join(root, shard, de.Name())
			info, err := os.Lstat(fullPath)
			if err != nil {
				continue
			}
			m := extentNameRe.FindStringSubmatch(de.Name())
			if m == nil || m[1][:2] != shard || !info.Mode().IsRegular() || info.Size() <= 0 {
				_ = os.Remove(fullPath)
				continue
			}
			idx, _ := strconv.ParseInt(m[3], 10, 64)
			total, _ := strconv.ParseInt(m[4], 10, 64)
			e := &extentEntry{
				id:    extentID{digest: m[1], kind: m[2], index: idx},
				path:  fullPath,
				sha:   m[5],
				size:  info.Size(),
				total: total,
			}
			found = append(found, scanned{mtime: info.ModTime().UnixNano(), entry: e})
		}
	}
	sort.Slice(found, func(i, j int) bool { return found[i].mtime < found[j].mtime })
	for _, s := range found {
		e := s.entry
		e.elem = c.order.PushBack(e)
		c.byID[e.id] = e
		c.totals[objectID{e.id.digest, e.id.kind}] = e.total
		c.bytes += e.size
	}
	c.evictLocked()
	return c, nil
}

func (c *extentCache) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.byID)
}

func (c *extentCache) total(digest, kind string) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.totals[objectID{digest, kind}]
	return t, ok
}

func (c *extentCache) contains(id extentID) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.byID[id]
	return ok
}

func (c *extentCache) get(id extentID) *extentEntry {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.byID[id]
}

// open returns an open, SHA-256-verified file handle for id, or (nil, nil) when
// absent or torn (torn files are dropped so the caller refetches them from S3).
func (c *extentCache) open(id extentID) (*os.File, *extentEntry) {
	c.mu.Lock()
	e := c.byID[id]
	if e == nil {
		c.mu.Unlock()
		return nil, nil
	}
	c.order.MoveToBack(e.elem)
	c.mu.Unlock()

	file, err := os.Open(e.path)
	if err != nil {
		c.drop(id, e, false)
		return nil, nil
	}
	e.vmu.Lock()
	defer e.vmu.Unlock()
	if e.broken {
		file.Close()
		return nil, nil
	}
	if !e.verified {
		c.verifications.Add(1)
		h := sha256.New()
		n, err := io.Copy(h, io.NewSectionReader(file, 0, 1<<62))
		if err != nil || n != e.size || hex.EncodeToString(h.Sum(nil)) != e.sha {
			e.broken = true
			file.Close()
			c.drop(id, e, true)
			return nil, nil
		}
		e.verified = true
	}
	return file, e
}

func (c *extentCache) drop(id extentID, e *extentEntry, verifyFailure bool) {
	c.mu.Lock()
	if verifyFailure {
		c.verifyFailures++
	}
	if c.byID[id] == e {
		delete(c.byID, id)
		c.order.Remove(e.elem)
		c.bytes -= e.size
	}
	c.mu.Unlock()
	_ = os.Remove(e.path)
}

func (c *extentCache) remove(digest, kind string) int {
	c.mu.Lock()
	var victims []*extentEntry
	for id, e := range c.byID {
		if id.digest == digest && id.kind == kind {
			victims = append(victims, e)
		}
	}
	for _, e := range victims {
		delete(c.byID, e.id)
		c.order.Remove(e.elem)
		c.bytes -= e.size
	}
	delete(c.totals, objectID{digest, kind})
	c.mu.Unlock()
	for _, e := range victims {
		_ = os.Remove(e.path)
	}
	return len(victims)
}

func (c *extentCache) reserve(size int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.replica && c.bytes+c.reserved+size > c.budget {
		c.fullRefusals++
		return fmt.Errorf("%w: chunk store replica is full: grow cache_bytes and its disk", syscall.ENOSPC)
	}
	c.reserved += size
	c.evictLocked()
	return nil
}

func (c *extentCache) release(size int64) {
	c.mu.Lock()
	c.reserved -= size
	c.mu.Unlock()
}

func (c *extentCache) temporary() (*os.File, string, error) {
	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	name := filepath.Join(c.tmpDir, fmt.Sprintf("%d-%s", os.Getpid(), hex.EncodeToString(rnd[:])))
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, "", err
	}
	return f, name, nil
}

// install atomically renames a complete, hashed temp file into place and ends
// one reservation of size bytes.
func (c *extentCache) install(id extentID, tmpPath string, size, total int64, sha string) (*extentEntry, error) {
	shardDir := filepath.Join(c.root, id.digest[:2])
	if err := os.MkdirAll(shardDir, 0o700); err != nil {
		c.release(size)
		return nil, err
	}
	finalPath := filepath.Join(shardDir, fmt.Sprintf("%s.%s.%d.%d.%s", id.digest, id.kind, id.index, total, sha))
	if err := os.Rename(tmpPath, finalPath); err != nil {
		c.release(size)
		return nil, err
	}
	e := &extentEntry{
		id:       id,
		path:     finalPath,
		sha:      sha,
		size:     size,
		total:    total,
		verified: true,
	}
	var oldPath string
	c.mu.Lock()
	c.reserved -= size
	if prev := c.byID[id]; prev != nil {
		c.order.Remove(prev.elem)
		c.bytes -= prev.size
		if prev.path != finalPath {
			oldPath = prev.path
		}
	}
	e.elem = c.order.PushBack(e)
	c.byID[id] = e
	c.totals[objectID{id.digest, id.kind}] = total
	c.bytes += size
	c.evictLocked()
	c.mu.Unlock()
	if oldPath != "" {
		_ = os.Remove(oldPath)
	}
	return e, nil
}

func (c *extentCache) evictLocked() {
	if c.replica {
		return
	}
	for c.bytes+c.reserved > c.budget && c.order.Len() > 0 {
		front := c.order.Front()
		e := front.Value.(*extentEntry)
		c.order.Remove(front)
		delete(c.byID, e.id)
		c.bytes -= e.size
		c.evictions++
		_ = os.Remove(e.path)
	}
}

func (c *extentCache) stats() map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	return map[string]any{
		"bytes":           c.bytes,
		"budget":          c.budget,
		"extents":         len(c.byID),
		"reserved":        c.reserved,
		"evictions":       c.evictions,
		"verify_failures": c.verifyFailures,
		"replica":         c.replica,
		"full_refusals":   c.fullRefusals,
	}
}

type piece struct {
	file   *os.File
	offset int64
	count  int64
}

func closeAll(pieces []piece) {
	for _, p := range pieces {
		if p.file != nil {
			p.file.Close()
		}
	}
}
