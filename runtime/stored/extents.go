package main

import (
	"container/list"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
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

var extentNameRe = regexp.MustCompile(`^([0-9a-f]{64})\.(pack|boot|map|tail|layout)\.(\d{1,6})\.(\d{1,12})\.([0-9a-f]{64})$`)

type extentID struct {
	digest, kind string
	index        int64
}

type objectID struct{ digest, kind string }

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
	root, tmpDir        string
	budget, extentBytes int64
	replica             bool

	mu                                               sync.Mutex
	order                                            *list.List
	byID                                             map[extentID]*extentEntry
	totals                                           map[objectID]int64
	bytes, reserved, evictions, verifyFail, refusals int64
	verifications                                    atomic.Int64
}

func extentRecencyNano(info os.FileInfo) int64 {
	recency := info.ModTime().UnixNano()
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		if at := st.Atim.Nano(); at > recency {
			recency = at
		}
	}
	return recency
}

func openExtentCache(root string, budget, extentBytes int64, replica bool) (*extentCache, error) {
	tmpDir := filepath.Join(root, "tmp")
	_ = os.RemoveAll(tmpDir)
	if err := os.MkdirAll(tmpDir, 0o700); err != nil {
		return nil, err
	}
	c := &extentCache{
		root: root, tmpDir: tmpDir, budget: budget, extentBytes: extentBytes, replica: replica,
		order: list.New(), byID: map[extentID]*extentEntry{}, totals: map[objectID]int64{},
	}
	type scanned struct {
		recency int64
		e       *extentEntry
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
		entries, _ := os.ReadDir(filepath.Join(root, d.Name()))
		for _, de := range entries {
			fp := filepath.Join(root, d.Name(), de.Name())
			info, err := os.Lstat(fp)
			if err != nil {
				continue
			}
			m := extentNameRe.FindStringSubmatch(de.Name())
			if m == nil || m[1][:2] != d.Name() || !info.Mode().IsRegular() || info.Size() <= 0 {
				_ = os.Remove(fp)
				continue
			}
			idx, _ := strconv.ParseInt(m[3], 10, 64)
			tot, _ := strconv.ParseInt(m[4], 10, 64)
			found = append(found, scanned{extentRecencyNano(info), &extentEntry{
				id: extentID{m[1], m[2], idx}, path: fp, sha: m[5], size: info.Size(), total: tot,
			}})
		}
	}
	sort.Slice(found, func(i, j int) bool { return found[i].recency < found[j].recency })
	for _, s := range found {
		s.e.elem = c.order.PushBack(s.e)
		c.byID[s.e.id] = s.e
		c.totals[objectID{s.e.id.digest, s.e.id.kind}] = s.e.total
		c.bytes += s.e.size
	}
	c.evictLocked()
	return c, nil
}

func (c *extentCache) count() int { c.mu.Lock(); defer c.mu.Unlock(); return len(c.byID) }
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
func (c *extentCache) total(d, k string) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.totals[objectID{d, k}]
	return t, ok
}

func (c *extentCache) open(id extentID) (*os.File, *extentEntry) {
	c.mu.Lock()
	e := c.byID[id]
	if e == nil {
		c.mu.Unlock()
		return nil, nil
	}
	c.order.MoveToBack(e.elem)
	c.mu.Unlock()

	f, err := os.Open(e.path)
	if err != nil {
		c.drop(id, e, false)
		return nil, nil
	}
	e.vmu.Lock()
	defer e.vmu.Unlock()
	if e.broken {
		f.Close()
		return nil, nil
	}
	if !e.verified {
		c.verifications.Add(1)
		h := sha256.New()
		n, err := io.Copy(h, io.NewSectionReader(f, 0, 1<<62))
		if err != nil || n != e.size || hex.EncodeToString(h.Sum(nil)) != e.sha {
			e.broken = true
			f.Close()
			c.drop(id, e, true)
			return nil, nil
		}
		e.verified = true
	}
	return f, e
}

func (c *extentCache) drop(id extentID, e *extentEntry, verifyFail bool) {
	c.mu.Lock()
	if verifyFail {
		c.verifyFail++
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
			delete(c.byID, id)
			c.order.Remove(e.elem)
			c.bytes -= e.size
		}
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
		c.refusals++
		return fmt.Errorf("%w: chunk store replica is full", syscall.ENOSPC)
	}
	c.reserved += size
	c.evictLocked()
	return nil
}

func (c *extentCache) release(size int64) { c.mu.Lock(); c.reserved -= size; c.mu.Unlock() }

func (c *extentCache) temporary() (*os.File, string, error) {
	var b [8]byte
	_, _ = rand.Read(b[:])
	p := filepath.Join(c.tmpDir, fmt.Sprintf("%d-%s", os.Getpid(), hex.EncodeToString(b[:])))
	f, err := os.OpenFile(p, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
	return f, p, err
}

func (c *extentCache) install(id extentID, tmpPath string, size, total int64, sha string) (*extentEntry, error) {
	dir := filepath.Join(c.root, id.digest[:2])
	if err := os.MkdirAll(dir, 0o700); err != nil {
		c.release(size)
		return nil, err
	}
	dst := filepath.Join(dir, fmt.Sprintf("%s.%s.%d.%d.%s", id.digest, id.kind, id.index, total, sha))
	if err := os.Rename(tmpPath, dst); err != nil {
		c.release(size)
		return nil, err
	}
	e := &extentEntry{id: id, path: dst, sha: sha, size: size, total: total, verified: true}
	var old string
	c.mu.Lock()
	c.reserved -= size
	if prev := c.byID[id]; prev != nil {
		c.order.Remove(prev.elem)
		c.bytes -= prev.size
		if prev.path != dst {
			old = prev.path
		}
	}
	e.elem = c.order.PushBack(e)
	c.byID[id] = e
	c.totals[objectID{id.digest, id.kind}] = total
	c.bytes += size
	c.evictLocked()
	c.mu.Unlock()
	if old != "" {
		_ = os.Remove(old)
	}
	return e, nil
}

func (c *extentCache) evictLocked() {
	if c.replica {
		return
	}
	for c.bytes+c.reserved > c.budget && c.order.Len() > 0 {
		e := c.order.Remove(c.order.Front()).(*extentEntry)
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
		"bytes": c.bytes, "budget": c.budget, "extents": len(c.byID), "reserved": c.reserved,
		"evictions": c.evictions, "verify_failures": c.verifyFail, "replica": c.replica, "full_refusals": c.refusals,
	}
}

type piece struct {
	file          *os.File
	offset, count int64
}

func closeAll(ps []piece) {
	for _, p := range ps {
		if p.file != nil {
			p.file.Close()
		}
	}
}
