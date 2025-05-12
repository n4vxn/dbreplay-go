// Package engine implements a small multi-version key-value store whose
// versions are ordered by a single system change number (SCN).
package engine

import (
	"hash/crc32"
	"sort"
	"sync"
	"sync/atomic"
)

type version struct {
	scn int64
	val string
}

// Store is an in-memory versioned map with one monotonic SCN.
type Store struct {
	mu   sync.RWMutex
	cond *sync.Cond
	scn  int64
	data map[string][]version
}

// New returns an empty store whose SCN starts at zero.
func New() *Store {
	s := &Store{data: map[string][]version{}}
	s.cond = sync.NewCond(&s.mu)
	return s
}

// SCN returns the current watermark, the highest committed SCN.
func (s *Store) SCN() int64 { return atomic.LoadInt64(&s.scn) }

// Put appends val under key at a freshly allocated SCN and returns it.
func (s *Store) Put(key, val string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	scn := s.SCN() + 1
	s.data[key] = append(s.data[key], version{scn, val})
	atomic.StoreInt64(&s.scn, scn)
	s.cond.Broadcast()
	return scn
}

// Apply records val under key at commitSCN without allocating a new SCN.
func (s *Store) Apply(key, val string, commitSCN int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = append(s.data[key], version{commitSCN, val})
	if commitSCN > s.SCN() {
		atomic.StoreInt64(&s.scn, commitSCN)
	}
	s.cond.Broadcast()
}

// GetAt returns the newest value of key at or before readSCN.
func (s *Store) GetAt(key string, readSCN int64) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	vs := s.data[key]
	best := -1
	for i, v := range vs {
		if v.scn <= readSCN && (best < 0 || v.scn > vs[best].scn) {
			best = i
		}
	}
	if best < 0 {
		return "", false
	}
	return vs[best].val, true
}

// WaitFor blocks until the store's SCN reaches target.
func (s *Store) WaitFor(target int64) {
	if s.SCN() >= target {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.SCN() < target {
		s.cond.Wait()
	}
}

// Hash returns a digest of the latest value of every key, folded in sorted
// key order so it does not depend on map iteration.
func (s *Store) Hash() uint64 {
	s.mu.RLock()
	latest := make(map[string]string, len(s.data))
	for k, vs := range s.data {
		best := vs[0]
		for _, v := range vs[1:] {
			if v.scn > best.scn {
				best = v
			}
		}
		latest[k] = best.val
	}
	s.mu.RUnlock()
	keys := make([]string, 0, len(latest))
	for k := range latest {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := crc32.NewIEEE()
	for _, k := range keys {
		h.Write([]byte(k + "\x00" + latest[k] + "\x00"))
	}
	return uint64(h.Sum32())
}

// HashValue digests a read result, distinguishing a missing key from an empty
// value. Capture and replay use the same encoding to compare reads.
func HashValue(val string, ok bool) uint64 {
	if !ok {
		return uint64(crc32.ChecksumIEEE([]byte("\x00missing")))
	}
	return uint64(crc32.ChecksumIEEE([]byte(val)))
}
