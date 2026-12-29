// Package store is the node's state machine: an in-memory map backed by a WAL
// and snapshots.
package store

import (
	"os"
	"path/filepath"
	"sync"

	"dkv/internal/hlc"
	"dkv/internal/wal"
)

// Entry is a value and the HLC timestamp of the write that produced it.
// Deleted marks a tombstone: the key was deleted at this HLC and must not be
// resurrected by any older write.
type Entry struct {
	Value   []byte
	HLC     hlc.Timestamp
	Deleted bool
}

// Store keeps every key in memory. One mutex protects both the map and the
// WAL append order, so an LSN always matches the map contents at that point.
type Store struct {
	mu    sync.Mutex
	data  map[string]Entry
	wal   *wal.WAL
	snaps *SnapshotManager
	clock *hlc.Clock
}

// Open recovers the store in dir: the latest snapshot first, then WAL records
// written after the snapshot LSN.
func Open(dir string, clock *hlc.Clock) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{data: make(map[string]Entry), snaps: NewSnapshotManager(dir, 5), clock: clock}
	snap, err := s.snaps.LoadLatest()
	if err != nil {
		return nil, err
	}
	var after uint64
	if snap != nil {
		for k, e := range snap.Entries {
			s.data[k] = e
		}
		after = snap.LSN
	}
	w, records, err := wal.Open(filepath.Join(dir, "wal.log"), after)
	if err != nil {
		return nil, err
	}
	s.wal = w
	for _, r := range records {
		if r.LSN <= after {
			continue
		}
		s.applyLWW(r.Key, r.Value, r.HLC, r.Deleted)
	}
	return s, nil
}

// Apply durably stores a write at ts if it wins under last-writer-wins. The
// WAL record is fsynced before the value becomes visible. applied is false
// when an equal or newer entry already exists.
func (s *Store) Apply(ts hlc.Timestamp, key string, value []byte) (lsn uint64, applied bool, err error) {
	return s.apply(ts, key, value, false)
}

// ApplyTombstone durably stores a delete marker at ts under the same LWW rule.
func (s *Store) ApplyTombstone(ts hlc.Timestamp, key string) (lsn uint64, applied bool, err error) {
	return s.apply(ts, key, nil, true)
}

// Delete writes a tombstone with a fresh local timestamp.
func (s *Store) Delete(key string) (lsn uint64, ts hlc.Timestamp, err error) {
	ts = s.clock.Now()
	lsn, _, err = s.apply(ts, key, nil, true)
	return lsn, ts, err
}

func (s *Store) apply(ts hlc.Timestamp, key string, value []byte, deleted bool) (lsn uint64, applied bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur, ok := s.data[key]; ok && !cur.HLC.Less(ts) {
		return 0, false, nil
	}
	lsn, err = s.wal.AppendRecord(key, value, ts, deleted)
	if err != nil {
		return 0, false, err
	}
	s.data[key] = Entry{Value: append([]byte(nil), value...), HLC: ts, Deleted: deleted}
	return lsn, true, nil
}

// Put writes value with a fresh local timestamp.
func (s *Store) Put(key string, value []byte) (lsn uint64, ts hlc.Timestamp, err error) {
	ts = s.clock.Now()
	lsn, _, err = s.Apply(ts, key, value)
	return lsn, ts, err
}

// Get returns the local entry for key.
func (s *Store) Get(key string) (Entry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.data[key]
	return e, ok
}

// Close closes the WAL.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.wal.Close()
}

// CreateSnapshot copies the map under the store lock (the freeze point), then
// writes the file outside the lock and trims WAL records the snapshot covers.
func (s *Store) CreateSnapshot() error {
	s.mu.Lock()
	lsn := s.wal.LSN()
	ts := s.clock.Now()
	entries := make(map[string]Entry, len(s.data))
	for k, e := range s.data {
		entries[k] = e
	}
	s.mu.Unlock()

	if err := s.snaps.Write(lsn, ts, entries); err != nil {
		return err
	}
	return s.wal.TruncateBefore(lsn)
}

// Entries returns a copy of the whole key space (used for digests).
func (s *Store) Entries() map[string]Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]Entry, len(s.data))
	for k, e := range s.data {
		out[k] = e
	}
	return out
}

// LSN returns the WAL's current LSN.
func (s *Store) LSN() uint64 { return s.wal.LSN() }

// KeyCount returns the number of entries in memory, tombstones included.
func (s *Store) KeyCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.data)
}

func (s *Store) applyLWW(key string, value []byte, ts hlc.Timestamp, deleted bool) {
	if cur, ok := s.data[key]; ok && !cur.HLC.Less(ts) {
		return
	}
	s.data[key] = Entry{Value: append([]byte(nil), value...), HLC: ts, Deleted: deleted}
}
