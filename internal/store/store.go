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
type Entry struct {
	Value []byte
	HLC   hlc.Timestamp
}

// Store keeps every key in memory. One mutex protects both the map and the
// WAL append order, so an LSN always matches the map contents at that point.
type Store struct {
	mu    sync.Mutex
	data  map[string]Entry
	wal   *wal.WAL
	clock *hlc.Clock
}

// Open recovers the store in dir from its WAL.
func Open(dir string, clock *hlc.Clock) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	w, records, err := wal.Open(filepath.Join(dir, "wal.log"), 0)
	if err != nil {
		return nil, err
	}
	s := &Store{data: make(map[string]Entry), wal: w, clock: clock}
	for _, r := range records {
		s.applyLWW(r.Key, r.Value, r.HLC)
	}
	return s, nil
}

// Apply durably stores a write at ts if it wins under last-writer-wins. The
// WAL record is fsynced before the value becomes visible. applied is false
// when an equal or newer entry already exists.
func (s *Store) Apply(ts hlc.Timestamp, key string, value []byte) (lsn uint64, applied bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur, ok := s.data[key]; ok && !cur.HLC.Less(ts) {
		return 0, false, nil
	}
	lsn, err = s.wal.Append(key, value, ts)
	if err != nil {
		return 0, false, err
	}
	s.data[key] = Entry{Value: append([]byte(nil), value...), HLC: ts}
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

func (s *Store) applyLWW(key string, value []byte, ts hlc.Timestamp) {
	if cur, ok := s.data[key]; ok && !cur.HLC.Less(ts) {
		return
	}
	s.data[key] = Entry{Value: append([]byte(nil), value...), HLC: ts}
}
