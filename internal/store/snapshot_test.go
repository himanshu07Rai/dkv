package store

import (
	"os"
	"path/filepath"
	"testing"

	"dkv/internal/hlc"
)

func TestSnapshotRecoveryCoversWritesBeforeAndAfter(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, hlc.New(1))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Put("a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Put("b", []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateSnapshot(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Put("c", []byte("3")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Put("a", []byte("updated")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	re, err := Open(dir, hlc.New(1))
	if err != nil {
		t.Fatal(err)
	}
	defer re.Close()
	for k, want := range map[string]string{"a": "updated", "b": "2", "c": "3"} {
		e, ok := re.Get(k)
		if !ok || string(e.Value) != want {
			t.Fatalf("%s = %q (ok=%v), want %q", k, e.Value, ok, want)
		}
	}
}

func TestSnapshotSurvivesEmptyWAL(t *testing.T) {
	// After a snapshot that covers every write the WAL is empty; recovery must
	// still use the snapshot LSN as the WAL base so the next write gets LSN 2.
	dir := t.TempDir()
	s, err := Open(dir, hlc.New(1))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Put("a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateSnapshot(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s, err = Open(dir, hlc.New(1))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Put("b", []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s, err = Open(dir, hlc.New(1))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for k, want := range map[string]string{"a": "1", "b": "2"} {
		e, ok := s.Get(k)
		if !ok || string(e.Value) != want {
			t.Fatalf("%s = %q (ok=%v), want %q", k, e.Value, ok, want)
		}
	}
}

func TestCorruptSnapshotFailsOpen(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, hlc.New(1))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Put("a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateSnapshot(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	matches, err := filepath.Glob(filepath.Join(dir, "snapshot-*.snap"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("snapshots: %v err=%v", matches, err)
	}
	raw, err := os.ReadFile(matches[0])
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-10] ^= 0xff
	if err := os.WriteFile(matches[0], raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, hlc.New(1)); err == nil {
		t.Fatal("expected error opening store with corrupt snapshot")
	}
}
