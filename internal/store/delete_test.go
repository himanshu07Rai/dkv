package store

import (
	"testing"

	"dkv/internal/hlc"
)

func TestDeleteWritesTombstoneAndWinsOverOlderPut(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, hlc.New(1))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Put("k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Delete("k"); err != nil {
		t.Fatal(err)
	}
	e, ok := s.Get("k")
	if !ok || !e.Deleted || len(e.Value) != 0 {
		t.Fatalf("entry = %+v ok=%v, want deleted tombstone", e, ok)
	}
	// an older remote put must not resurrect the key
	old := hlc.Timestamp{Wall: 1, NodeID: 2}
	if _, applied, err := s.Apply(old, "k", []byte("stale")); err != nil || applied {
		t.Fatalf("stale apply: applied=%v err=%v", applied, err)
	}
	if e, _ := s.Get("k"); !e.Deleted || string(e.Value) != "" {
		t.Fatalf("resurrected: %+v", e)
	}
	// a newer put revives the key
	if _, _, err := s.Put("k", []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if e, _ := s.Get("k"); e.Deleted || string(e.Value) != "v2" {
		t.Fatalf("after put: %+v", e)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestDeleteSurvivesSnapshotAndReplay(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, hlc.New(1))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Put("a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Delete("a"); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateSnapshot(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Put("b", []byte("2")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Delete("b"); err != nil {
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
	for _, k := range []string{"a", "b"} {
		e, ok := re.Get(k)
		if !ok || !e.Deleted {
			t.Fatalf("%s = %+v ok=%v, want tombstone", k, e, ok)
		}
	}
}
