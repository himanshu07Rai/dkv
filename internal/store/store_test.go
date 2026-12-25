package store

import (
	"testing"

	"dkv/internal/hlc"
)

func TestPutGetInMemory(t *testing.T) {
	s, err := Open(t.TempDir(), hlc.New(1))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, _, err := s.Put("foo", []byte("bar")); err != nil {
		t.Fatal(err)
	}
	e, ok := s.Get("foo")
	if !ok || string(e.Value) != "bar" {
		t.Fatalf("got %q, %v; want bar, true", e.Value, ok)
	}
}

func TestRecoveryReplaysWAL(t *testing.T) {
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
	if _, _, err := s.Put("a", []byte("3")); err != nil {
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
	for k, want := range map[string]string{"a": "3", "b": "2"} {
		e, ok := s.Get(k)
		if !ok || string(e.Value) != want {
			t.Fatalf("%s = %q (ok=%v), want %q", k, e.Value, ok, want)
		}
	}
}

func TestApplyIgnoresOlderOrEqualTimestamp(t *testing.T) {
	s, err := Open(t.TempDir(), hlc.New(1))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	old := hlc.Timestamp{Wall: 10, Logical: 0, NodeID: 1}
	newer := hlc.Timestamp{Wall: 20, Logical: 0, NodeID: 1}
	if _, applied, err := s.Apply(newer, "k", []byte("v2")); err != nil || !applied {
		t.Fatalf("first apply: applied=%v err=%v", applied, err)
	}
	if _, applied, err := s.Apply(old, "k", []byte("v1")); err != nil || applied {
		t.Fatalf("older apply: applied=%v err=%v", applied, err)
	}
	if _, applied, err := s.Apply(newer, "k", []byte("v3")); err != nil || applied {
		t.Fatalf("equal apply: applied=%v err=%v", applied, err)
	}
	if e, _ := s.Get("k"); string(e.Value) != "v2" {
		t.Fatalf("value = %q, want v2", e.Value)
	}
}
