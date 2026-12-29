package wal

import (
	"os"
	"path/filepath"
	"testing"

	"dkv/internal/hlc"
)

func TestAppendAndReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, recs, err := Open(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 0 {
		t.Fatalf("records = %d, want 0", len(recs))
	}
	ts1 := hlc.Timestamp{Wall: 10, Logical: 0, NodeID: 1}
	ts2 := hlc.Timestamp{Wall: 20, Logical: 0, NodeID: 1}
	if lsn, err := w.Append("a", []byte("1"), ts1); err != nil || lsn != 1 {
		t.Fatalf("append 1: lsn=%d err=%v", lsn, err)
	}
	if lsn, err := w.Append("b", []byte("2"), ts2); err != nil || lsn != 2 {
		t.Fatalf("append 2: lsn=%d err=%v", lsn, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	w, recs, err = Open(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if len(recs) != 2 || recs[0].Key != "a" || string(recs[1].Value) != "2" || recs[1].HLC != ts2 {
		t.Fatalf("replayed %+v", recs)
	}
	if lsn, err := w.Append("c", []byte("3"), ts2); err != nil || lsn != 3 {
		t.Fatalf("append after reopen: lsn=%d err=%v", lsn, err)
	}
}

func TestTornTailIsDiscarded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, _, err := Open(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	ts := hlc.Timestamp{Wall: 10, NodeID: 1}
	if _, err := w.Append("a", []byte("1"), ts); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Append("b", []byte("2"), ts); err != nil {
		t.Fatal(err)
	}
	w.Close()

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff // corrupt the last byte: torn second record
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	w, recs, err := Open(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if len(recs) != 1 || recs[0].Key != "a" {
		t.Fatalf("records = %+v, want only a", recs)
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Size() == 0 {
		t.Fatal("file truncated to nothing")
	}
}

func TestTruncateBeforeKeepsNewerRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, _, err := Open(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	ts := hlc.Timestamp{Wall: 10, NodeID: 1}
	for _, k := range []string{"a", "b", "c"} {
		if _, err := w.Append(k, []byte("v"), ts); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.TruncateBefore(2); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	w, recs, err := Open(path, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if len(recs) != 1 || recs[0].LSN != 3 || recs[0].Key != "c" {
		t.Fatalf("records = %+v, want only c@3", recs)
	}
	if lsn, err := w.Append("d", []byte("v"), ts); err != nil || lsn != 4 {
		t.Fatalf("append after truncate: lsn=%d err=%v", lsn, err)
	}
}

func TestTombstoneRecordRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	w, _, err := Open(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	ts := hlc.Timestamp{Wall: 10, NodeID: 1}
	if _, err := w.AppendRecord("k", nil, ts, true); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w, recs, err := Open(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if len(recs) != 1 || !recs[0].Deleted || recs[0].Key != "k" {
		t.Fatalf("records = %+v, want one deleted record", recs)
	}
}
