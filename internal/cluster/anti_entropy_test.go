package cluster

import (
	"bytes"
	"testing"

	"dkv/internal/hlc"
	"dkv/internal/store"
)

func TestBucketHashesStableAndSensitive(t *testing.T) {
	ts := hlc.Timestamp{Wall: 10, NodeID: 1}
	a := map[string]store.Entry{
		"k1": {Value: []byte("v1"), HLC: ts},
		"k2": {Value: []byte("v2"), HLC: ts},
	}
	b := map[string]store.Entry{
		"k2": {Value: []byte("v2"), HLC: ts},
		"k1": {Value: []byte("v1"), HLC: ts},
	}
	if !bytes.Equal(bucketHashes(a), bucketHashes(b)) {
		t.Fatal("same entries in different map order must hash equal")
	}
	c := map[string]store.Entry{
		"k1": {Value: []byte("v1-changed"), HLC: ts},
		"k2": {Value: []byte("v2"), HLC: ts},
	}
	if bytes.Equal(bucketHashes(a), bucketHashes(c)) {
		t.Fatal("changed value must change a bucket hash")
	}
	d := map[string]store.Entry{
		"k1": {Value: []byte("v1"), HLC: hlc.Timestamp{Wall: 11, NodeID: 1}},
		"k2": {Value: []byte("v2"), HLC: ts},
	}
	if bytes.Equal(bucketHashes(a), bucketHashes(d)) {
		t.Fatal("newer HLC with same value must change a bucket hash")
	}
}

func TestSyncPeerHealsBothDirections(t *testing.T) {
	nodes, addrs := startCluster(t, 3)
	tsA := hlc.Timestamp{Wall: 100, Logical: 0, NodeID: 1}
	tsOld := hlc.Timestamp{Wall: 50, Logical: 0, NodeID: 2}
	tsB := hlc.Timestamp{Wall: 200, Logical: 0, NodeID: 2}
	// node 0 holds the newer "a"; node 1 holds a stale "a" and an extra "b".
	if _, _, err := nodes[0].store.Apply(tsA, "a", []byte("from0")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := nodes[1].store.Apply(tsOld, "a", []byte("stale")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := nodes[1].store.Apply(tsB, "b", []byte("from1")); err != nil {
		t.Fatal(err)
	}

	if err := nodes[0].SyncPeer(Peer{ID: 2, Addr: addrs[1]}); err != nil {
		t.Fatal(err)
	}
	if e, ok := nodes[1].store.Get("a"); !ok || string(e.Value) != "from0" || e.HLC != tsA {
		t.Fatalf("node1 a = %q hlc=%+v ok=%v, want from0 %+v", e.Value, e.HLC, ok, tsA)
	}
	if e, ok := nodes[0].store.Get("b"); !ok || string(e.Value) != "from1" {
		t.Fatalf("node0 b = %q ok=%v, want from1", e.Value, ok)
	}
}
