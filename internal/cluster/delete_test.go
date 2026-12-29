package cluster

import (
	"errors"
	"testing"

	"dkv/internal/hlc"
	"dkv/internal/protocol"
)

func TestDeleteReplicatesAsTombstone(t *testing.T) {
	nodes, _ := startCluster(t, 3)
	if err := nodes[0].Put("k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := nodes[0].DeleteLevel("k", protocol.ConsistencyQuorum); err != nil {
		t.Fatal(err)
	}
	resp := nodes[2].Handle(protocol.Message{Type: protocol.TypeGet, Key: "k", Consistency: protocol.ConsistencyQuorum})
	if !resp.OK || !resp.Found || !resp.Deleted || len(resp.Value) != 0 {
		t.Fatalf("get resp = %+v, want OK found deleted", resp)
	}
	if _, found, err := nodes[2].Get("k"); err != nil || found {
		t.Fatalf("Get after delete: found=%v err=%v, want not found", found, err)
	}
}

func TestDeleteWithoutQuorumFails(t *testing.T) {
	nodes, _ := startCluster(t, 3)
	nodes[1].Close()
	nodes[2].Close()
	if err := nodes[0].DeleteLevel("k", protocol.ConsistencyQuorum); !errors.Is(err, ErrQuorum) {
		t.Fatalf("err = %v, want ErrQuorum", err)
	}
}

func TestTombstoneHealsViaAntiEntropy(t *testing.T) {
	nodes, addrs := startCluster(t, 3)
	tsPut := hlc.Timestamp{Wall: 100, Logical: 0, NodeID: 1}
	tsDel := hlc.Timestamp{Wall: 200, Logical: 0, NodeID: 2}
	// nodes 0 and 1 know the delete; node 2 still holds the old value
	for _, i := range []int{0, 1} {
		if _, _, err := nodes[i].store.Apply(tsPut, "k", []byte("v")); err != nil {
			t.Fatal(err)
		}
		if _, _, err := nodes[i].store.ApplyTombstone(tsDel, "k"); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := nodes[2].store.Apply(tsPut, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := nodes[0].SyncPeer(Peer{ID: 3, Addr: addrs[2]}); err != nil {
		t.Fatal(err)
	}
	e, ok := nodes[2].store.Get("k")
	if !ok || !e.Deleted || e.HLC != tsDel {
		t.Fatalf("node2 entry = %+v ok=%v, want tombstone hlc %+v", e, ok, tsDel)
	}
}
