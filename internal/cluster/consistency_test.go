package cluster

import (
	"errors"
	"testing"

	"dkv/internal/protocol"
)

func TestConsistencyOneWorksWithPeersDown(t *testing.T) {
	nodes, _ := startCluster(t, 3)
	nodes[1].Close()
	nodes[2].Close()
	if err := nodes[0].PutLevel("k", []byte("v"), protocol.ConsistencyOne); err != nil {
		t.Fatalf("put one: %v", err)
	}
	v, found, err := nodes[0].GetLevel("k", protocol.ConsistencyOne)
	if err != nil || !found || string(v) != "v" {
		t.Fatalf("get one = %q found=%v err=%v", v, found, err)
	}
}

func TestConsistencyAllFailsWithOnePeerDown(t *testing.T) {
	nodes, _ := startCluster(t, 3)
	nodes[2].Close()
	if err := nodes[0].PutLevel("k", []byte("v"), protocol.ConsistencyAll); !errors.Is(err, ErrQuorum) {
		t.Fatalf("put all err = %v, want ErrQuorum", err)
	}
	if _, _, err := nodes[0].GetLevel("k", protocol.ConsistencyAll); !errors.Is(err, ErrQuorum) {
		t.Fatalf("get all err = %v, want ErrQuorum", err)
	}
}
