package cluster

import (
	"errors"
	"net"
	"testing"
	"time"

	"dkv/internal/hlc"
)

// startCluster binds n loopback listeners and starts nodes 1..n that know each
// other's addresses. Node i+1 gets listener i.
func startCluster(t *testing.T, n int) ([]*Node, []string) {
	t.Helper()
	lns := make([]net.Listener, n)
	addrs := make([]string, n)
	for i := range lns {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[i] = ln
		addrs[i] = ln.Addr().String()
	}
	nodes := make([]*Node, n)
	for i := 0; i < n; i++ {
		var peers []Peer
		for j := 0; j < n; j++ {
			if i == j {
				continue
			}
			peers = append(peers, Peer{ID: uint16(j + 1), Addr: addrs[j]})
		}
		node, err := New(uint16(i+1), lns[i], peers, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		node.Serve()
		nodes[i] = node
		t.Cleanup(func() { node.Close() })
	}
	return nodes, addrs
}

func TestPutThenGetThroughAnotherNode(t *testing.T) {
	nodes, _ := startCluster(t, 3)
	if err := nodes[0].Put("foo", []byte("bar")); err != nil {
		t.Fatal(err)
	}
	v, found, err := nodes[2].Get("foo")
	if err != nil || !found || string(v) != "bar" {
		t.Fatalf("get = %q found=%v err=%v, want bar true nil", v, found, err)
	}
}

func TestWritesAndReadsSurviveOneNodeDown(t *testing.T) {
	nodes, _ := startCluster(t, 3)
	if err := nodes[2].Close(); err != nil {
		t.Fatal(err)
	}
	if err := nodes[0].Put("k", []byte("v")); err != nil {
		t.Fatalf("put with one node down: %v", err)
	}
	v, found, err := nodes[1].Get("k")
	if err != nil || !found || string(v) != "v" {
		t.Fatalf("get = %q found=%v err=%v", v, found, err)
	}
}

func TestWriteFailsWithoutQuorum(t *testing.T) {
	nodes, _ := startCluster(t, 3)
	nodes[1].Close()
	nodes[2].Close()
	if err := nodes[0].Put("k", []byte("v")); !errors.Is(err, ErrQuorum) {
		t.Fatalf("err = %v, want ErrQuorum", err)
	}
	// The failed write stays applied locally (documented trade-off).
	if e, ok := nodes[0].store.Get("k"); !ok || string(e.Value) != "v" {
		t.Fatalf("local state after failed quorum write: %+v ok=%v", e, ok)
	}
}

func TestGetReadRepairsStaleLocalValue(t *testing.T) {
	nodes, _ := startCluster(t, 3)
	big := hlc.Timestamp{Wall: 9_000_000_000, Logical: 0, NodeID: 1}
	small := hlc.Timestamp{Wall: 1, Logical: 0, NodeID: 2}
	// "new" is on nodes 0 and 1; node 2 holds a stale copy.
	for _, i := range []int{0, 1} {
		if _, applied, err := nodes[i].store.Apply(big, "k", []byte("new")); err != nil || !applied {
			t.Fatalf("node %d apply new: applied=%v err=%v", i, applied, err)
		}
	}
	if _, applied, err := nodes[2].store.Apply(small, "k", []byte("stale")); err != nil || !applied {
		t.Fatalf("node 2 apply stale: applied=%v err=%v", applied, err)
	}

	v, found, err := nodes[2].Get("k")
	if err != nil || !found || string(v) != "new" {
		t.Fatalf("get = %q found=%v err=%v, want new", v, found, err)
	}
	deadline := time.Now().Add(time.Second)
	for {
		e, _ := nodes[2].store.Get("k")
		if string(e.Value) == "new" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node 2 not repaired in time: %q", e.Value)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestSingleNodeSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	ln1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n1, err := New(1, ln1, nil, dir)
	if err != nil {
		t.Fatal(err)
	}
	n1.Serve()
	if err := n1.Put("k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := n1.Close(); err != nil {
		t.Fatal(err)
	}

	ln2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n2, err := New(1, ln2, nil, dir)
	if err != nil {
		t.Fatal(err)
	}
	n2.Serve()
	defer n2.Close()
	v, found, err := n2.Get("k")
	if err != nil || !found || string(v) != "v" {
		t.Fatalf("after restart: %q found=%v err=%v", v, found, err)
	}
}
