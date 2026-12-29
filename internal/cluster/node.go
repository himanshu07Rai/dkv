// Package cluster wires a store into a quorum-replicated node.
package cluster

import (
	"errors"
	"net"
	"net/http"
	"sync"

	"dkv/internal/hlc"
	"dkv/internal/protocol"
	"dkv/internal/store"
	"dkv/internal/transport"
)

// ErrQuorum is returned when a write cannot reach W nodes or a read cannot
// collect R answers.
var ErrQuorum = errors.New("quorum not reached")

// Peer is another node in the cluster.
type Peer struct {
	ID   uint16
	Addr string
}

// Node is one replica: it owns a Store, answers client and peer messages, and
// coordinates quorum reads/writes for clients that talk to it.
type Node struct {
	ID      uint16
	N       int
	W       int
	R       int
	store   *store.Store
	clock   *hlc.Clock
	peers   []Peer
	srv     *transport.Server
	httpSrv *http.Server
	stats   stats
	stop    chan struct{}
	wg      sync.WaitGroup
}

// New opens the node's store in dir, takes an already-bound listener as its
// own address, and prepares the server. Call Serve to start handling messages.
func New(id uint16, ln net.Listener, peers []Peer, dir string) (*Node, error) {
	clock := hlc.New(id)
	st, err := store.Open(dir, clock)
	if err != nil {
		return nil, err
	}
	n := &Node{
		ID:    id,
		N:     1 + len(peers),
		store: st,
		clock: clock,
		peers: peers,
		stop:  make(chan struct{}),
	}
	n.W = n.N/2 + 1
	n.R = n.N/2 + 1
	n.srv = transport.NewServer(ln, n.Handle)
	return n, nil
}

// Addr is the node's listening address.
func (n *Node) Addr() string { return n.srv.Addr() }

// Serve starts accepting connections in the background.
func (n *Node) Serve() { go n.srv.Serve() }

// Close stops serving, stops background work, and closes the store.
func (n *Node) Close() error {
	select {
	case <-n.stop:
	default:
		close(n.stop)
	}
	n.wg.Wait()
	if n.httpSrv != nil {
		_ = n.httpSrv.Close()
	}
	err := n.srv.Close()
	cerr := n.store.Close()
	if err != nil {
		return err
	}
	return cerr
}

// CreateSnapshot takes a snapshot through the node's store.
func (n *Node) CreateSnapshot() error { return n.store.CreateSnapshot() }

// quorumSize maps a consistency level to the number of nodes a request touches.
func quorumSize(c protocol.Consistency, n int) int {
	switch c {
	case protocol.ConsistencyOne:
		return 1
	case protocol.ConsistencyAll:
		return n
	default:
		return n/2 + 1
	}
}

// Handle dispatches one message and returns the response.
func (n *Node) Handle(m protocol.Message) protocol.Message {
	switch m.Type {
	case protocol.TypePut, protocol.TypeDelete:
		return n.handlePut(m)
	case protocol.TypeGet:
		return n.handleGet(m)
	case protocol.TypeReplicate:
		return n.handleReplicate(m)
	case protocol.TypeReadRequest:
		return n.handleReadRequest(m)
	case protocol.TypeDigest:
		return n.handleDigest(m)
	case protocol.TypeSync:
		return n.handleSync(m)
	default:
		return protocol.Message{OK: false, Err: "unknown message type", From: n.ID}
	}
}

// Put sends a client write to this node and waits for the default quorum.
func (n *Node) Put(key string, value []byte) error {
	return n.PutLevel(key, value, protocol.ConsistencyDefault)
}

// PutLevel sends a client write with an explicit consistency level.
func (n *Node) PutLevel(key string, value []byte, c protocol.Consistency) error {
	resp := n.Handle(protocol.Message{Type: protocol.TypePut, Key: key, Value: value, Consistency: c})
	if !resp.OK {
		if resp.Err == ErrQuorum.Error() {
			return ErrQuorum
		}
		return errors.New(resp.Err)
	}
	return nil
}

// DeleteLevel sends a client delete (tombstone) with an explicit consistency.
func (n *Node) DeleteLevel(key string, c protocol.Consistency) error {
	resp := n.Handle(protocol.Message{Type: protocol.TypeDelete, Key: key, Consistency: c})
	if !resp.OK {
		if resp.Err == ErrQuorum.Error() {
			return ErrQuorum
		}
		return errors.New(resp.Err)
	}
	return nil
}

// Get sends a client read to this node with the default quorum.
func (n *Node) Get(key string) ([]byte, bool, error) {
	return n.GetLevel(key, protocol.ConsistencyDefault)
}

// GetLevel sends a client read with an explicit consistency level.
func (n *Node) GetLevel(key string, c protocol.Consistency) ([]byte, bool, error) {
	resp := n.Handle(protocol.Message{Type: protocol.TypeGet, Key: key, Consistency: c})
	if !resp.OK {
		if resp.Err == ErrQuorum.Error() {
			return nil, false, ErrQuorum
		}
		return nil, false, errors.New(resp.Err)
	}
	return resp.Value, resp.Found && !resp.Deleted, nil
}

func (n *Node) handlePut(m protocol.Message) protocol.Message {
	n.stats.puts.Add(1)
	deleted := m.Deleted || m.Type == protocol.TypeDelete
	ts := n.clock.Now()
	var (
		lsn uint64
		err error
	)
	if deleted {
		lsn, _, err = n.store.ApplyTombstone(ts, m.Key)
	} else {
		lsn, _, err = n.store.Apply(ts, m.Key, m.Value)
	}
	if err != nil {
		return protocol.Message{OK: false, Err: err.Error(), From: n.ID}
	}
	rep := protocol.Message{Type: protocol.TypeReplicate, Key: m.Key, Value: m.Value, HLC: ts, LSN: lsn, Deleted: deleted, From: n.ID}
	if !n.replicate(rep, quorumSize(m.Consistency, n.N)) {
		n.stats.quorumErrs.Add(1)
		return protocol.Message{OK: false, Err: ErrQuorum.Error(), HLC: ts, LSN: lsn, From: n.ID}
	}
	return protocol.Message{OK: true, HLC: ts, LSN: lsn, From: n.ID}
}

// replicate sends m to every peer in parallel and reports whether self plus
// peer ACKs reach w.
func (n *Node) replicate(m protocol.Message, w int) bool {
	acks := 1 // self already applied the write
	if acks >= w {
		return true
	}
	results := make(chan bool, len(n.peers))
	for _, p := range n.peers {
		go func(addr string) {
			resp, err := transport.Send(addr, m)
			results <- err == nil && resp.OK
		}(p.Addr)
	}
	for i := 0; i < len(n.peers); i++ {
		if <-results {
			acks++
			if acks >= w {
				return true
			}
		}
	}
	return false
}

type peerRead struct {
	answered bool
	found    bool
	entry    store.Entry
}

func (n *Node) handleGet(m protocol.Message) protocol.Message {
	n.stats.gets.Add(1)
	local, ok := n.store.Get(m.Key)
	bestFound := ok
	best := local
	responses := 1 // local answer counts toward R
	r := quorumSize(m.Consistency, n.N)
	if r <= 1 {
		if !bestFound {
			return protocol.Message{OK: true, Found: false, From: n.ID}
		}
		return protocol.Message{OK: true, Found: true, Value: best.Value, HLC: best.HLC, Deleted: best.Deleted, From: n.ID}
	}
	ch := make(chan peerRead, len(n.peers))
	for _, p := range n.peers {
		go func(addr string) {
			resp, err := transport.Send(addr, protocol.Message{Type: protocol.TypeReadRequest, Key: m.Key, From: n.ID})
			if err != nil || !resp.OK {
				ch <- peerRead{}
				return
			}
			ch <- peerRead{answered: true, found: resp.Found, entry: store.Entry{Value: resp.Value, HLC: resp.HLC, Deleted: resp.Deleted}}
		}(p.Addr)
	}
	for i := 0; i < len(n.peers); i++ {
		pr := <-ch
		if pr.answered {
			responses++
			if pr.found && (!bestFound || best.HLC.Less(pr.entry.HLC)) {
				bestFound = true
				best = pr.entry
			}
		}
		if responses >= r {
			break
		}
	}
	if responses < r {
		n.stats.quorumErrs.Add(1)
		return protocol.Message{OK: false, Err: ErrQuorum.Error(), From: n.ID}
	}
	if !bestFound {
		return protocol.Message{OK: true, Found: false, From: n.ID}
	}
	// Read repair: if local is missing or older than the winner, write the
	// winner back through the normal durable path in the background.
	if !ok || local.HLC.Less(best.HLC) {
		n.stats.readRepairs.Add(1)
		n.wg.Add(1)
		go func() {
			defer n.wg.Done()
			if best.Deleted {
				_, _, _ = n.store.ApplyTombstone(best.HLC, m.Key)
			} else {
				_, _, _ = n.store.Apply(best.HLC, m.Key, best.Value)
			}
		}()
	}
	return protocol.Message{OK: true, Found: true, Value: best.Value, HLC: best.HLC, Deleted: best.Deleted, From: n.ID}
}

func (n *Node) handleReplicate(m protocol.Message) protocol.Message {
	n.clock.Observe(m.HLC)
	var (
		lsn uint64
		err error
	)
	if m.Deleted {
		lsn, _, err = n.store.ApplyTombstone(m.HLC, m.Key)
	} else {
		lsn, _, err = n.store.Apply(m.HLC, m.Key, m.Value)
	}
	if err != nil {
		return protocol.Message{OK: false, Err: err.Error(), From: n.ID}
	}
	return protocol.Message{OK: true, LSN: lsn, From: n.ID}
}

func (n *Node) handleReadRequest(m protocol.Message) protocol.Message {
	e, ok := n.store.Get(m.Key)
	if !ok {
		return protocol.Message{OK: true, Found: false, From: n.ID}
	}
	return protocol.Message{OK: true, Found: true, Value: e.Value, HLC: e.HLC, Deleted: e.Deleted, From: n.ID}
}
