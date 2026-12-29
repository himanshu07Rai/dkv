package cluster

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/fnv"
	"sort"
	"time"

	"dkv/internal/protocol"
	"dkv/internal/store"
	"dkv/internal/transport"
)

const numBuckets = 256

// bucketOf maps a key to one of numBuckets fixed buckets.
func bucketOf(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() % numBuckets)
}

// bucketHashes returns numBuckets × 8 bytes: a truncated SHA-256 over the
// sorted (key, HLC, value, deleted) tuples in each bucket. Equal hashes mean
// the nodes agree on every key in that bucket.
func bucketHashes(entries map[string]store.Entry) []byte {
	buckets := make([][]string, numBuckets)
	for k := range entries {
		b := bucketOf(k)
		buckets[b] = append(buckets[b], k)
	}
	out := make([]byte, 0, numBuckets*8)
	for b := 0; b < numBuckets; b++ {
		sort.Strings(buckets[b])
		h := sha256.New()
		for _, k := range buckets[b] {
			e := entries[k]
			var hb [14]byte
			binary.BigEndian.PutUint64(hb[0:8], uint64(e.HLC.Wall))
			binary.BigEndian.PutUint32(hb[8:12], e.HLC.Logical)
			binary.BigEndian.PutUint16(hb[12:14], e.HLC.NodeID)
			h.Write([]byte(k))
			h.Write(hb[:])
			vh := sha256.Sum256(e.Value)
			h.Write(vh[:])
			if e.Deleted {
				h.Write([]byte{1})
			} else {
				h.Write([]byte{0})
			}
		}
		sum := h.Sum(nil)
		out = append(out, sum[:8]...)
	}
	return out
}

// RunAntiEntropy syncs with every peer every interval until the node closes.
func (n *Node) RunAntiEntropy(interval time.Duration) {
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-n.stop:
				return
			case <-t.C:
				for _, p := range n.peers {
					_ = n.SyncPeer(p)
				}
			}
		}
	}()
}

// SyncPeer exchanges bucket digests with one peer and repairs differing
// buckets in both directions.
func (n *Node) SyncPeer(p Peer) error {
	digest := protocol.Message{Type: protocol.TypeDigest, From: n.ID, Hashes: bucketHashes(n.store.Entries())}
	resp, err := transport.Send(p.Addr, digest)
	if err != nil {
		return err
	}
	if !resp.OK {
		return errors.New(resp.Err)
	}
	if len(resp.Buckets) == 0 {
		return nil
	}
	diff := make(map[int]bool, len(resp.Buckets))
	for _, b := range resp.Buckets {
		diff[b] = true
	}
	local := n.store.Entries()
	var kvs []protocol.KV
	for k, e := range local {
		if diff[bucketOf(k)] {
			kvs = append(kvs, protocol.KV{Key: k, Value: e.Value, HLC: e.HLC, Deleted: e.Deleted})
		}
	}
	sync := protocol.Message{Type: protocol.TypeSync, From: n.ID, Buckets: resp.Buckets, KVs: kvs}
	resp, err = transport.Send(p.Addr, sync)
	if err != nil {
		return err
	}
	if !resp.OK {
		return errors.New(resp.Err)
	}
	for _, kv := range resp.KVs {
		n.clock.Observe(kv.HLC)
		var (
			applied bool
			err     error
		)
		if kv.Deleted {
			_, applied, err = n.store.ApplyTombstone(kv.HLC, kv.Key)
		} else {
			_, applied, err = n.store.Apply(kv.HLC, kv.Key, kv.Value)
		}
		if err != nil {
			return err
		}
		if applied {
			n.stats.aeRepairs.Add(1)
		}
	}
	return nil
}

func (n *Node) handleDigest(m protocol.Message) protocol.Message {
	if len(m.Hashes) != numBuckets*8 {
		return protocol.Message{OK: false, Err: "bad digest size", From: n.ID}
	}
	mine := bucketHashes(n.store.Entries())
	var diff []int
	for b := 0; b < numBuckets; b++ {
		off := b * 8
		if !bytes.Equal(mine[off:off+8], m.Hashes[off:off+8]) {
			diff = append(diff, b)
		}
	}
	return protocol.Message{OK: true, From: n.ID, Buckets: diff}
}

func (n *Node) handleSync(m protocol.Message) protocol.Message {
	diff := make(map[int]bool, len(m.Buckets))
	for _, b := range m.Buckets {
		diff[b] = true
	}
	for _, kv := range m.KVs {
		n.clock.Observe(kv.HLC)
		var (
			applied bool
			err     error
		)
		if kv.Deleted {
			_, applied, err = n.store.ApplyTombstone(kv.HLC, kv.Key)
		} else {
			_, applied, err = n.store.Apply(kv.HLC, kv.Key, kv.Value)
		}
		if err != nil {
			return protocol.Message{OK: false, Err: err.Error(), From: n.ID}
		}
		if applied {
			n.stats.aeRepairs.Add(1)
		}
		diff[bucketOf(kv.Key)] = true
	}
	// Reply with our entries in the same buckets so the sender can merge any
	// entries we have that it does not.
	local := n.store.Entries()
	var kvs []protocol.KV
	for k, e := range local {
		if diff[bucketOf(k)] {
			kvs = append(kvs, protocol.KV{Key: k, Value: e.Value, HLC: e.HLC, Deleted: e.Deleted})
		}
	}
	return protocol.Message{OK: true, From: n.ID, KVs: kvs}
}
