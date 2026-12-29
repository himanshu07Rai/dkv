// Package protocol defines the wire messages shared by nodes and kvctl.
package protocol

import "dkv/internal/hlc"

// Type identifies a message.
type Type uint8

const (
	TypePut         Type = iota + 1 // client → node
	TypeGet                         // client → node
	TypeReplicate                   // coordinator → peer
	TypeReadRequest                 // coordinator → peer
	TypeDigest                      // anti-entropy: bucket hashes
	TypeSync                        // anti-entropy: entries for differing buckets
	TypeDelete                      // client → node: delete (tombstone) the key
)

// Consistency selects how many replicas a request must touch.
type Consistency uint8

const (
	ConsistencyDefault Consistency = iota // node default quorum (N/2+1)
	ConsistencyOne                        // fastest, weakest
	ConsistencyQuorum                     // majority
	ConsistencyAll                        // every replica
)

// KV is one entry carried by anti-entropy messages.
type KV struct {
	Key     string
	Value   []byte
	HLC     hlc.Timestamp
	Deleted bool
}

// Message is the single envelope for every request and response. Unused
// fields stay zero; OK and Err are set on every response, Found on reads.
type Message struct {
	Type        Type
	Key         string
	Value       []byte
	HLC         hlc.Timestamp
	LSN         uint64
	OK          bool
	Found       bool
	Deleted     bool // the winning entry is a tombstone
	Err         string
	From        uint16 // sender node ID
	Consistency Consistency
	Hashes      []byte // TypeDigest: 256 × 8-byte bucket hashes
	Buckets     []int  // TypeDigest response / TypeSync: differing bucket indexes
	KVs         []KV   // TypeSync: entries to merge
}
