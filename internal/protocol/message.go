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
)

// KV is one entry carried by anti-entropy messages.
type KV struct {
	Key   string
	Value []byte
	HLC   hlc.Timestamp
}

// Message is the single envelope for every request and response. Unused
// fields stay zero; OK and Err are set on every response, Found on reads.
type Message struct {
	Type    Type
	Key     string
	Value   []byte
	HLC     hlc.Timestamp
	LSN     uint64
	OK      bool
	Found   bool
	Err     string
	From    uint16 // sender node ID
	Hashes  []byte // TypeDigest: 256 × 8-byte bucket hashes
	Buckets []int  // TypeDigest response / TypeSync: differing bucket indexes
	KVs     []KV   // TypeSync: entries to merge
}
