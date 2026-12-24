// Package hlc implements a hybrid logical clock with (Wall, Logical, NodeID)
// ordering so every timestamp in the cluster is unique and totally ordered.
package hlc

import (
	"sync"
	"time"
)

// Timestamp is a hybrid logical clock value. (Wall, Logical) is the HLC
// value; NodeID breaks ties so two nodes never mint equal timestamps.
type Timestamp struct {
	Wall    int64
	Logical uint32
	NodeID  uint16
}

// Less reports whether t orders before o.
func (t Timestamp) Less(o Timestamp) bool {
	if t.Wall != o.Wall {
		return t.Wall < o.Wall
	}
	if t.Logical != o.Logical {
		return t.Logical < o.Logical
	}
	return t.NodeID < o.NodeID
}

// Clock is a hybrid logical clock owned by one node. Safe for concurrent use.
type Clock struct {
	mu     sync.Mutex
	last   Timestamp
	nodeID uint16
	// now returns physical time in nanoseconds; tests inject a fake clock.
	now func() int64
}

// New returns a clock for nodeID using the system wall clock.
func New(nodeID uint16) *Clock {
	return &Clock{nodeID: nodeID, now: func() int64 { return time.Now().UnixNano() }}
}

// Now returns a timestamp greater than every timestamp this clock has
// returned or observed.
func (c *Clock) Now() Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()
	pt := c.now()
	if pt > c.last.Wall {
		c.last.Wall = pt
		c.last.Logical = 0
	} else {
		c.last.Logical++
	}
	c.last.NodeID = c.nodeID
	return c.last
}

// Observe incorporates a remote timestamp received on a message and returns
// a new local timestamp strictly greater than both it and the local clock.
func (c *Clock) Observe(remote Timestamp) Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()
	pt := c.now()
	maxWall := pt
	if c.last.Wall > maxWall {
		maxWall = c.last.Wall
	}
	if remote.Wall > maxWall {
		maxWall = remote.Wall
	}
	switch maxWall {
	case c.last.Wall:
		if remote.Wall == maxWall && remote.Logical > c.last.Logical {
			c.last.Logical = remote.Logical
		}
		c.last.Logical++
	case remote.Wall:
		c.last.Logical = remote.Logical + 1
	default: // physical time advanced past both
		c.last.Logical = 0
	}
	c.last.Wall = maxWall
	c.last.NodeID = c.nodeID
	return c.last
}
