package hlc

import "testing"

func TestNowIsMonotonicWhenWallClockStalls(t *testing.T) {
	c := &Clock{nodeID: 1, now: func() int64 { return 1000 }}
	a := c.Now()
	b := c.Now()
	if a != (Timestamp{Wall: 1000, Logical: 0, NodeID: 1}) {
		t.Fatalf("a = %+v", a)
	}
	if b != (Timestamp{Wall: 1000, Logical: 1, NodeID: 1}) {
		t.Fatalf("b = %+v", b)
	}
	if !a.Less(b) {
		t.Fatalf("expected %+v < %+v", a, b)
	}
}

func TestObserveMovesClockPastRemote(t *testing.T) {
	c := &Clock{nodeID: 1, now: func() int64 { return 1000 }}
	got := c.Observe(Timestamp{Wall: 5000, Logical: 3, NodeID: 2})
	if got != (Timestamp{Wall: 5000, Logical: 4, NodeID: 1}) {
		t.Fatalf("observe = %+v", got)
	}
	if next := c.Now(); next != (Timestamp{Wall: 5000, Logical: 5, NodeID: 1}) {
		t.Fatalf("next = %+v", next)
	}
}

func TestLessBreaksTiesByNodeID(t *testing.T) {
	a := Timestamp{Wall: 10, Logical: 0, NodeID: 1}
	b := Timestamp{Wall: 10, Logical: 0, NodeID: 2}
	if !a.Less(b) || b.Less(a) {
		t.Fatalf("%+v vs %+v", a, b)
	}
}
