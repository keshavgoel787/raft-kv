package raft

import (
	"testing"
	"time"
)

// Commands submitted to the leader are applied on every node, in order.
func TestBasicAgree(t *testing.T) {
	c := newCluster(t, 3)
	c.checkOneLeader(nil)

	for want := 1; want <= 3; want++ {
		if n, _ := c.nCommitted(want); n > 0 {
			t.Fatalf("index %d committed before it was submitted", want)
		}
		if got := c.one("cmd", 3); got != want {
			t.Fatalf("command landed at index %d, want %d", got, want)
		}
	}
}

// A cluster keeps committing with one follower down, and the follower
// catches up on everything it missed when it comes back.
func TestFollowerFailure(t *testing.T) {
	c := newCluster(t, 3)
	c.one("a", 3)

	leader := c.checkOneLeader(nil)
	follower := (leader + 1) % 3
	c.net.Disconnect(follower)
	c.one("b", 2)
	c.one("c", 2)

	c.net.Connect(follower)
	// "d" only counts as applied on the returning follower once it has also
	// applied "b" and "c": the collector rejects out-of-order applies.
	c.one("d", 3)
}

// A leader that can't reach a majority must not commit anything.
func TestNoCommitWithoutMajority(t *testing.T) {
	c := newCluster(t, 5)
	c.one("a", 5)

	leader := c.checkOneLeader(nil)
	for i := 1; i <= 3; i++ {
		c.net.Disconnect((leader + i) % 5)
	}
	index, _, ok := c.nodes[leader].Submit([]byte("b"))
	if !ok {
		t.Fatalf("leader %d rejected Submit", leader)
	}
	time.Sleep(2 * ElectionTimeoutMax)
	if n, _ := c.nCommitted(index); n > 0 {
		t.Fatalf("index %d committed on %d nodes without a majority", index, n)
	}

	// With everyone back, the cluster makes progress again.
	for i := 1; i <= 3; i++ {
		c.net.Connect((leader + i) % 5)
	}
	c.one("c", 5)
}

// An isolated leader keeps accepting entries that can never commit. When it
// rejoins, the new leader must overwrite them, and every node must end up
// with the same log (§5.3, Figure 7).
func TestRejoinWithConflictingLog(t *testing.T) {
	c := newCluster(t, 3)
	c.one("a", 3)

	oldLeader := c.checkOneLeader(nil)
	c.net.Disconnect(oldLeader)
	for _, cmd := range []string{"x1", "x2", "x3"} {
		c.nodes[oldLeader].Submit([]byte(cmd)) // stuck: no majority
	}

	// The other two elect a new leader and commit "b" at index 2, the same
	// index where the old leader has "x1".
	if got := c.one("b", 2); got != 2 {
		t.Fatalf("b landed at index %d, want 2", got)
	}

	// The old leader returns. Its x entries conflict and must be replaced.
	c.net.Connect(oldLeader)
	c.one("c", 3)
	if n, cmd := c.nCommitted(2); n != 3 || cmd != "b" {
		t.Fatalf("index 2: %d nodes applied %q, want 3 nodes with \"b\"", n, cmd)
	}
}
