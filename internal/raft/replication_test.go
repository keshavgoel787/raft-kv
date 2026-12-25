package raft

import (
	"testing"
	"time"
)

// Commands submitted to the leader are applied on every node, in order.
func TestBasicAgree(t *testing.T) {
	c := newCluster(t, 3)
	c.checkOneLeader(nil)

	// The leader's election no-op takes index 1 (or more, after re-elections),
	// so only require consecutive commands to land at consecutive indexes.
	prev := c.one("cmd1", 3)
	for _, cmd := range []string{"cmd2", "cmd3"} {
		if n, _ := c.nCommitted(prev + 1); n > 0 {
			t.Fatalf("index %d committed before it was submitted", prev+1)
		}
		if got := c.one(cmd, 3); got != prev+1 {
			t.Fatalf("%s landed at index %d, want %d", cmd, got, prev+1)
		}
		prev++
	}
}

// A new leader commits entries left over from earlier terms on its own,
// without waiting for a client to write (§8: the election no-op). Without the
// no-op, the Figure 8 rule leaves them stuck.
func TestLeaderCommitsPreviousTermEntries(t *testing.T) {
	c := newCluster(t, 3)
	index := c.one("a", 3)

	// Force several leader changes with no client writes in between.
	for range 3 {
		leader := c.checkOneLeader(nil)
		c.net.Disconnect(leader)
		up := allConnected(3)
		up[leader] = false
		c.checkOneLeader(up)
		c.net.Connect(leader)
	}

	// Every node must still apply index, and the newest leader's no-op after it.
	deadline := time.Now().Add(2 * time.Second)
	for {
		n, cmd := c.nCommitted(index + 1)
		if n == 3 {
			if cmd != "" {
				t.Fatalf("index %d is %q, want the leader's no-op", index+1, cmd)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("index %d applied on %d nodes, want 3: a new leader isn't committing", index+1, n)
		}
		time.Sleep(20 * time.Millisecond)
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
	aIndex := c.one("a", 3)

	oldLeader := c.checkOneLeader(nil)
	c.net.Disconnect(oldLeader)
	var lastX int
	for _, cmd := range []string{"x1", "x2", "x3"} {
		lastX, _, _ = c.nodes[oldLeader].Submit([]byte(cmd)) // stuck: no majority
	}

	// The other two elect a new leader (which appends its no-op) and commit
	// "b". It must land on an index where the old leader has an x entry, or
	// this test isn't exercising a conflict.
	bIndex := c.one("b", 2)
	if bIndex <= aIndex || bIndex > lastX {
		t.Fatalf("b landed at index %d, want it to overlap the x entries at %d..%d", bIndex, aIndex+1, lastX)
	}

	// The old leader returns. Its x entries conflict and must be replaced.
	c.net.Connect(oldLeader)
	c.one("c", 3)
	if n, cmd := c.nCommitted(bIndex); n != 3 || cmd != "b" {
		t.Fatalf("index %d: %d nodes applied %q, want 3 nodes with \"b\"", bIndex, n, cmd)
	}
}
