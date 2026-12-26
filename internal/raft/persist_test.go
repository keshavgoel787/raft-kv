package raft

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// crash stops node id as if its process died: it stops answering, and
// everything not in its Storage is gone.
func (c *cluster) crash(id int) {
	c.t.Helper()
	c.net.Disconnect(id)
	c.nodes[id].Stop()
}

// restart brings node id back from its Storage, with a fresh applyCh.
// A restarted node re-applies its log from index 1, so its record of
// applied entries starts over too.
func (c *cluster) restart(id int) {
	c.t.Helper()
	applyCh := make(chan ApplyMsg)
	c.mu.Lock()
	c.applied[id] = map[int]string{}
	c.mu.Unlock()
	go c.collect(id, applyCh)

	node, err := NewNodeWithStorage(id, c.peersOf(id), c.net, applyCh, c.storage[id])
	if err != nil {
		c.t.Fatalf("restart node %d: %v", id, err)
	}
	c.nodes[id] = node
	c.net.Register(node) // replaces the dead node, connected
	node.Start()
}

// A node that voted in a term must remember it after a crash, or it could
// vote again for someone else and elect two leaders in one term.
func TestVoteSurvivesRestart(t *testing.T) {
	storage := NewMemoryStorage()
	n, err := NewNodeWithStorage(0, []int{1, 2}, nil, nil, storage)
	if err != nil {
		t.Fatal(err)
	}
	if r := n.HandleRequestVote(RequestVoteArgs{Term: 5, CandidateID: 1}); !r.VoteGranted {
		t.Fatal("first vote in term 5 was not granted")
	}

	// Crash and come back from the same storage.
	n, err = NewNodeWithStorage(0, []int{1, 2}, nil, nil, storage)
	if err != nil {
		t.Fatal(err)
	}
	if term, _ := n.State(); term != 5 {
		t.Fatalf("restarted in term %d, want 5", term)
	}
	if r := n.HandleRequestVote(RequestVoteArgs{Term: 5, CandidateID: 2}); r.VoteGranted {
		t.Fatal("voted twice in term 5 after a restart")
	}
}

// Log entries a node accepted must survive a crash.
func TestLogSurvivesRestart(t *testing.T) {
	storage := NewMemoryStorage()
	n, _ := NewNodeWithStorage(0, []int{1, 2}, nil, nil, storage)
	n.HandleAppendEntries(AppendEntriesArgs{Term: 2, LeaderID: 1, Entries: terms(1, 2, 2)})

	n, err := NewNodeWithStorage(0, []int{1, 2}, nil, nil, storage)
	if err != nil {
		t.Fatal(err)
	}
	if got := logTerms(n.log); !slices.Equal(got, []int{1, 2, 2}) {
		t.Fatalf("log after restart has terms %v, want [1 2 2]", got)
	}
}

// Every node crashes and comes back: committed entries are still there, at
// the same indexes, and the cluster keeps working.
func TestWholeClusterRestart(t *testing.T) {
	const n = 3
	c := newCluster(t, n)
	var indexes []int
	for i := range 3 {
		indexes = append(indexes, c.one(fmt.Sprintf("before-%d", i), n))
	}
	for id := range n {
		c.crash(id)
	}
	for id := range n {
		c.restart(id)
	}
	after := c.one("after", n)
	if after <= indexes[len(indexes)-1] {
		t.Fatalf("new entry landed at %d, overwriting the old log (last old index %d)", after, indexes[len(indexes)-1])
	}
	for i, index := range indexes {
		if count, cmd := c.nCommitted(index); count != n || cmd != fmt.Sprintf("before-%d", i) {
			t.Fatalf("index %d after restart: %d nodes applied %q, want %d with %q", index, count, cmd, n, fmt.Sprintf("before-%d", i))
		}
	}
}

// A follower crashes, misses some entries, and comes back: it gets its old
// entries from disk and the missed ones from the leader.
func TestCrashedFollowerCatchesUp(t *testing.T) {
	const n = 3
	c := newCluster(t, n)
	c.one("a", n)
	leader := c.checkOneLeader(nil)
	follower := (leader + 1) % n

	c.crash(follower)
	c.one("b", n-1)
	last := c.one("c", n-1)

	c.restart(follower)
	deadline := time.Now().Add(3 * time.Second)
	for {
		if count, _ := c.nCommitted(last); count == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("restarted follower %d never applied index %d", follower, last)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
