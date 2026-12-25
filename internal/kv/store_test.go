package kv

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/keshavgoel787/raft-kv/internal/raft"
)

// testCluster is n Raft nodes, each with a Store, on one in-memory network.
type testCluster struct {
	t      *testing.T
	net    *raft.Network
	nodes  []*raft.Node
	stores []*Store
}

func newTestCluster(t *testing.T, n int) *testCluster {
	t.Helper()
	c := &testCluster{t: t, net: raft.NewNetwork()}
	done := make(chan struct{})
	for i := 0; i < n; i++ {
		var peers []int
		for j := 0; j < n; j++ {
			if j != i {
				peers = append(peers, j)
			}
		}
		applyCh := make(chan raft.ApplyMsg)
		node := raft.NewNode(i, peers, c.net, applyCh)
		c.net.Register(node)
		c.nodes = append(c.nodes, node)
		c.stores = append(c.stores, New(node, applyCh, done))
	}
	for _, node := range c.nodes {
		node.Start()
	}
	t.Cleanup(func() {
		for _, node := range c.nodes {
			node.Stop()
		}
		close(done)
	})
	return c
}

// leader waits for a connected leader and returns its index.
func (c *testCluster) leader() int {
	c.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for i, node := range c.nodes {
			if _, isLeader := node.State(); isLeader && c.net.IsConnected(i) {
				return i
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader within 3s")
	return -1
}

// put retries on whichever node is leader until the Put succeeds.
func (c *testCluster) put(key, value string) {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := c.stores[c.leader()].Put(ctx, key, value)
		cancel()
		if err == nil {
			return
		}
	}
	c.t.Fatalf("Put(%q) did not succeed within 5s", key)
}

func ctxTimeout(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func TestPutGetDelete(t *testing.T) {
	c := newTestCluster(t, 3)
	s := c.stores[c.leader()]
	ctx := ctxTimeout(t, 3*time.Second)

	if _, found, err := s.Get(ctx, "a"); err != nil || found {
		t.Fatalf("Get missing key: found=%v err=%v", found, err)
	}
	if err := s.Put(ctx, "a", "1"); err != nil {
		t.Fatal(err)
	}
	if v, found, err := s.Get(ctx, "a"); err != nil || !found || v != "1" {
		t.Fatalf("Get(a) = %q, %v, %v; want \"1\", true, nil", v, found, err)
	}
	if err := s.Delete(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if _, found, err := s.Get(ctx, "a"); err != nil || found {
		t.Fatalf("Get after Delete: found=%v err=%v", found, err)
	}
}

func TestReplicatedToAllNodes(t *testing.T) {
	c := newTestCluster(t, 3)
	c.put("x", "10")
	c.put("y", "20")

	deadline := time.Now().Add(2 * time.Second)
	for i, s := range c.stores {
		for {
			snap := s.Snapshot()
			if snap["x"] == "10" && snap["y"] == "20" {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %d has %v, want x=10 y=20", i, snap)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func TestFollowerRejectsRequests(t *testing.T) {
	c := newTestCluster(t, 3)
	follower := (c.leader() + 1) % 3
	err := c.stores[follower].Put(ctxTimeout(t, time.Second), "a", "1")
	if !errors.Is(err, ErrNotLeader) {
		t.Fatalf("Put on follower: err = %v, want ErrNotLeader", err)
	}
}

// An old leader cut off from the majority must not answer reads: the
// majority may have elected a new leader and accepted writes it hasn't seen.
func TestIsolatedLeaderServesNoStaleReads(t *testing.T) {
	c := newTestCluster(t, 3)
	c.put("k", "old")

	oldLeader := c.leader()
	c.net.Disconnect(oldLeader)
	c.put("k", "new") // goes to the new leader on the majority side

	_, _, err := c.stores[oldLeader].Get(ctxTimeout(t, 500*time.Millisecond), "k")
	if err == nil {
		t.Fatal("isolated old leader answered a read; it could be stale")
	}

	// Once it rejoins, it learns the new value.
	c.net.Connect(oldLeader)
	deadline := time.Now().Add(2 * time.Second)
	for c.stores[oldLeader].Snapshot()["k"] != "new" {
		if time.Now().After(deadline) {
			t.Fatalf("old leader has k=%q after rejoining, want \"new\"", c.stores[oldLeader].Snapshot()["k"])
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A request whose entry gets overwritten by a new leader must report an
// error, never success.
func TestOverwrittenRequestFails(t *testing.T) {
	c := newTestCluster(t, 3)
	c.put("a", "1")

	oldLeader := c.leader()
	c.net.Disconnect(oldLeader)
	errCh := make(chan error, 1)
	go func() {
		errCh <- c.stores[oldLeader].Put(ctxTimeout(t, 5*time.Second), "a", "lost")
	}()
	time.Sleep(50 * time.Millisecond) // let the Put reach the old leader's log

	c.put("a", "2") // new leader commits a different entry at the same index
	c.net.Connect(oldLeader)

	if err := <-errCh; !errors.Is(err, ErrLeadershipLost) {
		t.Fatalf("overwritten Put: err = %v, want ErrLeadershipLost", err)
	}
}
