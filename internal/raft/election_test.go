package raft

import (
	"testing"
	"time"
)

// cluster is a test harness: n nodes on one in-memory network.
type cluster struct {
	t     *testing.T
	net   *Network
	nodes []*Node
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	net := NewNetwork()
	c := &cluster{t: t, net: net}
	for i := 0; i < n; i++ {
		var peers []int
		for j := 0; j < n; j++ {
			if j != i {
				peers = append(peers, j)
			}
		}
		node := NewNode(i, peers, net)
		net.Register(node)
		c.nodes = append(c.nodes, node)
	}
	for _, node := range c.nodes {
		node.Start()
	}
	t.Cleanup(func() {
		for _, node := range c.nodes {
			node.Stop()
		}
	})
	return c
}

// checkOneLeader waits until exactly one connected node is leader in the
// highest term and returns its id. It fails if two leaders share a term.
func (c *cluster) checkOneLeader(connected map[int]bool) int {
	c.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
		leaders := map[int][]int{} // term -> leader ids
		for _, node := range c.nodes {
			if connected != nil && !connected[node.ID()] {
				continue
			}
			if term, isLeader := node.State(); isLeader {
				leaders[term] = append(leaders[term], node.ID())
			}
		}
		lastTerm := -1
		for term, ids := range leaders {
			if len(ids) > 1 {
				c.t.Fatalf("term %d has %d leaders: %v", term, len(ids), ids)
			}
			if term > lastTerm {
				lastTerm = term
			}
		}
		if lastTerm >= 0 {
			return leaders[lastTerm][0]
		}
	}
	c.t.Fatalf("no leader elected within 3s")
	return -1
}

// checkTermsAgree fails unless every node is in the same term, and returns it.
func (c *cluster) checkTermsAgree() int {
	c.t.Helper()
	term, _ := c.nodes[0].State()
	for _, node := range c.nodes[1:] {
		if t, _ := node.State(); t != term {
			c.t.Fatalf("nodes disagree on term: node 0 has %d, node %d has %d", term, node.ID(), t)
		}
	}
	return term
}

func (c *cluster) checkNoLeader(connected map[int]bool) {
	c.t.Helper()
	for _, node := range c.nodes {
		if !connected[node.ID()] {
			continue
		}
		if _, isLeader := node.State(); isLeader {
			c.t.Fatalf("node %d is leader but should not be", node.ID())
		}
	}
}

func allConnected(n int) map[int]bool {
	m := map[int]bool{}
	for i := 0; i < n; i++ {
		m[i] = true
	}
	return m
}

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3)
	c.checkOneLeader(nil)

	// The term should be stable once a leader exists and nothing fails.
	// Wait for the first heartbeats so every node has adopted the leader's term.
	time.Sleep(2 * HeartbeatInterval)
	term1 := c.checkTermsAgree()
	time.Sleep(2 * ElectionTimeoutMax)
	term2, _ := c.nodes[0].State()
	if term1 != term2 {
		t.Errorf("term changed from %d to %d with no failures", term1, term2)
	}
}

func TestReElection(t *testing.T) {
	const n = 3
	c := newCluster(t, n)
	up := allConnected(n)

	// Leader fails: the other two elect a new one.
	leader1 := c.checkOneLeader(nil)
	c.net.Disconnect(leader1)
	up[leader1] = false
	c.checkOneLeader(up)

	// Old leader rejoins: still exactly one leader.
	c.net.Connect(leader1)
	up[leader1] = true
	leader2 := c.checkOneLeader(up)

	// Without a majority, nobody can become leader.
	c.net.Disconnect(leader2)
	c.net.Disconnect((leader2 + 1) % n)
	up[leader2], up[(leader2+1)%n] = false, false
	time.Sleep(2 * ElectionTimeoutMax)
	c.checkNoLeader(up)

	// Quorum restored: a leader appears.
	c.net.Connect((leader2 + 1) % n)
	up[(leader2+1)%n] = true
	c.checkOneLeader(up)
}

func TestElectionUnderPacketLoss(t *testing.T) {
	c := newCluster(t, 5)
	c.net.SetUnreliable(0.1, 10*time.Millisecond)
	c.checkOneLeader(nil)
}
