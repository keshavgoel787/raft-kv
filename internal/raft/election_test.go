package raft

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// cluster is a test harness: n nodes on one in-memory network.
type cluster struct {
	t     *testing.T
	net   *Network
	nodes []*Node
	// storage[i] outlives node i's crashes, like a disk would.
	storage []Storage

	mu      sync.Mutex
	applied []map[int]string // per node: index -> command it applied
	failure string           // first safety violation seen by a collector
	done    chan struct{}
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	return newClusterWithStorage(t, n, func(int) Storage { return NewMemoryStorage() })
}

// newClusterWithStorage is newCluster with node i keeping its state in newStorage(i).
func newClusterWithStorage(t *testing.T, n int, newStorage func(i int) Storage) *cluster {
	t.Helper()
	net := NewNetwork()
	c := &cluster{t: t, net: net, done: make(chan struct{})}
	for i := 0; i < n; i++ {
		applyCh := make(chan ApplyMsg)
		c.applied = append(c.applied, map[int]string{})
		go c.collect(i, applyCh)

		c.storage = append(c.storage, newStorage(i))
		node, err := NewNodeWithStorage(i, peersOf(i, n), net, applyCh, c.storage[i])
		if err != nil {
			t.Fatal(err)
		}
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
		close(c.done)
	})
	return c
}

func peersOf(id, n int) []int {
	var peers []int
	for j := 0; j < n; j++ {
		if j != id {
			peers = append(peers, j)
		}
	}
	return peers
}

func (c *cluster) peersOf(id int) []int { return peersOf(id, len(c.nodes)) }

// collect records what node id applies and checks the two safety rules:
// entries arrive in index order, and no two nodes apply different commands
// at the same index.
func (c *cluster) collect(id int, applyCh <-chan ApplyMsg) {
	for {
		select {
		case <-c.done:
			return
		case msg := <-applyCh:
			c.mu.Lock()
			if msg.Index != len(c.applied[id])+1 && c.failure == "" {
				c.failure = fmt.Sprintf("node %d applied index %d, expected %d", id, msg.Index, len(c.applied[id])+1)
			}
			for other, log := range c.applied {
				if cmd, ok := log[msg.Index]; ok && cmd != string(msg.Command) && c.failure == "" {
					c.failure = fmt.Sprintf("index %d: node %d applied %q but node %d applied %q",
						msg.Index, id, msg.Command, other, cmd)
				}
			}
			c.applied[id][msg.Index] = string(msg.Command)
			c.mu.Unlock()
		}
	}
}

// nCommitted returns how many nodes have applied index, and the command there.
func (c *cluster) nCommitted(index int) (count int, cmd string) {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failure != "" {
		c.t.Fatal(c.failure)
	}
	for _, log := range c.applied {
		if v, ok := log[index]; ok {
			count++
			cmd = v
		}
	}
	return count, cmd
}

// one submits cmd to whichever node is leader and waits until at least
// expected nodes have applied it. It retries if leadership changes, and
// returns the index the command ended up at.
func (c *cluster) one(cmd string, expected int) int {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, node := range c.nodes {
			if !c.net.IsConnected(node.ID()) {
				continue // an isolated old leader can't commit anything
			}
			index, _, isLeader := node.Submit([]byte(cmd))
			if !isLeader {
				continue
			}
			// Give this leader 2s to commit it before trying again.
			wait := time.Now().Add(2 * time.Second)
			for time.Now().Before(wait) {
				if n, got := c.nCommitted(index); n >= expected && got == cmd {
					return index
				}
				time.Sleep(20 * time.Millisecond)
			}
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("command %q was not committed on %d nodes within 10s", cmd, expected)
	return -1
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

// A deposed leader that rejoins should quietly become a follower. It must not
// start an election of its own and knock the healthy leader out of office.
func TestRejoiningLeaderDoesNotDisrupt(t *testing.T) {
	const n = 3
	c := newCluster(t, n)
	up := allConnected(n)

	// Whether the old leader hears the new leader's heartbeat or a rejected
	// reply first is a race, so repeat to make the bad path near-certain.
	for round := 0; round < 4; round++ {
		old := c.checkOneLeader(up)
		time.Sleep(2 * ElectionTimeoutMax) // lead long enough for our timer to go stale
		c.net.Disconnect(old)
		up[old] = false
		leader := c.checkOneLeader(up)
		term, _ := c.nodes[leader].State()

		c.net.Connect(old)
		up[old] = true
		time.Sleep(2 * ElectionTimeoutMax)
		if now, isLeader := c.nodes[leader].State(); now != term || !isLeader {
			t.Fatalf("round %d: node %d rejoined and disrupted leader %d (term %d -> %d, still leader: %v)",
				round, old, leader, term, now, isLeader)
		}
	}
}

func TestElectionUnderPacketLoss(t *testing.T) {
	c := newCluster(t, 5)
	c.net.SetUnreliable(0.1, 10*time.Millisecond)
	c.checkOneLeader(nil)
}

// With no peers, our own vote is a majority: a one-node cluster must still
// elect itself (votes are otherwise only counted as peers reply).
func TestSingleNodeElectsItself(t *testing.T) {
	c := newCluster(t, 1)
	c.checkOneLeader(nil)
	c.one("x", 1)
}
