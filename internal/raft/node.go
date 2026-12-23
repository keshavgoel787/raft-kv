package raft

import (
	"math/rand"
	"sync"
	"time"
)

// Timing. Election timeouts are randomized in [ElectionTimeoutMin, ElectionTimeoutMax)
// so that split votes resolve quickly (§5.2). Heartbeats must be well below the minimum.
const (
	HeartbeatInterval  = 50 * time.Millisecond
	ElectionTimeoutMin = 150 * time.Millisecond
	ElectionTimeoutMax = 300 * time.Millisecond
)

// Node is a single Raft server.
type Node struct {
	mu        sync.Mutex
	id        int
	peers     []int // ids of the other nodes, not including this one
	transport Transport

	// Persistent state (§5, Figure 2). Kept in memory for now.
	currentTerm int
	votedFor    int // -1 when no vote cast this term
	log         []LogEntry

	// Volatile state.
	role          Role
	lastHeartbeat time.Time

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// NewNode creates a stopped node. Call Start to begin participating.
func NewNode(id int, peers []int, t Transport) *Node {
	return &Node{
		id:        id,
		peers:     peers,
		transport: t,
		votedFor:  -1,
		role:      Follower,
		stopCh:    make(chan struct{}),
	}
}

// ID returns the node's id.
func (n *Node) ID() int { return n.id }

// State returns the current term and whether this node believes it is leader.
func (n *Node) State() (term int, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.role == Leader
}

// Start launches the node's background loops.
func (n *Node) Start() {
	n.mu.Lock()
	n.lastHeartbeat = time.Now()
	n.mu.Unlock()

	n.wg.Add(1)
	go n.run()
}

// Stop halts the node and waits for its goroutines to exit.
func (n *Node) Stop() {
	close(n.stopCh)
	n.wg.Wait()
}

// tickInterval is how often the main loop checks its timers.
const tickInterval = 10 * time.Millisecond

// randomElectionTimeout picks a timeout in [ElectionTimeoutMin, ElectionTimeoutMax).
func randomElectionTimeout() time.Duration {
	spread := int64(ElectionTimeoutMax - ElectionTimeoutMin)
	return ElectionTimeoutMin + time.Duration(rand.Int63n(spread))
}

// run is the main loop. Followers and candidates start an election when no
// heartbeat arrives within a randomized timeout; leaders send heartbeats
// every HeartbeatInterval.
func (n *Node) run() {
	defer n.wg.Done()
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	timeout := randomElectionTimeout()
	var lastBroadcast time.Time

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
		}

		n.mu.Lock()
		isLeader := n.role == Leader
		expired := !isLeader && time.Since(n.lastHeartbeat) >= timeout
		n.mu.Unlock()

		switch {
		case isLeader && time.Since(lastBroadcast) >= HeartbeatInterval:
			lastBroadcast = time.Now()
			n.broadcastHeartbeats()
		case expired:
			// A fresh random timeout each round makes repeated split votes unlikely.
			timeout = randomElectionTimeout()
			n.startElection()
		}
	}
}

// broadcastHeartbeats sends an empty AppendEntries to every peer. This tells
// followers the leader is alive, and tells the leader if it has been deposed.
func (n *Node) broadcastHeartbeats() {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}
	args := AppendEntriesArgs{Term: n.currentTerm, LeaderID: n.id}
	n.mu.Unlock()

	for _, peer := range n.peers {
		go func(peer int) {
			reply, ok := n.transport.AppendEntries(n.id, peer, args)
			if !ok {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			// Someone is in a newer term: a newer leader may exist. Step down.
			if reply.Term > n.currentTerm {
				n.becomeFollower(reply.Term)
			}
		}(peer)
	}
}

// startElection makes this node a candidate in a new term and asks every peer
// for its vote (§5.2). RPCs run in parallel; replies are counted as they arrive.
func (n *Node) startElection() {
	n.mu.Lock()
	n.currentTerm++
	n.role = Candidate
	n.votedFor = n.id // vote for ourselves
	n.lastHeartbeat = time.Now()
	term := n.currentTerm
	lastIndex, lastTerm := n.lastLogInfo()
	n.mu.Unlock()

	args := RequestVoteArgs{
		Term:         term,
		CandidateID:  n.id,
		LastLogIndex: lastIndex,
		LastLogTerm:  lastTerm,
	}
	votes := 1 // our own
	majority := (len(n.peers)+1)/2 + 1

	for _, peer := range n.peers {
		go func(peer int) {
			reply, ok := n.transport.RequestVote(n.id, peer, args)
			if !ok {
				return // lost message: just don't count it
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			if reply.Term > n.currentTerm {
				n.becomeFollower(reply.Term)
				return
			}
			// Ignore late replies from an election we're no longer running:
			// we may have won, lost, or moved to a newer term meanwhile.
			if n.role != Candidate || n.currentTerm != term || !reply.VoteGranted {
				return
			}
			votes++ // safe: guarded by n.mu
			if votes >= majority {
				n.role = Leader
				// Announce the win right away so no one else starts an election.
				// (A goroutine, because broadcastHeartbeats takes n.mu.)
				go n.broadcastHeartbeats()
			}
		}(peer)
	}
}

// becomeFollower moves to a newer term and clears our vote. Any node that sees
// a higher term in any message must do this (§5.1). Caller holds n.mu.
func (n *Node) becomeFollower(term int) {
	n.currentTerm = term
	n.votedFor = -1
	n.role = Follower
}

// lastLogInfo returns the index and term of our last log entry. Indexes are
// 1-based, so an empty log is (0, 0). Caller holds n.mu.
func (n *Node) lastLogInfo() (index, term int) {
	if len(n.log) == 0 {
		return 0, 0
	}
	return len(n.log), n.log[len(n.log)-1].Term
}

// HandleRequestVote is the RequestVote RPC handler (§5.2, §5.4.1).
func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Rule 1: a candidate from an old term can't win anything.
	if args.Term < n.currentTerm {
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}
	// Rule 2: a newer term means our view is stale. Step down and reset our vote.
	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
	}

	// Rule 3: only one vote per term (we may repeat a vote to the same candidate,
	// in case our first reply was lost).
	canVote := n.votedFor == -1 || n.votedFor == args.CandidateID

	// Rule 4: only vote for a candidate whose log is at least as up-to-date as
	// ours: a later last term wins; with equal terms, the longer log wins (§5.4.1).
	myIndex, myTerm := n.lastLogInfo()
	upToDate := args.LastLogTerm > myTerm ||
		(args.LastLogTerm == myTerm && args.LastLogIndex >= myIndex)

	if canVote && upToDate {
		n.votedFor = args.CandidateID
		n.lastHeartbeat = time.Now() // granting a vote resets our election timer
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
	}
	return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
}

// HandleAppendEntries is the AppendEntries RPC handler (§5.3). For now it only
// handles heartbeats; log matching comes in milestone 2.
func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	// A leader from an old term is stale. Reply with our term so it steps down.
	if args.Term < n.currentTerm {
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
	}
	// Otherwise this is the legitimate leader for args.Term. Adopt its term.
	// A candidate in the same term also gives up here: someone else already won.
	// Only a higher term clears our vote; in the same term we already voted
	// (maybe for ourselves) and must not vote again.
	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
	}
	n.role = Follower
	n.lastHeartbeat = time.Now()
	return AppendEntriesReply{Term: n.currentTerm, Success: true}
}
