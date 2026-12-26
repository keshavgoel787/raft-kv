package raft

import (
	"fmt"
	"math/rand"
	"slices"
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

	// Persistent state (§5, Figure 2): saved to storage before any change
	// to it becomes visible to another node or a client.
	storage     Storage // nil: nothing survives a restart
	currentTerm int
	votedFor    int // -1 when no vote cast this term
	log         []LogEntry

	// Volatile state.
	role            Role
	leaderID        int // who we believe leads currentTerm; -1 if unknown
	lastHeartbeat   time.Time
	electionTimeout time.Duration // current randomized timeout; set by run
	commitIndex     int           // highest log index known to be committed
	lastApplied     int           // highest log index sent on applyCh

	// Leader-only state, reset on every election win (§5.3).
	nextIndex  map[int]int // per peer: index of the next entry to send
	matchIndex map[int]int // per peer: highest index known to be replicated there

	applyCh chan<- ApplyMsg // committed entries go here; may be nil

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewNode creates a stopped node. Call Start to begin participating.
// Committed entries are sent on applyCh, in order; pass nil to discard them.
func NewNode(id int, peers []int, t Transport, applyCh chan<- ApplyMsg) *Node {
	return &Node{
		id:        id,
		peers:     peers,
		transport: t,
		votedFor:  -1,
		leaderID:  -1,
		role:      Follower,
		applyCh:   applyCh,
		stopCh:    make(chan struct{}),
	}
}

// NewNodeWithStorage is NewNode for a node whose term, vote and log survive
// restarts: it resumes from whatever storage last saved. commitIndex starts
// at 0 again, so a restarted node re-applies its log from index 1 once the
// leader tells it what is committed.
func NewNodeWithStorage(id int, peers []int, t Transport, applyCh chan<- ApplyMsg, storage Storage) (*Node, error) {
	n := NewNode(id, peers, t, applyCh)
	n.storage = storage
	state, ok, err := storage.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: node %d: loading state: %w", id, err)
	}
	if ok {
		n.currentTerm, n.votedFor, n.log = state.Term, state.VotedFor, state.Log
	}
	return n, nil
}

// Submit asks the node to replicate cmd. If this node is not the leader it
// returns isLeader=false and the caller should try another node. Otherwise it
// returns the index and term the entry will have if it commits. Submit does
// not wait: watch applyCh for that index to learn when it commits.
//
// cmd must be non-empty: empty commands are reserved for the no-op entries
// leaders append on election.
func (n *Node) Submit(cmd []byte) (index, term int, isLeader bool) {
	if len(cmd) == 0 {
		panic("raft: Submit with an empty command")
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader {
		return -1, n.currentTerm, false
	}
	n.log = append(n.log, LogEntry{Term: n.currentTerm, Command: cmd})
	n.persist()
	n.advanceCommitIndex() // a single-node cluster commits it right away
	return len(n.log), n.currentTerm, true
}

// ID returns the node's id.
func (n *Node) ID() int { return n.id }

// State returns the current term and whether this node believes it is leader.
func (n *Node) State() (term int, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.role == Leader
}

// Status is a snapshot of a node's state, for the HTTP API and the visualizer.
type Status struct {
	ID          int    `json:"id"`
	Term        int    `json:"term"`
	Role        string `json:"role"`
	LeaderID    int    `json:"leader"` // -1 if unknown
	LogLength   int    `json:"logLength"`
	CommitIndex int    `json:"commitIndex"`

	// Election timer, for drawing: how long since we last heard from a leader
	// (or granted a vote), and how long we wait before starting an election.
	HeartbeatAgeMs    int64 `json:"heartbeatAgeMs"`
	ElectionTimeoutMs int64 `json:"electionTimeoutMs"`
}

// EntryView is one log entry as seen from outside, for the visualizer.
type EntryView struct {
	Index     int    `json:"index"`
	Term      int    `json:"term"`
	Committed bool   `json:"committed"`
	Command   []byte `json:"-"` // empty for a leader's no-op
}

// LogTail returns up to the last k log entries, oldest first.
func (n *Node) LogTail(k int) []EntryView {
	n.mu.Lock()
	defer n.mu.Unlock()
	start := max(0, len(n.log)-k)
	out := make([]EntryView, 0, len(n.log)-start)
	for i := start; i < len(n.log); i++ {
		out = append(out, EntryView{
			Index:     i + 1,
			Term:      n.log[i].Term,
			Committed: i+1 <= n.commitIndex,
			Command:   n.log[i].Command,
		})
	}
	return out
}

// Status returns a snapshot of the node's state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:          n.id,
		Term:        n.currentTerm,
		Role:        n.role.String(),
		LeaderID:    n.leaderID,
		LogLength:   len(n.log),
		CommitIndex: n.commitIndex,

		HeartbeatAgeMs:    time.Since(n.lastHeartbeat).Milliseconds(),
		ElectionTimeoutMs: n.electionTimeout.Milliseconds(),
	}
}

// Start launches the node's background loops.
func (n *Node) Start() {
	n.mu.Lock()
	n.lastHeartbeat = time.Now()
	n.mu.Unlock()

	n.wg.Add(2)
	go n.run()
	go n.applyLoop()
}

// applyLoop sends committed entries to applyCh, in index order.
func (n *Node) applyLoop() {
	defer n.wg.Done()
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
		}

		// Grab the newly committed entries under the lock...
		n.mu.Lock()
		var msgs []ApplyMsg
		for n.lastApplied < n.commitIndex {
			n.lastApplied++
			msgs = append(msgs, ApplyMsg{Index: n.lastApplied, Command: n.log[n.lastApplied-1].Command})
		}
		n.mu.Unlock()

		// ...then send them without it, so a slow reader can't stall the node.
		for _, msg := range msgs {
			if n.applyCh == nil {
				continue
			}
			select {
			case n.applyCh <- msg:
			case <-n.stopCh:
				return
			}
		}
	}
}

// Stop halts the node and waits for its goroutines to exit. Calling it
// again does nothing.
func (n *Node) Stop() {
	n.stopOnce.Do(func() { close(n.stopCh) })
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
	n.mu.Lock()
	n.electionTimeout = randomElectionTimeout()
	n.mu.Unlock()
	var lastBroadcast time.Time

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
		}

		n.mu.Lock()
		isLeader := n.role == Leader
		expired := !isLeader && time.Since(n.lastHeartbeat) >= n.electionTimeout
		if expired {
			// A fresh random timeout each round makes repeated split votes unlikely.
			n.electionTimeout = randomElectionTimeout()
		}
		n.mu.Unlock()

		switch {
		case isLeader && time.Since(lastBroadcast) >= HeartbeatInterval:
			lastBroadcast = time.Now()
			n.broadcastAppendEntries()
		case expired:
			n.startElection()
		}
	}
}

// becomeLeader takes over after winning an election. The leader starts out
// optimistic: it assumes every follower's log matches its own, and backs up
// on rejection (§5.3). Caller holds n.mu.
func (n *Node) becomeLeader() {
	n.role = Leader
	n.leaderID = n.id
	n.nextIndex = map[int]int{}
	n.matchIndex = map[int]int{}
	for _, peer := range n.peers {
		n.nextIndex[peer] = len(n.log) + 1
		n.matchIndex[peer] = 0
	}
	// Append a no-op in our own term (§8). The commit rule (§5.4.2) only lets
	// us commit entries from our term, so without this, entries left over from
	// earlier terms would stay uncommitted until some client happened to write.
	n.log = append(n.log, LogEntry{Term: n.currentTerm})
	n.persist()
	n.advanceCommitIndex() // a single-node cluster commits it right away
}

// broadcastAppendEntries sends each peer the entries it is missing (an empty
// list is a heartbeat). This replicates the log, tells followers the leader
// is alive, and tells the leader if it has been deposed.
func (n *Node) broadcastAppendEntries() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader {
		return
	}
	for _, peer := range n.peers {
		next := n.nextIndex[peer]
		prevIndex := next - 1
		prevTerm := 0
		if prevIndex > 0 {
			prevTerm = n.log[prevIndex-1].Term
		}
		args := AppendEntriesArgs{
			Term:         n.currentTerm,
			LeaderID:     n.id,
			PrevLogIndex: prevIndex,
			PrevLogTerm:  prevTerm,
			// Copy: if we later step down and our log is overwritten, this
			// in-flight RPC must not see the change.
			Entries:      slices.Clone(n.log[prevIndex:]),
			LeaderCommit: n.commitIndex,
		}
		go n.sendAppendEntries(peer, args)
	}
}

// sendAppendEntries sends one AppendEntries and handles the reply.
func (n *Node) sendAppendEntries(peer int, args AppendEntriesArgs) {
	reply, ok := n.transport.AppendEntries(n.id, peer, args)
	if !ok {
		return // lost: the next heartbeat retries
	}
	n.mu.Lock()
	defer n.mu.Unlock()

	// Someone is in a newer term: a newer leader may exist. Step down.
	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term)
		return
	}
	// Ignore replies to RPCs from a term in which we were leader but no longer are.
	if n.role != Leader || n.currentTerm != args.Term {
		return
	}

	if reply.Success {
		// The follower now matches us up to the last entry we sent. Use max:
		// replies can arrive out of order, and progress never goes backwards.
		match := args.PrevLogIndex + len(args.Entries)
		n.matchIndex[peer] = max(n.matchIndex[peer], match)
		n.nextIndex[peer] = n.matchIndex[peer] + 1
		n.advanceCommitIndex()
		return
	}
	// Rejected: the follower's log doesn't match at PrevLogIndex. Back up one
	// entry and try again on the next round. Computed from args, not from the
	// current nextIndex, so duplicate rejections don't back up twice.
	n.nextIndex[peer] = max(1, min(n.nextIndex[peer], args.PrevLogIndex))
}

// advanceCommitIndex commits the highest index stored on a majority (§5.3),
// but only if that entry is from the current term (§5.4.2, Figure 8): an old
// entry on a majority can still be overwritten by a future leader. Committing
// a current-term entry commits everything before it too. Caller holds n.mu.
func (n *Node) advanceCommitIndex() {
	majority := (len(n.peers)+1)/2 + 1
	for index := len(n.log); index > n.commitIndex; index-- {
		if n.log[index-1].Term != n.currentTerm {
			break // older terms below: can't commit them directly
		}
		count := 1 // the leader has it
		for _, peer := range n.peers {
			if n.matchIndex[peer] >= index {
				count++
			}
		}
		if count >= majority {
			n.commitIndex = index
			return
		}
	}
}

// startElection makes this node a candidate in a new term and asks every peer
// for its vote (§5.2). RPCs run in parallel; replies are counted as they arrive.
func (n *Node) startElection() {
	n.mu.Lock()
	n.currentTerm++
	n.role = Candidate
	n.votedFor = n.id // vote for ourselves
	n.leaderID = -1   // the old leader is presumed dead
	n.lastHeartbeat = time.Now()
	n.persist() // before asking for votes: the new term and our vote must stick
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
	if votes >= majority {
		// A one-node cluster: our own vote wins, and no reply will ever arrive
		// to trigger the check below.
		n.mu.Lock()
		if n.role == Candidate && n.currentTerm == term {
			n.becomeLeader()
		}
		n.mu.Unlock()
		return
	}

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
				n.becomeLeader()
				// Announce the win right away so no one else starts an election.
				// (A goroutine, because broadcastAppendEntries takes n.mu.)
				go n.broadcastAppendEntries()
			}
		}(peer)
	}
}

// becomeFollower moves to a newer term and clears our vote. Any node that sees
// a higher term in any message must do this (§5.1). Caller holds n.mu.
func (n *Node) becomeFollower(term int) {
	if n.role == Leader {
		// A leader never touches lastHeartbeat, so it is stale by now. Without a
		// reset, a deposed leader would start an election on its very next tick
		// and force the real leader to step down for nothing.
		n.lastHeartbeat = time.Now()
	}
	n.currentTerm = term
	n.votedFor = -1
	n.role = Follower
	n.leaderID = -1 // a new term: we don't know its leader yet
	n.persist()
}

// persist saves the term, vote and log. Caller holds n.mu, and calls it after
// changing any of them and before anyone can observe the change. If the
// state can't be saved the node must not go on: a forgotten vote or entry
// can elect two leaders or lose a committed write, while a stopped node is
// just a crash, which Raft handles.
func (n *Node) persist() {
	if n.storage == nil {
		return
	}
	if err := n.storage.Save(PersistentState{Term: n.currentTerm, VotedFor: n.votedFor, Log: n.log}); err != nil {
		panic(fmt.Sprintf("raft: node %d: saving state: %v", n.id, err))
	}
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
		n.persist()                  // before the reply leaves
		return RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
	}
	return RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
}

// HandleAppendEntries is the AppendEntries RPC handler (§5.3): heartbeats,
// log replication and commit propagation.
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
	n.leaderID = args.LeaderID
	n.lastHeartbeat = time.Now()

	// 1. Consistency check: we must have the entry the leader's new entries
	// follow, with the same term. If not, the leader will retry further back.
	if args.PrevLogIndex > len(n.log) {
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
	}
	if args.PrevLogIndex > 0 && n.log[args.PrevLogIndex-1].Term != args.PrevLogTerm {
		return AppendEntriesReply{Term: n.currentTerm, Success: false}
	}

	// 2. Append, deleting our entries only where they actually conflict. If
	// every entry already matches, keep everything: this RPC may be an old,
	// delayed one, and truncating would throw away newer entries we already have.
	for i, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + i
		if index <= len(n.log) {
			if n.log[index-1].Term == entry.Term {
				continue // already have it
			}
			n.log = n.log[:index-1] // conflict: drop it and everything after
		}
		n.log = append(n.log, args.Entries[i:]...)
		n.persist() // before we tell the leader we have them
		break
	}

	// 3. Learn what the leader has committed, but never beyond the last entry
	// this RPC proved we share with the leader, and never backwards (a delayed
	// RPC can carry a small PrevLogIndex after we've committed further).
	lastNew := args.PrevLogIndex + len(args.Entries)
	if c := min(args.LeaderCommit, lastNew); c > n.commitIndex {
		n.commitIndex = c
	}
	return AppendEntriesReply{Term: n.currentTerm, Success: true}
}
