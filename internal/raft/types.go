// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout, 2014).
// Section numbers in comments refer to the extended paper: https://raft.github.io/raft.pdf
package raft

// Role is a node's current role in the cluster.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "unknown"
}

// LogEntry is one command in the replicated log.
type LogEntry struct {
	Term    int
	Command []byte
}

// ApplyMsg tells the application that the entry at Index is committed and
// should be applied to its state machine. Every node sends these in index order.
// Command is empty for the no-op entries leaders append on election; the
// application should skip those (but note that its own entry was not at Index).
type ApplyMsg struct {
	Index   int
	Command []byte
}

// RequestVoteArgs is sent by candidates to gather votes (§5.2).
type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntriesArgs is sent by the leader to replicate entries; an empty
// Entries slice is a heartbeat (§5.3).
type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

// Transport sends RPCs to peers. ok is false when the message was lost
// (peer down or network partitioned); callers must treat that like a timeout.
type Transport interface {
	RequestVote(from, to int, args RequestVoteArgs) (reply RequestVoteReply, ok bool)
	AppendEntries(from, to int, args AppendEntriesArgs) (reply AppendEntriesReply, ok bool)
}
