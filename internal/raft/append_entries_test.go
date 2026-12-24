package raft

import (
	"slices"
	"testing"
)

// terms builds a log from a list of entry terms, e.g. terms(1, 1, 2).
func terms(ts ...int) []LogEntry {
	log := make([]LogEntry, len(ts))
	for i, t := range ts {
		log[i] = LogEntry{Term: t}
	}
	return log
}

func logTerms(log []LogEntry) []int {
	out := make([]int, len(log))
	for i, e := range log {
		out[i] = e.Term
	}
	return out
}

// Unit tests for the follower side of AppendEntries, one RPC per case.
// The node is in term 3 unless the case says otherwise.
func TestHandleAppendEntries(t *testing.T) {
	tests := []struct {
		name        string
		log         []LogEntry // follower's log before the RPC
		commitIndex int        // follower's commitIndex before the RPC
		args        AppendEntriesArgs
		wantOK      bool
		wantLog     []int // terms of the follower's log after the RPC
		wantCommit  int
	}{
		{
			name:    "heartbeat on empty log",
			args:    AppendEntriesArgs{Term: 3},
			wantOK:  true,
			wantLog: []int{},
		},
		{
			name:    "stale leader is rejected",
			log:     terms(1),
			args:    AppendEntriesArgs{Term: 2, Entries: terms(2)},
			wantOK:  false,
			wantLog: []int{1},
		},
		{
			name:    "append to matching log",
			log:     terms(1, 1),
			args:    AppendEntriesArgs{Term: 3, PrevLogIndex: 2, PrevLogTerm: 1, Entries: terms(3, 3)},
			wantOK:  true,
			wantLog: []int{1, 1, 3, 3},
		},
		{
			name:    "gap: follower is missing entries before PrevLogIndex",
			log:     terms(1),
			args:    AppendEntriesArgs{Term: 3, PrevLogIndex: 3, PrevLogTerm: 2, Entries: terms(3)},
			wantOK:  false,
			wantLog: []int{1},
		},
		{
			name:    "term mismatch at PrevLogIndex",
			log:     terms(1, 2),
			args:    AppendEntriesArgs{Term: 3, PrevLogIndex: 2, PrevLogTerm: 3, Entries: terms(3)},
			wantOK:  false,
			wantLog: []int{1, 2},
		},
		{
			name:    "conflicting suffix is replaced",
			log:     terms(1, 2, 2, 2), // the stale leader's entries from term 2
			args:    AppendEntriesArgs{Term: 3, PrevLogIndex: 1, PrevLogTerm: 1, Entries: terms(3)},
			wantOK:  true,
			wantLog: []int{1, 3},
		},
		{
			name:    "delayed old RPC does not truncate newer entries",
			log:     terms(1, 3, 3),
			args:    AppendEntriesArgs{Term: 3, PrevLogIndex: 1, PrevLogTerm: 1, Entries: terms(3)},
			wantOK:  true,
			wantLog: []int{1, 3, 3},
		},
		{
			name:       "commit index follows leader",
			log:        terms(1, 1, 1),
			args:       AppendEntriesArgs{Term: 3, PrevLogIndex: 3, PrevLogTerm: 1, LeaderCommit: 2},
			wantOK:     true,
			wantLog:    []int{1, 1, 1},
			wantCommit: 2,
		},
		{
			name:       "commit index capped at last entry this RPC verified",
			log:        terms(1, 1, 2, 2), // entries 3-4 may be stale
			args:       AppendEntriesArgs{Term: 3, PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 4},
			wantOK:     true,
			wantLog:    []int{1, 1, 2, 2},
			wantCommit: 2,
		},
		{
			name:        "delayed old RPC does not move commit index backwards",
			log:         terms(1, 1, 1),
			commitIndex: 3,
			args:        AppendEntriesArgs{Term: 3, PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 4},
			wantOK:      true,
			wantLog:     []int{1, 1, 1},
			wantCommit:  3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := NewNode(0, []int{1, 2}, nil, nil)
			n.currentTerm = 3
			n.log = slices.Clone(tt.log)
			n.commitIndex = tt.commitIndex

			reply := n.HandleAppendEntries(tt.args)

			if reply.Success != tt.wantOK {
				t.Errorf("Success = %v, want %v", reply.Success, tt.wantOK)
			}
			if got := logTerms(n.log); !slices.Equal(got, tt.wantLog) {
				t.Errorf("log terms = %v, want %v", got, tt.wantLog)
			}
			if n.commitIndex != tt.wantCommit {
				t.Errorf("commitIndex = %d, want %d", n.commitIndex, tt.wantCommit)
			}
		})
	}
}
