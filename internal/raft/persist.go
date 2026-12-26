package raft

import (
	"slices"
	"sync"
)

// PersistentState is what a node must keep across crashes (Figure 2): its
// term, its vote, and its log. Everything else is rebuilt on restart.
type PersistentState struct {
	Term     int
	VotedFor int
	Log      []LogEntry
}

// Storage keeps a node's persistent state. Save must not return until the
// state is durable: the node answers RPCs right after, and a vote or an
// accepted entry that is forgotten in a crash can break safety.
type Storage interface {
	Save(PersistentState) error
	// Load returns the last saved state, or ok=false if nothing was saved yet.
	Load() (state PersistentState, ok bool, err error)
}

// MemoryStorage is a Storage that lives outside the node, so tests can throw
// a node away and build a new one from the same storage, as after a crash.
type MemoryStorage struct {
	mu    sync.Mutex
	state *PersistentState
}

func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

func (m *MemoryStorage) Save(s PersistentState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s.Log = slices.Clone(s.Log) // the node keeps appending to its own slice
	m.state = &s
	return nil
}

func (m *MemoryStorage) Load() (PersistentState, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state == nil {
		return PersistentState{}, false, nil
	}
	s := *m.state
	s.Log = slices.Clone(s.Log)
	return s, true, nil
}
