// Package kv is a replicated key-value store built on the raft package.
//
// Every request, reads included, goes through the Raft log: a request
// succeeds only after its entry is committed by a majority and applied here.
// This makes the store linearizable: a client never sees stale data, even
// from an old leader that hasn't noticed it was replaced.
package kv

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"sync"

	"github.com/keshavgoel787/raft-kv/internal/raft"
)

var (
	// ErrNotLeader means this node isn't the leader; try another node.
	ErrNotLeader = errors.New("kv: not the leader")
	// ErrLeadershipLost means our entry was overwritten by a new leader
	// before it committed. The request did not take effect; retry it.
	ErrLeadershipLost = errors.New("kv: leadership lost before commit")
)

// op is one command in the Raft log.
type op struct {
	ID    uint64 `json:"id"` // random, to recognize our own entry when it's applied
	Kind  string `json:"kind"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

const (
	opGet    = "get"
	opPut    = "put"
	opDelete = "delete"
)

// result is what applying one op produced.
type result struct {
	id    uint64
	value string
	found bool
}

// Store is one node's copy of the key-value map.
type Store struct {
	node *raft.Node

	mu      sync.Mutex
	data    map[string]string
	waiters map[int]chan result // log index -> request waiting for it
}

// New creates a store that submits requests to node and applies the
// committed entries that node delivers on applyCh. It runs until applyCh is
// closed or done is closed.
func New(node *raft.Node, applyCh <-chan raft.ApplyMsg, done <-chan struct{}) *Store {
	s := &Store{
		node:    node,
		data:    map[string]string{},
		waiters: map[int]chan result{},
	}
	go s.applyLoop(applyCh, done)
	return s
}

// Get returns the value for key. found is false if the key doesn't exist.
func (s *Store) Get(ctx context.Context, key string) (value string, found bool, err error) {
	r, err := s.submit(ctx, op{Kind: opGet, Key: key})
	return r.value, r.found, err
}

// Put sets key to value.
func (s *Store) Put(ctx context.Context, key, value string) error {
	_, err := s.submit(ctx, op{Kind: opPut, Key: key, Value: value})
	return err
}

// Delete removes key. Deleting a missing key is not an error.
func (s *Store) Delete(ctx context.Context, key string) error {
	_, err := s.submit(ctx, op{Kind: opDelete, Key: key})
	return err
}

// submit appends o to the Raft log and waits until it is applied.
func (s *Store) submit(ctx context.Context, o op) (result, error) {
	o.ID = rand.Uint64() | 1 // never 0: 0 marks entries that aren't requests
	cmd, err := json.Marshal(o)
	if err != nil {
		return result{}, err
	}

	// Hold s.mu across Submit and registering the waiter. Otherwise the entry
	// could commit and be applied in between, and nobody would wake us.
	s.mu.Lock()
	index, _, isLeader := s.node.Submit(cmd)
	if !isLeader {
		s.mu.Unlock()
		return result{}, ErrNotLeader
	}
	ch := make(chan result, 1)
	s.waiters[index] = ch
	s.mu.Unlock()

	select {
	case r := <-ch:
		if r.id != o.ID {
			// A different entry was committed at our index: a new leader
			// overwrote ours. Ours never took effect.
			return result{}, ErrLeadershipLost
		}
		return r, nil
	case <-ctx.Done():
		// Typically: we're a leader cut off from the majority. The entry may
		// still commit later, so the caller can't assume it didn't happen.
		s.mu.Lock()
		delete(s.waiters, index)
		s.mu.Unlock()
		return result{}, ctx.Err()
	}
}

// applyLoop applies committed entries in log order and wakes the request
// waiting on each index, if any.
func (s *Store) applyLoop(applyCh <-chan raft.ApplyMsg, done <-chan struct{}) {
	for {
		var msg raft.ApplyMsg
		select {
		case <-done:
			return
		case m, ok := <-applyCh:
			if !ok {
				return
			}
			msg = m
		}

		// A no-op from a new leader (empty) or anything we can't decode: apply
		// nothing (every node skips it identically). o stays zero, so its ID
		// is 0 and a request waiting at this index learns its entry was lost.
		var o op
		if len(msg.Command) > 0 {
			if err := json.Unmarshal(msg.Command, &o); err != nil {
				o = op{}
			}
		}

		s.mu.Lock()
		r := result{id: o.ID}
		switch o.Kind {
		case opGet:
			r.value, r.found = s.data[o.Key]
		case opPut:
			s.data[o.Key] = o.Value
		case opDelete:
			delete(s.data, o.Key)
		}
		if ch, ok := s.waiters[msg.Index]; ok {
			ch <- r // buffered: never blocks
			delete(s.waiters, msg.Index)
		}
		s.mu.Unlock()
	}
}

// Snapshot returns a copy of the local map, for tests and the visualizer.
// It reads this node's copy directly, so it may lag behind the leader.
func (s *Store) Snapshot() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.data))
	for k, v := range s.data {
		out[k] = v
	}
	return out
}

// Describe renders a log command for display, e.g. "put color=blue". It
// returns "no-op" for a leader's election entry and "?" for anything else.
func Describe(cmd []byte) string {
	if len(cmd) == 0 {
		return "no-op"
	}
	var o op
	if err := json.Unmarshal(cmd, &o); err != nil {
		return "?"
	}
	switch o.Kind {
	case opPut:
		return "put " + o.Key + "=" + o.Value
	case opGet, opDelete:
		return o.Kind + " " + o.Key
	}
	return "?"
}
