package raft

import (
	"math/rand"
	"sync"
	"time"
)

// Network is an in-memory Transport for tests and the visualizer. It can
// disconnect nodes, drop messages at random and add latency.
type Network struct {
	mu        sync.Mutex
	nodes     map[int]*Node
	connected map[int]bool
	dropRate  float64 // 0..1, chance each RPC is lost
	maxDelay  time.Duration
}

func NewNetwork() *Network {
	return &Network{nodes: map[int]*Node{}, connected: map[int]bool{}}
}

// Register adds a node to the network, connected.
func (net *Network) Register(n *Node) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.nodes[n.id] = n
	net.connected[n.id] = true
}

// Connect and Disconnect cut a node off from every other node. A disconnected
// node keeps running, which is what makes partitions interesting.
func (net *Network) Connect(id int)    { net.setConnected(id, true) }
func (net *Network) Disconnect(id int) { net.setConnected(id, false) }

// IsConnected reports whether node id is currently connected.
func (net *Network) IsConnected(id int) bool {
	net.mu.Lock()
	defer net.mu.Unlock()
	return net.connected[id]
}

func (net *Network) setConnected(id int, v bool) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.connected[id] = v
}

// SetUnreliable makes the network drop dropRate of messages and delay the
// rest by up to maxDelay.
func (net *Network) SetUnreliable(dropRate float64, maxDelay time.Duration) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.dropRate, net.maxDelay = dropRate, maxDelay
}

// deliver returns the target node if a message from -> to should get through.
func (net *Network) deliver(from, to int) (*Node, bool) {
	net.mu.Lock()
	target, exists := net.nodes[to]
	ok := exists && net.connected[from] && net.connected[to]
	drop, delay := net.dropRate, net.maxDelay
	net.mu.Unlock()

	if !ok || rand.Float64() < drop {
		return nil, false
	}
	if delay > 0 {
		time.Sleep(time.Duration(rand.Int63n(int64(delay))))
	}
	return target, true
}

func (net *Network) RequestVote(from, to int, args RequestVoteArgs) (RequestVoteReply, bool) {
	target, ok := net.deliver(from, to)
	if !ok {
		return RequestVoteReply{}, false
	}
	return target.HandleRequestVote(args), true
}

func (net *Network) AppendEntries(from, to int, args AppendEntriesArgs) (AppendEntriesReply, bool) {
	target, ok := net.deliver(from, to)
	if !ok {
		return AppendEntriesReply{}, false
	}
	return target.HandleAppendEntries(args), true
}
