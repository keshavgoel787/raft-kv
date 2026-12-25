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
	observer  func(Message)
}

// Message describes one RPC attempt, for observers such as the visualizer.
type Message struct {
	From      int    `json:"from"`
	To        int    `json:"to"`
	Kind      string `json:"kind"`      // "vote", "heartbeat" or "append"
	Delivered bool   `json:"delivered"` // false if dropped or partitioned
}

// SetObserver registers f to be called for every RPC attempt. f runs on the
// sender's goroutine, so it must be fast and must not call into a Node.
func (net *Network) SetObserver(f func(Message)) {
	net.mu.Lock()
	defer net.mu.Unlock()
	net.observer = f
}

// Unreliable returns the current drop rate and maximum delay.
func (net *Network) Unreliable() (dropRate float64, maxDelay time.Duration) {
	net.mu.Lock()
	defer net.mu.Unlock()
	return net.dropRate, net.maxDelay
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
func (net *Network) deliver(from, to int, kind string) (*Node, bool) {
	net.mu.Lock()
	target, exists := net.nodes[to]
	ok := exists && net.connected[from] && net.connected[to]
	drop, delay, observer := net.dropRate, net.maxDelay, net.observer
	net.mu.Unlock()

	ok = ok && rand.Float64() >= drop
	if observer != nil {
		observer(Message{From: from, To: to, Kind: kind, Delivered: ok})
	}
	if !ok {
		return nil, false
	}
	if delay > 0 {
		time.Sleep(time.Duration(rand.Int63n(int64(delay))))
	}
	return target, true
}

func (net *Network) RequestVote(from, to int, args RequestVoteArgs) (RequestVoteReply, bool) {
	target, ok := net.deliver(from, to, "vote")
	if !ok {
		return RequestVoteReply{}, false
	}
	return target.HandleRequestVote(args), true
}

func (net *Network) AppendEntries(from, to int, args AppendEntriesArgs) (AppendEntriesReply, bool) {
	kind := "heartbeat"
	if len(args.Entries) > 0 {
		kind = "append"
	}
	target, ok := net.deliver(from, to, kind)
	if !ok {
		return AppendEntriesReply{}, false
	}
	return target.HandleAppendEntries(args), true
}
