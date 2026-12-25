// Package viz serves the cluster's admin API and streams its state to the
// browser visualizer.
//
// One goroutine builds a Frame (every node's state, plus the RPCs sent since
// the last frame) every FrameInterval and fans it out to every connected
// browser over Server-Sent Events.
package viz

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/keshavgoel787/raft-kv/internal/kv"
	"github.com/keshavgoel787/raft-kv/internal/raft"
)

// FrameInterval is how often a new frame is sent to browsers.
const FrameInterval = 100 * time.Millisecond

// logTailLen is how many recent log entries each frame carries per node.
const logTailLen = 20

// maxBufferedMessages caps the RPCs kept between frames, so a burst (or no
// frame builder running) can't grow memory without bound.
const maxBufferedMessages = 1000

// Frame is one snapshot of the cluster, sent as one SSE event.
type Frame struct {
	Nodes    []NodeView     `json:"nodes"`
	Messages []raft.Message `json:"messages"` // RPCs since the previous frame
	Network  NetworkView    `json:"network"`
}

// NodeView is one node's state in a Frame.
type NodeView struct {
	raft.Status
	Connected bool        `json:"connected"`
	Addr      string      `json:"addr"`
	Log       []EntryView `json:"log"`
}

// EntryView is one log entry in a Frame.
type EntryView struct {
	Index     int    `json:"index"`
	Term      int    `json:"term"`
	Committed bool   `json:"committed"`
	Command   string `json:"command"` // e.g. "put color=blue", or "no-op"
}

// NetworkView is the network's fault settings.
type NetworkView struct {
	DropRate   float64 `json:"dropRate"`
	MaxDelayMs int64   `json:"maxDelayMs"`
}

// Server owns the cluster's admin endpoints and the frame stream.
type Server struct {
	nodes  []*raft.Node
	net    *raft.Network
	addrOf func(id int) string

	mu       sync.Mutex
	messages []raft.Message           // since the last frame
	subs     map[chan []byte]struct{} // one per connected browser
}

// New creates a Server and starts building frames until done is closed. It
// installs itself as net's message observer.
func New(nodes []*raft.Node, net *raft.Network, addrOf func(id int) string, done <-chan struct{}) *Server {
	s := &Server{nodes: nodes, net: net, addrOf: addrOf, subs: map[chan []byte]struct{}{}}
	net.SetObserver(s.record)
	go s.broadcastLoop(done)
	return s
}

// record buffers one RPC for the next frame. It runs on Raft's goroutines, so
// it only appends under a short lock.
func (s *Server) record(m raft.Message) {
	s.mu.Lock()
	if len(s.messages) < maxBufferedMessages {
		s.messages = append(s.messages, m)
	}
	s.mu.Unlock()
}

// Snapshot builds a Frame from the current state and drains the RPC buffer.
func (s *Server) Snapshot() Frame {
	s.mu.Lock()
	msgs := s.messages
	s.messages = nil
	s.mu.Unlock()
	if msgs == nil {
		msgs = []raft.Message{}
	}

	f := Frame{Nodes: make([]NodeView, len(s.nodes)), Messages: msgs}
	for i, node := range s.nodes {
		tail := node.LogTail(logTailLen)
		entries := make([]EntryView, len(tail))
		for j, e := range tail {
			entries[j] = EntryView{Index: e.Index, Term: e.Term, Committed: e.Committed, Command: kv.Describe(e.Command)}
		}
		f.Nodes[i] = NodeView{Status: node.Status(), Connected: s.net.IsConnected(i), Addr: s.addrOf(i), Log: entries}
	}
	drop, delay := s.net.Unreliable()
	f.Network = NetworkView{DropRate: drop, MaxDelayMs: delay.Milliseconds()}
	return f
}

// broadcastLoop sends a frame to every subscriber each FrameInterval. A slow
// browser misses frames rather than slowing the others down.
func (s *Server) broadcastLoop(done <-chan struct{}) {
	ticker := time.NewTicker(FrameInterval)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
		}
		s.mu.Lock()
		idle := len(s.subs) == 0
		s.mu.Unlock()
		if idle {
			s.mu.Lock()
			s.messages = nil // nobody watching: don't let RPCs pile up
			s.mu.Unlock()
			continue
		}

		data, err := json.Marshal(s.Snapshot())
		if err != nil {
			continue
		}
		s.mu.Lock()
		for ch := range s.subs {
			select {
			case ch <- data:
			default: // subscriber is behind; drop this frame for it
			}
		}
		s.mu.Unlock()
	}
}

//go:embed index.html
var indexHTML []byte

// Page serves the visualizer page.
func Page() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(indexHTML)
	})
}

// Handler returns the admin routes for the HTTP server of node self (pass -1
// for a server that isn't a node, which then requires ?node=N):
//
//	GET  /admin/cluster              current Frame as JSON
//	GET  /admin/events               Frames as Server-Sent Events
//	POST /admin/disconnect[?node=N]  cut node N (default: self) off
//	POST /admin/connect[?node=N]     reconnect it
//	POST /admin/network?drop=0.2&delay=30ms   set packet loss and latency
func (s *Server) Handler(self int) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /admin/cluster", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(s.Snapshot())
	})
	mux.HandleFunc("GET /admin/events", s.events)
	mux.HandleFunc("POST /admin/disconnect", s.setConnected(self, false))
	mux.HandleFunc("POST /admin/connect", s.setConnected(self, true))
	mux.HandleFunc("POST /admin/network", s.setNetwork)
	return mux
}

func (s *Server) setConnected(self int, connected bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := self
		if q := r.URL.Query().Get("node"); q != "" {
			n, err := strconv.Atoi(q)
			if err != nil {
				n = -1
			}
			id = n
		}
		if id < 0 || id >= len(s.nodes) {
			http.Error(w, "node must be a node id", http.StatusBadRequest)
			return
		}
		if connected {
			s.net.Connect(id)
		} else {
			s.net.Disconnect(id)
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s *Server) setNetwork(w http.ResponseWriter, r *http.Request) {
	drop, err := strconv.ParseFloat(r.URL.Query().Get("drop"), 64)
	if err != nil || drop < 0 || drop > 1 {
		http.Error(w, "drop must be a number from 0 to 1", http.StatusBadRequest)
		return
	}
	delay, err := time.ParseDuration(r.URL.Query().Get("delay"))
	if err != nil || delay < 0 || delay > time.Second {
		http.Error(w, "delay must be a duration from 0 to 1s, e.g. 30ms", http.StatusBadRequest)
		return
	}
	s.net.SetUnreliable(drop, delay)
	w.WriteHeader(http.StatusNoContent)
}

// events streams Frames to one browser until it disconnects.
func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")

	ch := make(chan []byte, 4)
	s.mu.Lock()
	s.subs[ch] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.subs, ch)
		s.mu.Unlock()
	}()

	for {
		select {
		case <-r.Context().Done():
			return
		case data := <-ch:
			if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}
