package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/keshavgoel787/raft-kv/internal/raft"
)

func TestLimitBody(t *testing.T) {
	echo := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.ReadAll(r.Body); err != nil {
			http.Error(w, "too large", http.StatusRequestEntityTooLarge)
		}
	})
	h := limitBody(echo, 8)
	for body, want := range map[string]int{"12345678": 200, "123456789": 413} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("PUT", "/n/0/keys/k", strings.NewReader(body)))
		if rec.Code != want {
			t.Errorf("body of %d bytes: got %d, want %d", len(body), rec.Code, want)
		}
	}
}

func TestHealFaults(t *testing.T) {
	net := raft.NewNetwork()
	for i := range 3 {
		net.Register(raft.NewNode(i, nil, net, make(chan raft.ApplyMsg)))
	}
	done := make(chan struct{})
	defer close(done)
	go healFaults(net, 3, 100*time.Millisecond, 10*time.Millisecond, done)

	net.Disconnect(1)
	net.SetUnreliable(0.3, 20*time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	if net.IsConnected(1) {
		t.Fatal("healed before the grace period was up")
	}
	time.Sleep(150 * time.Millisecond)
	drop, delay := net.Unreliable()
	if !net.IsConnected(1) || drop != 0 || delay != 0 {
		t.Fatalf("not healed: connected=%v drop=%v delay=%v", net.IsConnected(1), drop, delay)
	}
}

func TestWatchLogCallsOnFull(t *testing.T) {
	net := raft.NewNetwork()
	applyCh := make(chan raft.ApplyMsg, 100)
	node := raft.NewNode(0, nil, net, applyCh)
	net.Register(node)
	node.Start()
	defer node.Stop()

	full := make(chan struct{})
	done := make(chan struct{})
	defer close(done)
	go watchLog([]*raft.Node{node}, 5, 10*time.Millisecond, func() { close(full) }, done)

	for _, isLeader := node.State(); !isLeader; _, isLeader = node.State() {
		time.Sleep(10 * time.Millisecond)
	}
	for i := range 3 { // with the election no-op: 4 entries, under the cap
		node.Submit([]byte{byte('a' + i)})
	}
	select {
	case <-full:
		t.Fatal("onFull called below the cap")
	case <-time.After(100 * time.Millisecond):
	}
	node.Submit([]byte("d"))
	select {
	case <-full:
	case <-time.After(time.Second):
		t.Fatal("onFull not called at the cap")
	}
}
