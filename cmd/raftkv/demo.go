package main

// Safeguards for a public, shared demo (the -demo flag). Every visitor drives
// the same cluster, and the log is never compacted, so the demo has to bound
// its own memory and undo faults that a visitor leaves behind.

import (
	"log"
	"net/http"
	"time"

	"github.com/keshavgoel787/raft-kv/internal/raft"
)

const (
	demoMaxValueBytes  = 256
	demoMaxHeaderBytes = 8 << 10
	demoMaxLogEntries  = 10_000
	demoHealAfter      = 3 * time.Minute
)

// limitBody caps request bodies at max bytes; reading past that fails.
func limitBody(h http.Handler, max int64) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, max)
		h.ServeHTTP(w, r)
	})
}

// healFaults reconnects every node and clears packet loss and latency once
// any fault has lasted `after`, so the next visitor finds a healthy cluster.
func healFaults(net *raft.Network, n int, after, tick time.Duration, done <-chan struct{}) {
	var faultySince time.Time
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-done:
			return
		case <-t.C:
		}
		drop, delay := net.Unreliable()
		faulty := drop > 0 || delay > 0
		for id := range n {
			faulty = faulty || !net.IsConnected(id)
		}
		switch {
		case !faulty:
			faultySince = time.Time{}
		case faultySince.IsZero():
			faultySince = time.Now()
		case time.Since(faultySince) >= after:
			log.Printf("demo: faults left for %v; healing the cluster", after)
			for id := range n {
				net.Connect(id)
			}
			net.SetUnreliable(0, 0)
			faultySince = time.Time{}
		}
	}
}

// watchLog calls onFull once any node's log reaches max entries.
func watchLog(nodes []*raft.Node, max int, tick time.Duration, onFull func(), done <-chan struct{}) {
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		select {
		case <-done:
			return
		case <-t.C:
		}
		for _, node := range nodes {
			if node.Status().LogLength >= max {
				onFull()
				return
			}
		}
	}
}
