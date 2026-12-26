// Command raftkv runs a local Raft key-value cluster in one process: every
// node gets its own HTTP server, and the nodes talk over an in-memory network
// that can be cut per node, to demo failover.
//
//	raftkv -nodes 3 -port 8001 -ui 8000
//
// The UI server (default :8000) serves the visualizer at / and puts the whole
// cluster behind one port: /n/{id}/keys/{key} and /n/{id}/status reach node
// id, and followers redirect to /n/{leader}/..., so the page never crosses
// origins and the demo can be hosted behind a single port.
//
// With -data-dir, each node keeps its term, vote and log in dir/node-N, so
// the cluster picks up where it left off after a restart.
//
// With -demo (for a public deployment) only the UI port is served, request
// sizes are capped, faults heal themselves after a few minutes, and the
// process exits when a log fills up so the platform restarts it fresh.
//
// Node i also listens on port+i and serves:
//
//	GET|PUT|DELETE /keys/{key}   the key-value API (followers redirect to the leader)
//	GET  /status                 this node's Raft state
//	GET  /admin/cluster          every node's state, log tail and the network settings
//	GET  /admin/events           the same, streamed as Server-Sent Events
//	POST /admin/disconnect       cut this node (or ?node=N) off from the others
//	POST /admin/connect          reconnect it
//	POST /admin/network          ?drop=0.2&delay=30ms: packet loss and latency
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/keshavgoel787/raft-kv/internal/kv"
	"github.com/keshavgoel787/raft-kv/internal/raft"
	"github.com/keshavgoel787/raft-kv/internal/viz"
)

func main() {
	n := flag.Int("nodes", 3, "number of nodes in the cluster")
	basePort := flag.Int("port", 8001, "node i listens on port+i")
	uiPort := flag.Int("ui", 8000, "port for the visualizer and single-port API")
	dataDir := flag.String("data-dir", "", "keep each node's state in this directory (default: memory only)")
	demo := flag.Bool("demo", false, "public-demo mode: UI port only, small requests, self-healing (see demo.go)")
	flag.Parse()
	if *n < 1 {
		log.Fatal("-nodes must be at least 1")
	}

	addrOf := func(id int) string { return fmt.Sprintf("http://localhost:%d", *basePort+id) }
	net := raft.NewNetwork()
	done := make(chan struct{})

	nodes := make([]*raft.Node, *n)
	stores := make([]*kv.Store, *n)
	for i := range nodes {
		var peers []int
		for j := 0; j < *n; j++ {
			if j != i {
				peers = append(peers, j)
			}
		}
		applyCh := make(chan raft.ApplyMsg)
		if *dataDir == "" {
			nodes[i] = raft.NewNode(i, peers, net, applyCh)
		} else {
			storage, err := raft.NewFileStorage(filepath.Join(*dataDir, fmt.Sprintf("node-%d", i)))
			if err != nil {
				log.Fatal(err)
			}
			if nodes[i], err = raft.NewNodeWithStorage(i, peers, net, applyCh, storage); err != nil {
				log.Fatal(err)
			}
		}
		net.Register(nodes[i])
		stores[i] = kv.New(nodes[i], applyCh, done)
	}

	vs := viz.New(nodes, net, addrOf, done)

	var servers []*http.Server
	for i := range nodes {
		if *demo {
			break // only the UI port is exposed when hosted
		}
		mux := http.NewServeMux()
		api := kv.Handler(stores[i], nodes[i], addrOf)
		mux.Handle("/keys/", api)
		mux.Handle("/status", api)
		mux.Handle("/admin/", vs.Handler(i))
		servers = append(servers, &http.Server{Addr: fmt.Sprintf(":%d", *basePort+i), Handler: mux})
	}

	// The single-port UI server: page, admin, and every node under /n/{id}/.
	ui := http.NewServeMux()
	ui.Handle("GET /{$}", viz.Page())
	ui.Handle("/admin/", vs.Handler(-1))
	uiAddrOf := func(id int) string { return fmt.Sprintf("/n/%d", id) }
	for i := range nodes {
		prefix := fmt.Sprintf("/n/%d", i)
		ui.Handle(prefix+"/", http.StripPrefix(prefix, kv.Handler(stores[i], nodes[i], uiAddrOf)))
	}
	uiServer := &http.Server{Addr: fmt.Sprintf(":%d", *uiPort), Handler: ui}
	if *demo {
		uiServer.Handler = limitBody(ui, demoMaxValueBytes)
		uiServer.MaxHeaderBytes = demoMaxHeaderBytes
		go healFaults(net, *n, demoHealAfter, time.Second, done)
		go watchLog(nodes, demoMaxLogEntries, time.Second, func() {
			// Nothing compacts the log yet, so start over rather than grow forever.
			log.Printf("demo: a log reached %d entries; exiting so the platform restarts a fresh cluster", demoMaxLogEntries)
			os.Exit(3)
		}, done)
	}
	servers = append(servers, uiServer)

	for _, srv := range servers {
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Fatalf("%s: %v", srv.Addr, err)
			}
		}()
	}
	log.Printf("visualizer: http://localhost:%d", *uiPort)
	for i, node := range nodes {
		node.Start()
		if !*demo {
			log.Printf("node %d listening on %s", i, addrOf(i))
		}
	}
	go logLeaderChanges(nodes)

	// Run until Ctrl-C, then shut down cleanly.
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	log.Print("shutting down")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, srv := range servers {
		srv.Shutdown(ctx)
	}
	for _, node := range nodes {
		node.Stop()
	}
	close(done)
}

// logLeaderChanges prints a line whenever a new leader takes over, so the
// terminal shows failover as it happens.
func logLeaderChanges(nodes []*raft.Node) {
	lastTerm, lastLeader := -1, -1
	for range time.Tick(50 * time.Millisecond) {
		for _, node := range nodes {
			st := node.Status()
			if st.Role == "leader" && (st.Term != lastTerm || st.ID != lastLeader) && st.Term >= lastTerm {
				log.Printf("node %d is leader (term %d)", st.ID, st.Term)
				lastTerm, lastLeader = st.Term, st.ID
			}
		}
	}
}
