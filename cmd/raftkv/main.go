// Command raftkv runs a local Raft key-value cluster in one process: every
// node gets its own HTTP server, and the nodes talk over an in-memory network
// that can be cut per node, to demo failover.
//
//	raftkv -nodes 3 -port 8001
//
// Node i listens on port+i and serves:
//
//	GET|PUT|DELETE /keys/{key}   the key-value API (followers redirect to the leader)
//	GET  /status                 this node's Raft state
//	GET  /admin/cluster          every node's state, plus whether it is connected
//	POST /admin/disconnect       cut this node off from the others
//	POST /admin/connect          reconnect it
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/keshavgoel787/raft-kv/internal/kv"
	"github.com/keshavgoel787/raft-kv/internal/raft"
)

// nodeView is one entry in GET /admin/cluster.
type nodeView struct {
	raft.Status
	Connected bool   `json:"connected"`
	Addr      string `json:"addr"`
}

func main() {
	n := flag.Int("nodes", 3, "number of nodes in the cluster")
	basePort := flag.Int("port", 8001, "node i listens on port+i")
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
		nodes[i] = raft.NewNode(i, peers, net, applyCh)
		net.Register(nodes[i])
		stores[i] = kv.New(nodes[i], applyCh, done)
	}

	cluster := func(w http.ResponseWriter, r *http.Request) {
		views := make([]nodeView, len(nodes))
		for i, node := range nodes {
			views[i] = nodeView{Status: node.Status(), Connected: net.IsConnected(i), Addr: addrOf(i)}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(views)
	}

	servers := make([]*http.Server, *n)
	for i := range nodes {
		mux := http.NewServeMux()
		mux.Handle("/", kv.Handler(stores[i], nodes[i], addrOf))
		mux.HandleFunc("GET /admin/cluster", cluster)
		mux.HandleFunc("POST /admin/disconnect", func(w http.ResponseWriter, r *http.Request) {
			net.Disconnect(i)
			log.Printf("node %d disconnected", i)
			w.WriteHeader(http.StatusNoContent)
		})
		mux.HandleFunc("POST /admin/connect", func(w http.ResponseWriter, r *http.Request) {
			net.Connect(i)
			log.Printf("node %d reconnected", i)
			w.WriteHeader(http.StatusNoContent)
		})
		servers[i] = &http.Server{Addr: fmt.Sprintf(":%d", *basePort+i), Handler: mux}
	}

	for i, node := range nodes {
		node.Start()
		go func() {
			if err := servers[i].ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Fatalf("node %d: %v", i, err)
			}
		}()
		log.Printf("node %d listening on %s", i, addrOf(i))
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
