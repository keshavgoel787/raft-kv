// Command raftbench measures the cluster's write path (kv.Store -> Raft ->
// storage -> apply, no HTTP) and prints Markdown tables for the README.
//
//	raftbench                       # both storages, 1/8/32 clients, 20 failovers
//	raftbench -storage disk -clients 8 -duration 5s
//
// Throughput: each client writes distinct keys back to back for -duration.
// Failover: cut off the leader, then time how long until another node is
// leader and how long until a write commits again.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/keshavgoel787/raft-kv/internal/kv"
	"github.com/keshavgoel787/raft-kv/internal/raft"
)

func main() {
	nodes := flag.Int("nodes", 3, "cluster size")
	storages := flag.String("storage", "memory,disk", "comma-separated: memory, disk")
	clientList := flag.String("clients", "1,8,32", "comma-separated concurrent client counts")
	duration := flag.Duration("duration", 3*time.Second, "how long each throughput run lasts")
	failovers := flag.Int("failovers", 20, "failover trials per storage (0 to skip)")
	flag.Parse()

	var clients []int
	for _, s := range strings.Split(*clientList, ",") {
		c, err := strconv.Atoi(s)
		if err != nil || c < 1 {
			log.Fatalf("bad -clients value %q", s)
		}
		clients = append(clients, c)
	}

	fmt.Printf("Cluster of %d nodes in one process, %v per run.\n\n", *nodes, *duration)
	fmt.Println("| storage | clients | writes/s | p50 latency | p99 latency |")
	fmt.Println("|---|---:|---:|---:|---:|")
	for _, storage := range strings.Split(*storages, ",") {
		for _, c := range clients {
			cl := newCluster(*nodes, storage)
			cl.waitForLeader()
			ops, lat := cl.throughput(c, *duration)
			cl.stop()
			fmt.Printf("| %s | %d | %.0f | %s | %s |\n", storage, c, ops, ms(pct(lat, 50)), ms(pct(lat, 99)))
		}
	}

	if *failovers == 0 {
		return
	}
	fmt.Printf("\nFailover over %d trials (election timeout %v-%v, heartbeat %v):\n\n",
		*failovers, raft.ElectionTimeoutMin, raft.ElectionTimeoutMax, raft.HeartbeatInterval)
	fmt.Println("| storage | new leader p50 | p99 | writes resume p50 | p99 |")
	fmt.Println("|---|---:|---:|---:|---:|")
	for _, storage := range strings.Split(*storages, ",") {
		cl := newCluster(*nodes, storage)
		var elect, resume []time.Duration
		for range *failovers {
			e, r := cl.failover()
			elect, resume = append(elect, e), append(resume, r)
		}
		cl.stop()
		fmt.Printf("| %s | %s | %s | %s | %s |\n", storage,
			ms(pct(elect, 50)), ms(pct(elect, 99)), ms(pct(resume, 50)), ms(pct(resume, 99)))
	}
}

type cluster struct {
	net    *raft.Network
	nodes  []*raft.Node
	stores []*kv.Store
	done   chan struct{}
	dir    string
}

func newCluster(n int, storage string) *cluster {
	c := &cluster{net: raft.NewNetwork(), done: make(chan struct{})}
	if storage == "disk" {
		dir, err := os.MkdirTemp("", "raftbench-")
		if err != nil {
			log.Fatal(err)
		}
		c.dir = dir
	} else if storage != "memory" {
		log.Fatalf("unknown storage %q", storage)
	}
	for i := range n {
		var peers []int
		for j := range n {
			if j != i {
				peers = append(peers, j)
			}
		}
		applyCh := make(chan raft.ApplyMsg)
		node := raft.NewNode(i, peers, c.net, applyCh)
		if c.dir != "" {
			s, err := raft.NewFileStorage(fmt.Sprintf("%s/node-%d", c.dir, i))
			if err != nil {
				log.Fatal(err)
			}
			if node, err = raft.NewNodeWithStorage(i, peers, c.net, applyCh, s); err != nil {
				log.Fatal(err)
			}
		}
		c.net.Register(node)
		c.nodes = append(c.nodes, node)
		c.stores = append(c.stores, kv.New(node, applyCh, c.done))
	}
	for _, node := range c.nodes {
		node.Start()
	}
	return c
}

func (c *cluster) stop() {
	for _, node := range c.nodes {
		node.Stop()
	}
	close(c.done)
	if c.dir != "" {
		os.RemoveAll(c.dir)
	}
}

// leader returns a connected leader in the highest term, or -1.
func (c *cluster) leader() int {
	best, bestTerm := -1, -1
	for i, node := range c.nodes {
		if term, isLeader := node.State(); isLeader && c.net.IsConnected(i) && term > bestTerm {
			best, bestTerm = i, term
		}
	}
	return best
}

func (c *cluster) waitForLeader() int {
	for {
		if l := c.leader(); l >= 0 {
			return l
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// put writes through whichever connected node will take it.
func (c *cluster) put(ctx context.Context, key, value string, hint *int) error {
	for {
		for range c.nodes {
			i := *hint % len(c.nodes)
			if c.net.IsConnected(i) {
				err := c.stores[i].Put(ctx, key, value)
				if err == nil || !errors.Is(err, kv.ErrNotLeader) && !errors.Is(err, kv.ErrLeadershipLost) {
					return err
				}
			}
			*hint++
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond): // no leader right now
		}
	}
}

func (c *cluster) throughput(clients int, d time.Duration) (opsPerSec float64, latencies []time.Duration) {
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := time.Now()
	end := start.Add(d)
	for cl := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			hint := c.leader()
			var mine []time.Duration
			for i := 0; time.Now().Before(end); i++ {
				t := time.Now()
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				err := c.put(ctx, fmt.Sprintf("c%d-%d", cl, i), "value", &hint)
				cancel()
				if err != nil {
					log.Fatalf("client %d write %d: %v", cl, i, err)
				}
				mine = append(mine, time.Since(t))
			}
			mu.Lock()
			latencies = append(latencies, mine...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	return float64(len(latencies)) / time.Since(start).Seconds(), latencies
}

// failover cuts off the current leader and measures how long until another
// node leads and until a write commits, then heals and lets things settle.
func (c *cluster) failover() (elected, resumed time.Duration) {
	old := c.waitForLeader()
	time.Sleep(300 * time.Millisecond) // a steady state, with fresh heartbeats
	start := time.Now()
	c.net.Disconnect(old)

	hint := (old + 1) % len(c.nodes)
	writeDone := make(chan time.Duration, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := c.put(ctx, "failover", "x", &hint); err != nil {
			log.Fatalf("no write after failover: %v", err)
		}
		writeDone <- time.Since(start)
	}()
	for c.leader() < 0 {
		time.Sleep(time.Millisecond)
	}
	elected = time.Since(start)
	resumed = <-writeDone

	c.net.Connect(old)
	time.Sleep(500 * time.Millisecond) // old leader steps down and catches up
	return elected, resumed
}

func pct(ds []time.Duration, p int) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	s := slices.Clone(ds)
	slices.Sort(s)
	return s[min(len(s)-1, len(s)*p/100)]
}

func ms(d time.Duration) string { return fmt.Sprintf("%.1f ms", float64(d.Microseconds())/1000) }
