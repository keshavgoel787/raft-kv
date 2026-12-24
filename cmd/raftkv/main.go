// Command raftkv runs a local Raft cluster. For now it starts nodes on the
// in-memory network and prints who is leader; the HTTP API and the visualizer
// come in later milestones.
package main

import (
	"flag"
	"fmt"
	"time"

	"github.com/keshavgoel787/raft-kv/internal/raft"
)

func main() {
	n := flag.Int("nodes", 3, "number of nodes in the cluster")
	flag.Parse()

	net := raft.NewNetwork()
	nodes := make([]*raft.Node, *n)
	for i := range nodes {
		var peers []int
		for j := 0; j < *n; j++ {
			if j != i {
				peers = append(peers, j)
			}
		}
		nodes[i] = raft.NewNode(i, peers, net, nil)
		net.Register(nodes[i])
		nodes[i].Start()
	}

	for range 10 {
		time.Sleep(500 * time.Millisecond)
		for _, node := range nodes {
			term, leader := node.State()
			fmt.Printf("node %d term=%d leader=%v  ", node.ID(), term, leader)
		}
		fmt.Println()
	}
	for _, node := range nodes {
		node.Stop()
	}
}
