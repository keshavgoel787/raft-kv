# raft-kv

[![ci](https://github.com/keshavgoel787/raft-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/keshavgoel787/raft-kv/actions/workflows/ci.yml)

A replicated key-value store built on Raft, written from scratch in Go, with a browser visualizer where you can kill nodes and partition the network and watch the cluster recover.

> **Status:** leader election and log replication done. Next: the key-value API.

<!-- GIF of the visualizer goes here -->
<!-- Live demo: link goes here -->

## Why

Raft is how etcd, Consul and CockroachDB keep replicas in agreement. This project implements the algorithm from the [paper](https://raft.github.io/raft.pdf) without a Raft library, then makes it observable.

## Quickstart

```sh
make test   # run the test suite
make race   # tests under the race detector, 3 runs
make run    # start a local 3-node cluster and print who is leader
```

## How it works

| Package | Role |
|---|---|
| `internal/raft` | Raft node: election, log replication, commit (§5 of the paper) |
| `internal/raft/network.go` | In-memory transport that can disconnect nodes, drop packets and add delay |
| `internal/kv` | Key-value state machine applied from committed log entries |
| `web/` | Visualizer: cluster state over WebSocket, buttons to inject faults |

<!-- Architecture diagram goes here -->

## Roadmap

- [x] **1. Leader election**: randomized timeouts, RequestVote, heartbeats. Passes `TestInitialElection`, `TestReElection`, `TestElectionUnderPacketLoss` (20 runs under `-race`).
- [x] **2. Log replication**: AppendEntries consistency check, conflict repair, commit index (current-term rule, §5.4.2), follower catch-up. Every test checks that no two nodes ever apply different commands at the same index.
- [ ] **3. Key-value API**: Get/Put/Delete over HTTP, linearizable reads through the leader.
- [ ] **4. Visualizer**: live node roles, terms and logs; kill, partition and lossy-network controls.
- [ ] **5. Persistence and benchmarks**: durable state on disk, ops/sec and failover time.

## Results

<!-- Benchmarks: throughput, failover latency -->

## License

MIT
