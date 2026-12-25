# raft-kv

[![ci](https://github.com/keshavgoel787/raft-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/keshavgoel787/raft-kv/actions/workflows/ci.yml)

A replicated key-value store built on Raft, written from scratch in Go, with a browser visualizer where you can kill nodes and partition the network and watch the cluster recover.

> **Status:** leader election, log replication and the HTTP key-value API done. Next: the browser visualizer.

<!-- GIF of the visualizer goes here -->
<!-- Live demo: link goes here -->

## Why

Raft is how etcd, Consul and CockroachDB keep replicas in agreement. This project implements the algorithm from the [paper](https://raft.github.io/raft.pdf) without a Raft library, then makes it observable.

## Quickstart

```sh
make test   # run the test suite
make race   # tests under the race detector, 3 runs
make run    # start a 3-node cluster on ports 8001-8003
```

### Try failover

```sh
curl -L -X PUT -d blue localhost:8001/keys/color    # any node works; followers 307 to the leader
curl -L localhost:8001/keys/color                    # blue
curl localhost:8001/admin/cluster                    # who is leader, terms, commit index

curl -X POST localhost:8002/admin/disconnect         # cut off the leader (say it's node 1)
# the terminal logs: node 2 is leader (term 2)
curl localhost:8002/keys/color                       # 504: a cut-off leader can't serve reads
curl -L -X PUT -d green localhost:8001/keys/color    # the majority keeps working
curl -X POST localhost:8002/admin/connect            # node 1 rejoins and catches up
curl -L localhost:8002/keys/color                    # green
```

| Endpoint | |
|---|---|
| `GET` / `PUT` / `DELETE /keys/{key}` | Key-value API. `PUT` body is the value. Followers answer `307` to the leader. |
| `GET /status` | This node's term, role, leader, log length and commit index |
| `GET /admin/cluster` | All nodes' status and whether each is connected |
| `POST /admin/disconnect`, `/admin/connect` | Cut this node off from the others, or reconnect it |

Errors are explicit about what happened: `503` means the request did not take effect (no leader yet, or a new leader overwrote it) and is safe to retry; `504` means it timed out and *may* still take effect.

## How it works

| Package | Role |
|---|---|
| `internal/raft` | Raft node: election, log replication, commit (§5 of the paper) |
| `internal/raft/network.go` | In-memory transport that can disconnect nodes, drop packets and add delay |
| `internal/kv` | Key-value state machine and HTTP API. Every request, reads included, goes through the log, so reads are linearizable |
| `cmd/raftkv` | Runs a local cluster: one HTTP server per node plus fault-injection endpoints |
| `web/` | Visualizer: cluster state over WebSocket, buttons to inject faults |

<!-- Architecture diagram goes here -->

## Roadmap

- [x] **1. Leader election**: randomized timeouts, RequestVote, heartbeats. Passes `TestInitialElection`, `TestReElection`, `TestElectionUnderPacketLoss` (20 runs under `-race`).
- [x] **2. Log replication**: AppendEntries consistency check, conflict repair, commit index (current-term rule, §5.4.2), election no-op (§8), follower catch-up. Every test checks that no two nodes ever apply different commands at the same index.
- [x] **3. Key-value API**: Get/Put/Delete over HTTP, leader redirects, linearizable reads through the log.
- [ ] **4. Visualizer**: live node roles, terms and logs; kill, partition and lossy-network controls.
- [ ] **5. Persistence and benchmarks**: durable state on disk, ops/sec and failover time.

## Results

<!-- Benchmarks: throughput, failover latency -->

## License

MIT
