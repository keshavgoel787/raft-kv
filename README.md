# raft-kv

[![ci](https://github.com/keshavgoel787/raft-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/keshavgoel787/raft-kv/actions/workflows/ci.yml)

A replicated key-value store built on Raft, written from scratch in Go, with a browser visualizer where you can kill nodes and partition the network and watch the cluster recover.

> **Status:** leader election, log replication, the HTTP key-value API and the visualizer done. Next: persistence and benchmarks.

![The visualizer: the leader N1 is cut off, N2 wins term 2, a write through N0 is redirected to N2 and commits on the majority, then N1 rejoins, steps down and catches up.](docs/demo.gif)

*The leader is cut off, a follower wins the next term, a write commits on the remaining majority, and the old leader rejoins and catches up. Recorded from the real binary by [`scripts/demo/record.sh`](scripts/demo/record.sh).*

<!-- Live demo: link goes here -->

## Why

Raft is how etcd, Consul and CockroachDB keep replicas in agreement. This project implements the algorithm from the [paper](https://raft.github.io/raft.pdf) without a Raft library, then makes it observable.

## Quickstart

```sh
make test   # run the test suite
make race   # tests under the race detector, 3 runs
make run    # start a 3-node cluster; open http://localhost:8000 for the visualizer
            # state is kept in .data/, so Ctrl-C and run again picks up where it left off
make clean-data
make bench  # throughput, latency and failover tables (about a minute)
make gif    # re-record docs/demo.gif (needs node, ffmpeg and Chrome)
```

### The visualizer

Open **http://localhost:8000** while `make run` is going. Each node is a circle colored by role, with a ring that drains as its election timer runs down. Heartbeats, log entries and vote requests fly between nodes; dropped ones stop halfway with a ✕. Below, every node's log is lined up by index, so you can watch a cut-off node fall behind and get repaired when it returns.

Try: **Cut off the leader** and watch a follower's ring run out and win the next term; write a key while a node is cut off; raise packet loss to 30% and watch elections get messier but never produce two leaders in one term.

The UI server also puts the whole cluster behind one port: `localhost:8000/n/{id}/keys/{key}` reaches node `id`, and followers redirect to `/n/{leader}/...`.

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
| `GET /admin/cluster` | All nodes' state, last 20 log entries and the network settings |
| `GET /admin/events` | The same, streamed every 100 ms as Server-Sent Events, plus every RPC sent (delivered or dropped) |
| `POST /admin/disconnect`, `/admin/connect` | Cut this node (or `?node=N`) off from the others, or reconnect it |
| `POST /admin/network?drop=0.2&delay=30ms` | Packet loss (0 to 1) and random latency (up to 1s) |

Errors are explicit about what happened: `503` means the request did not take effect (no leader yet, or a new leader overwrote it) and is safe to retry; `504` means it timed out and *may* still take effect.

## How it works

| Package | Role |
|---|---|
| `internal/raft` | Raft node: election, log replication, commit (§5 of the paper) |
| `internal/raft/network.go` | In-memory transport that can disconnect nodes, drop packets and add delay |
| `internal/kv` | Key-value state machine and HTTP API. Every request, reads included, goes through the log, so reads are linearizable |
| `cmd/raftkv` | Runs a local cluster: one HTTP server per node plus fault-injection endpoints |
| `internal/viz` | Admin API and the visualizer's data: every node's state, log tail and each RPC, streamed as Server-Sent Events |

<!-- Architecture diagram goes here -->

## Deploying the demo

The repo ships a [Dockerfile](Dockerfile) (an 8.5 MB distroless image) and a [fly.toml](fly.toml). The container runs `raftkv -demo`, which serves only the single UI port and adds safeguards for a cluster shared by strangers: values are capped at 256 bytes, faults left behind heal after 3 minutes, and since nothing compacts the log yet, the process exits once a log reaches 10,000 entries so Fly restarts it fresh.

```sh
fly launch --no-deploy --copy-config   # first time: creates the app (rename it if taken)
fly deploy --ha=false                  # exactly one machine: the cluster lives in one process
```

To run the same image locally: `docker build -t raft-kv . && docker run -p 8080:8080 raft-kv`, then open http://localhost:8080.

## Roadmap

- [x] **1. Leader election**: randomized timeouts, RequestVote, heartbeats. Passes `TestInitialElection`, `TestReElection`, `TestElectionUnderPacketLoss` (20 runs under `-race`).
- [x] **2. Log replication**: AppendEntries consistency check, conflict repair, commit index (current-term rule, §5.4.2), election no-op (§8), follower catch-up. Every test checks that no two nodes ever apply different commands at the same index.
- [x] **3. Key-value API**: Get/Put/Delete over HTTP, leader redirects, linearizable reads through the log.
- [x] **4. Visualizer**: live node roles, terms, election timers, logs and RPCs; cut-off, packet-loss and latency controls; key-value panel. Watching it caught a real bug: a rejoining leader forced a needless election (`TestRejoiningLeaderDoesNotDisrupt`). *(Hosted demo to come.)*
- [ ] **5. Persistence and benchmarks**: durable state on disk, ops/sec and failover time. *(Term, vote and log survive restarts: `-data-dir` writes each node's state crash-safely (temp file, fsync, rename, fsync dir) with a CRC-32C checksum. Benchmarks next.)*

## Results

`make bench` runs [`cmd/raftbench`](cmd/raftbench/main.go): a 3-node cluster in one process, clients writing distinct keys back to back through the real write path (key-value store, Raft, storage, apply; no HTTP). Apple M2 Pro, macOS.

### Baseline (before tuning)

| storage | clients | writes/s | p50 latency | p99 latency |
|---|---:|---:|---:|---:|
| memory | 1 | 19 | 51.2 ms | 70.6 ms |
| memory | 8 | 147 | 57.5 ms | 69.9 ms |
| memory | 32 | 581 | 59.1 ms | 70.1 ms |
| disk | 1 | 18 | 59.4 ms | 70.9 ms |
| disk | 8 | 111 | 70.0 ms | 115.6 ms |
| disk | 32 | 99 | 315.7 ms | 502.4 ms |

| storage | new leader p50 | p99 | writes resume p50 | p99 |
|---|---:|---:|---:|---:|
| memory | 219.9 ms | 299.5 ms | 230.1 ms | 310.2 ms |
| disk | 233.9 ms | 502.0 ms | 249.5 ms | 519.8 ms |

*Failover: 20 trials of cutting off the leader; election timeout 150-300 ms, heartbeat 50 ms.*

What the numbers say:

- **Latency is the heartbeat, not the work.** A new entry waits for the next 50 ms heartbeat to be sent, so one client gets about 19 writes/s. More clients share each heartbeat's batch, so throughput grows with them (581 writes/s at 32) while latency stays flat.
- **On disk, the cost is how often we save, not how much.** One crash-safe save costs about 6 ms whatever the log size (6.2 ms at 10 entries, 10 ms at 10,000; `go test -bench FileStorageSave ./internal/raft`), because macOS's `fsync` flushes the drive's cache and we sync twice. But every write saves on its own while holding the node's lock, so 32 clients waiting on one heartbeat means 32 saves in a row: throughput drops to 99 writes/s and p50 latency rises to 316 ms.
- **Failover takes about one election timeout.** A follower notices after 150-300 ms without a heartbeat and wins one round of votes; writes resume about 15 ms later.

Next: send entries as soon as they arrive instead of on the next heartbeat, and save once per batch (group commit).

## License

MIT
