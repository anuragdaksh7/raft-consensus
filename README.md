# raft-consensus

A key-value store replicated with [Raft](https://raft.github.io/raft.pdf),
written from scratch in Go using only the standard library.

A cluster of three nodes keeps working when one of them dies, and keeps its data
when all of them restart.

## Features

- Leader election and log replication
- Crash-safe write-ahead log with checksums
- Snapshots and log compaction, including catching up far-behind followers
- TCP transport and an HTTP API
- A deterministic simulator that injects crashes, isolated nodes, message loss
  and reordering, reproducible from a seed

## Quick start

Requires Go 1.27 or later. Start each node in its own terminal:

```sh
go run ./cmd/node -id 1
go run ./cmd/node -id 2
go run ./cmd/node -id 3
```

Then, in a fourth:

```sh
curl -L -X PUT --data hello http://127.0.0.1:8001/kv/greeting
curl -L http://127.0.0.1:8002/kv/greeting
curl -L -X DELETE http://127.0.0.1:8003/kv/greeting
curl http://127.0.0.1:8001/status
```

Stop the leader with Ctrl+C and watch `/status` on another node: a new leader
takes over.

### Flags

| Flag | Default | Meaning |
|---|---|---|
| `-id` | required | this node's ID |
| `-cluster` | three local nodes | every node as `id=raftAddr/httpAddr`, comma separated |
| `-dir` | `data/node<id>` | where the log is kept |

## API

| Request | Result |
|---|---|
| `GET /kv/{key}` | `200` with the value, or `404` |
| `PUT /kv/{key}` | `204`; the body is the value, at most 1 MiB |
| `DELETE /kv/{key}` | `204` |
| `GET /status` | the node's ID, role, term, leader and commit index |

A follower answers `/kv` requests with `307` and the leader's address, so use
`curl -L`. With no leader the answer is `503`. A `504` means the write timed
out and may or may not be applied.

## Design

```mermaid
flowchart LR
    client([client]) -->|HTTP| server
    server -->|ticks, messages, proposals| raft
    raft -->|Ready| server
    server -->|1. save| storage[(write-ahead log)]
    server -->|2. send| transport((peers))
    server -->|3. apply| kv[key-value store]
```

The `raft` package does no I/O and never reads the clock. It takes ticks and
messages and returns a `Ready` value listing what to save, send and apply. The
same code therefore runs on a real network and inside the simulator.

The server always saves before it sends, so a node never promises something it
could forget in a crash. If a save fails, the node stops.

| Path | Contents |
|---|---|
| `raft/` | consensus rules |
| `sim/` | simulated network and clock |
| `storage/` | write-ahead log and snapshots |
| `transport/` | TCP between nodes |
| `kv/` | key-value state machine |
| `server/` | runs one node and serves the HTTP API |
| `cmd/node/` | the command |

## Testing

```sh
go test -race ./...
```

The simulator checks on every run that a term never has two leaders and that no
two nodes apply different entries at the same index. Most scenarios run with 100
seeds. The `server` tests start real three-node clusters on localhost.

## Limitations

- **Reads are not linearizable.** A leader cut off from the cluster can return
  old data.
- **Retries are not deduplicated,** so a retried write is applied again.
- **Membership is fixed** when the cluster starts.
- **No pre-vote,** so a node returning from a partition can force an election.
- **Snapshots are sent in one message,** which limits how large the store can be.
- **No authentication or encryption.** Keep it on localhost or a private network.

## Roadmap

- Redis protocol support
- Benchmarks for throughput, latency and failover time
