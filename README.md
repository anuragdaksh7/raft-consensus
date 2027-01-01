# raft-consensus

A from-scratch Raft implementation in Go, tested on a deterministic simulator.

| Path | Contents |
|---|---|
| `raft/` | consensus rules, no I/O |
| `sim/` | fake network and clock with crashes, partitions, loss and reordering |
| `storage/` | crash-safe write-ahead log |
| `transport/` | TCP between nodes |
| `kv/` | key-value state machine |
| `server/` | runs one node and serves the HTTP API |
| `cmd/node/` | the command |

```sh
go test ./...
```

## Run a local cluster

Start each in its own terminal:

```sh
go run ./cmd/node -id 1
go run ./cmd/node -id 2
go run ./cmd/node -id 3
```

```sh
curl -L -X PUT --data hello http://127.0.0.1:8001/kv/greeting
curl -L http://127.0.0.1:8002/kv/greeting
curl http://127.0.0.1:8001/status
```

There is no authentication or encryption, so keep it on localhost. Reads can be
out of date just after a leader change or during a network partition.

## Status

- [x] Leader election
- [x] Log replication and commit
- [x] Crash-safe persistence
- [x] TCP transport and key-value store
- [ ] Snapshots
- [ ] Redis protocol and benchmarks
