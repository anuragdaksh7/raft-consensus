# raft-consensus

A from-scratch Raft implementation in Go, tested on a deterministic simulator.

| Path | Contents |
|---|---|
| `raft/` | consensus rules, no I/O |
| `sim/` | fake network and clock with crashes, partitions, loss and reordering |
| `storage/`, `transport/`, `kv/`, `cmd/node/` | placeholders for later steps |

```sh
go test ./...
```

## Status

- [ ] Leader election
- [ ] Log replication and commit
- [ ] Crash-safe persistence
- [ ] TCP transport and key-value store
- [ ] Snapshots
- [ ] Redis protocol and benchmarks
