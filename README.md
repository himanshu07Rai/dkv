# dkv - A Distributed Key Value Store

A 3-node, quorum-replicated, crash-safe key-value store in Go.

## Layout

| Path | Role |
|---|---|
| `internal/hlc` | Hybrid logical clock: `(Wall, Logical, NodeID)` total order for LWW |
| `internal/wal` | CRC-framed append-only log, fsync per append, torn-tail recovery |
| `internal/store` | `map[string]Entry` + WAL + snapshots; LWW `Apply`; snapshot freeze point |
| `internal/protocol` | Wire `Message` types |
| `internal/transport` | TCP with 4-byte length prefix + gob, dial/RPC deadlines, 16 MiB cap |
| `internal/cluster` | Quorum Put/Get/Delete, consistency levels, read repair, 256-bucket anti-entropy, HTTP status/metrics |
| `cmd/kvd` | Node daemon: `-id`, `-peers`, `-data`, tickers, SIGINT |
| `cmd/kvctl` | Client: `kvctl -addr host:port [-consistency one|quorum|all] put|get|delete` |

## Run a single node

    make build
    ./bin/kvd -id 1 -peers 1=127.0.0.1:17001 &
    ./bin/kvctl -addr 127.0.0.1:17001 put foo bar
    ./bin/kvctl -addr 127.0.0.1:17001 get foo
    ./bin/kvctl -addr 127.0.0.1:17001 -consistency one get foo   # one|quorum|all for put/get/delete
    ./bin/kvctl -addr 127.0.0.1:17001 delete foo
    # optional HTTP status/metrics: add -http-addr 127.0.0.1:18081 to kvd
    # curl -s http://127.0.0.1:18081/status ; curl -s http://127.0.0.1:18081/metrics

## 3-node crash + anti-entropy

    ./scripts/demo.sh

## Deploy on a VPS / Docker

See [DEPLOY.md](DEPLOY.md) — single-VPS + Tailscale setup, systemd units, Docker Compose, backups.

## Concepts covered

See [CONCEPTS.md](CONCEPTS.md) — every distributed-systems concept used (quorum, HLC/LWW,
WAL, snapshots, anti-entropy, CRC, RPC) mapped to code, with limits.

## Tests

    make check    # gofmt -l, go vet, go test -race -count=1, prints GATES_OK
