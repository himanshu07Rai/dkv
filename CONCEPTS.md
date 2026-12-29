# Distributed systems concepts used in this project

Every concept the implementation relies on, where it lives in the code, and what its
limit is. Ordered from core to supporting.

## Core protocol

| Concept | Where | How it is used here | Limit / trade-off |
|---|---|---|---|
| **Quorum consensus (N, R, W)** | `internal/cluster/node.go` (`New`, `replicate`, `handleGet`) | N = 1 + len(peers) = 3; W = R = N/2 + 1 = 2. Write needs self + 1 peer ACK; read needs self + 1 peer answer. | Defaults are N/2+1; per-request `Consistency` can lower or raise them (next row). |
| **Tunable quorum consistency** | `protocol.Message.Consistency`, `cluster.quorumSize` | Per-request `ONE` / `QUORUM` / `ALL` chooses how many nodes a read or write touches. | ONE can be stale; ALL fails if any peer is down. |
| **Quorum intersection (R + W > N)** | `node.go` | 2 + 2 > 3 guarantees any read set of 2 intersects any write set of 2, so a read observes the latest completed quorum write. | Recency for *completed* quorum writes only, not strict linearizability. |
| **Majority / odd N (split-brain bound)** | `New` (W = N/2+1) | Only one majority exists among 3 nodes; an isolated node cannot reach W=2 and returns `ErrQuorum`. | N fixed at 3; changing membership means editing `-peers` and restarting. |
| **Coordinator pattern** | `handlePut`, `handleGet` | The node the client talks to coordinates: applies locally, fans out to peers, counts self toward W/R. Any node can be coordinator (symmetric, no leader). | No leader election, no primary. |
| **Full replication (no partitioning / sharding)** | `store.Store`, every node | Every node stores every key; any node can answer independently. | Capacity does not scale with N; all data must fit in RAM. |
| **Synchronous replication** | `handlePut` → `replicate` | Local WAL fsync + peer ACKs before `Put` returns; parallel fan-out, one goroutine per peer. | Per-Put latency = slowest needed peer; one fsync per node per write. |
| **Fail-stop crash faults + timeout failure detection** | `transport.Send` (1s dial, 2s RPC deadline), `replicate`, `handleGet` | A dead or stalled peer is just a timeout and counts as "no answer"; remaining nodes reach quorum. | No heartbeats/gossip; failure detection is only per-RPC timeouts. |
| **Network partitions / partial failure** | `node_test.go` (closed listeners), `ErrQuorum` | Minority side cannot write or read (fails with `ErrQuorum`); majority keeps serving. | Availability is sacrificed on the minority side (CP for quorums). |

## Consistency and conflict resolution

| Concept | Where | How it is used here | Limit / trade-off |
|---|---|---|---|
| **Last-Writer-Wins (LWW) register** | `store.Apply`, `store.applyLWW` | New value wins iff its `(Wall, Logical, NodeID)` timestamp is strictly greater; older/equal writes are ignored before touching disk. | Concurrent writes: one silently wins, the other is lost. |
| **Tombstones (delete markers)** | `store.Entry.Deleted`, `wal.Record.Deleted`, `snapshot` v2 flag, `KV.Deleted` | Delete = LWW write of a `Deleted` entry with its own HLC, propagated by replication, snapshots, read repair and anti-entropy; clients see "not found". | Tombstones are never garbage-collected. |
| **Hybrid Logical Clock (HLC)** | `internal/hlc/hlc.go` (`Now`, `Observe`) | `Timestamp{Wall, Logical, NodeID}`: physical nanoseconds + logical counter when time stalls + node ID tiebreaker → unique total order. | Relies on wall clock for meaning; skew shifts which write wins. |
| **Physical clock vs logical clock** | `hlc.Clock` | `Wall` from `time.Now().UnixNano()`; `Logical` counter preserves monotonicity across stalls/regressions; `Observe` advances the clock past remote timestamps. | No PT/clock-drift correction or NTP checks. |
| **Deterministic tie-breaking (node ID)** | `hlc.Timestamp.Less` | `(Wall, Logical)` collisions across nodes resolved by `NodeID`, so LWW ordering is total and convergence is deterministic. | — |
| **Causal ordering of observed writes** | `handleReplicate`, `SyncPeer`, `handleSync` call `clock.Observe` | After receiving a write's HLC, local clock is ≥ it, so later local writes are ordered after it. | Observing only; no vector clocks / causality tracking of concurrent versions. |
| **Eventual consistency** | `anti_entropy.go` | Divergent replicas converge via periodic anti-entropy + LWW merge; no synchronization needed to agree. | Convergence window = anti-entropy interval (default 30s). |
| **Quorum recency (not linearizability)** | `DESIGN.md` §1 | R+W>N overlaps a completed write's quorum under synchronous replication. | Concurrent writes resolve by LWW; timed-out writes are ambiguous; reads return early at R answers. |
| **Idempotent operations** | `store.Apply` (LWW check), `handleReplicate` | Retried/duplicated replication messages are no-ops because equal timestamps are ignored. | — |
| **At-least-once messaging with idempotent apply** | `replicate` (no retry loop, dial once), LWW | A missing message is fixed later by read repair/anti-entropy; applying the same message twice is harmless. | No explicit dedup table needed thanks to LWW. |

## Durability, storage and recovery

| Concept | Where | How it is used here | Limit / trade-off |
|---|---|---|---|
| **Write-ahead logging (WAL)** | `internal/wal/wal.go` (`Append`) | Every write is appended and `fsync`ed before the value becomes visible or is ACKed. | One fsync per Put per node; no group commit. |
| **Log Sequence Number (LSN)** | `wal.Record.LSN`, `WAL.lsn`, `wal.Open(path, baseLSN)` | Monotonic per-node record number; orders replay, defines snapshot boundary ("contains all LSN ≤ n"), seeds WAL after truncation. | Node-local, not comparable across nodes. |
| **Torn-write detection + torn-tail recovery** | `wal.readAll`, `Open` | Frame is `[len u32][CRC32 u32][gob]`; a short/bad-CRC final record is truncated away (unacknowledged write); mid-file corruption is fatal. | Only the final record may be discarded. |
| **Checksums (CRC32)** | `wal.writeFrame/readAll`, `snapshot.go` | Error detection for WAL frames and snapshot footer; not authentication (no tamper protection). | Not cryptographic. |
| **Framing / serialization** | `internal/transport/transport.go`, `internal/protocol/message.go` | 4-byte length prefix + gob payload; 16 MiB cap checked before allocating; TCP is a byte stream. | One request/response per TCP connection; no connection pool. |
| **RPC / message passing (deadlines)** | `transport.Send`, `Server.handle` | Request-response over TCP; 1s dial / 2s read-write deadlines; length-prefixed binary protocol. | Custom protocol, no gRPC/protobuf. |
| **Crash recovery / log replay** | `store.Open` | Load newest snapshot, replay WAL records with `LSN > snapshot.LSN` through LWW into memory. | Whole dataset replayed into RAM. |
| **Snapshot / checkpoint** | `internal/store/snapshot.go` | Point-in-time image of the map + LSN + HLC, atomic write (`.tmp` → fsync → rename → dir fsync), CRC footer, keep last 5. | Node-local; not off-host backup. |
| **Consistent freeze point** | `store.CreateSnapshot` | LSN and map copy taken under the same mutex; serialization happens outside the lock; later writes stay in WAL. | Brief pause while copying the map. |
| **Log truncation / compaction** | `wal.TruncateBefore`, `store.CreateSnapshot` | After a durable snapshot, WAL records with LSN ≤ snapshot LSN are atomically removed; base LSN prevents LSN reuse. | Single-file atomic rewrite (not segmented WAL). |
| **Atomic file replacement + directory fsync** | `snapshot.Write`, `wal.TruncateBefore`, `syncDir` | Write tmp file, fsync, rename over target, best-effort fsync of parent dir; crash leaves old or new file intact. | Directory fsync is best effort on macOS. |
| **Corruption detection on backup restore** | `readSnapshot` | CRC over header+entries, magic/version check, trailing-bytes check; corrupt newest snapshot fails startup loudly. | No fallback to older snapshot. |

## Repair, reconciliation and backup

| Concept | Where | How it is used here | Limit / trade-off |
|---|---|---|---|
| **Read repair** | `node.handleGet` | If the local copy is missing/older than the quorum winner, the winner is written back durably in the background (`Store.Apply`). | Only heals the node you read from. |
| **Anti-entropy (background reconciliation)** | `cluster.RunAntiEntropy`, `SyncPeer` | Periodic (default 30s) pairwise sync of divergent state. | Not triggered by reads; errors skipped until next tick. |
| **Merkle tree / hash digest reconciliation** | `bucketHashes`, `handleDigest`, `handleSync` | Simplified Merkle digest: 256 fixed buckets by `fnv32a(key) % 256`; each bucket hash is truncated SHA-256 over sorted `(key, HLC, sha256(value))`; compare digests → sync only differing buckets. | Fixed 256 buckets, not adaptive tree; data transfer limited to differing buckets. |
| **State-based reconciliation (LWW merge, bidirectional)** | `SyncPeer`, `handleSync` | Both sides exchange entries for differing buckets and merge by LWW, so newer values push and missing keys pull. | Bursty WAL fsyncs on large divergence; no rate limiting. |
| **Backup vs replication distinction** | `store/snapshot.go`, `DEPLOY.md` | Replication covers process failure in-cluster; snapshots copied off-host are the only DR for VPS/disk loss. | No off-host backup automation; single-VPS deployment is a single failure domain. |
| **Observability (health, status, metrics)** | `cluster/http.go`, `Node.StartHTTP`, `-http-addr` | Read-only HTTP `/healthz`, `/status` JSON and `/metrics` Prometheus text from atomic counters and store gauges. | Unauthenticated — bind loopback/Tailscale only, off by default. |

## What is deliberately NOT used (and why)

| Concept | Why not |
|---|---|
| Consensus protocol (Raft / Paxos) | Quorum + LWW + HLC suffices for a single-key register; no need for replicated log agreement or leader election. |
| Leader election / primary-backup | Symmetric nodes; any node coordinates. |
| Vector clocks / Dynamo siblings | Simpler LWW discards concurrent versions instead of surfacing them; no client-side conflict merge. |
| Gossip membership / failure detector | Static `-peers` list; a down node is a per-RPC timeout. |
| Sharding / consistent hashing | Full replication is the chosen trade-off for N=3. |
| Tombstone GC / LSM compaction | Deletes are LWW tombstones kept forever; no compaction, map lives in RAM. |
| Transactions / atomic multi-key ops / MVCC | Single-key point reads and writes only. |
| Strict linearizability / serializability | LWW + early-return read quorum gives recency of completed writes, not a linearizable history. |
| TLS / authentication / authorization | Out of scope in-app; deployment relies on Tailscale (WireGuard) + tailnet ACLs and never binding public interfaces. |
| Group commit | One fsync per Put is acceptable at demo scale; named as the throughput extension point. |
