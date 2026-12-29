# Design: Distributed Key-Value Store (Go)

How this system answers each core requirement. Go stdlib only (no external deps).

## Package layout

```
cmd/kvd/main.go            — flags, wiring, signal handling
cmd/kvctl/main.go          — CLI client: put/get over TCP
internal/hlc/hlc.go        — Hybrid Logical Clock (wall + logical + nodeID)
internal/wal/wal.go        — append-only log, CRC32 per record, fsync, truncate
internal/store/store.go    — Store: Apply/Put/Get, LWW recovery
internal/store/snapshot.go — snapshot writer/reader, pruning
internal/protocol/message.go — wire Message types
internal/transport/transport.go — TCP server + client, length-prefixed gob frames
internal/cluster/node.go   — coordinator: replicate, read, read-repair
internal/cluster/anti_entropy.go — bucket digest exchange, repair
internal/cluster/http.go   — /healthz, /status, /metrics (optional -http-addr)
```

---

## 1. Basic Operations — `Get(key)` and `Put(key, value)`

**File:** `internal/store/store.go`

### Put(key, value)

```
Put("foo", "bar")
  │
  ├─ 1. HLC tick — hlc.Now() returns a unique, monotonic Timestamp
  ├─ 2. WAL append — encode entry with CRC32, write, file.Sync()
  ├─ 3. MemTable update — lock, put key → Entry{Value, HLC}, unlock
  └─ 4. Replicate to peers — one goroutine per peer, collect ACKs until
  │                         quorum (W) or timeout
  └─ 5. If < W ACKs → return ErrQuorum
```

A write is confirmed to the caller only once at least W nodes have fsynced it to
their WAL. If quorum is not met, `ErrQuorum` is returned.

**Visibility of a failed write:** the local WAL append and MemTable update have
already happened, so a failed-quorum write remains visible on the coordinator
and may be seen by a later read. It is reconciled like any other replica
divergence via anti-entropy. (Alternative: buffer in a pending map until W —
not done; noted as a trade-off.)

### Get(key)

```
Get("foo")
  │
  ├─ 1. Local MemTable read — RLock map lookup, counts as 1 response
  ├─ 2. Read from peers in parallel — READ_REQUEST to all peers
  ├─ 3. Wait for R total responses (self counts as one) or timeout
  ├─ 4. Pick the entry with the highest (HLC, NodeID) — Last-Writer-Wins
  └─ 5. Read repair — if local was stale, durably write the winner locally
                           (WAL + fsync) in the background
```

If fewer than R responses arrive, return `ErrReadQuorum`.

Per-request consistency (`Message.Consistency`): `ONE` (local node only, strongest
availability, may be stale), `QUORUM` (default, `N/2+1`, preserves R+W>N), `ALL`
(every node; fails with `ErrQuorum` if any peer is down). `cluster.quorumSize`
resolves W and R from this field.

**Consistency statement:** R + W > N means the read quorum overlaps the write
quorum of any *completed* write, so `Get` observes the most recently completed
quorum write — provided replication is synchronous and clocks are well-behaved.
It is not strict linearizability: concurrent writes to the same key resolve by
LWW (one wins), and a caller whose write timed out cannot know if it committed.
HLC timestamps are compared with NodeID as tie-breaker so ordering is total.

---

## 2. Multi-Node — 3 servers, each running the same binary

**Files:** `internal/store/store.go`, `internal/cluster/node.go`, `internal/transport/transport.go`

Every node runs an identical `KVStore`. There is no primary/secondary
distinction: any node is the coordinator for requests from its own clients and
a replica for requests from peers.

### How nodes communicate

`TCPTransport` dials a peer (1s dial timeout, 2s read/write deadline), writes a
4-byte big-endian length prefix followed by a `gob`-encoded `Message`, then
reads one length-prefixed response. One request/response per connection.

```go
type Message struct {
    Type   MsgType
    Key    string
    Value  []byte
    HLC    Timestamp   // {Wall int64, Logical uint32, NodeID uint16}
    LSN    uint64
    OK     bool
}
```

| Message | Sender → Receiver | Purpose |
|---------|------------------|---------|
| `REPLICATE` | coordinator → peer | "Durably store this entry" |
| `REPLICATE_ACK` | peer → coordinator | "WAL fsynced" |
| `READ_REQUEST` | coordinator → peer | "What is your value for this key?" |
| `READ_RESPONSE` | peer → coordinator | "Entry + HLC, or not found" |
| `ANTI_ENTROPY` | any → any | Merkle node hash exchange for repair |
| `PUT` / `GET` | kvctl → node | client write / read, same TCP port |
| `DELETE` | kvctl → node | tombstone write: LWW delete, same quorum path as PUT |

Peers apply `REPLICATE` with LWW (ignore if their HLC is newer), so retries are
idempotent by construction.

### How data is distributed

There is no sharding. **Every node stores every key** — full replication:

```
Node 0: { foo → bar, baz → qux, ... }
Node 1: { foo → bar, baz → qux, ... }   ← identical copy
Node 2: { foo → bar, baz → qux, ... }   ← identical copy
```

Tradeoff: capacity does not scale with N, but fault tolerance is maximized.

### Quorum math (N=3, fixed odd)

```
W = N/2 + 1 = 2    (write reaches 2 of 3, self included)
R = N/2 + 1 = 2    (read collects 2 of 3, self included)
R + W = 4 > N = 3  ✓ — reads always overlap writes
```

N is odd so no two disjoint majorities exist; an isolated node cannot meet W=2
on its own and rejects writes with `ErrQuorum`.

---

## 3. Fault Tolerance

### Node crash — data is not lost

**File:** `internal/wal/wal.go`

Every write goes to the WAL on disk *before* the MemTable is updated:

```
Put("foo", "bar")
 └─ WAL.Append(entry)   ← frame + CRC32 + write + fsync
     └─ MemTable.Put()  ← RAM update (fast, lost on crash)
```

On restart `KVStore.recover()` loads the latest snapshot and replays the WAL
after the snapshot LSN:

```go
func (s *KVStore) recover() error {
    snap, err := s.snapshots.LoadLatest()      // CRC-verified
    if err != nil { return err }
    s.memtable.load(snap.Entries)
    entries, err := s.wal.ReplayAfter(snap.LSN) // torn tail discarded
    if err != nil { return err }
    for _, e := range entries {
        s.memtable.applyLWW(e)                  // compare HLC, not blind put
    }
    return nil
}
```

Each WAL record carries a CRC32. On replay, a trailing record with a bad CRC or
short read is a torn write from a crash — it is truncated and replay stops
there; the last clean entry survives. WAL rewrites and snapshot renames fsync
their parent directory (best effort — macOS can reject directory fsync).

### Node temporarily unreachable — system still works

With N=3, W=2, R=2:
- **Writes** succeed if 2 of 3 nodes are up (self + 1 peer ACK).
- **Reads** succeed if 2 of 3 nodes are up.
- A down node fails fast on the 1s dial timeout rather than blocking `Put`.

When it returns, **anti-entropy** heals it automatically:

```
Node 2 comes back online after outage
  │
  └─ AntiEntropy loop wakes up (every 30s)
      ├─ Builds a Merkle tree over its own key space
      ├─ Exchanges root hash with each peer over ANTI_ENTROPY
      ├─ If roots differ, exchanges child hashes top-down to find
      │  divergent subtrees/keys
      └─ For each differing key, fetches newer entry, applies LWW;
         a node holding the newer value pushes it to the peer
```

**File:** `internal/cluster/anti_entropy.go`

### Data survives restarts — persistence

Recovery sequence on every startup (`store.go` → `recover()`):

```
1. Load latest snapshot file → bulk restore of all keys at that LSN
2. Replay WAL entries after snapshot LSN via LWW → exact pre-crash state
3. Bind TCP port and rejoin cluster
4. Anti-entropy catches any keys missed during downtime
```

---

## 4. Backup — consistent snapshots while writes continue

**Files:** `internal/store/snapshot.go`, `internal/store/store.go`, `internal/wal/wal.go`

### The challenge

Writes arrive continuously. Reading the MemTable key by key while writes happen
would produce a mix of states from different times.

### How it is solved: copy under lock, serialize outside lock

```go
func (s *Store) CreateSnapshot() error {
    s.mu.Lock()
    lsn := s.wal.LSN()
    ts := s.clock.Now()
    entries := make(map[string]Entry, len(s.data))
    for k, e := range s.data {
        entries[k] = e
    }
    s.mu.Unlock() // freeze point taken; writes continue at LSN > lsn

    if err := s.snaps.Write(lsn, ts, entries); err != nil { // tmp → fsync → rename
        return err
    }
    return s.wal.TruncateBefore(lsn) // only after the snapshot is durable
}
```

The MemTable copy happens atomically with respect to writers, so the snapshot
contains exactly the entries with LSN ≤ `lsn`. Writes arriving during
serialization go to the WAL at higher LSNs and are covered by replay.

### No writes are lost

```
Timeline:
  LSN 100 ← snapshot freeze point
  LSN 101 ← write arrives, WAL + MemTable as normal
  LSN 102 ← another write
  ...
  (snapshot file fsynced and atomically renamed)

Recovery:
  Load snapshot (through LSN 100) →
  Replay WAL from LSN 101 onward →
  Full state restored, nothing missing
```

### Snapshot file format

```
Header  [44 bytes]: magic(4) + version(4) + lsn(8) + hlc(16: wall8+logical4+node2+pad2)
                    + entry_count(8) + reserved(4)
Entries [variable]: key_len(4) + key + val_len(4) + value + hlc(16) + deleted(1)  (v2)
Footer  [4 bytes]:  CRC32 over header + all entries (IEEE)
```

Snapshots are written to `snapshot-<lsn>.tmp`, fsynced, then renamed to
`snapshot-<lsn>.snap` and the directory fsynced — a crash mid-write leaves the
previous snapshot as latest and the CRC footer rejects any corrupt file.

### WAL retention after snapshot

After the snapshot is durable, `wal.TruncateBefore(lsn)` atomically rewrites
`wal.log`, keeping only records with LSN > snapshot LSN. On restart the WAL
opens with the snapshot LSN as its base, so new records never reuse an LSN the
snapshot already covers.

### Automatic backups

A goroutine with a `time.Ticker` calls `CreateSnapshot()` every interval
(default 1 hour, `--snapshot-interval`). The last 5 snapshots are kept; older
files are deleted. Snapshots are node-local — an off-host copy (or periodic
upload) would be needed to survive disk loss; out of scope for now.

---

## 5. Concurrency and timing (Go specifics)

- One goroutine per accepted TCP connection; requests are served concurrently.
- `MemTable` guarded by `sync.RWMutex`; the WAL is serialized by its own mutex so
  fsync order equals LSN order. No lock held while talking to peers.
- Replication fans out with one goroutine per peer and a buffered channel /
  `sync.WaitGroup`; return as soon as W ACKs arrive, cancel the rest via context.
- Every `Put` fsyncs the WAL; at N=3 this is acceptable. If throughput matters,
  group commit (batch concurrent appends into one fsync) is the extension point.
- Timeouts: dial 1s, RPC 2s, anti-entropy 30s, snapshot 1h.
- Deterministic LWW key: `(HLC.Wall, HLC.Logical, NodeID)` — never equal.
- Optional read-only HTTP admin (`-http-addr`, off by default): `/healthz`,
  `/status` (JSON), `/metrics` (Prometheus text counters + gauges).

**Non-goals:** sharding, tombstone GC & compaction (deletes are tombstones kept
forever), range queries, auth/TLS, very large values.

**Testing:** `go test -race ./...` plus fault injection — `kill -9` mid-write
(WAL replay), truncated/corrupt WAL tail, corrupted snapshot CRC, stop-1-of-3
(quorum still serves), snapshot while a write worker runs (recovery yields exact
state), and a partition test asserting the isolated node rejects writes.

---

## Summary

| Requirement | How it is met |
|-------------|---------------|
| `Get(key)` | Quorum read across R nodes, picks highest (HLC, NodeID) |
| `Put(key, value)` | WAL fsync → MemTable → replicate to W nodes |
| Multi-node | Full replication to all N nodes; any node handles any request |
| Node communication | TCP with length-prefixed gob messages |
| Data distribution | Full copy on every node; quorum ensures recency |
| Crash safety | WAL is source of truth; MemTable rebuilt from WAL on restart |
| Partial outage | Quorum tolerates 1 failure (N=3); anti-entropy heals recovery |
| Persistence | Snapshot + WAL replay; CRC on WAL entries and snapshots |
| Live backup | Lock-copied MemTable freezes snapshot state; WAL covers the gap |
| No write loss | WAL fsynced before ACK; snapshot LSN + WAL replay covers everything |
