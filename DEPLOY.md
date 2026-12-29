# Deploying DistributedKeyStore on one VPS (via Tailscale)

Single-VPS deployment: one machine runs all three `kvd` processes (node ids 1, 2, 3),
each with its own data directory, all bound to the VPS's Tailscale IP on three ports.
Your laptop reaches the nodes over the tailnet with `kvctl`. Nothing binds the public
interface and nothing is exposed to the internet.

```
your laptop (tailnet)                 VPS (tailnet IP 100.x.y.z)
  kvctl -addr 100.x.y.z:7001  ───▶   kvd -id 1  -> 100.x.y.z:7001  data /var/lib/dkv/n1
  kvctl -addr 100.x.y.z:7002  ───▶   kvd -id 2  -> 100.x.y.z:7002  data /var/lib/dkv/n2
  kvctl -addr 100.x.y.z:7003  ───▶   kvd -id 3  -> 100.x.y.z:7003  data /var/lib/dkv/n3
```

The three nodes talk to each other on the same Tailscale IP and ports (loopback-style
via the tailscale interface), so the quorum (N=3, W=R=2) works exactly as on three
machines.

> Honest scope note: running all nodes on one VPS tolerates **one `kvd` process**
> dying (`kill -9`, crash, restart) — not the VPS itself. If the machine or its disk is
> lost, the whole cluster is lost. Copy snapshots off the VPS (section 7) for that case.

## 0. Build the binary

From your laptop (macOS/Linux), cross-compile for a typical Linux VPS:

```bash
GOOS=linux GOARCH=amd64 go build -o bin/kvd ./cmd/kvd
GOOS=linux GOARCH=amd64 go build -o bin/kvctl ./cmd/kvctl
ssh root@VPS_PUBLIC_IP 'mkdir -p /opt/dkv /var/lib/dkv/n1 /var/lib/dkv/n2 /var/lib/dkv/n3'
scp bin/kvd root@VPS_PUBLIC_IP:/opt/dkv/kvd
```

(Known VPS arch check: `uname -m` on the VPS — use `GOARCH=arm64` if it prints
`aarch64`.) No external dependencies; the binary is self-contained.

## 1. Put the VPS on Tailscale

```bash
# on the VPS
curl -fsSL https://tailscale.com/install.sh | sh
sudo tailscale up --advertise-tags=tag:dkv --ssh
tailscale ip -4          # e.g. 100.101.102.103  <- this is <TSIP> below
```

On your laptop (already in the same tailnet) confirm the name resolves:

```bash
tailscale status | grep <vps-name>
ping -c1 100.101.102.103
```

Write the common peers list (same on all three nodes; each node binds the address listed
for its own `-id`):

```bash
TSIP=100.101.102.103
PEERS="1=$TSIP:7001,2=$TSIP:7002,3=$TSIP:7003"
```

## 2. Manual smoke test (before systemd)

```bash
# on the VPS
PEERS="1=100.101.102.103:7001,2=100.101.102.103:7002,3=100.101.102.103:7003"
/opt/dkv/kvd -id 1 -peers "$PEERS" -data /var/lib/dkv/n1 &
/opt/dkv/kvd -id 2 -peers "$PEERS" -data /var/lib/dkv/n2 &
/opt/dkv/kvd -id 3 -peers "$PEERS" -data /var/lib/dkv/n3 &
```

From your laptop (build `kvctl` for your own OS: `go build -o bin/kvctl ./cmd/kvctl`):

```bash
./bin/kvctl -addr 100.101.102.103:7001 put foo bar    # -> ok lsn=1
./bin/kvctl -addr 100.101.102.103:7003 get foo        # -> bar
```

Stop the manual processes (`kill %1 %2 %3`) before continuing.

## 3. Run them under systemd

Put the peers list in one environment file so the unit stays generic.
`/etc/default/kvd`:

```
PEERS=1=100.101.102.103:7001,2=100.101.102.103:7002,3=100.101.102.103:7003
```

`/etc/systemd/system/kvd@.service`:

```ini
[Unit]
Description=dkv node %i
After=network-online.target tailscaled.service
Wants=network-online.target tailscaled.service

[Service]
EnvironmentFile=/etc/default/kvd
ExecStart=/opt/dkv/kvd \
  -id %i \
  -peers ${PEERS} \
  -data /var/lib/dkv/n%i \
  -snapshot-interval 1h \
  -anti-entropy-interval 30s \
  -http-addr 127.0.0.1:1808%i
Restart=on-failure
RestartSec=1
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now kvd@1 kvd@2 kvd@3
sudo systemctl status 'kvd@*'
journalctl -u kvd@1 -f     # "node 1 listening on 100.101.102.103:7001 (peers=2)"
```

If the VPS's Tailscale IP changes (re-registration), update `/etc/default/kvd` and
restart `kvd@1..3`. On boot, `After=/Wants=tailscaled.service` makes the nodes start
only after the tailscale interface exists; `Restart=on-failure` covers a race.

## 4. Tailscale ACL (lock the port to your devices)

Tailscale encrypts the wire (WireGuard), which covers the missing TLS in `kvd`. The app
still has **no authentication**, so restrict who may reach 7001-7003 in the admin console
→ Access controls:

```json
{
  "acls": [
    { "action": "accept", "src": ["autogroup:member"], "dst": ["tag:dkv:7001-7003"] },
    { "action": "accept", "src": ["tag:dkv"], "dst": ["tag:dkv:7001-7003"] }
  ],
  "tagOwners": { "tag:dkv": ["autogroup:admin"] }
}
```

The second rule lets the three nodes on the VPS talk to each other over the tailscale IP.
Replace `autogroup:member` with `autogroup:yourname@` to limit clients to yourself. Do
**not** enable Tailscale Funnel — it publishes the unauthenticated port to the internet.

No `ufw` rules are needed for 7001-7003 if nothing binds the public interface; keep the
default deny-incoming firewall (and allow SSH or use `tailscale ssh`).

## 5. Verify the deployment

From your laptop:

```bash
./bin/kvctl -addr 100.101.102.103:7001 put foo bar     # ok lsn=1
./bin/kvctl -addr 100.101.102.103:7003 get foo         # bar

# fault tolerance: stop one node -> 2 of 3 still serves
ssh root@VPS_PUBLIC_IP 'sudo systemctl stop kvd@2'
./bin/kvctl -addr 100.101.102.103:7001 put foo baz     # ok
./bin/kvctl -addr 100.101.102.103:7003 get foo         # baz

# heal: restart it, wait one anti-entropy interval (30s), check its WAL got the key
ssh root@VPS_PUBLIC_IP 'sudo systemctl start kvd@2'
# wait ~30s, then on the VPS:
#   grep -a -c baz /var/lib/dkv/n2/wal.log   -> > 0

# persistence: restart all, data survives
ssh root@VPS_PUBLIC_IP 'sudo systemctl restart kvd@1 kvd@2 kvd@3'
./bin/kvctl -addr 100.101.102.103:7001 get foo         # baz
```

## 5.1 Observability (optional)

Add one HTTP port per node when starting them (loopback on the VPS, or the
Tailscale IP if you want to poll from your laptop and widen the ACL to 18081-18083):

    -http-addr 127.0.0.1:18081   # node 1; 18082 / 18083 for nodes 2 / 3

    curl -s http://127.0.0.1:18081/healthz   # ok
    curl -s http://127.0.0.1:18081/status    # JSON: node_id, n, w, r, lsn, keys
    curl -s http://127.0.0.1:18081/metrics   # Prometheus text

## 6. Optional: Docker on the same VPS

You can run each node in its own container instead of systemd. Single-VPS compose:

`Dockerfile`:

```dockerfile
FROM golang:1.27 AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -o /kvd ./cmd/kvd && CGO_ENABLED=0 go build -o /kvctl ./cmd/kvctl

FROM gcr.io/distroless/static-debian12
COPY --from=build /kvd /kvd
COPY --from=build /kvctl /kvctl
VOLUME /data
ENTRYPOINT ["/kvd"]
```

`docker-compose.yml` (replace `100.101.102.103` with `<TSIP>`):

```yaml
services:
  dkv1:
    build: .
    command: ["-id", "1", "-data", "/data",
              "-peers", "1=0.0.0.0:7001,2=dkv2:7001,3=dkv3:7001"]
    volumes: [ "dkv1-data:/data" ]
    ports: [ "100.101.102.103:7001:7001" ]

  dkv2:
    build: .
    command: ["-id", "2", "-data", "/data",
              "-peers", "1=dkv1:7001,2=0.0.0.0:7001,3=dkv3:7001"]
    volumes: [ "dkv2-data:/data" ]
    ports: [ "100.101.102.103:7002:7001" ]

  dkv3:
    build: .
    command: ["-id", "3", "-data", "/data",
              "-peers", "1=dkv1:7001,2=dkv2:7001,3=0.0.0.0:7001"]
    volumes: [ "dkv3-data:/data" ]
    ports: [ "100.101.102.103:7003:7001" ]

volumes:
  dkv1-data:
  dkv2-data:
  dkv3-data:
```

Inside Compose each node listens on `0.0.0.0:7001` (its own entry) and dials peers by
service name; the host publishes each container on a different Tailscale-IP port so your
laptop uses the same `100.x.y.z:7001/7002/7003` addresses as in the systemd setup.
Note: Docker binds the host ports to the tailscale IP at container start — start the
stack (or `docker compose restart`) after `tailscaled` is up.

```bash
docker compose up --build -d
docker compose logs -f dkv1
./bin/kvctl -addr 100.101.102.103:7001 put foo bar
```

## 7. Backups (important on a single VPS)

Per node, on the VPS:

- `/var/lib/dkv/nX/wal.log` — WAL records since the last snapshot
- `/var/lib/dkv/nX/snapshot-<lsn>.snap` — complete, CRC-verified point-in-time image
  (the last 5 are kept); `*.tmp` files are incomplete writes, ignore them

Copy snapshots off the VPS over the tailnet, e.g. from your laptop:

```bash
mkdir -p dkv-backups
rsync -av --include='snapshot-*.snap' --exclude='*' \
  root@100.101.102.103:/var/lib/dkv/ ./dkv-backups/
```

Restore: stop the node(s), copy `snapshot-*.snap` (+ newer `wal.log` if you have it)
into `/var/lib/dkv/nX/`, start the nodes. An emptied node with the same `-id`/`-peers`
also refills from its peers via anti-entropy after one interval — that works on one VPS
too because the other two processes are alive.

## 8. Limits to know

- Single VPS = single point of failure. You get process-level fault tolerance (kill one
  of the three nodes), not machine-level. Off-host snapshot copies are your only DR.
- No TLS, no auth in the app — rely on Tailscale + ACLs; never expose 7001-7003 publicly
  (no Funnel, no public `-peers` addresses).
- N is fixed at 3 (odd, W=R=2); changing membership means editing `PEERS` and restarting
  all three.
- Whole data set must fit in RAM (no compaction/eviction); deletes are tombstones that
  are never garbage-collected.
- All three nodes share the VPS's CPU/RAM/disk (three fsync-heavy writes per Put).
