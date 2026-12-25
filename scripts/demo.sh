#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
make build >/dev/null
DATA=$(mktemp -d)
PEERS="1=127.0.0.1:17001,2=127.0.0.1:17002,3=127.0.0.1:17003"

start() { # start <id> -> prints pid on stdout
  ./bin/kvd -id "$1" -peers "$PEERS" -data "$DATA/node$1" -anti-entropy-interval 1s >"$DATA/node$1.log" 2>&1 &
  echo $!
}
cleanup() {
  kill ${P1:-} ${P2:-} ${P3:-} 2>/dev/null || true
  rm -rf "$DATA"
}
trap cleanup EXIT

P1=$(start 1); P2=$(start 2); P3=$(start 3)
sleep 0.5

echo "put foo=bar via node 1: $(./bin/kvctl -addr 127.0.0.1:17001 put foo bar)"
echo "get foo via node 3: $(./bin/kvctl -addr 127.0.0.1:17003 get foo)"

echo "kill -9 node 2"
kill -9 "$P2"
sleep 0.2

echo "put foo=baz via node 1: $(./bin/kvctl -addr 127.0.0.1:17001 put foo baz)"
echo "get foo via node 3: $(./bin/kvctl -addr 127.0.0.1:17003 get foo)"

echo "restart node 2, wait for anti-entropy"
P2=$(start 2)
sleep 2.5
if grep -q baz "$DATA/node2/wal.log"; then
  echo "node 2 wal contains foo=baz: yes"
else
  echo "node 2 wal contains foo=baz: no"
  exit 1
fi
