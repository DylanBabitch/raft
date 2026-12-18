#!/usr/bin/env bash
# Benchmarks docker clusters of different sizes, writes bench/results.json
# NODES="3 5 7" CLIENTS="8 64" DURATION=8s ./bench/cluster.sh
set -euo pipefail
cd "$(dirname "$0")/.."

NODES=${NODES:-"1 3 5 7 9 11 15 21 31 41 51"}
CLIENTS=${CLIENTS:-"8 32 128 512"}
DURATION=${DURATION:-8s}
OUT=${OUT:-bench/results.json}
PROJECT=raftbench
IMAGE=raftd-bench
BASE_PORT=9100

TMP=$(mktemp -d)
COMPOSE=$TMP/compose.yml
RUNS=$TMP/runs.jsonl
: > "$RUNS"

down() { docker compose -p $PROJECT -f "$COMPOSE" down -v --remove-orphans >/dev/null 2>&1 || true; }
cleanup() { down; rm -rf "$TMP"; }
trap cleanup EXIT

# the kernel ARP table is shared by every container, each node needs an entry per peer
arp_max=$(cat /proc/sys/net/ipv4/neigh/default/gc_thresh3)
for n in $NODES; do
	if [ $((n * (n - 1))) -gt "$arp_max" ]; then
		echo "warning: $n nodes need ~$((n * (n - 1))) ARP entries, limit is $arp_max, expect dropped packets" >&2
		echo "  sudo sysctl -w net.ipv4.neigh.default.gc_thresh3=16384 net.ipv4.neigh.default.gc_thresh2=8192" >&2
	fi
done

echo "building image and raftbench"
docker build -q -f dockerfile -t $IMAGE . >/dev/null
go build -o "$TMP/raftbench" ./cmd/raftbench

# compose file for an n node cluster, http on BASE_PORT+id
gen() {
	local n=$1 peers="" hpeers="" seeds=""
	for i in $(seq 1 "$n"); do
		peers+="$i=node$i:5000,"
		hpeers+="$i=localhost:$((BASE_PORT + i)),"
		seeds+="localhost:$((BASE_PORT + i)),"
	done
	SEEDS=${seeds%,}
	{
		echo "services:"
		for i in $(seq 1 "$n"); do
			cat <<EOF
  node$i:
    image: $IMAGE
    command: ["--id=$i", "--addr=:5000", "--http=:8080", "--data-dir=/data", "--peers=${peers%,}", "--http-peers=${hpeers%,}"]
    ports: ["$((BASE_PORT + i)):8080"]
EOF
		done
	} > "$COMPOSE"
}

# prints the leader's id once there is one
leader() {
	local n=$1
	for _ in $(seq 1 150); do
		for i in $(seq 1 "$n"); do
			if curl -s -m 1 "localhost:$((BASE_PORT + i))/status" | grep -q '"isLeader":true'; then
				echo "$i"
				return
			fi
		done
		sleep 0.2
	done
	echo "no leader after 30s" >&2
	return 1
}

up() {
	gen "$1"
	down
	docker compose -p $PROJECT -f "$COMPOSE" up -d --quiet-pull >/dev/null 2>&1
	leader "$1" >/dev/null
}

# adds one run to RUNS: nodes scenario killed_node result_file
record() {
	local res=null
	[ -s "$4" ] && res=$(tr -d '\n\t' < "$4")
	printf '{"nodes": %s, "scenario": "%s", "killed_node": %s, "result": %s}\n' "$1" "$2" "$3" "$res" >> "$RUNS"
	rm -f "$4"
}

for n in $NODES; do
	# max commits/sec, fresh cluster per run so the log starts empty
	for c in $CLIENTS; do
		echo "== $n nodes, $c clients"
		up "$n"
		"$TMP/raftbench" --addr="$SEEDS" --c="$c" --d="$DURATION" --verify --json="$TMP/r.json" || true
		record "$n" steady null "$TMP/r.json"
	done

	# kill the leader partway through
	if [ "$n" -ge 3 ]; then
		c=$(echo "$CLIENTS" | awk '{print $1}')
		echo "== $n nodes, $c clients, leader killed"
		up "$n"
		killed=$(leader "$n") # find it before the load, so the kill lands on time
		"$TMP/raftbench" --addr="$SEEDS" --c="$c" --d="$DURATION" --verify --json="$TMP/r.json" &
		bench=$!
		sleep 3
		docker compose -p $PROJECT -f "$COMPOSE" kill "node$killed" >/dev/null 2>&1
		wait $bench || true
		record "$n" failover "$killed" "$TMP/r.json"
	fi
done

{
	printf '{\n"generated": "%s",\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
	printf '"host": {"cpus": %s, "os": "%s", "docker": "%s", "arp_gc_thresh3": %s},\n' "$(nproc)" "$(uname -sr)" "$(docker version -f '{{.Server.Version}}')" "$arp_max"
	printf '"config": {"nodes": "%s", "clients": "%s", "duration": "%s", "storage": "FileStorage, fsync per save"},\n' "$NODES" "$CLIENTS" "$DURATION"
	printf '"runs": [\n'
	paste -sd, "$RUNS"
	printf ']\n}\n'
} > "$OUT"
echo "wrote $OUT"
