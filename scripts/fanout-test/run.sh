#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
dir=scripts/fanout-test
out=$(mktemp -d /tmp/fanout-bridge.XXXXXX)
echo "Results: $out"
dc(){ docker compose -p "bridgebench$$" -f "$dir/compose.yaml" "$@"; }
export CGO_ENABLED=0
go build -o "$out/client" "./$dir"
build=(before after)
variants=(before 2 4 8 16)
if [[ -n ${DIRECT_SNAPSHOT:-} ]]; then
  build+=(direct)
  variants+=(direct)
fi
for v in "${build[@]}"; do
  mkdir "$out/$v"
  if [[ $v == before ]]; then
    git archive bc6c8ff internal go.mod go.sum | tar -x -C "$out/$v"
    sed 's@// BASELINE_WORKERS@m.broadcastJobChan=make(chan *BroadcastJob,BroadcastJobChanSize);m.StartWorkers()@' "$dir/legacy.go.txt" > "$out/$v/internal/ws/bridge_test.go"
  elif [[ $v == direct ]]; then
    cp -r "$DIRECT_SNAPSHOT"/{internal,go.mod,go.sum} "$out/$v"
    cp "$dir/legacy.go.txt" "$out/$v/internal/ws/bridge_test.go"
  else
    cp -r internal go.mod go.sum "$out/$v"
    cp "$dir/server.go.txt" "$out/$v/internal/ws/bridge_test.go"
  fi
  (cd "$out/$v";go test -c -o "$out/$v.test" ./internal/ws)
done
trap 'dc down -v -t 1' EXIT
dc up -d redis
for round in 0 1 2; do
 for i in "${!variants[@]}"; do
  v=${variants[$(((i+round*2)%${#variants[@]}))]}
  binary=$v
  if [[ $v =~ ^[0-9]+$ ]]; then binary=after; fi
  dc up --force-recreate -d -t 1 server benchmark
  dc cp "$out/$binary.test" server:/tmp/server
  dc cp "$out/client" benchmark:/tmp/client
  dc exec -T -d -e SHARDS="$v" server /tmp/server -test.run '^TestFanoutServer$' -test.timeout 4m
  echo "$v" | tee -a "$out/results.log"
  dc exec -T benchmark /tmp/client | tee -a "$out/results.log"
  for svc in server benchmark; do
    echo "$svc" >> "$out/resources.log"
    dc exec -T "$svc" sh -c "cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/memory.peak" >> "$out/resources.log" || true
  done
done
done
