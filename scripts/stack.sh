#!/bin/bash
# Starts the compose stack and every role from target/release, as the README describes, for the
# e2e/chaos suites (nightly CI and local runs). Logs go to stack-logs/. Stop: scripts/stack.sh down
set -euo pipefail
cd "$(dirname "$0")/.."
if [ "${1:-}" = down ]; then
  pkill -f 'target/release/moneta' || true
  docker compose down -v
  exit 0
fi
set -a; . deploy/local.env; set +a
docker compose up -d --build etcd pg1 pg2 pg3 pg4 pg5 kafka1 kafka2 kafka3
docker compose up -d haproxy backup
docker compose run --rm topics
P() { docker compose exec -T "$1" psql -h 127.0.0.1 -U postgres -Atc "$2" 2>/dev/null || true; }
for i in $(seq 120); do
  for n in 1 2 3 4 5; do
    [ "$(P pg$n "select count(*) from pg_stat_replication where state='streaming' and not pg_is_in_recovery()")" = 4 ] && break 2
  done
  sleep 2
done
B=target/release/moneta
until $B migrate; do sleep 2; done
mkdir -p stack-logs
$B fake-apis                                > stack-logs/fake-apis.log 2>&1 &
$B processor --metrics-addr 127.0.0.1:9201  > stack-logs/processor1.log 2>&1 &
$B processor --metrics-addr 127.0.0.1:9202  > stack-logs/processor2.log 2>&1 &
$B http      --metrics-addr 127.0.0.1:9200  > stack-logs/http.log 2>&1 &
$B dispersions --metrics-addr 127.0.0.1:9203 > stack-logs/dispersions.log 2>&1 &
for i in $(seq 60); do
  [ "$(curl -s -o /dev/null -w '%{http_code}' localhost:8080/readyz)" = 200 ] && echo "stack ready" && exit 0
  sleep 2
done
echo "gateway never became ready" >&2
exit 1
