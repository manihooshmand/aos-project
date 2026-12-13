#!/usr/bin/env bash
# run.sh — orchestrates all 10 scenarios for both experiments.
# Usage:
#   ./run.sh build     # build all images once
#   ./run.sh cache     # run experiment 1 (cache vs DB), 5 scenarios
#   ./run.sh nginx     # run experiment 2 (nginx distribution), 5 scenarios
#   ./run.sh all       # build + cache + nginx
#   ./run.sh clean     # remove containers + results
# Robust: does NOT use --wait/--build on every up; one scenario failing
# does not abort the rest; prints container status so failures are visible.
set -uo pipefail
cd "$(dirname "$0")"
DC="docker compose"
RESULTS=./results
mkdir -p "$RESULTS"

build() {
  echo "==> Building images..."
  $DC -f docker-compose.yml       build || { echo "BUILD FAILED (cache compose)"; return 1; }
  $DC -f docker-compose.nginx.yml build || { echo "BUILD FAILED (nginx compose)"; return 1; }
  echo "==> Build done."
}

# cid <service> -> container id of that compose service (first replica)
cid() { $DC ps -q "$1" 2>/dev/null | head -1; }

# run_cache <name> <redis_hosts> <mongo_hosts> <extra_services...>
run_cache() {
  local name="$1" rh="$2" mh="$3"; shift 3
  local extras="$*"
  echo ""
  echo "================== [$name] redis=[$rh] mongo=[$mh] extras=[$extras] =================="
  export REDIS_HOSTS="$rh" MONGO_HOSTS="$mh" SCENARIO="$name"
  echo "  -> starting data + post services..."
  $DC up -d redis1 mongo1 post $extras 2>&1 | sed 's/^/     /'
  echo "  -> waiting 8s for services to be ready..."
  sleep 8
  echo "  -> container status:"
  $DC ps 2>&1 | sed 's/^/     /'
  # seed mongo (idempotent: drops+reinserts). seed.py polls mongo for 30s.
  echo "  -> seeding mongo ($mh)..."
  $DC run --rm seed 2>&1 | sed 's/^/     /' || echo "     [seed FAILED]"
  # flush redis so each scenario starts cold
  for h in $(echo "$rh" | tr ',' ' '); do
    local c=$(cid "$h")
    if [ -n "$c" ]; then
      docker exec "$c" redis-cli FLUSHALL >/dev/null 2>&1 && echo "     flushed $h ($c)" || echo "     flush $h failed"
    fi
  done
  # start stats collector (background) then run loadgen (foreground, blocks ~30s)
  echo "  -> starting stats collector..."
  $DC up -d stats 2>&1 | sed 's/^/     /'
  sleep 1
  echo "  -> running loadgen (30s)..."
  $DC run --rm loadgen 2>&1 | sed 's/^/     /' || echo "     [loadgen FAILED]"
  $DC stop stats >/dev/null 2>&1 || true
  # collect outputs
  if [ -f "$RESULTS/result.csv" ]; then
    mv -f "$RESULTS/result.csv" "$RESULTS/${name}.csv"
    echo "  -> wrote results/${name}.csv"
  else
    echo "  -> !! NO result.csv produced for $name (loadgen probably failed)"
  fi
  if [ -f "$RESULTS/stats.csv" ]; then
    mv -f "$RESULTS/stats.csv" "$RESULTS/${name}_stats.csv"
    echo "  -> wrote results/${name}_stats.csv"
  else
    echo "  -> !! NO stats.csv produced for $name"
  fi
  $DC down -v --remove-orphans >/dev/null 2>&1 || true
  echo "================== [$name] done =================="
}

cache() {
  run_cache A1 "redis1"               "mongo1"
  run_cache A2 "redis1,redis2"        "mongo1"          redis2
  run_cache A3 "redis1,redis2,redis3" "mongo1"          redis2 redis3
  run_cache A4 "redis1"               "mongo1,mongo2"   mongo2
  run_cache A5 "redis1,redis2"        "mongo1,mongo2"   redis2 mongo2
  echo ""
  echo "==> Experiment 1 (cache vs DB) complete. Results: $RESULTS/A*.csv"
}

# run_nginx <name> <override-file>
run_nginx() {
  local name="$1" ov="$2"
  echo ""
  echo "================== [$name] override=$ov =================="
  export SCENARIO="$name"
  local DCN="$DC -f docker-compose.nginx.yml -f $ov"
  echo "  -> starting echo + nginx..."
  $DCN up -d echo nginx 2>&1 | sed 's/^/     /'
  echo "  -> waiting 5s..."
  sleep 5
  echo "  -> container status:"
  $DCN ps 2>&1 | sed 's/^/     /'
  echo "  -> starting stats collector..."
  $DCN up -d stats 2>&1 | sed 's/^/     /'
  sleep 1
  echo "  -> running loadgen (30s)..."
  $DCN run --rm loadgen 2>&1 | sed 's/^/     /' || echo "     [loadgen FAILED]"
  $DCN stop stats >/dev/null 2>&1 || true
  if [ -f "$RESULTS/result.csv" ]; then
    mv -f "$RESULTS/result.csv" "$RESULTS/${name}.csv"
    echo "  -> wrote results/${name}.csv"
  else
    echo "  -> !! NO result.csv produced for $name"
  fi
  if [ -f "$RESULTS/stats.csv" ]; then
    mv -f "$RESULTS/stats.csv" "$RESULTS/${name}_stats.csv"
    echo "  -> wrote results/${name}_stats.csv"
  else
    echo "  -> !! NO stats.csv produced for $name"
  fi
  $DCN down -v --remove-orphans >/dev/null 2>&1 || true
  echo "================== [$name] done =================="
}

nginx() {
  run_nginx B1 scenarios/nginx/B1.yml
  run_nginx B2 scenarios/nginx/B2.yml
  run_nginx B3 scenarios/nginx/B3.yml
  run_nginx B4 scenarios/nginx/B4.yml
  run_nginx B5 scenarios/nginx/B5.yml
  echo ""
  echo "==> Experiment 2 (nginx distribution) complete. Results: $RESULTS/B*.csv"
}

clean() {
  $DC -f docker-compose.yml       down --remove-orphans -v >/dev/null 2>&1 || true
  $DC -f docker-compose.nginx.yml down --remove-orphans -v >/dev/null 2>&1 || true
  rm -f "$RESULTS"/*.csv 2>/dev/null || true
  echo "cleaned."
}

case "${1:-all}" in
  build) build ;;
  cache) cache ;;
  nginx) nginx ;;
  all)   build; cache; nginx ;;
  clean) clean ;;
  *) echo "usage: $0 {build|cache|nginx|all|clean}"; exit 1 ;;
esac
echo ""
echo "==> All done. Zip results/ and send it back:  cd optimization && zip -r results.zip results/"
