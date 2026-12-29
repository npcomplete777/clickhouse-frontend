#!/usr/bin/env bash
# End-to-end verification against live infrastructure. No mocks: every stage talks to a real
# ClickHouse (Docker, :18123/:19000) and Postgres (:15432).
#
#   ./scripts/verify_all.sh            # full run: infra, seed, Go, UI, binaries, Playwright, benchmark
#   ./scripts/verify_all.sh --no-bench # skip the benchmark report
#   SKIP_INFRA=1 ./scripts/verify_all.sh   # reuse already-running containers
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

CH_HTTP="${CH_HTTP_URL:-http://127.0.0.1:18123}"
E2E_PORT="${GRANULE_E2E_PORT:-18080}"
RUN_BENCH=1
for arg in "$@"; do
  case "$arg" in
    --no-bench) RUN_BENCH=0 ;;
    *) echo "unknown flag: $arg" >&2; exit 2 ;;
  esac
done

step() { printf '\n\033[1;33m==> %s\033[0m\n' "$*"; }
DAEMON_PID=""
cleanup() {
  if [[ -n "$DAEMON_PID" ]] && kill -0 "$DAEMON_PID" 2>/dev/null; then
    kill "$DAEMON_PID" 2>/dev/null || true
    wait "$DAEMON_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

if [[ "${SKIP_INFRA:-0}" != "1" ]]; then
  step "Starting ClickHouse + Postgres (docker compose)"
  docker compose up -d
fi

step "Waiting for ClickHouse at $CH_HTTP"
for _ in $(seq 1 60); do
  curl -fsS "$CH_HTTP/ping" >/dev/null 2>&1 && break
  sleep 1
done
curl -fsS "$CH_HTTP/?query=SELECT%20version()"

step "Seeding 1M rows across otel / genai / commerce (seed 42) + workload queries"
python3 harness/seed_cluster.py --http-url "$CH_HTTP"

step "go vet + open-core boundary check"
go vet ./...
if grep -rn "clickhouse-frontend/ee/" internal/ pkg/ cmd/granule/ ; then
  echo "open-core violation: OSS code imports ee/*" >&2
  exit 1
fi

step "Go tests (-race, live ClickHouse + Postgres; skips are failures here)"
GRANULE_REQUIRE_LIVE=1 GRANULE_CH_NATIVE=127.0.0.1:19000 go test -count=1 -race ./pkg/... ./internal/... ./ee/...

step "UI: typecheck, unit tests, production bundle"
npm --prefix ui ci --no-audit --no-fund
npm --prefix ui test
npm --prefix ui run build

step "Building granule (OSS), granule-ee, granule-cloud (-tags nochdb)"
mkdir -p bin
go build -ldflags="-s -w" -trimpath -o bin/granule ./cmd/granule
go build -ldflags="-s -w" -trimpath -o bin/granule-ee ./cmd/granule-ee
go build -tags nochdb -ldflags="-s -w" -trimpath -o bin/granule-cloud ./cmd/granule-ee
ls -lh bin/

step "Launching bin/granule-ee serve on :$E2E_PORT (OTLP :4317/:4318)"
STATE_DB="$(mktemp -t granule-verify).sqlite"
./bin/granule-ee serve \
  --state-db "$STATE_DB" \
  --clickhouse-addr "$CH_HTTP" \
  --database otel \
  --listen "127.0.0.1:$E2E_PORT" \
  --otlp-grpc 127.0.0.1:4317 \
  --otlp-http 127.0.0.1:4318 &
DAEMON_PID=$!
for _ in $(seq 1 40); do
  curl -fsS "http://127.0.0.1:$E2E_PORT/api/v1/health" >/dev/null 2>&1 && break
  sleep 0.5
done
curl -fsS "http://127.0.0.1:$E2E_PORT/api/v1/health"; echo

step "OTLP demo traffic into :4317 / :4318"
./bin/granule demo-traffic --otlp-grpc 127.0.0.1:4317 --otlp-http 127.0.0.1:4318 --traces 500

step "Playwright E2E (headless Chromium vs. the compiled binary)"
GRANULE_E2E_URL="http://127.0.0.1:$E2E_PORT" npm --prefix ui run test:e2e

if [[ "$RUN_BENCH" == "1" ]]; then
  step "Benchmark -> ARTIFACTS/BENCHMARK_REPORT.md"
  GRANULE_URL="http://127.0.0.1:$E2E_PORT" node scripts/bench.mjs >/dev/null
  echo "wrote ARTIFACTS/BENCHMARK_REPORT.md"
fi

step "All verification stages passed"
