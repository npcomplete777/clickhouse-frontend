# Granule

**Granule** is a single-binary observability, operational analytics, and FinOps workbench for ClickHouse.

Most observability UIs built on ClickHouse make one of two compromises: they either lock you into an opinionated OpenTelemetry collector schema (breaking as soon as you point them at an existing enterprise cluster full of custom `MergeTree` wide events, financial ledgers, or CDN logs), or they act as generic SQL clients with zero domain awareness—no trace waterfalls, no differential root-cause analysis, and no protection against off-key scans that OOM a read replica.

Granule sits directly over any local or BYOC ClickHouse cluster with **zero data re-ingestion**.

---

## Design Principles

### 1. Bring Your Own Schema (`pkg/semantic`)
Instead of forcing data through a rigid ingestion pipeline, Granule maps existing tables or views to visual primitives (`wide_events`, `logs`, `traces`, `ai_traces`, `metrics`) via portable YAML `DatasetLens` definitions. Point it at standard OTel tables, ClickHouse 25.12 native `JSON` tables, `system.query_log`, or a ten-billion-row custom settlement ledger; trace pivots, histograms, and cohort diffing light up immediately based on mapped capabilities.

### 2. MergeTree Granule Awareness Before Execution (`internal/guardrail`)
In ClickHouse, an innocent filter that skips the leading `ORDER BY` prefix column degrades from an $O(\log N)$ binary search across sparse index marks into a generic exclusion or full-part scan.

As you type or click filter chips, Granule runs a debounced `EXPLAIN indexes = 1, json = 1` pre-flight (~4 ms), rendering a 32-slot physical **MergeTree Granule Tape** alongside estimated bytes to read. When a query misses the primary key prefix, Granule surfaces the exact sorting-key column needed to prune marks before you execute.

### 3. Bi-Directional AST: Filter Chips ↔ Piped QL ↔ ClickHouse SQL (`internal/ql`)
Incident triage happens left-to-right:

```text
settlement_ledger
| where account_tier == "principal" and settlement_status == "rail_timeout"
| where context.pop == "iad-us-1"
| summarize txns = count(), p99_ms = p99(latency_ms), exposure_usd = sum(amount_usd) by clearing_rail
| sort by exposure_usd desc
```

Granule's compiler automatically:
- Promotes primary-key, partition-key, and `LowCardinality` predicates to `PREWHERE`.
- Resolves dotted paths across ClickHouse 25.12 native `JSON` subcolumns (`context.tls.resumed`) and `Map` bags (`labels['release.sha']`).
- Exposes the exact generated ClickHouse SQL one click away—with a zero-lock-in escape hatch to raw SQL (`$__timeFilter` macros supported).

### 4. Apache Arrow IPC Streaming (`internal/storage/arrowstream`)
Results stream from ClickHouse through Go's `apache/arrow-go/v18` IPC encoder (`application/vnd.apache.arrow.stream`) straight into typed columnar vectors in the browser (`apache-arrow` + `uPlot` Canvas + window-virtualized rows), avoiding JSON serialization churn and React GC stalls.

### 5. Vectorized Pattern Clustering, Service Topology, Cohort Diff & Guarded MCP
- **Log & SQL Signature Clustering (`internal/patterns`)**: Single-pass ClickHouse SIMD RE2 normalization (`<hex>`, `<sha>`, `<id>`, `<ip>`, `<num>`) with 12-bucket sparklines and 1-click static anchor filtering across log bodies and `system.query_log`.
- **Zero-Collector Service Map & Critical-Path Flamegraphs (`internal/topology`)**: Infers live parent-child service & GenAI agent call graphs directly from ClickHouse span tables with zero OTel service-graph collector processors, alongside exclusive self-time waterfall hotspots and top-down icicle flamegraphs.
- **Cohort Diff / BubbleUp (`internal/bubbleup`)**: Introspects `JSONAllPaths()` and `mapKeys()` to run a single vectorized `UNION ALL` comparison between an anomalous slice and baseline traffic in <35 ms.
- **Built-in MCP Server (`granule mcp`, `internal/mcpserver`)**: Exposes 9 cost-bounded, primary-key-aware tools (`list_datasets`, `inspect_table_keys`, `preflight_query`, `execute_piped_query`, `correlate_trace_and_business`, `analyze_anomaly_diff`, `cluster_log_patterns`, `get_service_topology`, `inspect_finops_health`) over `stdio` and HTTP. Every call goes through the same guardrail and policy plugins as the UI, so agents get identical RBAC, PII masking, and cost limits.

### 6. Built-in OTLP Receiver (`internal/otlp`)
`granule dev` listens on `:4317` (OTLP/gRPC) and `:4318` (OTLP/HTTP, protobuf or JSON, gzip) and writes traces, logs, and metrics straight into ClickHouse. `granule demo-traffic` generates correlated multi-service traffic (with periodic `stripe-eu-fallback` 502s) so a fresh install lights up in seconds.

### 7. Open-Core Enterprise Plugins (`ee/`)
`granule-ee` wires these in through `pkg/plugin` interfaces; nothing under `internal/` imports `ee/`.
- **`ee/rbac`**: A ClickHouse SQL tokenizer and recursive rewriter that wraps every physical table reference (CTEs, subqueries, `UNION`, `JOIN`, `EXISTS`, scalar subqueries) in a governed view with a mandatory `tenant_id` predicate and masked PII columns. Blocks `system.*`, `url()`, `file()`, `remote()`, `merge()`, and multi-statement input for tenant principals. Verified by a 20-case adversarial suite executed against live ClickHouse.
- **`ee/quotas`**: Per-role/per-team mark and byte circuit breaker driven by the `EXPLAIN` preflight, returning the exact leading sorting-key column needed to unblock.
- **`ee/finops`**: A primary-key miss heatmap built from `system.query_log` × `system.tables`, plus projection and `AggregatingMergeTree` MV DDL that is only offered after ClickHouse successfully plans it via `EXPLAIN`.

---

## Quick Start

### Prerequisites
- Go `1.25+` and Node `22+`
- A running ClickHouse instance (`24.8+`, `25.x` recommended for native `JSON` subcolumns):
  ```bash
  docker run -d --name clickhouse -p 127.0.0.1:8123:8123 -p 127.0.0.1:9000:9000 clickhouse/clickhouse-server:latest
  ```

### Build & Launch Sandbox (`granule dev`)
```bash
make build
./bin/granule dev --clickhouse-addr 127.0.0.1:9000 --database meridian --listen 127.0.0.1:8080
```

Open **`http://127.0.0.1:8080`** (press **`⌘K`** for the command palette, or **`?`** to open the interactive **INC-409 Virginia Clearing Stall** runbook).

`granule dev` automatically provisions the `meridian` workspace (~45,000 correlated rows across `settlement_ledger`, `runtime_logs`, and `distributed_spans`) and starts a zero-dependency OTLP/HTTP JSON receiver on `/v1/logs` and `/v1/traces`.

### Production Read-Only BYOC Mode (`granule serve`)
```bash
./bin/granule serve \
  --clickhouse-addr "clickhouse://readonly_user:secret@ch-prod.internal:9000/telemetry" \
  --listen 0.0.0.0:8080
```
In `serve` mode, connections enforce `readonly = 2`, per-query byte caps (`max_bytes_to_read`), and AES-256-GCM credential encryption at rest in SQLite (or Postgres via `--postgres-dsn` for stateless multi-replica deployments).

### Multi-Schema Harness & Full Verification
The repo ships a deterministic 1M-row dataset across four schemas — `otel.traces` (450k), `otel.logs` (250k), `genai.agent_runs` (100k), and a non-OTel brownfield `commerce.orders_wide` (200k, with PII) — plus an injected 15-minute `stripe-eu-fallback` outage and 40 workload queries (12 deliberately off-key) for the FinOps views.
```bash
make infra seed       # ClickHouse :18123/:19000 + Postgres :15432, then seed
make verify           # Go -race (live), UI tests, 3 binaries, Playwright E2E, benchmark
```
`make verify` sets `GRANULE_REQUIRE_LIVE=1`, so a live-infra test that would otherwise skip fails instead. Measured results land in [`ARTIFACTS/BENCHMARK_REPORT.md`](ARTIFACTS/BENCHMARK_REPORT.md).

### Guarded MCP Server for Agents (`granule mcp`)
```bash
./bin/granule mcp --clickhouse-addr 127.0.0.1:9000 --database meridian
```

---

## Repository Layout

```text
cmd/
  granule/          OSS single-binary entrypoint (dev, serve, seed, mcp, demo-traffic)
  granule-ee/       Enterprise entrypoint wiring ee/rbac + ee/quotas + ee/finops via pkg/plugin
pkg/
  semantic/         Portable DatasetLens YAML/JSON schema contract
  plugin/           Open-core hooks: ASTPolicyMutator, SQLPolicyRewriter, PreflightQuotaChecker, AuthProvider
internal/
  catalog/          system.tables & system.columns sorting-key introspector
  controlstore/     Metadata store (pure-Go SQLite or pgx Postgres) with AES-256-GCM secrets
  storage/          StorageProvider, clickhouse-go/v2 pool, HTTP ArrowStream passthrough, chDB (!nochdb)
  semantic/presets/ Heuristic & OTel/GenAI/query_log lens auto-detectors
  ql/               Piped QL parser/formatter & PREWHERE compiler (where, search, join, extend, summarize...)
  guardrail/        EXPLAIN indexes=1 analyzer, mark pruning estimator & circuit breaker
  bubbleup/         Single-scan GROUPING SETS spike/cohort diff (brush-to-diff)
  patterns/         In-database RE2 log & SQL signature clustering with sparklines
  topology/         Zero-collector service & GenAI agent call-graph inference
  finops/           system.parts profiler, live cluster vitals & Projection/MV DDL generator
  otlp/             OTLP gRPC (:4317) + HTTP (:4318) receiver and demo-traffic generator
  mcpserver/        Model Context Protocol server (github.com/modelcontextprotocol/go-sdk)
  seed/             Meridian Grid production incident dataset generator (INC-409)
  livetest/         Skip-or-fail gate for tests that need live ClickHouse/Postgres
  server/           Chi HTTP router, Arrow stream framing, SSE progress & embedded SPA
ee/
  rbac/             SQL tokenizer + recursive AST rewriter: tenant isolation & PII masking
  quotas/           Mark/byte circuit breaker and composite EE policy
  finops/           PK-miss heatmap and EXPLAIN-verified projection/MV recommendations
harness/            Deterministic 1M-row, 4-schema seed + ClickHouse config
scripts/            verify_all.sh (full live pipeline) and bench.mjs (benchmark report)
ui/                 React 19 + TypeScript + Apache Arrow (WebWorker) + Canvas grid + uPlot; Playwright in ui/e2e
```
