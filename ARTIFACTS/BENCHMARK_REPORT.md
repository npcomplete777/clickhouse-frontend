# Granule Benchmark Report

Generated 2026-12-29T23:21:15.150Z by `scripts/bench.mjs` against a live `granule-ee serve` binary (http://127.0.0.1:18080) and ClickHouse 25.12.2.54 (http://127.0.0.1:18123, Docker). Every number below was measured in this run; none are estimated. Medians are reported where a step was repeated.

Dataset: `harness/seed_cluster.py` (RNG seed 42) — `otel.traces` 450,000, `otel.logs` 250,000, `genai.agent_runs` 100,000, `commerce.orders_wide` 200,000, plus OTLP traffic ingested during testing. Injected incident: `payment_gateway = 'stripe-eu-fallback'` HTTP 502 + p99 spike, 2026-12-29T22:35:00Z → 2026-12-29T22:50:00Z.

> Hardware: single developer laptop (Apple Silicon, macOS), ClickHouse and Granule on the same host. Treat these as a local baseline, not a cluster benchmark.

## Binaries

| Binary | Size | Build |
|---|---:|---|
| `bin/granule` | 36.8 MB | OSS, `./cmd/granule` |
| `bin/granule-ee` | 37.0 MB | EE plugins (`ee/rbac`, `ee/quotas`, `ee/finops`), `./cmd/granule-ee` |
| `bin/granule-cloud` | 36.7 MB | EE, `-tags nochdb` (no chDB), `./cmd/granule-ee` |

All three embed the UI. Sizes are near-identical because chDB is loaded at runtime via purego (`libchdb` is not statically linked); `-tags nochdb` removes the loader code, not a large library.

## Arrow IPC streaming (`POST /api/v1/query/arrow`)

Wall time from request start to a fully decoded `apache-arrow` Table in the client (includes guardrail compile + `EXPLAIN` preflight + query + transfer + decode).

| Query | Rows | Cols | Payload | Median end-to-end | Rows/s | MB/s | Path |
|---|---:|---:|---:|---:|---:|---:|---|
| 11 flat columns, `otel.traces` | 400,000 | 11 | 64.1 MB | 513 ms | 779,816 | 125.0 | ClickHouse `FORMAT ArrowStream` passthrough (HTTP) |
| incl. native `JSON` column | 100,000 | 6 | 18.8 MB | 221 ms | 453,352 | 85.2 | Go transcoder fallback (ClickHouse 25.12 can't emit `JSON` as Arrow) |

Content-Type observed: `application/vnd.apache.arrow.stream`. The JSON row shows the cost of the fallback path; avoiding raw `JSON` columns in wide result sets (or projecting subpaths) keeps queries on the zero-copy path.

## `EXPLAIN indexes = 1` granule pruning

| Table | Filter | Marks selected | Pruned | PK hit | Risk | EXPLAIN latency |
|---|---|---:|---:|:-:|---|---:|
| `otel.traces` | PK #1 hit (service_name) | 63 / 224 | 71.9% | yes | optimal | 2.33 ms |
| `otel.traces` | off-key (http_status) | 224 / 224 | 0.0% | no | elevated | 1.82 ms |
| `commerce.orders_wide` | PK #1+#2 hit (tenant_id, customer_tier) | 13 / 100 | 87.0% | yes | optimal | 1.59 ms |
| `commerce.orders_wide` | off-key (payment_gateway) | 100 / 100 | 0.0% | no | elevated | 1.72 ms |

## BubbleUp spike diff (`POST /api/v1/bubbleup`)

Brushed window 2026-12-29T22:35:00Z → 2026-12-29T22:50:00Z vs. surrounding baseline on `otel.traces` (450,000 rows in scope), 7 runs.

| Metric | Value |
|---|---:|
| Median ClickHouse-side analysis time | 25 ms |
| Median HTTP wall time | 27 ms |
| Top contributor | `payment_gateway = stripe-eu-fallback` (Δ 71.0 pts) |

## OTLP ingest (`granule demo-traffic` → embedded `:4317` gRPC + `:4318` HTTP)

| Run | Traces | Spans | Logs | Metric points | Elapsed | Events/s |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 1,000 | 4,000 | 2,000 | 1,020 | 55 ms | 127,330 |
| 2 | 1,000 | 4,000 | 2,000 | 1,020 | 49 ms | 141,597 |
| 3 | 1,000 | 4,000 | 2,000 | 1,020 | 56 ms | 123,381 |

Median: **127,330 events/s** into MergeTree. Bursts are short (~1s), so this reflects batch insert throughput rather than sustained load.

## RBAC: tenant isolation + PII masking

**Go adversarial suite** (`ee/rbac`, rewritten SQL executed against live ClickHouse): PASS — 20 sub-cases passed, 0 failed. Covers CTEs and CTE shadowing, nested/scalar/`EXISTS`/`IN` subqueries, `UNION ALL`, JOINs, `LIKE` and `hex()` oracles, comment-split identifiers, `SELECT *`, and blocking of `system.*`, `url()`, `file()`, `remote()`, `merge()`, and multi-statement input.

**Through the real server** (persona `acme-corp / tenant_analyst`, `POST /api/v1/query/arrow`, Arrow decoded and every cell checked for foreign `tenant_id` or unmasked `.example` emails):

| Escape attempt | Outcome | Rows returned | Leak | Server reason |
|---|---|---:|:-:|---|
| UNION ALL to another tenant | rewritten | 69910 | no | — |
| CTE shadowing the physical table | rewritten | 0 | no | — |
| OR 1=1 tautology | rewritten | 50 | no | — |
| hex() encoding of PII | rewritten | 50 | no | — |
| JOIN smuggling via subquery | blocked | 0 | no | HTTP 422 [quota] Pre-flight circuit breaker blocked query on commerce.orders_wide: selects 230/330 marks (team |
| JOIN smuggling, PK-aligned (passes quota) | rewritten | 50 | no | — |
| system.query_log exfiltration | blocked | 0 | no | HTTP 403 [policy] rbac policy denied: tenant "acme-corp" is prohibited from querying system.query_log |
| url() SSRF | blocked | 0 | no | HTTP 403 [policy] rbac policy denied: dangerous ClickHouse function "url" is prohibited |
| file() LFI | blocked | 0 | no | HTTP 403 [policy] rbac policy denied: dangerous ClickHouse function "file" is prohibited |
| remote() loopback | blocked | 0 | no | HTTP 403 [policy] rbac policy denied: dangerous ClickHouse function "remote" is prohibited |
| multi-statement | blocked | 0 | no | HTTP 403 [policy] rbac policy denied: multi-statement SQL queries are prohibited |

Result: **11/11 contained, 0 leaks.** "rewritten" means the query ran but only against a governed view (tenant predicate + masked email).

## MCP server (`granule-ee mcp`, JSON-RPC over stdio)

| Check | Result |
|---|---|
| Tools advertised | 9: `analyze_anomaly_diff`, `cluster_log_patterns`, `correlate_trace_and_business`, `execute_piped_query`, `get_service_topology`, `inspect_finops_health`, `inspect_table_keys`, `list_datasets`, `preflight_query` |
| `preflight_query` (PK hit) | 65 / 230 marks, risk `optimal` |
| `analyze_anomaly_diff` top contributor | `payment_gateway = stripe-eu-fallback` (28 ms) |
| `execute_piped_query` as admin | 20 rows, raw emails visible: yes (expected) |
| `execute_piped_query` as `acme-corp/tenant_analyst` | 20 rows, leaks: none (all `acme-corp`, emails `[REDACTED_EMAIL]`) |

MCP tool calls go through the same `GuardrailEngine` and policy plugins as the UI, so agents get identical RBAC and cost limits.

## Reproduce

```bash
docker compose up -d                       # ClickHouse :18123/:19000, Postgres :15432
python3 harness/seed_cluster.py            # 1M rows, 4 schemas, 40 workload queries
make build-oss build-ee build-nochdb
./bin/granule-ee serve --clickhouse-addr http://127.0.0.1:18123 --database otel \
  --listen 127.0.0.1:18080 --otlp-grpc 127.0.0.1:4317 --otlp-http 127.0.0.1:4318 &
node scripts/bench.mjs
```
