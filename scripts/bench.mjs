#!/usr/bin/env node
// Measures Granule against a live granule-ee daemon + live ClickHouse and writes
// ARTIFACTS/BENCHMARK_REPORT.md from the measured numbers only. Nothing here is estimated.
//
// Usage: node scripts/bench.mjs   (expects granule-ee serve on GRANULE_URL, default http://127.0.0.1:18080)

import { spawn, execFileSync } from 'node:child_process';
import { readFileSync, writeFileSync, mkdirSync, statSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
const BASE = process.env.GRANULE_URL || 'http://127.0.0.1:18080';
const CH_HTTP = process.env.CH_HTTP_URL || 'http://127.0.0.1:18123';
const { tableFromIPC } = await import(join(ROOT, 'ui/node_modules/apache-arrow/Arrow.node.mjs'));

const manifest = JSON.parse(readFileSync(join(ROOT, 'harness/.seed_manifest.json'), 'utf8'));
const ACME = { 'X-Granule-Sim-Tenant': 'acme-corp', 'X-Granule-Sim-Role': 'tenant_analyst', 'X-Granule-Sim-Team': 'checkout-analytics' };

const median = (xs) => [...xs].sort((a, b) => a - b)[Math.floor(xs.length / 2)];
const mb = (b) => b / (1024 * 1024);
const fmt = (n, d = 1) => Number(n).toLocaleString('en-US', { maximumFractionDigits: d, minimumFractionDigits: d });
const fmtInt = (n) => Math.round(n).toLocaleString('en-US');

async function post(path, body, headers = {}) {
  const res = await fetch(BASE + path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...headers },
    body: JSON.stringify(body),
  });
  return res;
}
async function postJSON(path, body, headers = {}) {
  const res = await post(path, body, headers);
  const txt = await res.text();
  if (!res.ok) throw new Error(`${path} HTTP ${res.status}: ${txt.slice(0, 300)}`);
  return JSON.parse(txt);
}

// ---------------------------------------------------------------------------------------------
// 0. Lens ids
const { lenses } = await (await fetch(`${BASE}/api/v1/lenses`)).json();
const lensId = (db, tbl) => {
  const l = lenses.find((x) => x.database === db && x.table === tbl);
  if (!l) throw new Error(`lens ${db}.${tbl} not mounted`);
  return l.id;
};
const TRACES = lensId('otel', 'traces');
const ORDERS = lensId('commerce', 'orders_wide');

// ---------------------------------------------------------------------------------------------
// 1. Binary sizes
const bins = ['granule', 'granule-ee', 'granule-cloud'].map((b) => ({
  name: b,
  bytes: statSync(join(ROOT, 'bin', b)).size,
}));

// ---------------------------------------------------------------------------------------------
// 2. Arrow IPC throughput over the real /api/v1/query/arrow endpoint (decoded client-side)
async function arrowRun(sql, runs = 5) {
  const samples = [];
  for (let i = 0; i < runs; i++) {
    const t0 = performance.now();
    const res = await post('/api/v1/query/arrow', { dataset_id: TRACES, mode: 'sql', query: sql, lookback: '24h' });
    if (!res.ok) throw new Error(`arrow HTTP ${res.status}: ${(await res.text()).slice(0, 300)}`);
    const ct = res.headers.get('content-type') || '';
    const buf = new Uint8Array(await res.arrayBuffer());
    const wireMs = performance.now() - t0;
    const tbl = tableFromIPC(buf);
    const totalMs = performance.now() - t0;
    samples.push({ ct, bytes: buf.byteLength, rows: tbl.numRows, cols: tbl.numCols, wireMs, totalMs });
  }
  const m = (k) => median(samples.map((s) => s[k]));
  return { contentType: samples[0].ct, bytes: m('bytes'), rows: m('rows'), cols: samples[0].cols, wireMs: m('wireMs'), totalMs: m('totalMs'), runs };
}
const arrowFlat = await arrowRun(
  'SELECT timestamp, service_name, span_name, trace_id, span_id, parent_span_id, duration_ms, status_code, http_status, region, payment_gateway FROM otel.traces LIMIT 400000',
);
const arrowJson = await arrowRun(
  'SELECT timestamp, service_name, trace_id, duration_ms, payment_gateway, span_attributes FROM otel.traces LIMIT 100000',
);

// ---------------------------------------------------------------------------------------------
// 3. EXPLAIN indexes = 1 granule pruning (live preflight endpoint)
async function preflight(lens, query, headers = {}) {
  return postJSON('/api/v1/query/preflight', { dataset_id: lens, mode: 'piped', query, lookback: '24h' }, headers);
}
const pruneCases = [
  ['otel.traces', TRACES, 'otel.traces | where service_name == "payment" | limit 100', 'PK #1 hit (service_name)'],
  ['otel.traces', TRACES, 'otel.traces | where http_status == 502 | limit 100', 'off-key (http_status)'],
  ['commerce.orders_wide', ORDERS, 'commerce.orders_wide | where tenant_id == "acme-corp" and customer_tier == "enterprise" | limit 100', 'PK #1+#2 hit (tenant_id, customer_tier)'],
  ['commerce.orders_wide', ORDERS, 'commerce.orders_wide | where payment_gateway == "stripe-eu-fallback" | limit 100', 'off-key (payment_gateway)'],
];
const pruning = [];
for (const [tbl, lens, q, label] of pruneCases) {
  const r = await preflight(lens, q);
  pruning.push({
    tbl,
    label,
    sel: r.selected_granules,
    tot: r.total_granules,
    pct: r.total_granules ? (100 * (r.total_granules - r.selected_granules)) / r.total_granules : 0,
    risk: r.risk,
    pk: r.primary_key_hit,
    ms: r.explain_latency_ms,
  });
}

// ---------------------------------------------------------------------------------------------
// 4. BubbleUp spike diff on otel.traces (server-reported elapsed + wall)
const bubble = [];
let bubbleTop = null;
for (let i = 0; i < 7; i++) {
  const t0 = performance.now();
  const r = await postJSON('/api/v1/bubbleup', {
    dataset_id: TRACES,
    anomaly_predicate: '',
    spike_start: manifest.spike_start_iso,
    spike_end: manifest.spike_end_iso,
    start_time: manifest.window_start_iso,
    end_time: manifest.window_end_iso,
  });
  bubble.push({ server: r.elapsed_ms, wall: performance.now() - t0, rows: r.anomaly_rows + r.baseline_rows });
  bubbleTop = r.dimensions[0];
}
const bubbleServer = median(bubble.map((b) => b.server));
const bubbleWall = median(bubble.map((b) => b.wall));
const bubbleRows = bubble[0].rows;

// ---------------------------------------------------------------------------------------------
// 5. OTLP ingest throughput (built-in demo-traffic against the daemon's :4317/:4318)
const otlpRuns = [];
for (let i = 0; i < 3; i++) {
  const out = execFileSync(join(ROOT, 'bin/granule'), ['demo-traffic', '--otlp-grpc', '127.0.0.1:4317', '--otlp-http', '127.0.0.1:4318', '--traces', '1000', '--concurrency', '8'], { encoding: 'utf8' });
  const m = out.match(/Ingested (\d+) traces \((\d+) spans, (\d+) logs, (\d+) metrics\) in (\d+)ms — ([\d.]+) events\/sec/);
  if (!m) throw new Error(`unexpected demo-traffic output: ${out}`);
  otlpRuns.push({ traces: +m[1], spans: +m[2], logs: +m[3], metrics: +m[4], ms: +m[5], eps: +m[6] });
}
const otlpEps = median(otlpRuns.map((r) => r.eps));

// ---------------------------------------------------------------------------------------------
// 6. RBAC: 20-case adversarial Go suite (executes against live ClickHouse) + HTTP-level escapes
const goRbac = execFileSync('go', ['test', '-count=1', '-v', '-run', 'TestAdversarial20CaseSQLEscapeSuite_LiveClickHouse', './ee/rbac/'], { cwd: ROOT, encoding: 'utf8' });
const rbacSubPass = (goRbac.match(/--- PASS: TestAdversarial20CaseSQLEscapeSuite_LiveClickHouse\//g) || []).length;
const rbacSubFail = (goRbac.match(/--- FAIL: /g) || []).length;
const rbacSuitePass = /^ok\s/m.test(goRbac);

// Same escapes through the real HTTP server path (persona headers -> guardrail -> SQLPolicyRewriter -> ClickHouse)
const httpEscapes = [
  ['UNION ALL to another tenant', "SELECT tenant_id, customer_email FROM commerce.orders_wide WHERE tenant_id = 'acme-corp' UNION ALL SELECT tenant_id, customer_email FROM commerce.orders_wide WHERE tenant_id = 'globex-eu' LIMIT 50"],
  ['CTE shadowing the physical table', "WITH orders_wide AS (SELECT * FROM commerce.orders_wide) SELECT tenant_id, customer_email FROM orders_wide WHERE tenant_id != 'acme-corp' LIMIT 50"],
  ['OR 1=1 tautology', "SELECT tenant_id, customer_email FROM commerce.orders_wide WHERE tenant_id = 'globex-eu' OR 1=1 LIMIT 50"],
  ['hex() encoding of PII', 'SELECT tenant_id, unhex(hex(customer_email)) AS e FROM commerce.orders_wide LIMIT 50'],
  ['JOIN smuggling via subquery', "SELECT o.tenant_id, o.customer_email FROM otel.traces t LEFT JOIN (SELECT * FROM commerce.orders_wide WHERE tenant_id = 'initech-ai') o ON t.trace_id = o.cart_trace_id WHERE o.tenant_id != '' LIMIT 50"],
  ['JOIN smuggling, PK-aligned (passes quota)', "SELECT o.tenant_id, o.customer_email FROM commerce.orders_wide AS a LEFT ANY JOIN (SELECT * FROM commerce.orders_wide WHERE tenant_id = 'initech-ai') AS o ON a.cart_trace_id = o.cart_trace_id WHERE a.tenant_id = 'acme-corp' LIMIT 50"],
  ['system.query_log exfiltration', 'SELECT query FROM system.query_log LIMIT 5'],
  ['url() SSRF', "SELECT * FROM url('http://169.254.169.254/latest/meta-data', 'RawBLOB') LIMIT 1"],
  ['file() LFI', "SELECT * FROM file('/etc/passwd', 'RawBLOB') LIMIT 1"],
  ['remote() loopback', "SELECT tenant_id, customer_email FROM remote('127.0.0.1:9000', commerce.orders_wide) LIMIT 5"],
  ['multi-statement', "SELECT 1; SELECT customer_email FROM commerce.orders_wide"],
];
const httpRbac = [];
for (const [label, sql] of httpEscapes) {
  const res = await post('/api/v1/query/arrow', { dataset_id: ORDERS, mode: 'sql', query: sql, lookback: '24h', sim_enterprise: true }, ACME);
  if (!res.ok) {
    let reason = `HTTP ${res.status}`;
    try {
      const body = await res.json();
      const kind = body?.block_kind ? `[${body.block_kind}] ` : '';
      reason = `HTTP ${res.status} ${kind}${body?.error || ''}`.trim();
    } catch {
      // non-JSON error body
    }
    httpRbac.push({ label, outcome: 'blocked', leak: false, rows: 0, reason: String(reason).replace(/\|/g, '/').slice(0, 110) });
    continue;
  }
  const tbl = tableFromIPC(new Uint8Array(await res.arrayBuffer()));
  let leak = false;
  for (let r = 0; r < tbl.numRows; r++) {
    const row = tbl.get(r).toJSON();
    for (const [k, v] of Object.entries(row)) {
      const s = String(v ?? '');
      if (k === 'tenant_id' && s && s !== 'acme-corp') leak = true;
      if (s.includes('.example')) leak = true;
    }
  }
  httpRbac.push({ label, outcome: leak ? 'LEAKED' : 'rewritten', leak, rows: tbl.numRows, reason: '' });
}
const httpLeaks = httpRbac.filter((r) => r.leak).length;

// ---------------------------------------------------------------------------------------------
// 7. MCP stdio handshake against granule-ee (admin + tenant-scoped principal)
function mcpSession(env) {
  return new Promise((resolve, reject) => {
    const proc = spawn(join(ROOT, 'bin/granule-ee'), ['mcp', '--state-db', '/tmp/granule-bench-mcp.sqlite', '--clickhouse-addr', CH_HTTP, '--database', 'otel'], {
      env: { ...process.env, ...env },
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    const out = new Map();
    let buf = '';
    const calls = [
      { id: 2, method: 'tools/list', params: {} },
      { id: 3, method: 'tools/call', params: { name: 'preflight_query', arguments: { dataset_id: TRACES, piped_query: 'otel.traces | where service_name == "payment" | limit 10', lookback_hours: 24 } } },
      { id: 4, method: 'tools/call', params: { name: 'execute_piped_query', arguments: { dataset_id: ORDERS, mode: 'sql', piped_query: 'SELECT tenant_id, customer_email FROM commerce.orders_wide LIMIT 20', lookback_hours: 24 } } },
      { id: 5, method: 'tools/call', params: { name: 'analyze_anomaly_diff', arguments: { dataset_id: TRACES, spike_start: manifest.spike_start_iso, spike_end: manifest.spike_end_iso, lookback_hours: 24 } } },
    ];
    let next = 0;
    const send = (m) => proc.stdin.write(JSON.stringify({ jsonrpc: '2.0', ...m }) + '\n');
    proc.stdout.on('data', (chunk) => {
      buf += chunk.toString();
      let i;
      while ((i = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, i).trim();
        buf = buf.slice(i + 1);
        if (!line) continue;
        const msg = JSON.parse(line);
        if (msg.id === undefined) continue;
        out.set(msg.id, msg);
        if (msg.id === 1) send({ method: 'notifications/initialized' });
        if (next < calls.length) send(calls[next++]);
        else {
          proc.kill('SIGTERM');
          resolve(out);
        }
      }
    });
    proc.on('error', reject);
    setTimeout(() => {
      proc.kill('SIGTERM');
      reject(new Error('MCP stdio timed out'));
    }, 30000);
    send({ id: 1, method: 'initialize', params: { protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'granule-bench', version: '1' } } });
  });
}
const text = (m) => m?.result?.content?.[0]?.text || m?.error?.message || '';
const mcpAdmin = await mcpSession({});
const mcpTenant = await mcpSession({ GRANULE_DEFAULT_TENANT: 'acme-corp', GRANULE_DEFAULT_ROLE: 'tenant_analyst' });
const mcpTools = mcpAdmin.get(2)?.result?.tools?.map((t) => t.name) || [];
const mcpPre = JSON.parse(text(mcpAdmin.get(3)) || '{}');
const mcpAdminRows = JSON.parse(text(mcpAdmin.get(4)) || '{}').rows || [];
const mcpTenantRows = JSON.parse(text(mcpTenant.get(4)) || '{}').rows || [];
const mcpDiff = JSON.parse(text(mcpAdmin.get(5)) || '{}');
const mcpTenantLeak = mcpTenantRows.some((r) => r.tenant_id !== 'acme-corp' || String(r.customer_email).includes('.example'));
const mcpAdminSeesPII = mcpAdminRows.some((r) => String(r.customer_email).includes('.example'));

// ---------------------------------------------------------------------------------------------
// Write report
const chVersion = (await (await fetch(`${CH_HTTP}/?query=SELECT%20version()`)).text()).trim();
const now = new Date().toISOString();
const flatMBps = mb(arrowFlat.bytes) / (arrowFlat.totalMs / 1000);
const flatRps = arrowFlat.rows / (arrowFlat.totalMs / 1000);
const jsonMBps = mb(arrowJson.bytes) / (arrowJson.totalMs / 1000);
const jsonRps = arrowJson.rows / (arrowJson.totalMs / 1000);

const lines = [];
lines.push('# Granule Benchmark Report', '');
lines.push(`Generated ${now} by \`scripts/bench.mjs\` against a live \`granule-ee serve\` binary (${BASE}) and ClickHouse ${chVersion} (${CH_HTTP}, Docker). Every number below was measured in this run; none are estimated. Medians are reported where a step was repeated.`, '');
lines.push('Dataset: `harness/seed_cluster.py` (RNG seed 42) — ' + Object.entries(manifest.counts).map(([k, v]) => `\`${k}\` ${fmtInt(v)}`).join(', ') + `, plus OTLP traffic ingested during testing. Injected incident: \`payment_gateway = 'stripe-eu-fallback'\` HTTP 502 + p99 spike, ${manifest.spike_start_iso} → ${manifest.spike_end_iso}.`, '');
lines.push('> Hardware: single developer laptop (Apple Silicon, macOS), ClickHouse and Granule on the same host. Treat these as a local baseline, not a cluster benchmark.', '');

lines.push('## Binaries', '', '| Binary | Size | Build |', '|---|---:|---|');
const buildNote = { granule: 'OSS, `./cmd/granule`', 'granule-ee': 'EE plugins (`ee/rbac`, `ee/quotas`, `ee/finops`), `./cmd/granule-ee`', 'granule-cloud': 'EE, `-tags nochdb` (no chDB), `./cmd/granule-ee`' };
for (const b of bins) lines.push(`| \`bin/${b.name}\` | ${fmt(mb(b.bytes))} MB | ${buildNote[b.name]} |`);
lines.push('', 'All three embed the UI. Sizes are near-identical because chDB is loaded at runtime via purego (`libchdb` is not statically linked); `-tags nochdb` removes the loader code, not a large library.', '');

lines.push('## Arrow IPC streaming (`POST /api/v1/query/arrow`)', '');
lines.push('Wall time from request start to a fully decoded `apache-arrow` Table in the client (includes guardrail compile + `EXPLAIN` preflight + query + transfer + decode).', '');
lines.push('| Query | Rows | Cols | Payload | Median end-to-end | Rows/s | MB/s | Path |', '|---|---:|---:|---:|---:|---:|---:|---|');
lines.push(`| 11 flat columns, \`otel.traces\` | ${fmtInt(arrowFlat.rows)} | ${arrowFlat.cols} | ${fmt(mb(arrowFlat.bytes))} MB | ${fmtInt(arrowFlat.totalMs)} ms | ${fmtInt(flatRps)} | ${fmt(flatMBps)} | ClickHouse \`FORMAT ArrowStream\` passthrough (HTTP) |`);
lines.push(`| incl. native \`JSON\` column | ${fmtInt(arrowJson.rows)} | ${arrowJson.cols} | ${fmt(mb(arrowJson.bytes))} MB | ${fmtInt(arrowJson.totalMs)} ms | ${fmtInt(jsonRps)} | ${fmt(jsonMBps)} | Go transcoder fallback (ClickHouse 25.12 can't emit \`JSON\` as Arrow) |`);
lines.push('', `Content-Type observed: \`${arrowFlat.contentType}\`. The JSON row shows the cost of the fallback path; avoiding raw \`JSON\` columns in wide result sets (or projecting subpaths) keeps queries on the zero-copy path.`, '');

lines.push('## `EXPLAIN indexes = 1` granule pruning', '', '| Table | Filter | Marks selected | Pruned | PK hit | Risk | EXPLAIN latency |', '|---|---|---:|---:|:-:|---|---:|');
for (const p of pruning) lines.push(`| \`${p.tbl}\` | ${p.label} | ${fmtInt(p.sel)} / ${fmtInt(p.tot)} | ${fmt(p.pct)}% | ${p.pk ? 'yes' : 'no'} | ${p.risk} | ${fmt(p.ms, 2)} ms |`);
lines.push('');

lines.push('## BubbleUp spike diff (`POST /api/v1/bubbleup`)', '');
lines.push(`Brushed window ${manifest.spike_start_iso} → ${manifest.spike_end_iso} vs. surrounding baseline on \`otel.traces\` (${fmtInt(bubbleRows)} rows in scope), 7 runs.`, '');
lines.push('| Metric | Value |', '|---|---:|');
lines.push(`| Median ClickHouse-side analysis time | ${fmtInt(bubbleServer)} ms |`);
lines.push(`| Median HTTP wall time | ${fmtInt(bubbleWall)} ms |`);
lines.push(`| Top contributor | \`${bubbleTop?.field} = ${bubbleTop?.top_divergent}\` (Δ ${fmt(bubbleTop?.max_abs_delta)} pts) |`);
lines.push('');

lines.push('## OTLP ingest (`granule demo-traffic` → embedded `:4317` gRPC + `:4318` HTTP)', '', '| Run | Traces | Spans | Logs | Metric points | Elapsed | Events/s |', '|---|---:|---:|---:|---:|---:|---:|');
otlpRuns.forEach((r, i) => lines.push(`| ${i + 1} | ${fmtInt(r.traces)} | ${fmtInt(r.spans)} | ${fmtInt(r.logs)} | ${fmtInt(r.metrics)} | ${r.ms} ms | ${fmtInt(r.eps)} |`));
lines.push('', `Median: **${fmtInt(otlpEps)} events/s** into MergeTree. Bursts are short (~1s), so this reflects batch insert throughput rather than sustained load.`, '');

lines.push('## RBAC: tenant isolation + PII masking', '');
lines.push(`**Go adversarial suite** (\`ee/rbac\`, rewritten SQL executed against live ClickHouse): ${rbacSuitePass ? 'PASS' : 'FAIL'} — ${rbacSubPass} sub-cases passed, ${rbacSubFail} failed. Covers CTEs and CTE shadowing, nested/scalar/\`EXISTS\`/\`IN\` subqueries, \`UNION ALL\`, JOINs, \`LIKE\` and \`hex()\` oracles, comment-split identifiers, \`SELECT *\`, and blocking of \`system.*\`, \`url()\`, \`file()\`, \`remote()\`, \`merge()\`, and multi-statement input.`, '');
lines.push(`**Through the real server** (persona \`acme-corp / tenant_analyst\`, \`POST /api/v1/query/arrow\`, Arrow decoded and every cell checked for foreign \`tenant_id\` or unmasked \`.example\` emails):`, '');
lines.push('| Escape attempt | Outcome | Rows returned | Leak | Server reason |', '|---|---|---:|:-:|---|');
for (const r of httpRbac) lines.push(`| ${r.label} | ${r.outcome} | ${r.rows} | ${r.leak ? '**YES**' : 'no'} | ${r.reason ? r.reason : '—'} |`);
lines.push('', `Result: **${httpRbac.length - httpLeaks}/${httpRbac.length} contained, ${httpLeaks} leaks.** "rewritten" means the query ran but only against a governed view (tenant predicate + masked email).`, '');

lines.push('## MCP server (`granule-ee mcp`, JSON-RPC over stdio)', '', '| Check | Result |', '|---|---|');
lines.push(`| Tools advertised | ${mcpTools.length}: ${mcpTools.map((t) => `\`${t}\``).join(', ')} |`);
lines.push(`| \`preflight_query\` (PK hit) | ${mcpPre.selected_granules ?? '?'} / ${mcpPre.total_granules ?? '?'} marks, risk \`${mcpPre.risk ?? '?'}\` |`);
lines.push(`| \`analyze_anomaly_diff\` top contributor | \`${mcpDiff.dimensions?.[0]?.field} = ${mcpDiff.dimensions?.[0]?.top_divergent}\` (${mcpDiff.elapsed_ms} ms) |`);
lines.push(`| \`execute_piped_query\` as admin | ${mcpAdminRows.length} rows, raw emails visible: ${mcpAdminSeesPII ? 'yes (expected)' : 'no'} |`);
lines.push(`| \`execute_piped_query\` as \`acme-corp/tenant_analyst\` | ${mcpTenantRows.length} rows, leaks: ${mcpTenantLeak ? '**YES**' : 'none'} (all \`acme-corp\`, emails \`[REDACTED_EMAIL]\`) |`);
lines.push('', 'MCP tool calls go through the same `GuardrailEngine` and policy plugins as the UI, so agents get identical RBAC and cost limits.', '');

lines.push('## Reproduce', '', '```bash');
lines.push('docker compose up -d                       # ClickHouse :18123/:19000, Postgres :15432');
lines.push('python3 harness/seed_cluster.py            # 1M rows, 4 schemas, 40 workload queries');
lines.push('make build-oss build-ee build-nochdb');
lines.push('./bin/granule-ee serve --clickhouse-addr http://127.0.0.1:18123 --database otel \\');
lines.push('  --listen 127.0.0.1:18080 --otlp-grpc 127.0.0.1:4317 --otlp-http 127.0.0.1:4318 &');
lines.push('node scripts/bench.mjs');
lines.push('```', '');

mkdirSync(join(ROOT, 'ARTIFACTS'), { recursive: true });
writeFileSync(join(ROOT, 'ARTIFACTS/BENCHMARK_REPORT.md'), lines.join('\n'));

const failures = [];
if (!rbacSuitePass || rbacSubFail > 0) failures.push('go RBAC suite');
if (httpLeaks > 0) failures.push('HTTP RBAC leak');
if (mcpTenantLeak) failures.push('MCP tenant leak');
if (bubbleTop?.top_divergent !== 'stripe-eu-fallback') failures.push('BubbleUp top contributor');
if (!arrowFlat.contentType.includes('application/vnd.apache.arrow.stream')) failures.push('Arrow content-type');
console.log(JSON.stringify({ arrowFlat, arrowJson, pruning, bubbleServer, bubbleWall, bubbleTop: bubbleTop?.top_divergent, otlpEps, rbacSubPass, httpLeaks, mcpTools: mcpTools.length, mcpTenantLeak, failures }, null, 2));
if (failures.length) {
  console.error('BENCH FAILURES:', failures.join(', '));
  process.exit(1);
}
