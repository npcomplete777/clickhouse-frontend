#!/usr/bin/env python3
"""
Deterministic 1,000,000-row multi-schema ClickHouse benchmark & incident seeder (RNG seed = 42).

Schemas & row counts:
  1. otel.traces          — 450,000 spans (150,000 3-hop traces across 5 services)
  2. otel.logs            — 250,000 structured log records correlated via trace_id & span_id
  3. genai.agent_runs     — 100,000 LLM/agent runs correlated via trace_id (token/cost retry amplification)
  4. commerce.orders_wide — 200,000 brownfield enterprise wide events with custom ORDER BY & PII customer_email

Injected outage:
  15-minute p99 latency (2.1s–4.8s) & HTTP 502 spike isolated strictly to payment_gateway = 'stripe-eu-fallback'
  during [T_end - 45m, T_end - 30m].

Also executes 40 realistic workload queries (including 12 intentional off-sorting-key scans)
and runs SYSTEM FLUSH LOGS so system.query_log and system.parts carry live FinOps telemetry.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone


def ch_exec(base_url: str, sql: str, timeout: int = 120) -> str:
    req = urllib.request.Request(
        f"{base_url}/?enable_json_type=1",
        data=sql.encode("utf-8"),
        method="POST",
        headers={"Content-Type": "text/plain; charset=utf-8"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"ClickHouse HTTP {exc.code}: {body}\nSQL: {sql[:400]}") from exc


def wait_for_clickhouse(base_url: str, max_wait_sec: int = 45) -> str:
    deadline = time.time() + max_wait_sec
    last_err = None
    while time.time() < deadline:
        try:
            ver = ch_exec(base_url, "SELECT version()").strip()
            if ver:
                return ver
        except Exception as err:  # noqa: BLE001
            last_err = err
        time.sleep(1.0)
    raise RuntimeError(f"ClickHouse at {base_url} not ready after {max_wait_sec}s: {last_err}")


def fmt_ts(epoch_sec: int) -> str:
    return datetime.fromtimestamp(epoch_sec, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def seed_all(base_url: str, anchor_epoch: int | None = None, force: bool = True) -> dict:
    t0 = time.time()
    rng = random.Random(42)
    version = wait_for_clickhouse(base_url)

    now_epoch = anchor_epoch if anchor_epoch is not None else (int(time.time()) // 60) * 60
    window_start = now_epoch - 6 * 3600
    window_end = now_epoch - 60
    spike_start = now_epoch - 45 * 60
    spike_end = now_epoch - 30 * 60

    print(f"[seed] Connected to ClickHouse {version} at {base_url}")
    print(
        f"[seed] Window: {fmt_ts(window_start)} .. {fmt_ts(window_end)} UTC | "
        f"15m Spike: {fmt_ts(spike_start)} .. {fmt_ts(spike_end)} UTC"
    )

    for db in ("otel", "genai", "commerce"):
        ch_exec(base_url, f"CREATE DATABASE IF NOT EXISTS `{db}`")

    if not force:
        try:
            cnt_raw = ch_exec(
                base_url,
                """
                SELECT
                  (SELECT count() FROM otel.traces) +
                  (SELECT count() FROM otel.logs) +
                  (SELECT count() FROM genai.agent_runs) +
                  (SELECT count() FROM commerce.orders_wide)
                """,
            ).strip()
            if int(cnt_raw) >= 1_000_000:
                print(f"[seed] Cluster already seeded ({cnt_raw} rows); skipping rebuild.")
                return {"already_seeded": True, "total_rows": int(cnt_raw)}
        except Exception:  # noqa: BLE001
            pass

    for ddl in (
        "DROP TABLE IF EXISTS otel.traces",
        "DROP TABLE IF EXISTS otel.logs",
        "DROP TABLE IF EXISTS otel.metrics",
        "DROP TABLE IF EXISTS genai.agent_runs",
        "DROP TABLE IF EXISTS commerce.orders_wide",
    ):
        ch_exec(base_url, ddl)

    # 1. otel.traces (450,000 rows)
    ch_exec(
        base_url,
        """
        CREATE TABLE otel.traces (
            timestamp DateTime64(3),
            tenant_id LowCardinality(String),
            service_name LowCardinality(String),
            span_name LowCardinality(String),
            trace_id String,
            span_id String,
            parent_span_id String,
            duration_ns UInt64,
            duration_ms Float64,
            status_code LowCardinality(String),
            http_status UInt16,
            region LowCardinality(String),
            payment_gateway LowCardinality(String),
            resource_attributes Map(LowCardinality(String), String),
            span_attributes JSON
        ) ENGINE = MergeTree
        PARTITION BY toYYYYMMDD(timestamp)
        ORDER BY (service_name, toStartOfMinute(timestamp), trace_id)
        SETTINGS index_granularity = 2048
        """,
    )

    # 2. otel.logs (250,000 rows)
    ch_exec(
        base_url,
        """
        CREATE TABLE otel.logs (
            timestamp DateTime64(3),
            tenant_id LowCardinality(String),
            service_name LowCardinality(String),
            severity_text LowCardinality(String),
            body String,
            trace_id String,
            span_id String,
            region LowCardinality(String),
            payment_gateway LowCardinality(String),
            resource_attributes Map(LowCardinality(String), String),
            log_attributes JSON
        ) ENGINE = MergeTree
        PARTITION BY toYYYYMMDD(timestamp)
        ORDER BY (service_name, severity_text, toStartOfMinute(timestamp))
        SETTINGS index_granularity = 2048
        """,
    )

    # Companion otel.metrics table for Phase 2 :4317/:4318 OTLP metrics ingestion
    ch_exec(
        base_url,
        """
        CREATE TABLE otel.metrics (
            timestamp DateTime64(3),
            service_name LowCardinality(String),
            metric_name LowCardinality(String),
            metric_unit LowCardinality(String),
            value Float64,
            attributes Map(LowCardinality(String), String)
        ) ENGINE = MergeTree
        PARTITION BY toYYYYMMDD(timestamp)
        ORDER BY (metric_name, service_name, toStartOfMinute(timestamp))
        SETTINGS index_granularity = 2048
        """,
    )

    # 3. genai.agent_runs (100,000 rows)
    ch_exec(
        base_url,
        """
        CREATE TABLE genai.agent_runs (
            run_ts DateTime64(3),
            run_id String,
            trace_id String,
            span_id String,
            tenant_id LowCardinality(String),
            agent_name LowCardinality(String),
            model LowCardinality(String),
            prompt_tokens UInt32,
            reasoning_tokens UInt32,
            completion_tokens UInt32,
            latency_ms Float64,
            cost_usd Float64,
            status LowCardinality(String),
            tool_error LowCardinality(String),
            payment_gateway LowCardinality(String),
            attributes JSON
        ) ENGINE = MergeTree
        PARTITION BY toYYYYMMDD(run_ts)
        ORDER BY (tenant_id, model, toStartOfMinute(run_ts))
        SETTINGS index_granularity = 2048
        """,
    )

    # 4. commerce.orders_wide (200,000 rows — non-OTel brownfield wide events)
    ch_exec(
        base_url,
        """
        CREATE TABLE commerce.orders_wide (
            order_ts DateTime64(3),
            order_id String,
            tenant_id LowCardinality(String),
            customer_email String,
            customer_tier LowCardinality(String),
            region LowCardinality(String),
            payment_gateway LowCardinality(String),
            order_total_cents Int64,
            order_total_usd Float64,
            checkout_status LowCardinality(String),
            items_count UInt16,
            cart_trace_id String,
            metadata JSON
        ) ENGINE = MergeTree
        PARTITION BY toYYYYMMDD(order_ts)
        ORDER BY (tenant_id, customer_tier, toStartOfMinute(order_ts))
        SETTINGS index_granularity = 2048
        """,
    )

    # Shared deterministic trace-level expressions (150,000 distinct traces, salt = 42):
    # k in [0..129999] -> spread across 6h window; k in [130000..149999] -> concentrated in 15m spike window
    span_len = max(window_end - window_start, 3600)
    spike_len = max(spike_end - spike_start, 60)

    def trace_exprs(k_expr: str) -> str:
        return f"""
            toUInt64({k_expr}) AS k,
            if(
                k < 130000,
                {window_start} + toInt64(sipHash64(k, 42) % {span_len}),
                {spike_start} + toInt64(sipHash64(k, 4242) % {spike_len})
            ) AS base_sec,
            (base_sec >= {spike_start} AND base_sec <= {spike_end}) AS in_spike,
            multiIf(
                sipHash64(k, 11) % 100 < 35, 'acme-corp',
                sipHash64(k, 11) % 100 < 65, 'globex-eu',
                sipHash64(k, 11) % 100 < 85, 'initech-ai',
                'umbrella-retail'
            ) AS t_tenant,
            if(
                in_spike,
                multiIf(
                    sipHash64(k, 22) % 100 < 76, 'stripe-eu-fallback',
                    sipHash64(k, 22) % 100 < 88, 'adyen-global',
                    sipHash64(k, 22) % 100 < 96, 'stripe-us-primary',
                    'braintree-ach'
                ),
                multiIf(
                    sipHash64(k, 22) % 100 < 45, 'adyen-global',
                    sipHash64(k, 22) % 100 < 80, 'stripe-us-primary',
                    sipHash64(k, 22) % 100 < 95, 'braintree-ach',
                    'stripe-eu-fallback'
                )
            ) AS t_gateway,
            if(
                t_gateway = 'stripe-eu-fallback',
                if(sipHash64(k, 33) % 2 = 0, 'eu-central-1', 'eu-west-1'),
                multiIf(
                    sipHash64(k, 33) % 3 = 0, 'us-east-1',
                    sipHash64(k, 33) % 3 = 1, 'eu-central-1',
                    'ap-northeast-1'
                )
            ) AS t_region,
            if(
                in_spike AND t_gateway = 'stripe-eu-fallback',
                sipHash64(k, 44) % 100 < 94,
                sipHash64(k, 44) % 250 = 0
            ) AS is_outage_err,
            concat(lower(hex(sipHash64(k, 4200))), lower(hex(sipHash64(k, 4201)))) AS t_trace_id,
            lower(hex(sipHash64(k * 3 + 0, 9900))) AS s_root_id,
            lower(hex(sipHash64(k * 3 + 1, 9900))) AS s_mid_id,
            lower(hex(sipHash64(k * 3 + 2, 9900))) AS s_leaf_id,
            if(
                is_outage_err,
                2150.0 + toFloat64(sipHash64(k, 55) % 2650),
                24.0 + toFloat64(sipHash64(k, 55) % 92)
            ) AS root_dur_ms
        """

    print("[seed] Inserting 450,000 spans into otel.traces...")
    ch_exec(
        base_url,
        f"""
        INSERT INTO otel.traces
        WITH
            number % 3 AS hop,
            {trace_exprs("intDiv(number, 3)")},
            multiIf(
                hop = 0, 'frontend',
                hop = 1, if(k % 3 = 0, 'agent-orchestrator', 'checkout'),
                if(is_outage_err OR k % 5 != 0, 'payment', 'inventory')
            ) AS svc,
            multiIf(
                hop = 0, 'POST /api/v2/checkout',
                hop = 1, if(svc = 'agent-orchestrator', 'Agent::RoutePayment', 'Checkout::Orchestrate'),
                if(svc = 'payment', 'PaymentGateway::Authorize', 'Inventory::ReserveStock')
            ) AS op_name,
            multiIf(hop = 0, s_root_id, hop = 1, s_mid_id, s_leaf_id) AS cur_span_id,
            multiIf(hop = 0, '', hop = 1, s_root_id, s_mid_id) AS par_span_id,
            multiIf(hop = 0, root_dur_ms, hop = 1, round(root_dur_ms * 0.86, 2), round(root_dur_ms * 0.74, 2)) AS hop_dur_ms,
            if(is_outage_err AND (hop = 2 OR hop = 0 OR hop = 1), 'ERROR', 'OK') AS st_code,
            toUInt16(if(is_outage_err, 502, 200)) AS h_status
        SELECT
            fromUnixTimestamp64Milli(base_sec * 1000 + toInt64(hop * 6) + toInt64(sipHash64(number, 77) % 900)) AS timestamp,
            t_tenant AS tenant_id,
            svc AS service_name,
            op_name AS span_name,
            t_trace_id AS trace_id,
            cur_span_id AS span_id,
            par_span_id AS parent_span_id,
            toUInt64(hop_dur_ms * 1000000) AS duration_ns,
            hop_dur_ms AS duration_ms,
            st_code AS status_code,
            h_status AS http_status,
            t_region AS region,
            t_gateway AS payment_gateway,
            map('service.name', svc, 'deployment.region', t_region, 'tenant.id', t_tenant) AS resource_attributes,
            concat(
                '{{"payment_gateway":"', t_gateway,
                '","http":{{"status_code":', toString(h_status),
                '}},"retry_count":', toString(if(is_outage_err, 3, 0)),
                ',"region":"', t_region, '"}}'
            ) AS span_attributes
        FROM numbers(450000)
        """,
    )

    print("[seed] Inserting 250,000 log records into otel.logs...")
    ch_exec(
        base_url,
        f"""
        INSERT INTO otel.logs
        WITH
            {trace_exprs("number % 150000")},
            multiIf(
                is_outage_err, 'payment',
                number % 4 = 0, 'frontend',
                number % 4 = 1, 'checkout',
                number % 4 = 2, 'agent-orchestrator',
                'inventory'
            ) AS svc,
            multiIf(
                is_outage_err, 'ERROR',
                sipHash64(number, 88) % 20 = 0, 'WARN',
                'INFO'
            ) AS sev
        SELECT
            fromUnixTimestamp64Milli(base_sec * 1000 + 18 + toInt64(sipHash64(number, 89) % 950)) AS timestamp,
            t_tenant AS tenant_id,
            svc AS service_name,
            sev AS severity_text,
            multiIf(
                is_outage_err,
                concat('upstream HTTP 502 Bad Gateway from ', t_gateway, ' in ', t_region, ' after ', toString(round(root_dur_ms, 0)), 'ms (tls_handshake_timeout=true, attempt=3)'),
                sev = 'WARN',
                concat('elevated connection pool queue depth on ', svc, ' gateway=', t_gateway, ' region=', t_region),
                concat('checkout authorization completed via ', t_gateway, ' in ', toString(round(root_dur_ms, 0)), 'ms status=200')
            ) AS body,
            t_trace_id AS trace_id,
            if(is_outage_err, s_leaf_id, s_mid_id) AS span_id,
            t_region AS region,
            t_gateway AS payment_gateway,
            map('service.name', svc, 'region', t_region, 'tenant.id', t_tenant) AS resource_attributes,
            concat(
                '{{"payment_gateway":"', t_gateway,
                '","http_status":', toString(if(is_outage_err, 502, 200)),
                ',"region":"', t_region, '"}}'
            ) AS log_attributes
        FROM numbers(250000)
        """,
    )

    print("[seed] Inserting 100,000 LLM/agent trajectories into genai.agent_runs...")
    ch_exec(
        base_url,
        f"""
        INSERT INTO genai.agent_runs
        WITH
            {trace_exprs("(number * 3) % 150000")},
            multiIf(
                sipHash64(number, 61) % 4 = 0, 'claude-sonnet-4-5',
                sipHash64(number, 61) % 4 = 1, 'gpt-4.1',
                sipHash64(number, 61) % 4 = 2, 'gemini-2.5-pro',
                'o3-mini'
            ) AS m_name,
            toUInt32(if(is_outage_err, 3400 + (sipHash64(number, 62) % 1800), 620 + (sipHash64(number, 62) % 480))) AS p_tok,
            toUInt32(if(is_outage_err, 2900 + (sipHash64(number, 63) % 2100), 180 + (sipHash64(number, 63) % 320))) AS r_tok,
            toUInt32(if(is_outage_err, 780 + (sipHash64(number, 64) % 420), 190 + (sipHash64(number, 64) % 210))) AS c_tok
        SELECT
            fromUnixTimestamp64Milli(base_sec * 1000 + 12 + toInt64(sipHash64(number, 65) % 800)) AS run_ts,
            concat('run_', lower(hex(sipHash64(number, 66)))) AS run_id,
            t_trace_id AS trace_id,
            s_mid_id AS span_id,
            t_tenant AS tenant_id,
            if(is_outage_err, 'payment-recovery-agent', 'checkout-routing-agent') AS agent_name,
            m_name AS model,
            p_tok AS prompt_tokens,
            r_tok AS reasoning_tokens,
            c_tok AS completion_tokens,
            round(root_dur_ms * 0.82, 2) AS latency_ms,
            round((toFloat64(p_tok) * 0.000003) + (toFloat64(r_tok + c_tok) * 0.000015), 5) AS cost_usd,
            if(is_outage_err, 'ERROR', 'OK') AS status,
            if(is_outage_err, 'stripe_eu_fallback_502_max_retries', '') AS tool_error,
            t_gateway AS payment_gateway,
            concat(
                '{{"payment_gateway":"', t_gateway,
                '","tool_name":"authorize_payment","retry_attempts":', toString(if(is_outage_err, 3, 0)),
                ',"region":"', t_region, '"}}'
            ) AS attributes
        FROM numbers(100000)
        """,
    )

    print("[seed] Inserting 200,000 brownfield wide events into commerce.orders_wide...")
    ch_exec(
        base_url,
        f"""
        INSERT INTO commerce.orders_wide
        WITH
            {trace_exprs("number % 150000")},
            multiIf(
                sipHash64(number, 71) % 100 < 30, 'enterprise',
                sipHash64(number, 71) % 100 < 65, 'midmarket',
                sipHash64(number, 71) % 100 < 90, 'growth',
                'free'
            ) AS c_tier,
            toInt64(
                multiIf(
                    c_tier = 'enterprise', 45000 + (sipHash64(number, 72) % 380000),
                    c_tier = 'midmarket', 12000 + (sipHash64(number, 72) % 85000),
                    2500 + (sipHash64(number, 72) % 18000)
                )
            ) AS cents
        SELECT
            fromUnixTimestamp64Milli(base_sec * 1000 + 25 + toInt64(sipHash64(number, 73) % 900)) AS order_ts,
            concat('ord_', lower(hex(sipHash64(number, 74)))) AS order_id,
            t_tenant AS tenant_id,
            concat(
                arrayElement(['elena.rostova', 'marcus.vance', 'priya.nair', 'jonas.lindqvist', 'claire.dubois', 'kenji.sato'], toUInt64(sipHash64(number, 75) % 6) + 1),
                '+', toString(number % 9973), '@', t_tenant, '.example'
            ) AS customer_email,
            c_tier AS customer_tier,
            t_region AS region,
            t_gateway AS payment_gateway,
            cents AS order_total_cents,
            round(toFloat64(cents) / 100.0, 2) AS order_total_usd,
            multiIf(
                is_outage_err, 'gateway_502_abandoned',
                sipHash64(number, 76) % 40 = 0, 'retried_settled',
                'completed'
            ) AS checkout_status,
            toUInt16(1 + (sipHash64(number, 77) % 9)) AS items_count,
            t_trace_id AS cart_trace_id,
            concat(
                '{{"payment_gateway":"', t_gateway,
                '","coupon_applied":', if(number % 5 = 0, 'true', 'false'),
                ',"warehouse":"', t_region, '"}}'
            ) AS metadata
        FROM numbers(200000)
        """,
    )

    # Seed baseline OTLP metrics rows as well
    ch_exec(
        base_url,
        f"""
        INSERT INTO otel.metrics
        SELECT
            fromUnixTimestamp64Milli(({window_start} + (number * 10)) * 1000) AS timestamp,
            arrayElement(['frontend', 'checkout', 'payment', 'agent-orchestrator'], (number % 4) + 1) AS service_name,
            'http.server.duration_ms' AS metric_name,
            'ms' AS metric_unit,
            35.0 + toFloat64(sipHash64(number, 91) % 140) AS value,
            map('env', 'prod') AS attributes
        FROM numbers(2000)
        """,
    )

    # Execute 40 realistic workload queries (28 PK-aligned + 12 intentional off-sorting-key scans)
    print("[seed] Executing 40 workload queries (including 12 off-sorting-key full scans) for system.query_log...")
    pk_queries = [
        "SELECT service_name, count(), quantileTDigest(0.99)(duration_ms) FROM otel.traces WHERE service_name = 'payment' GROUP BY service_name",
        "SELECT service_name, status_code, count() FROM otel.traces WHERE service_name IN ('checkout', 'payment') GROUP BY service_name, status_code",
        "SELECT severity_text, count() FROM otel.logs WHERE service_name = 'payment' AND severity_text = 'ERROR' GROUP BY severity_text",
        "SELECT tenant_id, model, sum(cost_usd), sum(reasoning_tokens) FROM genai.agent_runs WHERE tenant_id = 'acme-corp' GROUP BY tenant_id, model",
        "SELECT customer_tier, checkout_status, sum(order_total_cents) FROM commerce.orders_wide WHERE tenant_id = 'globex-eu' AND customer_tier = 'enterprise' GROUP BY customer_tier, checkout_status",
        "SELECT model, avg(latency_ms), sum(cost_usd) FROM genai.agent_runs WHERE tenant_id = 'globex-eu' AND model = 'claude-sonnet-4-5' GROUP BY model",
        "SELECT region, count() FROM commerce.orders_wide WHERE tenant_id = 'acme-corp' GROUP BY region",
    ]
    off_key_queries = [
        # Intentional off-sorting-key full scans skipping leading PK columns!
        "SELECT payment_gateway, count(), avg(duration_ms) FROM otel.traces WHERE http_status = 502 GROUP BY payment_gateway",
        "SELECT region, payment_gateway, count() FROM otel.traces WHERE duration_ms > 2000 AND payment_gateway = 'stripe-eu-fallback' GROUP BY region, payment_gateway",
        "SELECT payment_gateway, sum(order_total_cents) AS lost_cents, count() FROM commerce.orders_wide WHERE checkout_status = 'gateway_502_abandoned' GROUP BY payment_gateway",
        "SELECT region, count(), sum(order_total_usd) FROM commerce.orders_wide WHERE payment_gateway = 'stripe-eu-fallback' GROUP BY region",
        "SELECT count(), sum(order_total_cents) FROM commerce.orders_wide WHERE customer_email LIKE '%@globex-eu.example'",
        "SELECT tool_error, model, sum(cost_usd), avg(reasoning_tokens) FROM genai.agent_runs WHERE tool_error != '' GROUP BY tool_error, model",
        "SELECT payment_gateway, sum(cost_usd) FROM genai.agent_runs WHERE reasoning_tokens > 2500 GROUP BY payment_gateway",
        "SELECT payment_gateway, count() FROM otel.logs WHERE positionCaseInsensitive(body, '502 Bad Gateway') > 0 GROUP BY payment_gateway",
        "SELECT region, count() FROM otel.logs WHERE payment_gateway = 'stripe-eu-fallback' GROUP BY region",
        "SELECT http_status, quantileTDigest(0.95)(duration_ms) FROM otel.traces WHERE region = 'eu-central-1' GROUP BY http_status",
        "SELECT checkout_status, avg(order_total_usd) FROM commerce.orders_wide WHERE items_count >= 5 GROUP BY checkout_status",
        "SELECT agent_name, count(), sum(prompt_tokens) FROM genai.agent_runs WHERE status = 'ERROR' GROUP BY agent_name",
    ]

    executed = 0
    for i in range(28):
        q = pk_queries[rng.randrange(len(pk_queries))] + f" /* workload_pk_{i} */ FORMAT Null"
        ch_exec(base_url, q)
        executed += 1
    for i, base_q in enumerate(off_key_queries):
        q = base_q + f" /* workload_offkey_scan_{i} */ FORMAT Null"
        ch_exec(base_url, q)
        executed += 1

    ch_exec(base_url, "SYSTEM FLUSH LOGS")

    counts = {}
    for tbl in ("otel.traces", "otel.logs", "genai.agent_runs", "commerce.orders_wide"):
        counts[tbl] = int(ch_exec(base_url, f"SELECT count() FROM {tbl}").strip())

    sample_spike_trace = ch_exec(
        base_url,
        """
        SELECT trace_id
        FROM otel.traces
        WHERE payment_gateway = 'stripe-eu-fallback' AND status_code = 'ERROR'
        LIMIT 1
        """,
    ).strip()

    elapsed = round(time.time() - t0, 2)
    manifest = {
        "clickhouse_version": version,
        "http_url": base_url,
        "anchor_epoch": now_epoch,
        "window_start_iso": datetime.fromtimestamp(window_start, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
        "window_end_iso": datetime.fromtimestamp(window_end, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
        "spike_start_iso": datetime.fromtimestamp(spike_start, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
        "spike_end_iso": datetime.fromtimestamp(spike_end, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
        "counts": counts,
        "total_core_rows": sum(counts.values()),
        "workload_queries_executed": executed,
        "sample_spike_trace_id": sample_spike_trace,
        "seed_elapsed_sec": elapsed,
    }

    manifest_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".seed_manifest.json")
    with open(manifest_path, "w", encoding="utf-8") as fp:
        json.dump(manifest, fp, indent=2)

    print(f"[seed] Complete in {elapsed}s: {json.dumps(counts)} (total={sum(counts.values()):,})")
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed 1M-row 4-schema ClickHouse harness")
    parser.add_argument("--http-url", default=os.environ.get("CH_HTTP_URL", "http://127.0.0.1:18123"))
    parser.add_argument("--anchor-epoch", type=int, default=None)
    parser.add_argument("--if-empty", action="store_true", help="Skip re-seeding if >= 1M rows already exist")
    args = parser.parse_args()

    seed_all(args.http_url, anchor_epoch=args.anchor_epoch, force=not args.if_empty)


if __name__ == "__main__":
    main()
