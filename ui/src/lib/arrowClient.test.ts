import { describe, it, expect, vi, afterEach } from 'vitest';
import {
  Field,
  Float64,
  Int32,
  Schema,
  Table,
  Utf8,
  tableToIPC,
  vectorFromArray,
} from 'apache-arrow';
import {
  ArrowColumnStore,
  appendPipedFilter,
  formatBytes,
} from './arrowClient';
import {
  classifyCellTone,
  columnBadgeForMeta,
  executeArrowViaWorker,
  pickSpikeWindowFromHistogram,
  rankFacetCandidates,
} from './arrowWorkerClient';
import { DatasetLens, GOVERNANCE_PROFILES } from '../types/api';

function buildFixtureIPC(): ArrayBuffer {
  const tsMs1 = Date.parse('2026-12-29T16:40:12.250Z');
  const tsMs2 = Date.parse('2026-12-29T16:41:05.000Z');
  const tsMs3 = Date.parse('2026-12-29T16:42:59.500Z');

  const schema = new Schema([
    new Field('settled_at', new Float64(), true, new Map([['ch_type', 'DateTime64(3)']])),
    new Field('service', new Utf8(), true, new Map([['ch_type', 'LowCardinality(String)']])),
    new Field('latency_ms', new Int32(), true, new Map([['ch_type', 'Int32']])),
    new Field('amount_usd', new Float64(), true, new Map([['ch_type', 'Decimal(18, 2)']])),
    new Field('message', new Utf8(), true, new Map([['ch_type', 'String']])),
    new Field('context', new Utf8(), true, new Map([['ch_type', 'JSON']])),
  ]);

  const table = new Table(schema, {
    settled_at: vectorFromArray([tsMs1, tsMs2, tsMs3], new Float64()),
    service: vectorFromArray(['clearing-gateway', 'clearing-gateway', 'ledger-writer'], new Utf8()),
    latency_ms: vectorFromArray([1420, 1890, 14], new Int32()),
    amount_usd: vectorFromArray([12500.5, 480.0, 95.25], new Float64()),
    message: vectorFromArray(
      [
        'TLS ticket exhausted, pop="iad-us-1"',
        'multiline\nwarning, retry',
        null,
      ],
      new Utf8(),
    ),
    context: vectorFromArray(
      [
        '{"pop":"iad-us-1","tls":{"resumed":false}}',
        '{"pop":"iad-us-1","tls":{"resumed":false}}',
        '{"pop":"fra-eu-1","tls":{"resumed":true}}',
      ],
      new Utf8(),
    ),
  });

  const ipcBytes = tableToIPC(table, 'stream');
  return ipcBytes.buffer.slice(ipcBytes.byteOffset, ipcBytes.byteOffset + ipcBytes.byteLength);
}

describe('ArrowColumnStore', () => {
  it('decodes Arrow IPC stream buffers with ClickHouse type metadata', () => {
    const store = ArrowColumnStore.fromIPCBuffer(buildFixtureIPC());
    expect(store.numRows).toBe(3);
    expect(store.columns.map((c) => c.name)).toEqual([
      'settled_at',
      'service',
      'latency_ms',
      'amount_usd',
      'message',
      'context',
    ]);

    expect(store.columns[0].isTimestamp).toBe(true);
    expect(store.columns[0].isNumeric).toBe(false);
    expect(store.columns[2].isNumeric).toBe(true);
    expect(store.columns[3].isNumeric).toBe(true);
    expect(store.columns[5].isJSON).toBe(true);

    expect(store.formatCell(0, 0)).toBe('2026-12-29 16:40:12.250');
    expect(store.formatCell(2, 4)).toBe('—');

    const row0 = store.getRowObject(0);
    expect(row0.settled_at).toBe('2026-12-29T16:40:12.250Z');
    expect(row0.service).toBe('clearing-gateway');
    expect(row0.context).toEqual({
      pop: 'iad-us-1',
      tls: { resumed: false },
    });
  });

  it('exports RFC 4180 escaped CSV with ISO timestamps and empty nulls', () => {
    const store = ArrowColumnStore.fromIPCBuffer(buildFixtureIPC());
    const csv = store.toCSV();
    const lines = csv.split('\n');

    expect(lines[0]).toBe('settled_at,service,latency_ms,amount_usd,message,context');
    expect(lines[1]).toContain('2026-12-29T16:40:12.250Z,clearing-gateway,1420,12500.5,');
    expect(lines[1]).toContain('"TLS ticket exhausted, pop=""iad-us-1"""');
    expect(csv).toContain('"multiline\nwarning, retry"');
    expect(lines[lines.length - 1]).toContain('ledger-writer,14,95.25,,');
  });

  it('exports NDJSON with parsed JSON sub-objects', () => {
    const store = ArrowColumnStore.fromIPCBuffer(buildFixtureIPC());
    const ndjsonLines = store.toNDJSON().split('\n');
    expect(ndjsonLines).toHaveLength(3);

    const parsed = ndjsonLines.map((line) => JSON.parse(line));
    expect(parsed[0].context.pop).toBe('iad-us-1');
    expect(parsed[1].latency_ms).toBe(1890);
    expect(parsed[2].message).toBeNull();
  });

  it('computes categorical facets while excluding timestamps, numbers, and JSON bags', () => {
    const store = ArrowColumnStore.fromIPCBuffer(buildFixtureIPC());
    const facets = store.computeFacets([
      { field: 'settled_at', badge: 'pk' },
      { field: 'service', badge: 'lc' },
      { field: 'latency_ms', badge: 'num' },
      { field: 'context', badge: 'json' },
    ]);

    expect(facets).toHaveLength(1);
    expect(facets[0].field).toBe('service');
    expect(facets[0].badge).toBe('lc');
    expect(facets[0].buckets).toEqual([
      { value: 'clearing-gateway', count: 2, pct: 66.7 },
      { value: 'ledger-writer', count: 1, pct: 33.3 },
    ]);
  });
});

describe('appendPipedFilter & formatBytes', () => {
  it('inserts piped where clauses after existing filters and before aggregations', () => {
    const base = [
      'settlement_ledger',
      '| where account_tier == "principal"',
      '| summarize txns = count() by clearing_rail',
      '| sort by txns desc',
    ].join('\n');

    const updated = appendPipedFilter(base, 'context.pop', '==', 'iad-us-1');
    expect(updated.split('\n')).toEqual([
      'settlement_ledger',
      '| where account_tier == "principal"',
      '| where context.pop == "iad-us-1"',
      '| summarize txns = count() by clearing_rail',
      '| sort by txns desc',
    ]);
  });

  it('preserves numeric comparisons and unary null checks', () => {
    const q1 = appendPipedFilter('runtime_logs\n| limit 100', 'latency_ms', '>=', 500);
    expect(q1).toBe('runtime_logs\n| where latency_ms >= 500\n| limit 100');

    const q2 = appendPipedFilter('runtime_logs\n| limit 100', 'status_code', '==', '409');
    expect(q2).toBe('runtime_logs\n| where status_code == "409"\n| limit 100');

    const q3 = appendPipedFilter('runtime_logs\n| limit 100', 'trace_id', 'is not null', '');
    expect(q3).toBe('runtime_logs\n| where trace_id is not null\n| limit 100');
  });

  it('formats byte sizes cleanly', () => {
    expect(formatBytes(0)).toBe('0 B');
    expect(formatBytes(512)).toBe('512 B');
    expect(formatBytes(1536)).toBe('1.5 KB');
    expect(formatBytes(10 * 1024 * 1024)).toBe('10.0 MB');
  });
});

describe('Sorting-Key Ranking, Canvas Semantic Coloring & Worker Fallback', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('badges and ranks MergeTree sorting-key columns ahead of LowCardinality and plain columns', () => {
    const mockLens: DatasetLens = {
      id: 'commerce-orders',
      name: 'Commerce Orders',
      connection_id: 'default',
      database: 'commerce',
      table: 'orders_wide',
      kind: 'wide_events',
      fields: { timestamp: 'order_ts', trace_id: 'cart_trace_id' },
      guardrails: { require_time_filter: true },
      capabilities: ['bubbleup'],
      physical: {
        database: 'commerce',
        name: 'orders_wide',
        engine: 'MergeTree',
        partition_key: 'toYYYYMMDD(order_ts)',
        sorting_key: 'tenant_id, checkout_status, order_ts',
        primary_key: 'tenant_id, checkout_status',
        sorting_key_columns: ['tenant_id', 'checkout_status', 'order_ts'],
        total_rows: 25000,
        total_bytes: 1024000,
        uncompressed_bytes: 4096000,
        total_marks: 4,
        active_parts: 1,
        columns: [
          {
            name: 'customer_email',
            type: 'String',
            is_in_partition_key: false,
            is_in_sorting_key: false,
            is_in_primary_key: false,
            sorting_key_index: -1,
            is_low_cardinality: false,
            is_json: false,
            is_map: false,
            compressed_bytes: 100,
            uncompressed_bytes: 200,
            index_tier: 'unindexed',
          },
          {
            name: 'payment_gateway',
            type: 'LowCardinality(String)',
            is_in_partition_key: false,
            is_in_sorting_key: false,
            is_in_primary_key: false,
            sorting_key_index: -1,
            is_low_cardinality: true,
            is_json: false,
            is_map: false,
            compressed_bytes: 50,
            uncompressed_bytes: 200,
            index_tier: 'low_cardinality',
          },
          {
            name: 'checkout_status',
            type: 'LowCardinality(String)',
            is_in_partition_key: false,
            is_in_sorting_key: true,
            is_in_primary_key: true,
            sorting_key_index: 1,
            is_low_cardinality: true,
            is_json: false,
            is_map: false,
            compressed_bytes: 40,
            uncompressed_bytes: 180,
            index_tier: 'sorting_key',
          },
          {
            name: 'tenant_id',
            type: 'LowCardinality(String)',
            is_in_partition_key: false,
            is_in_sorting_key: true,
            is_in_primary_key: true,
            sorting_key_index: 0,
            is_low_cardinality: true,
            is_json: false,
            is_map: false,
            compressed_bytes: 30,
            uncompressed_bytes: 160,
            index_tier: 'pk_prefix',
          },
        ],
      },
    };

    expect(columnBadgeForMeta('tenant_id', mockLens).badge).toBe('[PK #1]');
    expect(columnBadgeForMeta('checkout_status', mockLens).badge).toBe('[PK #2]');
    expect(columnBadgeForMeta('payment_gateway', mockLens).badge).toBe('[LowCard]');
    expect(columnBadgeForMeta('attrs', mockLens, 'JSON').badge).toBe('[JSON]');

    const ranked = rankFacetCandidates(mockLens, [
      {
        name: 'customer_email',
        chType: 'String',
        arrowType: 'Utf8',
        isJSON: false,
        isTimestamp: false,
        isNumeric: false,
      },
      {
        name: 'payment_gateway',
        chType: 'LowCardinality(String)',
        arrowType: 'Utf8',
        isJSON: false,
        isTimestamp: false,
        isNumeric: false,
      },
      {
        name: 'checkout_status',
        chType: 'LowCardinality(String)',
        arrowType: 'Utf8',
        isJSON: false,
        isTimestamp: false,
        isNumeric: false,
      },
      {
        name: 'tenant_id',
        chType: 'LowCardinality(String)',
        arrowType: 'Utf8',
        isJSON: false,
        isTimestamp: false,
        isNumeric: false,
      },
    ]);

    expect(ranked.map((r) => `${r.field}:${r.badge}`)).toEqual([
      'tenant_id:[PK #1]',
      'checkout_status:[PK #2]',
      'payment_gateway:[LowCard]',
      'customer_email:col',
    ]);
  });

  it('classifies fault, ok, warn, and PII redacted cell tones accurately', () => {
    expect(classifyCellTone('status_code', 'ERROR')).toMatchObject({
      tone: 'fault',
      color: '#ef6461',
    });
    expect(classifyCellTone('http_status', '502')).toMatchObject({
      tone: 'fault',
      color: '#ef6461',
    });
    expect(classifyCellTone('checkout_status', 'gateway_502_abandoned')).toMatchObject({
      tone: 'fault',
      color: '#ef6461',
    });
    expect(classifyCellTone('settlement_status', 'rail_timeout')).toMatchObject({
      tone: 'fault',
      color: '#ef6461',
    });
    expect(classifyCellTone('checkout_status', 'completed')).toMatchObject({
      tone: 'ok',
      color: '#34d399',
    });
    expect(classifyCellTone('status', 'OK')).toMatchObject({
      tone: 'ok',
      color: '#34d399',
    });
    expect(classifyCellTone('severity_text', 'WARN')).toMatchObject({
      tone: 'warn',
      color: '#e5a93c',
    });
    expect(classifyCellTone('customer_email', '[REDACTED_EMAIL]')).toMatchObject({
      tone: 'redacted',
      color: '#c4b5fd',
    });
  });

  it('picks fault spike windows from histogram buckets', () => {
    const win = pickSpikeWindowFromHistogram([
      { bucket_ts: '2026-12-29T16:00:00Z', series_group: 'OK', count: 120 },
      { bucket_ts: '2026-12-29T16:01:00Z', series_group: 'OK', count: 115 },
      { bucket_ts: '2026-12-29T16:02:00Z', series_group: 'ERROR', count: 95 },
      { bucket_ts: '2026-12-29T16:03:00Z', series_group: 'OK', count: 118 },
    ]);
    expect(win).not.toBeNull();
    expect(win?.startISO).toBe('2026-12-29T16:02:00.000Z');
    expect(win?.endISO).toBe('2026-12-29T16:03:00.000Z');
  });

  it('streams and decodes Arrow IPC via direct fallback when WebWorker is unavailable and extracts preflight header', async () => {
    const ipcBuf = buildFixtureIPC();
    const bytes = new Uint8Array(ipcBuf);
    const half = Math.floor(bytes.byteLength / 2);

    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(bytes.slice(0, half));
        controller.enqueue(bytes.slice(half));
        controller.close();
      },
    });

    const mockPreflight = {
      compiled_sql: 'SELECT * FROM settlement_ledger LIMIT 3',
      has_aggregation: false,
      risk: 'optimal',
      primary_key_hit: true,
      partition_hit: true,
      selected_parts: 1,
      total_parts: 1,
      selected_granules: 1,
      total_granules: 8,
      pruning_ratio_pct: 87.5,
      estimated_bytes_to_read: 4096,
      budget_bytes_limit: 1073741824,
      explain_latency_ms: 1.2,
    };

    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockResolvedValue(
      new Response(stream, {
        status: 200,
        headers: {
          'Content-Type': 'application/vnd.apache.arrow.stream',
          'X-Granule-Preflight-Json': JSON.stringify(mockPreflight),
        },
      }),
    );

    const progressUpdates: number[] = [];
    const res = await executeArrowViaWorker({
      requestId: 'test_q1',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ query: 'settlement_ledger | limit 3' }),
      onWireProgress: (p) => progressUpdates.push(p.chunks),
    });

    expect(fetchSpy).toHaveBeenCalledTimes(1);
    expect(progressUpdates).toEqual([1, 2]);
    expect(res.store.numRows).toBe(3);
    expect(res.byteLength).toBe(bytes.byteLength);
    expect(res.metrics.chunks).toBe(2);
    expect(res.metrics.decodeMs).toBeGreaterThan(0);
    expect(res.preflight?.pruning_ratio_pct).toBe(87.5);
  });

  it('registers the Enterprise RBAC Acme Corp Analyst persona in GOVERNANCE_PROFILES', () => {
    const acme = GOVERNANCE_PROFILES.find((p) => p.id === 'ee-acme-analyst');
    expect(acme).toBeDefined();
    expect(acme?.simEnterprise).toBe(true);
    expect(acme?.shortLabel).toBe('EE: Acme Analyst (Masked)');
    expect(acme?.headers).toEqual({
      'X-Granule-Sim-Tenant': 'acme-corp',
      'X-Granule-Sim-Role': 'tenant_analyst',
      'X-Granule-Sim-Team': 'checkout-analytics',
    });
  });
});
