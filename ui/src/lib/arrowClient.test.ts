import { describe, it, expect } from 'vitest';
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
    // Row 0 has quotes & comma inside message and JSON inside context
    expect(lines[1]).toContain('2026-12-29T16:40:12.250Z,clearing-gateway,1420,12500.5,');
    expect(lines[1]).toContain('"TLS ticket exhausted, pop=""iad-us-1"""');
    // Row 1 contains an embedded newline inside quotes, so raw split('\n') spans two lines
    expect(csv).toContain('"multiline\nwarning, retry"');
    // Row 2 has null message -> empty CSV cell ,,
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
