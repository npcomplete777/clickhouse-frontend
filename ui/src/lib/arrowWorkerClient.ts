import {
  ArrowWireMetrics,
  ArrowWireProgress,
  ColumnPhysicalMeta,
  DatasetLens,
  FieldSuggestion,
  HistogramRow,
  PreflightReport,
} from '../types/api';
import { ArrowColumnInfo, ArrowColumnStore } from './arrowClient';
import type { ArrowWorkerOutbound } from '../workers/arrowWorker';

export interface ArrowWorkerExecutionResult {
  store: ArrowColumnStore;
  byteLength: number;
  elapsedMs: number;
  metrics: ArrowWireMetrics;
  preflight: PreflightReport | null;
}

interface PendingJob {
  resolve: (res: ArrowWorkerExecutionResult) => void;
  reject: (err: Error) => void;
  onWireProgress?: (p: ArrowWireProgress) => void;
  cleanupAbort?: () => void;
}

let sharedWorker: Worker | null = null;
let workerDisabled = false;
const pendingJobs = new Map<string, PendingJob>();

function makeAbortError(): Error {
  if (typeof DOMException !== 'undefined') {
    return new DOMException('Aborted', 'AbortError');
  }
  const err = new Error('Aborted');
  err.name = 'AbortError';
  return err;
}

function getOrCreateArrowWorker(): Worker | null {
  if (workerDisabled || typeof Worker === 'undefined') {
    return null;
  }
  if (sharedWorker) {
    return sharedWorker;
  }

  try {
    const w = new Worker(new URL('../workers/arrowWorker.ts', import.meta.url), {
      type: 'module',
    });

    w.onmessage = (ev: MessageEvent<ArrowWorkerOutbound>) => {
      const msg = ev.data;
      if (!msg) return;
      const job = pendingJobs.get(msg.requestId);
      if (!job) return;

      if (msg.type === 'progress') {
        job.onWireProgress?.({
          wireBytes: msg.wireBytes,
          chunks: msg.chunks,
          preflight: msg.preflight,
        });
        return;
      }

      pendingJobs.delete(msg.requestId);
      job.cleanupAbort?.();

      if (msg.type === 'error') {
        if (msg.aborted) {
          job.reject(makeAbortError());
        } else {
          job.reject(new Error(msg.error));
        }
        return;
      }

      if (msg.type === 'result') {
        try {
          const tHydrate0 = performance.now();
          const store = ArrowColumnStore.fromIPCBuffer(msg.ipcBuffer);
          const hydrateMs = Math.round((performance.now() - tHydrate0) * 10) / 10;
          const decodeMs = Math.max(0.1, Math.round((msg.decodeMs + hydrateMs) * 10) / 10);
          const metrics: ArrowWireMetrics = {
            wireBytes: msg.wireBytes,
            chunks: msg.chunks,
            decodeMs,
            totalElapsedMs: msg.totalElapsedMs,
            rowCount: store.numRows,
            rowsPerSec: msg.rowsPerSec,
            viaWorker: true,
            preflight: msg.preflight ?? null,
          };
          job.resolve({
            store,
            byteLength: msg.wireBytes,
            elapsedMs: msg.totalElapsedMs,
            metrics,
            preflight: msg.preflight ?? null,
          });
        } catch (err: unknown) {
          job.reject(err instanceof Error ? err : new Error(String(err)));
        }
      }
    };

    w.onerror = () => {
      workerDisabled = true;
      sharedWorker = null;
      for (const [id, job] of pendingJobs.entries()) {
        pendingJobs.delete(id);
        job.cleanupAbort?.();
        job.reject(new Error('Arrow WebWorker failed'));
      }
    };

    sharedWorker = w;
    return w;
  } catch {
    workerDisabled = true;
    return null;
  }
}

function parsePreflightHeader(headers: Headers): PreflightReport | null {
  const raw = headers.get('X-Granule-Preflight-Json');
  if (!raw) return null;
  try {
    return JSON.parse(raw) as PreflightReport;
  } catch {
    return null;
  }
}

async function executeDirectFallback(
  endpoint: string,
  headers: Record<string, string>,
  body: string,
  onWireProgress?: (p: ArrowWireProgress) => void,
  signal?: AbortSignal,
): Promise<ArrowWorkerExecutionResult> {
  const t0 = performance.now();
  let res = await fetch(endpoint, {
    method: 'POST',
    headers,
    body,
    signal,
  });

  if (res.status === 404 && endpoint !== '/api/v1/query/execute') {
    res = await fetch('/api/v1/query/execute', {
      method: 'POST',
      headers,
      body,
      signal,
    });
  }

  if (!res.ok) {
    const errPayload = await res.json().catch(() => ({}));
    throw new Error(errPayload.error || `Query execution failed (HTTP ${res.status})`);
  }

  const preflight = parsePreflightHeader(res.headers);
  const chunkList: Uint8Array[] = [];
  let wireBytes = 0;
  let chunks = 0;

  if (res.body && typeof res.body.getReader === 'function') {
    const reader = res.body.getReader();
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value && value.byteLength > 0) {
        chunkList.push(value);
        wireBytes += value.byteLength;
        chunks += 1;
        onWireProgress?.({
          wireBytes,
          chunks,
          preflight: chunks === 1 ? preflight : undefined,
        });
      }
    }
  } else {
    const arr = new Uint8Array(await res.arrayBuffer());
    chunkList.push(arr);
    wireBytes = arr.byteLength;
    chunks = arr.byteLength > 0 ? 1 : 0;
  }

  const combined = new Uint8Array(wireBytes);
  let offset = 0;
  for (const part of chunkList) {
    combined.set(part, offset);
    offset += part.byteLength;
  }

  const tDecode0 = performance.now();
  const store = ArrowColumnStore.fromIPCBuffer(combined.buffer);
  const rawDecodeMs = performance.now() - tDecode0;
  const decodeMs = Math.max(0.1, Math.round(rawDecodeMs * 10) / 10);
  const totalElapsedMs = Math.max(1, Math.round(performance.now() - t0));
  const rowsPerSec =
    rawDecodeMs > 0 ? Math.round(store.numRows / (rawDecodeMs / 1000)) : store.numRows;

  const metrics: ArrowWireMetrics = {
    wireBytes,
    chunks,
    decodeMs,
    totalElapsedMs,
    rowCount: store.numRows,
    rowsPerSec,
    viaWorker: false,
    preflight,
  };

  return {
    store,
    byteLength: wireBytes,
    elapsedMs: totalElapsedMs,
    metrics,
    preflight,
  };
}

/**
 * Executes an Apache Arrow IPC streaming query off the main thread via WebWorker,
 * falling back transparently to direct fetch + stream decode in non-Worker environments.
 */
export async function executeArrowViaWorker(opts: {
  requestId: string;
  endpoint?: string;
  headers: Record<string, string>;
  body: string;
  onWireProgress?: (p: ArrowWireProgress) => void;
  signal?: AbortSignal;
}): Promise<ArrowWorkerExecutionResult> {
  const endpoint = opts.endpoint || '/api/v1/query/arrow';
  if (opts.signal?.aborted) {
    throw makeAbortError();
  }

  const worker = getOrCreateArrowWorker();
  if (!worker) {
    return executeDirectFallback(
      endpoint,
      opts.headers,
      opts.body,
      opts.onWireProgress,
      opts.signal,
    );
  }

  try {
    return await new Promise<ArrowWorkerExecutionResult>((resolve, reject) => {
      const onAbort = () => {
        pendingJobs.delete(opts.requestId);
        worker.postMessage({ type: 'abort', requestId: opts.requestId });
        reject(makeAbortError());
      };

      opts.signal?.addEventListener('abort', onAbort, { once: true });

      pendingJobs.set(opts.requestId, {
        resolve,
        reject,
        onWireProgress: opts.onWireProgress,
        cleanupAbort: () => opts.signal?.removeEventListener('abort', onAbort),
      });

      worker.postMessage({
        type: 'execute',
        requestId: opts.requestId,
        endpoint,
        headers: opts.headers,
        body: opts.body,
      });
    });
  } catch (err: unknown) {
    if (err instanceof Error && err.name === 'AbortError') {
      throw err;
    }
    // If worker instantiation failed asynchronously at runtime, retry via direct fallback
    if (workerDisabled) {
      return executeDirectFallback(
        endpoint,
        opts.headers,
        opts.body,
        opts.onWireProgress,
        opts.signal,
      );
    }
    throw err;
  }
}

export interface ColumnIndexBadgeInfo {
  badge: string;
  tier: 'pk' | 'partition' | 'lowcard' | 'json' | 'plain';
  pkOrder: number; // 1-based rank for sorting-key columns, Infinity otherwise
}

/**
 * Resolves physical MergeTree sorting-key & storage badges (`[PK #1]`, `[PK #2]`, `[LowCard]`, `[JSON]`)
 * for column headers and facet distribution rails.
 */
export function columnBadgeForMeta(
  colName: string,
  lens?: DatasetLens | null,
  chType = '',
): ColumnIndexBadgeInfo {
  const sortingCols = lens?.physical?.sorting_key_columns || [];
  const skPos = sortingCols.indexOf(colName);
  if (skPos >= 0) {
    return {
      badge: `[PK #${skPos + 1}]`,
      tier: 'pk',
      pkOrder: skPos + 1,
    };
  }

  const physCol: ColumnPhysicalMeta | undefined = lens?.physical?.columns?.find(
    (c) => c.name === colName,
  );
  const sugg: FieldSuggestion | undefined = lens?.suggestions?.find((s) => s.field === colName);

  if (
    physCol?.is_in_sorting_key ||
    physCol?.is_in_primary_key ||
    sugg?.index_tier === 'pk_prefix' ||
    sugg?.index_tier === 'sorting_key'
  ) {
    const rawIdx =
      physCol && physCol.sorting_key_index >= 0
        ? physCol.sorting_key_index
        : sugg && sugg.sorting_key_index >= 0
          ? sugg.sorting_key_index
          : 0;
    // ClickHouse sorting_key_index in metadata is 0-based when any column has index 0
    const hasZeroBased =
      (lens?.physical?.columns || []).some(
        (c) => (c.is_in_sorting_key || c.is_in_primary_key) && c.sorting_key_index === 0,
      ) ||
      (lens?.suggestions || []).some(
        (s) =>
          (s.index_tier === 'pk_prefix' || s.index_tier === 'sorting_key') &&
          s.sorting_key_index === 0,
      );
    const rank = hasZeroBased ? rawIdx + 1 : Math.max(1, rawIdx);
    return {
      badge: `[PK #${rank}]`,
      tier: 'pk',
      pkOrder: rank,
    };
  }

  if (physCol?.is_in_partition_key || sugg?.index_tier === 'partition_key') {
    return {
      badge: '[PartKey]',
      tier: 'partition',
      pkOrder: Infinity,
    };
  }

  const effectiveType = physCol?.type || sugg?.physical_type || chType;
  if (
    physCol?.is_low_cardinality ||
    effectiveType.includes('LowCardinality') ||
    sugg?.index_tier === 'low_cardinality'
  ) {
    return {
      badge: '[LowCard]',
      tier: 'lowcard',
      pkOrder: Infinity,
    };
  }

  if (
    physCol?.is_json ||
    physCol?.is_map ||
    effectiveType === 'JSON' ||
    effectiveType.startsWith('JSON(') ||
    effectiveType.startsWith('Map(') ||
    sugg?.index_tier === 'attribute_bag'
  ) {
    return {
      badge: '[JSON]',
      tier: 'json',
      pkOrder: Infinity,
    };
  }

  return {
    badge: '',
    tier: 'plain',
    pkOrder: Infinity,
  };
}

/**
 * Ranks facet candidates with MergeTree primary/sorting-key columns strictly at the top
 * (`[PK #1]`, `[PK #2]`, ...), followed by `[PartKey]`, `[LowCard]`, and remaining columns.
 */
export function rankFacetCandidates(
  lens: DatasetLens | null,
  columns: ArrowColumnInfo[],
): { field: string; badge: string; tier: ColumnIndexBadgeInfo['tier']; pkOrder: number }[] {
  const tierRank: Record<ColumnIndexBadgeInfo['tier'], number> = {
    pk: 0,
    partition: 1,
    lowcard: 2,
    plain: 3,
    json: 4,
  };

  const seen = new Set<string>();
  const items: {
    field: string;
    badge: string;
    tier: ColumnIndexBadgeInfo['tier'];
    pkOrder: number;
    origIdx: number;
  }[] = [];

  columns.forEach((col, idx) => {
    if (seen.has(col.name)) return;
    seen.add(col.name);
    const info = columnBadgeForMeta(col.name, lens, col.chType);
    items.push({
      field: col.name,
      badge: info.badge || 'col',
      tier: info.tier,
      pkOrder: info.pkOrder,
      origIdx: idx,
    });
  });

  // Also include any suggested fields that exist in columns (already added) sorted deterministically
  items.sort((a, b) => {
    const trA = tierRank[a.tier];
    const trB = tierRank[b.tier];
    if (trA !== trB) return trA - trB;
    if (a.pkOrder !== b.pkOrder) return a.pkOrder - b.pkOrder;
    return a.origIdx - b.origIdx;
  });

  return items.map(({ field, badge, tier, pkOrder }) => ({
    field,
    badge,
    tier,
    pkOrder,
  }));
}

export type CellVisualTone = 'fault' | 'ok' | 'warn' | 'redacted' | 'muted' | 'default';

export interface CellToneStyle {
  tone: CellVisualTone;
  color: string;
  pillBg?: string;
  pillBorder?: string;
}

const FAULT_TOKENS = new Set([
  'ERROR',
  'STATUS_CODE_ERROR',
  'FATAL',
  'CRITICAL',
  '502',
  '500',
  '503',
  '504',
  'gateway_502_abandoned',
  'rail_timeout',
  'declined',
  'failed',
  'error',
  'tool_timeout',
]);

const OK_TOKENS = new Set([
  'OK',
  'STATUS_CODE_OK',
  'completed',
  'settled',
  'approved',
  'success',
]);

const WARN_TOKENS = new Set([
  'WARN',
  'WARNING',
  'quorum_reject',
  'timeout',
  'retry',
  'degraded',
  'abandoned',
]);

/**
 * Classifies wide-event cell values for razor-sharp semantic coloring in CanvasEventGrid.
 */
export function classifyCellTone(
  colName: string,
  formattedValue: string,
  opts?: { isTimestamp?: boolean; isJSON?: boolean },
): CellToneStyle {
  if (!formattedValue || formattedValue === '—') {
    return { tone: 'muted', color: '#585864' };
  }

  const trimmed = formattedValue.trim();

  // Enterprise PII redaction tokens (`[REDACTED_EMAIL]`, `[REDACTED]`, etc.)
  if (
    trimmed.includes('[REDACTED') ||
    trimmed === 'REDACTED' ||
    trimmed.startsWith('***@') ||
    trimmed.includes('***REDACTED***')
  ) {
    return {
      tone: 'redacted',
      color: '#c4b5fd',
      pillBg: 'rgba(196, 181, 253, 0.13)',
      pillBorder: 'rgba(196, 181, 253, 0.34)',
    };
  }

  const lowerCol = colName.toLowerCase();
  const isStatusCol =
    lowerCol.includes('status') ||
    lowerCol.includes('level') ||
    lowerCol.includes('severity') ||
    lowerCol.includes('state') ||
    lowerCol.includes('code') ||
    lowerCol.includes('error');

  if (
    FAULT_TOKENS.has(trimmed) ||
    (lowerCol.includes('error') && trimmed.length > 0 && trimmed !== '0' && trimmed !== 'false') ||
    (isStatusCol && /^5\d\d$/.test(trimmed))
  ) {
    return {
      tone: 'fault',
      color: '#ef6461',
      pillBg: 'rgba(239, 100, 97, 0.13)',
      pillBorder: 'rgba(239, 100, 97, 0.32)',
    };
  }

  if (WARN_TOKENS.has(trimmed) || (isStatusCol && /^4\d\d$/.test(trimmed))) {
    return {
      tone: 'warn',
      color: '#e5a93c',
      pillBg: 'rgba(229, 169, 60, 0.13)',
      pillBorder: 'rgba(229, 169, 60, 0.32)',
    };
  }

  if (OK_TOKENS.has(trimmed) || (isStatusCol && (trimmed === '200' || trimmed === '201'))) {
    return {
      tone: 'ok',
      color: '#34d399',
    };
  }

  if (opts?.isTimestamp || opts?.isJSON) {
    return { tone: 'muted', color: '#8a8a96' };
  }

  return { tone: 'default', color: '#d4d4dc' };
}

/**
 * Selects the optimal anomaly/spike time window `[startISO, endISO]` from histogram buckets
 * for 1-click "Spike Diff" analysis, prioritizing fault/error peaks before overall volume peaks.
 */
export function pickSpikeWindowFromHistogram(
  rows: HistogramRow[],
): { startISO: string; endISO: string } | null {
  if (!rows || rows.length === 0) return null;

  const byTs = new Map<number, { total: number; fault: number }>();
  for (const r of rows) {
    const ms = new Date(r.bucket_ts).getTime();
    if (Number.isNaN(ms) || ms <= 0) continue;
    const cur = byTs.get(ms) || { total: 0, fault: 0 };
    const c = Number(r.count || 0);
    cur.total += c;
    const g = (r.series_group || '').trim();
    if (
      FAULT_TOKENS.has(g) ||
      g.toLowerCase().includes('error') ||
      g.toLowerCase().includes('502') ||
      g.toLowerCase().includes('timeout') ||
      g.toLowerCase().includes('abandoned')
    ) {
      cur.fault += c;
    }
    byTs.set(ms, cur);
  }

  const sortedTs = Array.from(byTs.keys()).sort((a, b) => a - b);
  if (sortedTs.length === 0) return null;

  let stepMs = 60_000;
  if (sortedTs.length >= 2) {
    const diffs: number[] = [];
    for (let i = 1; i < sortedTs.length; i++) {
      const d = sortedTs[i] - sortedTs[i - 1];
      if (d > 0) diffs.push(d);
    }
    if (diffs.length > 0) {
      diffs.sort((a, b) => a - b);
      stepMs = diffs[Math.floor(diffs.length / 2)];
    }
  }

  let peakTs = sortedTs[Math.floor(sortedTs.length / 2)];
  let maxFault = 0;
  let maxTotal = -1;

  for (const ts of sortedTs) {
    const bucket = byTs.get(ts)!;
    if (bucket.fault > maxFault) {
      maxFault = bucket.fault;
      peakTs = ts;
    }
  }

  if (maxFault === 0) {
    for (const ts of sortedTs) {
      const bucket = byTs.get(ts)!;
      if (bucket.total > maxTotal) {
        maxTotal = bucket.total;
        peakTs = ts;
      }
    }
  }

  // Span 1-2 buckets around the peak while leaving baseline buckets outside when possible
  const padBefore = sortedTs.length > 4 ? stepMs : 0;
  const padAfter = Math.max(stepMs, 30_000);
  const startMs = Math.max(sortedTs[0], peakTs - padBefore);
  const endMs = peakTs + padAfter;

  return {
    startISO: new Date(startMs).toISOString(),
    endISO: new Date(endMs).toISOString(),
  };
}
