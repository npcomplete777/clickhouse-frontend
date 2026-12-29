import {
  ArrowWireMetrics,
  ArrowWireProgress,
  AuditEntry,
  BubbleUpResult,
  ConnectionView,
  DatasetLens,
  ExecutionEvent,
  FinOpsSnapshot,
  HistogramRow,
  LensTimeBounds,
  MCPToolDescriptor,
  PatternClusterResult,
  PreflightReport,
  QueryMode,
  SavedView,
  SimGovernanceProfile,
  TablePhysicalMeta,
  TopologyGraph,
  TraceDetail,
  TraceSummary,
} from '../types/api';
import { ArrowColumnStore } from './arrowClient';
import { executeArrowViaWorker } from './arrowWorkerClient';

async function fetchJSON<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, {
    ...init,
    headers: {
      'Content-Type': 'application/json',
      ...(init?.headers || {}),
    },
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(data.error || `HTTP ${res.status}`);
  }
  return data as T;
}

export const api = {
  getHealth: (gov?: SimGovernanceProfile) =>
    fetchJSON<{ edition: string; version: string; policy_engine: string }>('/api/v1/health', {
      headers: gov?.headers,
    }),

  listConnections: () =>
    fetchJSON<{ connections: ConnectionView[] }>('/api/v1/connections'),

  upsertConnection: (cfg: Partial<ConnectionView>) =>
    fetchJSON<{ id: string }>('/api/v1/connections', {
      method: 'POST',
      body: JSON.stringify(cfg),
    }),

  testConnection: (id: string) =>
    fetchJSON<{ ok: boolean }>(`/api/v1/connections/${encodeURIComponent(id)}/test`, {
      method: 'POST',
    }),

  deleteConnection: (id: string) =>
    fetchJSON<{ deleted: string }>(`/api/v1/connections/${encodeURIComponent(id)}`, {
      method: 'DELETE',
    }),

  getLensTimeBounds: (lensId: string) =>
    fetchJSON<LensTimeBounds>(`/api/v1/lenses/${encodeURIComponent(lensId)}/time-bounds`),

  listCatalogTables: (connectionId = '', database = '', refresh = false) =>
    fetchJSON<{ tables: TablePhysicalMeta[] }>(
      `/api/v1/catalog/tables?connection_id=${encodeURIComponent(connectionId)}&database=${encodeURIComponent(database)}&refresh=${refresh}`,
    ),

  detectLens: (connectionId: string, database: string, table: string) =>
    fetchJSON<{ lens: DatasetLens; yaml: string; capabilities: string[]; physical: TablePhysicalMeta }>(
      '/api/v1/semantic/detect',
      {
        method: 'POST',
        body: JSON.stringify({ connection_id: connectionId, database, table }),
      },
    ),

  listLenses: (connectionId = '') =>
    fetchJSON<{ lenses: DatasetLens[] }>(`/api/v1/lenses?connection_id=${encodeURIComponent(connectionId)}`),

  upsertLens: (lens: Partial<DatasetLens>) =>
    fetchJSON<{ lens: DatasetLens; yaml: string }>('/api/v1/lenses', {
      method: 'POST',
      body: JSON.stringify(lens),
    }),

  importLensYAML: (yaml: string) =>
    fetchJSON<{ lens: DatasetLens }>('/api/v1/lenses/import-yaml', {
      method: 'POST',
      body: JSON.stringify({ yaml }),
    }),

  lensToYAML: (lens: Partial<DatasetLens>) =>
    fetchJSON<{ yaml: string }>('/api/v1/semantic/to-yaml', {
      method: 'POST',
      body: JSON.stringify(lens),
    }),

  lensFromYAML: (yaml: string) =>
    fetchJSON<{ lens: DatasetLens }>('/api/v1/semantic/from-yaml', {
      method: 'POST',
      body: JSON.stringify({ yaml }),
    }),

  deleteLens: (id: string) =>
    fetchJSON<{ deleted: string }>(`/api/v1/lenses/${encodeURIComponent(id)}`, {
      method: 'DELETE',
    }),

  listViews: (datasetId = '') =>
    fetchJSON<{ views: SavedView[] }>(`/api/v1/views?dataset_id=${encodeURIComponent(datasetId)}`),

  upsertView: (view: Partial<SavedView>) =>
    fetchJSON<{ view: SavedView }>('/api/v1/views', {
      method: 'POST',
      body: JSON.stringify(view),
    }),

  deleteView: (id: string) =>
    fetchJSON<{ deleted: string }>(`/api/v1/views/${encodeURIComponent(id)}`, {
      method: 'DELETE',
    }),

  mutateQuery: (query: string, removeChipId: string) =>
    fetchJSON<{ query: string }>('/api/v1/query/mutate', {
      method: 'POST',
      body: JSON.stringify({ query, remove_chip_id: removeChipId }),
    }),

  preflightQuery: (
    params: {
      dataset_id?: string;
      connection_id?: string;
      mode: QueryMode;
      query: string;
      lookback?: string;
      start_time?: string;
      end_time?: string;
      limit?: number;
    },
    gov?: SimGovernanceProfile,
    signal?: AbortSignal,
  ) =>
    fetchJSON<PreflightReport>('/api/v1/query/preflight', {
      method: 'POST',
      headers: gov?.headers,
      signal,
      body: JSON.stringify({
        ...params,
        sim_enterprise: gov?.simEnterprise || false,
      }),
    }),

  executeArrowQuery: async (
    params: {
      query_id: string;
      dataset_id?: string;
      connection_id?: string;
      mode: QueryMode;
      query: string;
      lookback?: string;
      start_time?: string;
      end_time?: string;
      limit?: number;
      allow_override?: boolean;
    },
    gov?: SimGovernanceProfile,
    onProgress?: (ev: ExecutionEvent) => void,
    signal?: AbortSignal,
    onWireProgress?: (wp: ArrowWireProgress) => void,
  ): Promise<{
    store: ArrowColumnStore;
    byteLength: number;
    elapsedMs: number;
    metrics: ArrowWireMetrics;
    preflight: PreflightReport | null;
  }> => {
    // Open SSE live progress listener for this deterministic query_id
    let es: EventSource | null = null;
    if (onProgress && typeof EventSource !== 'undefined') {
      es = new EventSource(`/api/v1/query/${encodeURIComponent(params.query_id)}/events`);
      es.onmessage = (msg) => {
        try {
          const ev = JSON.parse(msg.data) as ExecutionEvent;
          onProgress(ev);
          if (ev.stage === 'completed' || ev.stage === 'error') {
            es?.close();
          }
        } catch {
          // ignore malformed keepalive
        }
      };
      es.onerror = () => {
        es?.close();
      };
    }

    try {
      return await executeArrowViaWorker({
        requestId: params.query_id,
        endpoint: '/api/v1/query/arrow',
        headers: {
          'Content-Type': 'application/json',
          ...(gov?.headers || {}),
        },
        body: JSON.stringify({
          ...params,
          sim_enterprise: gov?.simEnterprise || false,
        }),
        onWireProgress,
        signal,
      });
    } finally {
      es?.close();
    }
  },

  fetchHistogram: (
    params: {
      dataset_id?: string;
      mode: QueryMode;
      query: string;
      lookback?: string;
      start_time?: string;
      end_time?: string;
    },
    gov?: SimGovernanceProfile,
    signal?: AbortSignal,
  ) =>
    fetchJSON<{ sql: string; rows: HistogramRow[] }>('/api/v1/query/histogram', {
      method: 'POST',
      headers: gov?.headers,
      signal,
      body: JSON.stringify({
        ...params,
        sim_enterprise: gov?.simEnterprise || false,
      }),
    }),

  fetchPatterns: (
    params: {
      dataset_id: string;
      query: string;
      lookback?: string;
      start_time?: string;
      end_time?: string;
      limit?: number;
    },
    gov?: SimGovernanceProfile,
    signal?: AbortSignal,
  ) =>
    fetchJSON<PatternClusterResult>('/api/v1/query/patterns', {
      method: 'POST',
      headers: gov?.headers,
      signal,
      body: JSON.stringify({
        ...params,
        mode: 'piped',
        sim_enterprise: gov?.simEnterprise || false,
      }),
    }),

  fetchTopology: (lookback = '6h', gov?: SimGovernanceProfile) =>
    fetchJSON<TopologyGraph>(`/api/v1/topology?lookback=${encodeURIComponent(lookback)}`, {
      headers: gov?.headers,
    }),

  killQuery: (queryId: string) =>
    fetchJSON<{ killed: string }>(`/api/v1/query/${encodeURIComponent(queryId)}`, {
      method: 'DELETE',
    }),

  listTraces: (
    opts: { lookback?: string; service?: string; errors_only?: boolean; ai_only?: boolean },
    gov?: SimGovernanceProfile,
  ) =>
    fetchJSON<{ lens_id: string; traces: TraceSummary[] }>(
      `/api/v1/traces?lookback=${encodeURIComponent(opts.lookback || '6h')}&service=${encodeURIComponent(opts.service || '')}&errors_only=${Boolean(opts.errors_only)}&ai_only=${Boolean(opts.ai_only)}`,
      {
        headers: gov?.headers,
      },
    ),

  getTraceDetail: (traceId: string, gov?: SimGovernanceProfile) =>
    fetchJSON<TraceDetail>(`/api/v1/traces/${encodeURIComponent(traceId)}`, {
      headers: gov?.headers,
    }),

  runBubbleUp: (
    params: {
      dataset_id: string;
      anomaly_predicate?: string;
      spike_start?: string;
      spike_end?: string;
      lookback?: string;
      start_time?: string;
      end_time?: string;
    },
    gov?: SimGovernanceProfile,
    signal?: AbortSignal,
  ) =>
    fetchJSON<BubbleUpResult>('/api/v1/bubbleup', {
      method: 'POST',
      headers: gov?.headers,
      signal,
      body: JSON.stringify({
        ...params,
        anomaly_predicate: params.anomaly_predicate ?? '',
        sim_enterprise: gov?.simEnterprise || false,
      }),
    }),

  getFinOpsSnapshot: (database = '', gov?: SimGovernanceProfile) =>
    fetchJSON<{ snapshot: FinOpsSnapshot; audits: AuditEntry[] }>(
      `/api/v1/finops/snapshot?database=${encodeURIComponent(database)}`,
      {
        headers: gov?.headers,
      },
    ),

  emitOTLPBurst: () =>
    fetchJSON<{ trace_id: string; ingested_spans: number; ingested_logs: number }>('/api/v1/otlp/test-burst', {
      method: 'POST',
    }),

  listMCPTools: () =>
    fetchJSON<{ tools: MCPToolDescriptor[] }>('/api/v1/mcp/tools'),

  callMCPTool: (name: string, args: unknown, gov?: SimGovernanceProfile) =>
    fetchJSON<{ tool: string; result: unknown }>('/api/v1/mcp/call', {
      method: 'POST',
      headers: gov?.headers,
      body: JSON.stringify({ name, arguments: args }),
    }),
};
