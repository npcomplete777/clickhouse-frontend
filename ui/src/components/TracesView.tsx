import React, { useEffect, useMemo, useState } from 'react';
import { AlertTriangle, Cpu, DollarSign, RefreshCw, Search } from 'lucide-react';
import {
  SimGovernanceProfile,
  TopologyGraph,
  TopologyNode,
  TraceDetail,
  TraceSummary,
} from '../types/api';
import { api } from '../lib/api';
import { SelectMenu } from './ui/SelectMenu';

interface TracesViewProps {
  selectedTraceId: string | null;
  onSelectTraceId: (id: string) => void;
  governance?: SimGovernanceProfile;
  onToast: (msg: string) => void;
}

interface WaterfallNode {
  spanId: string;
  parentSpanId: string;
  service: string;
  name: string;
  startMs: number;
  durationMs: number;
  selfMs: number;
  status: string;
  httpStatus: string;
  paymentGateway: string;
  depth: number;
  isBottleneck: boolean;
  spanAttrs: Record<string, string>;
  resAttrs: Record<string, string>;
}

interface NormalizedGenAIRun {
  runId: string;
  startMs: number;
  agentName: string;
  model: string;
  promptTokens: number;
  reasoningTokens: number;
  completionTokens: number;
  totalTokens: number;
  latencyMs: number;
  costUsd: number;
  status: string;
  toolError: string;
  raw: Record<string, unknown>;
}

interface NormalizedBusinessEvent {
  orderId: string;
  tsStr: string;
  startMs: number;
  tenantId: string;
  customerEmail: string;
  customerTier: string;
  paymentGateway: string;
  amountUsd: number | null;
  orderTotalCents: number | null;
  checkoutStatus: string;
  isCommerceOrder: boolean;
  raw: Record<string, unknown>;
}

type InspectorTabKey = 'span' | 'genai' | 'logs' | 'business';

const SERVICE_TONES: Record<string, string> = {
  'anycast-ingress': '#7dd3fc',
  'edge-gateway': '#7dd3fc',
  'storefront-web': '#7dd3fc',
  'checkout-api': '#e5a93c',
  'ledger-sequencer': '#e5a93c',
  'quorum-raft': '#34d399',
  'inventory-svc': '#34d399',
  'gpu-meter': '#5eead4',
  'payment-router': '#fb923c',
  'rail-gateway': '#fb923c',
  'fraud-agent': '#c4b5fd',
  'checkout-copilot': '#c4b5fd',
  'arbiter-agent': '#c4b5fd',
};

function toneForService(svc: string): string {
  if (SERVICE_TONES[svc]) return SERVICE_TONES[svc];
  let hash = 0;
  for (let i = 0; i < svc.length; i++) hash = (hash * 31 + svc.charCodeAt(i)) | 0;
  const tones = ['#93c5fd', '#e5a93c', '#34d399', '#c4b5fd', '#fda4af'];
  return tones[Math.abs(hash) % tones.length];
}

function isErrorStatus(status: string, httpStatus = ''): boolean {
  const up = status.toUpperCase();
  if (
    up.includes('ERROR') ||
    up.includes('FAIL') ||
    up.includes('TIMEOUT') ||
    up.includes('ABANDONED') ||
    up === 'DECLINED'
  ) {
    return true;
  }
  const code = Number(httpStatus || status);
  return !Number.isNaN(code) && code >= 500 && code < 600;
}

const STRUCTURAL_SPAN_KEYS = new Set([
  'trace_id',
  'TraceId',
  'span_id',
  'SpanId',
  'parent_span_id',
  'ParentSpanId',
  'service',
  'service_name',
  'ServiceName',
  'operation',
  'span_name',
  'SpanName',
  'start_time',
  'timestamp',
  'Timestamp',
  'duration_ms',
  'DurationMs',
  'duration_ns',
  'Duration',
  'span_attrs',
  'span_attributes',
  'attributes',
  'SpanAttributes',
  'resource',
  'resource_attributes',
  'ResourceAttributes',
]);

export const TracesView: React.FC<TracesViewProps> = ({
  selectedTraceId,
  onSelectTraceId,
  governance,
  onToast,
}) => {
  const [traces, setTraces] = useState<TraceSummary[]>([]);
  const [lookback, setLookback] = useState<string>('6h');
  const [serviceFilter, setServiceFilter] = useState<string>('');
  const [searchText, setSearchText] = useState<string>('');
  const [errorsOnly, setErrorsOnly] = useState<boolean>(false);
  const [aiOnly, setAiOnly] = useState<boolean>(false);
  const [loadingList, setLoadingList] = useState<boolean>(false);

  const [canvasMode, setCanvasMode] = useState<'waterfall' | 'flamegraph' | 'topology'>('waterfall');
  const [topology, setTopology] = useState<TopologyGraph | null>(null);
  const [loadingTopo, setLoadingTopo] = useState<boolean>(false);

  const [detail, setDetail] = useState<TraceDetail | null>(null);
  const [loadingDetail, setLoadingDetail] = useState<boolean>(false);
  const [activeSpanId, setActiveSpanId] = useState<string | null>(null);
  const [inspectorTab, setInspectorTab] = useState<InspectorTabKey>('span');

  const loadList = async () => {
    setLoadingList(true);
    try {
      const res = await api.listTraces(
        {
          lookback,
          service: serviceFilter,
          errors_only: errorsOnly,
          ai_only: aiOnly,
        },
        governance,
      );
      const list = res.traces || [];
      setTraces(list);
      if ((!selectedTraceId || !list.some((t) => t.trace_id === selectedTraceId)) && list.length > 0) {
        onSelectTraceId(list[0].trace_id);
      }
    } catch (err: unknown) {
      onToast(err instanceof Error ? err.message : 'Failed to load traces');
    } finally {
      setLoadingList(false);
    }
  };

  const loadTopology = async () => {
    setLoadingTopo(true);
    try {
      const g = await api.fetchTopology(lookback, governance);
      setTopology(g);
    } catch (err: unknown) {
      onToast(err instanceof Error ? err.message : 'Failed to compute service topology');
    } finally {
      setLoadingTopo(false);
    }
  };

  useEffect(() => {
    void loadList();
    void loadTopology();
  }, [lookback, serviceFilter, errorsOnly, aiOnly, governance?.id]);

  useEffect(() => {
    if (!selectedTraceId) return;
    setLoadingDetail(true);
    api
      .getTraceDetail(selectedTraceId, governance)
      .then((d) => {
        setDetail(d);
        const first = d.spans?.[0];
        setActiveSpanId(first ? String(first.span_id || first.SpanId || '') : null);
      })
      .catch((err) => onToast(err.message))
      .finally(() => setLoadingDetail(false));
  }, [selectedTraceId, governance?.id]);

  const distinctServices = useMemo(() => {
    const s = new Set<string>();
    (topology?.nodes || []).forEach((n) => s.add(n.service));
    traces.forEach((t) => (t.services || []).forEach((sv) => s.add(sv)));
    return Array.from(s).sort();
  }, [topology, traces]);

  const filteredTraces = useMemo(() => {
    if (!searchText.trim()) return traces;
    const q = searchText.toLowerCase();
    return traces.filter(
      (t) =>
        t.trace_id.toLowerCase().includes(q) ||
        (t.root_span_name && t.root_span_name.toLowerCase().includes(q)) ||
        (t.root_service && t.root_service.toLowerCase().includes(q)) ||
        (t.ai_model && t.ai_model.toLowerCase().includes(q)),
    );
  }, [traces, searchText]);

  const genaiRuns: NormalizedGenAIRun[] = useMemo(() => {
    const rawList = detail?.genai_runs || [];
    return rawList.map((r, idx) => {
      const tsStr = String(r.run_ts || r.timestamp || r.start_time || '');
      const startMs = new Date(tsStr).getTime() || 0;
      const promptTokens = Number(r.prompt_tokens || 0);
      const reasoningTokens = Number(r.reasoning_tokens || 0);
      const completionTokens = Number(r.completion_tokens || 0);
      const totalTokens =
        Number(r.total_tokens || 0) || promptTokens + reasoningTokens + completionTokens;
      return {
        runId: String(r.run_id || `genai_${idx}`),
        startMs,
        agentName: String(r.agent_name || r.service_name || 'agent'),
        model: String(r.model || 'llm'),
        promptTokens,
        reasoningTokens,
        completionTokens,
        totalTokens,
        latencyMs: Math.max(Number(r.latency_ms || r.duration_ms || 12), 1),
        costUsd: Number(r.cost_usd || 0),
        status: String(r.status || 'ok'),
        toolError: r.tool_error ? String(r.tool_error) : '',
        raw: r,
      };
    });
  }, [detail]);

  const businessEvents: NormalizedBusinessEvent[] = useMemo(() => {
    const rawList = detail?.business_events || [];
    return rawList.map((ev, idx) => {
      const tsStr = String(ev.order_ts || ev.settled_at || ev.timestamp || '');
      const startMs = new Date(tsStr).getTime() || 0;
      const cents =
        ev.order_total_cents !== undefined && ev.order_total_cents !== null
          ? Number(ev.order_total_cents)
          : null;
      const amountUsd =
        ev.order_total_usd !== undefined && ev.order_total_usd !== null
          ? Number(ev.order_total_usd)
          : cents !== null && !Number.isNaN(cents)
            ? cents / 100
            : ev.amount_usd !== undefined && ev.amount_usd !== null
              ? Number(ev.amount_usd)
              : null;

      return {
        orderId: String(ev.order_id || ev.settlement_id || ev.txn_id || `event_${idx + 1}`),
        tsStr,
        startMs,
        tenantId: ev.tenant_id ? String(ev.tenant_id) : '',
        customerEmail: ev.customer_email ? String(ev.customer_email) : '',
        customerTier: String(ev.customer_tier || ev.account_tier || ''),
        paymentGateway: String(ev.payment_gateway || ev.clearing_rail || ''),
        amountUsd: amountUsd !== null && !Number.isNaN(amountUsd) ? amountUsd : null,
        orderTotalCents: cents !== null && !Number.isNaN(cents) ? cents : null,
        checkoutStatus: String(ev.checkout_status || ev.settlement_status || ev.status || ''),
        isCommerceOrder: Boolean(
          ev.order_id ||
            ev.order_total_cents !== undefined ||
            ev.order_total_usd !== undefined ||
            ev.checkout_status,
        ),
        raw: ev,
      };
    });
  }, [detail]);

  const waterfall = useMemo(() => {
    if (!detail || !detail.spans || detail.spans.length === 0) {
      return { nodes: [] as WaterfallNode[], minStart: 0, totalDur: 1, maxDepth: 0, errorCount: 0 };
    }

    const parseBag = (v: unknown): Record<string, string> => {
      if (!v) return {};
      if (typeof v === 'string') {
        try {
          const parsed = JSON.parse(v);
          if (parsed && typeof parsed === 'object') {
            const out: Record<string, string> = {};
            for (const [k, val] of Object.entries(parsed as Record<string, unknown>)) {
              out[k] = typeof val === 'object' ? JSON.stringify(val) : String(val);
            }
            return out;
          }
          return {};
        } catch {
          return {};
        }
      }
      if (typeof v === 'object') {
        const out: Record<string, string> = {};
        for (const [k, val] of Object.entries(v as Record<string, unknown>)) {
          out[k] = typeof val === 'object' ? JSON.stringify(val) : String(val);
        }
        return out;
      }
      return {};
    };

    const rawNodes: WaterfallNode[] = detail.spans.map((s, idx) => {
      const tsStr = String(s.timestamp || s.start_time || s.Timestamp || '');
      const startMs = new Date(tsStr).getTime() || 0;
      const durMs =
        typeof s.duration_ms === 'number'
          ? s.duration_ms
          : typeof s.DurationMs === 'number'
            ? s.DurationMs
            : typeof s.duration_ns === 'number'
              ? s.duration_ns / 1e6
              : typeof s.Duration === 'number'
                ? s.Duration / 1e6
                : Number(s.duration_ms || s.latency_ms || 1);

      const httpStatus =
        s.http_status !== undefined && s.http_status !== null && String(s.http_status) !== '0'
          ? String(s.http_status)
          : '';
      const paymentGateway = s.payment_gateway ? String(s.payment_gateway) : '';
      const rawStatus = String(
        s.status_code ||
          s.status ||
          s.StatusCode ||
          (httpStatus && Number(httpStatus) >= 500 ? 'ERROR' : 'OK'),
      );

      const bagAttrs = {
        ...parseBag(s.attributes),
        ...parseBag(s.span_attributes),
        ...parseBag(s.span_attrs || s.SpanAttributes),
      };

      // Merge useful top-level wide columns from otel.traces (payment_gateway, http_status, tenant_id, etc.)
      for (const [k, v] of Object.entries(s)) {
        if (STRUCTURAL_SPAN_KEYS.has(k)) continue;
        if (v === null || v === undefined || v === '' || v === 0) continue;
        if (typeof v !== 'object' && bagAttrs[k] === undefined) {
          bagAttrs[k] = String(v);
        }
      }

      const resAttrs = {
        ...parseBag(s.resource_attributes),
        ...parseBag(s.resource || s.ResourceAttributes),
      };

      return {
        spanId: String(s.span_id || s.SpanId || `span_${idx}`),
        parentSpanId: String(s.parent_span_id || s.ParentSpanId || ''),
        service: String(s.service_name || s.service || s.ServiceName || 'service'),
        name: String(s.span_name || s.operation || s.SpanName || 'span'),
        startMs,
        durationMs: Math.max(durMs, 0.2),
        selfMs: Math.max(durMs, 0.2),
        status: rawStatus,
        httpStatus,
        paymentGateway,
        depth: 0,
        isBottleneck: false,
        spanAttrs: bagAttrs,
        resAttrs,
      };
    });

    const byId = new Map<string, WaterfallNode>();
    rawNodes.forEach((n) => byId.set(n.spanId, n));

    const childrenMap = new Map<string, WaterfallNode[]>();
    const roots: WaterfallNode[] = [];
    for (const n of rawNodes) {
      if (!n.parentSpanId || !byId.has(n.parentSpanId) || n.parentSpanId === n.spanId) {
        roots.push(n);
      } else {
        const list = childrenMap.get(n.parentSpanId) || [];
        list.push(n);
        childrenMap.set(n.parentSpanId, list);
      }
    }
    roots.sort((a, b) => a.startMs - b.startMs);
    for (const list of childrenMap.values()) list.sort((a, b) => a.startMs - b.startMs);

    let maxSelfMs = 0;
    let bottleneckId = '';
    const ordered: WaterfallNode[] = [];
    const visited = new Set<string>();
    let maxDepth = 0;

    const visit = (node: WaterfallNode, depth: number) => {
      if (visited.has(node.spanId)) return;
      visited.add(node.spanId);
      if (depth > maxDepth) maxDepth = depth;
      const kids = childrenMap.get(node.spanId) || [];
      const childSum = kids.reduce((acc, k) => acc + k.durationMs, 0);
      const selfMs = Math.max(0, node.durationMs - childSum);
      if (selfMs > maxSelfMs) {
        maxSelfMs = selfMs;
        bottleneckId = node.spanId;
      }
      ordered.push({ ...node, depth, selfMs });
      kids.forEach((k) => visit(k, depth + 1));
    };
    roots.forEach((r) => visit(r, 0));
    rawNodes.forEach((n) => {
      if (!visited.has(n.spanId)) visit(n, 0);
    });

    let minStart = Infinity;
    let maxEnd = -Infinity;
    let errorCount = 0;
    for (const n of ordered) {
      if (n.spanId === bottleneckId && ordered.length > 1) {
        n.isBottleneck = true;
      }
      if (isErrorStatus(n.status, n.httpStatus)) {
        errorCount += 1;
      }
      if (n.startMs > 0) {
        if (n.startMs < minStart) minStart = n.startMs;
        if (n.startMs + n.durationMs > maxEnd) maxEnd = n.startMs + n.durationMs;
      }
    }

    if (!Number.isFinite(minStart)) {
      minStart = 0;
      maxEnd = Math.max(...ordered.map((n) => n.durationMs), 1);
    }

    // Expand timeline bounds gently if correlated GenAI runs fall adjacent to the trace window
    for (const gr of genaiRuns) {
      if (gr.startMs > 0 && Math.abs(gr.startMs - minStart) < 120_000) {
        if (gr.startMs < minStart) minStart = gr.startMs;
        if (gr.startMs + gr.latencyMs > maxEnd) maxEnd = gr.startMs + gr.latencyMs;
      }
    }

    return {
      nodes: ordered,
      minStart,
      totalDur: Math.max(maxEnd - minStart, 1),
      maxDepth,
      errorCount,
    };
  }, [detail, genaiRuns]);

  const activeNode = useMemo(
    () => waterfall.nodes.find((n) => n.spanId === activeSpanId) || waterfall.nodes[0] || null,
    [waterfall.nodes, activeSpanId],
  );

  const genaiTotals = useMemo(() => {
    let tokens = 0;
    let cost = 0;
    let errors = 0;
    for (const r of genaiRuns) {
      tokens += r.totalTokens;
      cost += r.costUsd;
      if (r.toolError || isErrorStatus(r.status)) errors += 1;
    }
    return { tokens, cost, errors, primaryModel: genaiRuns[0]?.model || '' };
  }, [genaiRuns]);

  const orderTotals = useMemo(() => {
    let revenueUsd = 0;
    let hasRevenue = false;
    for (const ev of businessEvents) {
      if (ev.amountUsd !== null) {
        revenueUsd += ev.amountUsd;
        hasRevenue = true;
      }
    }
    return {
      revenueUsd,
      hasRevenue,
      primaryOrder: businessEvents[0] || null,
    };
  }, [businessEvents]);

  return (
    <div className="flex h-full bg-[#0f0f12] overflow-hidden">
      {/* Left: Trace Index */}
      <aside className="w-80 lg:w-88 shrink-0 border-r border-[#202026] bg-[#0d0d10] flex flex-col overflow-hidden">
        <div className="p-2.5 border-b border-[#202026] bg-[#111115] space-y-2">
          <div className="flex items-center justify-between gap-1.5">
            <div className="flex items-center gap-1">
              <button
                type="button"
                onClick={() => setErrorsOnly((v) => !v)}
                className={`px-2 py-0.5 rounded text-[11px] font-mono border cursor-pointer ${
                  errorsOnly
                    ? 'bg-[#2a1517] border-[#5c262a] text-[#f28b82]'
                    : 'bg-[#151519] border-[#25252d] text-[#8a8a96]'
                }`}
              >
                faults
              </button>
              <button
                type="button"
                onClick={() => setAiOnly((v) => !v)}
                className={`px-2 py-0.5 rounded text-[11px] font-mono border cursor-pointer ${
                  aiOnly
                    ? 'bg-[#201b2e] border-[#423663] text-[#c4b5fd]'
                    : 'bg-[#151519] border-[#25252d] text-[#8a8a96]'
                }`}
              >
                genai
              </button>
            </div>

            <div className="flex items-center gap-1">
              {['1h', '6h', '24h'].map((w) => (
                <button
                  key={w}
                  type="button"
                  onClick={() => setLookback(w)}
                  className={`text-[11px] font-mono px-1.5 py-0.5 rounded cursor-pointer ${
                    lookback === w ? 'text-white bg-[#23232b]' : 'text-[#666672]'
                  }`}
                >
                  {w}
                </button>
              ))}
              <button
                type="button"
                onClick={() => {
                  void loadList();
                  void loadTopology();
                }}
                className="p-1 text-[#787884] hover:text-white cursor-pointer"
              >
                <RefreshCw className={`w-3 h-3 ${loadingList ? 'animate-spin' : ''}`} />
              </button>
            </div>
          </div>

          <div className="flex items-center gap-1.5">
            <SelectMenu
              compact
              value={serviceFilter}
              onChange={setServiceFilter}
              placeholder="All services"
              widthClass="w-48"
              options={[
                { value: '', label: 'All services' },
                ...distinctServices.map((sv) => ({ value: sv, label: sv })),
              ]}
            />
            <div className="flex-1 flex items-center gap-1.5 bg-[#0b0b0e] border border-[#24242d] rounded px-2 py-1">
              <Search className="w-3 h-3 text-[#666672] shrink-0" />
              <input
                type="text"
                value={searchText}
                onChange={(e) => setSearchText(e.target.value)}
                placeholder="Filter id / op..."
                className="w-full bg-transparent text-[11px] font-mono text-[#ededf0] placeholder-[#585864] focus:outline-none"
              />
            </div>
          </div>
        </div>

        <div
          data-testid="traces-list"
          className="flex-1 overflow-y-auto divide-y divide-[#1a1a20]"
        >
          {filteredTraces.length === 0 ? (
            <div className="p-6 text-center text-xs font-mono text-[#666672]">
              no traces matching filter
            </div>
          ) : (
            filteredTraces.map((tr) => {
              const isSelected = tr.trace_id === selectedTraceId;
              const hasErr = Number(tr.error_spans) > 0;
              return (
                <div
                  key={tr.trace_id}
                  data-testid={`trace-list-item-${tr.trace_id}`}
                  onClick={() => {
                    onSelectTraceId(tr.trace_id);
                    if (canvasMode === 'topology') setCanvasMode('waterfall');
                  }}
                  className={`px-3 py-2.5 cursor-pointer transition ${
                    isSelected
                      ? 'bg-[#191815] border-l-2 border-l-[#e5a93c]'
                      : 'hover:bg-[#141419]'
                  }`}
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-xs font-medium text-[#ededf0] truncate">
                      {tr.root_span_name || 'trace'}
                    </span>
                    <span className="text-xs font-mono text-[#ededf0] shrink-0">
                      {Number(tr.duration_ms).toFixed(1)}
                      <span className="text-[#666672] ml-0.5">ms</span>
                    </span>
                  </div>
                  <div className="flex items-center justify-between mt-1 text-[11px] font-mono text-[#787884]">
                    <span className="inline-flex items-center gap-1.5">
                      <span
                        className="w-1.5 h-1.5 rounded-full"
                        style={{ backgroundColor: hasErr ? '#ef6461' : '#34d399' }}
                      />
                      {tr.root_service}
                    </span>
                    <span>{Number(tr.span_count)} spans</span>
                  </div>
                  {tr.ai_model && (
                    <div className="mt-1.5 flex items-center justify-between text-[10.5px] font-mono text-[#c4b5fd]">
                      <span>{tr.ai_model}</span>
                      <span className="text-[#787884]">
                        {Number(tr.ai_tokens || 0).toLocaleString()} tok
                      </span>
                    </div>
                  )}
                </div>
              );
            })
          )}
        </div>
      </aside>

      {/* Right: Multi-Domain Waterfall / Icicle Flamegraph / Zero-Collector Service Topology */}
      <div className="flex-1 flex flex-col min-w-0 overflow-hidden">
        {/* Header Mode Switcher + Unified Multi-Domain Summary Strip */}
        <div className="min-h-10 px-4 py-1.5 border-b border-[#202026] bg-[#111115] flex flex-wrap items-center justify-between gap-3 shrink-0">
          <div className="flex items-center gap-3 min-w-0">
            <div className="inline-flex rounded bg-[#151519] border border-[#25252d] p-0.5 text-[11px] font-mono">
              {(
                [
                  ['waterfall', 'Waterfall'],
                  ['flamegraph', 'Flamegraph'],
                  ['topology', 'Service Map'],
                ] as const
              ).map(([m, label]) => (
                <button
                  key={m}
                  type="button"
                  onClick={() => setCanvasMode(m)}
                  className={`px-2.5 py-0.5 rounded-sm transition cursor-pointer ${
                    canvasMode === m
                      ? 'bg-[#26262f] text-white font-medium'
                      : 'text-[#787884] hover:text-[#c8c8d0]'
                  }`}
                >
                  {label}
                </button>
              ))}
            </div>

            {canvasMode !== 'topology' && detail && (
              <span
                data-testid="active-trace-id"
                className="text-[11px] font-mono text-[#666672] truncate hidden xl:inline"
              >
                {detail.trace_id}
              </span>
            )}
          </div>

          {canvasMode === 'topology' ? (
            <div className="text-[11px] font-mono text-[#8a8a96]">
              zero-collector ClickHouse span self-join ·{' '}
              <strong className="text-white">{topology?.nodes.length || 0}</strong> services ·{' '}
              <strong className="text-white">{topology?.elapsed_ms || 0}</strong>ms
            </div>
          ) : (
            detail && (
              <div
                data-testid="trace-domain-summary"
                className="flex items-center gap-2.5 flex-wrap text-[11px] font-mono text-[#8a8a96]"
              >
                <span>
                  OTel Spans{' '}
                  <strong className="text-white">{waterfall.nodes.length}</strong> (
                  <strong className="text-white">{waterfall.totalDur.toFixed(1)}</strong>ms
                  {waterfall.errorCount > 0 && (
                    <span className="text-[#ef6461]"> · {waterfall.errorCount} err</span>
                  )}
                  )
                </span>

                <span>•</span>
                <button
                  type="button"
                  onClick={() => setInspectorTab('genai')}
                  className="inline-flex items-center gap-1 hover:text-white cursor-pointer"
                >
                  <span>GenAI Tokens/Cost</span>
                  {genaiRuns.length > 0 ? (
                    <strong className="text-[#c4b5fd]">
                      {genaiTotals.tokens.toLocaleString()} tok · ${genaiTotals.cost.toFixed(4)}
                    </strong>
                  ) : (
                    <span className="text-[#585864]">0 runs</span>
                  )}
                </button>

                <span>•</span>
                <button
                  type="button"
                  onClick={() => setInspectorTab('business')}
                  className="inline-flex items-center gap-1 hover:text-white cursor-pointer"
                >
                  <span>Order Revenue</span>
                  {businessEvents.length > 0 ? (
                    <strong
                      className={
                        orderTotals.primaryOrder &&
                        isErrorStatus(orderTotals.primaryOrder.checkoutStatus)
                          ? 'text-[#ef6461]'
                          : 'text-[#e5a93c]'
                      }
                    >
                      {orderTotals.hasRevenue
                        ? `$${orderTotals.revenueUsd.toLocaleString(undefined, {
                            minimumFractionDigits: 2,
                            maximumFractionDigits: 2,
                          })}`
                        : `${businessEvents.length} linked`}
                      {orderTotals.primaryOrder?.checkoutStatus
                        ? ` (${orderTotals.primaryOrder.checkoutStatus})`
                        : ''}
                    </strong>
                  ) : (
                    <span className="text-[#585864]">none</span>
                  )}
                </button>
              </div>
            )
          )}
        </div>

        {canvasMode === 'topology' ? (
          <ServiceTopologyCanvas
            graph={topology}
            loading={loadingTopo}
            activeService={serviceFilter}
            onSelectService={(svc) => {
              setServiceFilter((cur) => (cur === svc ? '' : svc));
              onToast(serviceFilter === svc ? 'Cleared service filter' : `Filtered traces to ${svc}`);
            }}
          />
        ) : loadingDetail || !detail ? (
          <div className="flex-1 flex items-center justify-center text-xs font-mono text-[#666672]">
            {loadingDetail ? 'loading correlated multi-domain spans...' : 'select a trace'}
          </div>
        ) : (
          <>
            {/* Commerce Order Revenue & Business Correlation Strip (when linked orders/ledger exist) */}
            {businessEvents.length > 0 && (
              <div
                data-testid="trace-commerce-banner"
                onClick={() => setInspectorTab('business')}
                className="px-4 py-1.5 border-b border-[#242018] bg-[#14120e] flex flex-wrap items-center justify-between gap-2 text-[11px] font-mono cursor-pointer hover:bg-[#191611] transition shrink-0"
              >
                <div className="flex items-center gap-3 flex-wrap">
                  <span className="inline-flex items-center gap-1 text-[#e5a93c] font-semibold">
                    <DollarSign className="w-3.5 h-3.5" />
                    {businessEvents[0].isCommerceOrder ? 'Commerce Order' : 'Settlement Ledger'}
                  </span>
                  <span className="text-white font-medium">{businessEvents[0].orderId}</span>
                  {businessEvents[0].amountUsd !== null && (
                    <span className="px-1.5 py-0.5 rounded bg-[#1f1b13] border border-[#3d311b] text-[#e5a93c] font-semibold">
                      $
                      {businessEvents[0].amountUsd.toLocaleString(undefined, {
                        minimumFractionDigits: 2,
                        maximumFractionDigits: 2,
                      })}
                    </span>
                  )}
                  {businessEvents[0].checkoutStatus && (
                    <span
                      className={`px-1.5 py-0.5 rounded border ${
                        isErrorStatus(businessEvents[0].checkoutStatus)
                          ? 'bg-[#281517] border-[#5c262a] text-[#ef6461]'
                          : 'bg-[#12241d] border-[#1f4536] text-[#34d399]'
                      }`}
                    >
                      {businessEvents[0].checkoutStatus}
                    </span>
                  )}
                  {businessEvents[0].paymentGateway && (
                    <span className="text-[#a0a0ab]">
                      gateway <strong className="text-[#ededf0]">{businessEvents[0].paymentGateway}</strong>
                    </span>
                  )}
                </div>

                <div className="flex items-center gap-3 text-[#8a8a96]">
                  {businessEvents[0].customerTier && (
                    <span>
                      tier <strong className="text-[#d4d4dc]">{businessEvents[0].customerTier}</strong>
                    </span>
                  )}
                  {businessEvents[0].customerEmail && (
                    <span
                      className={
                        businessEvents[0].customerEmail.includes('[REDACTED')
                          ? 'px-1.5 py-0.5 rounded bg-[#1c1829] border border-[#392f56] text-[#c4b5fd]'
                          : 'text-[#c8c8d0]'
                      }
                    >
                      {businessEvents[0].customerEmail}
                    </span>
                  )}
                </div>
              </div>
            )}

            {canvasMode === 'waterfall' ? (
              <div data-testid="trace-waterfall" className="flex-1 overflow-auto bg-[#0f0f12]">
                <div className="sticky top-0 z-10 flex items-center bg-[#131317] border-b border-[#202026] px-3 py-1.5 text-[10px] font-mono text-[#666672]">
                  <div className="w-76 lg:w-96 shrink-0 uppercase tracking-wider">
                    multi-domain call hierarchy
                  </div>
                  <div className="w-20 shrink-0 text-right pr-3 uppercase tracking-wider">self</div>
                  <div className="flex-1 flex justify-between px-1">
                    <span>0ms</span>
                    <span>{(waterfall.totalDur * 0.25).toFixed(0)}ms</span>
                    <span>{(waterfall.totalDur * 0.5).toFixed(0)}ms</span>
                    <span>{(waterfall.totalDur * 0.75).toFixed(0)}ms</span>
                    <span>{waterfall.totalDur.toFixed(1)}ms</span>
                  </div>
                </div>

                <div className="divide-y divide-[#18181d]">
                  {waterfall.nodes.map((node) => {
                    const rawOffset =
                      node.startMs > 0 ? node.startMs - waterfall.minStart : 0;
                    const leftPct = Math.max(
                      0,
                      Math.min(98, (rawOffset / waterfall.totalDur) * 100),
                    );
                    const widthPct = Math.max(
                      0.7,
                      Math.min(100 - leftPct, (node.durationMs / waterfall.totalDur) * 100),
                    );
                    const isErr = isErrorStatus(node.status, node.httpStatus);
                    const barColor = isErr ? '#ef6461' : toneForService(node.service);
                    const isSelected = activeNode?.spanId === node.spanId && inspectorTab === 'span';

                    return (
                      <div
                        key={node.spanId}
                        data-testid={`waterfall-span-${node.spanId}`}
                        onClick={() => {
                          setActiveSpanId(node.spanId);
                          setInspectorTab('span');
                        }}
                        className={`flex items-center px-3 py-1.5 text-xs font-mono cursor-pointer transition ${
                          isSelected ? 'bg-[#1c1a16]' : 'hover:bg-[#15151a]'
                        }`}
                      >
                        <div
                          className="w-76 lg:w-96 shrink-0 pr-2 flex items-center gap-2 truncate"
                          style={{ paddingLeft: `${node.depth * 14}px` }}
                        >
                          <span
                            className="w-1.5 h-3 rounded-[1px] shrink-0"
                            style={{ backgroundColor: barColor }}
                          />
                          <span className="text-[#787884] text-[11px] shrink-0">{node.service}</span>
                          <span className="text-[#ededf0] truncate" title={node.name}>
                            {node.name}
                          </span>
                          {node.httpStatus && (
                            <span
                              className={`px-1 rounded-[2px] text-[9.5px] shrink-0 ${
                                Number(node.httpStatus) >= 500
                                  ? 'bg-[#2a1517] text-[#ef6461]'
                                  : 'bg-[#18181f] text-[#8a8a96]'
                              }`}
                            >
                              {node.httpStatus}
                            </span>
                          )}
                          {node.isBottleneck && (
                            <span
                              title="Highest exclusive self-time on critical path"
                              className="px-1 rounded-[2px] bg-[#291a14] border border-[#523120] text-[#e5a93c] text-[9.5px] shrink-0"
                            >
                              hot
                            </span>
                          )}
                        </div>

                        <div
                          className={`w-20 shrink-0 text-right pr-3 text-[11px] ${
                            node.isBottleneck ? 'text-[#e5a93c] font-medium' : 'text-[#666672]'
                          }`}
                        >
                          {node.selfMs.toFixed(1)}ms
                        </div>

                        <div className="flex-1 relative h-5 bg-[#0b0b0e] rounded-[2px] overflow-hidden">
                          <div
                            style={{
                              left: `${leftPct}%`,
                              width: `${widthPct}%`,
                              backgroundColor: barColor,
                            }}
                            className="absolute top-1.5 bottom-1.5 rounded-[1px] opacity-85"
                          />
                          <span
                            style={{ left: `${Math.min(leftPct + widthPct + 0.8, 86)}%` }}
                            className="absolute top-0.5 text-[10.5px] text-[#8a8a96]"
                          >
                            {node.durationMs.toFixed(1)}ms
                            {node.paymentGateway ? ` · ${node.paymentGateway}` : ''}
                          </span>
                        </div>
                      </div>
                    );
                  })}

                  {/* Overlaid Correlated GenAI Agent Runs (`genai.agent_runs`) */}
                  {genaiRuns.map((gr) => {
                    const offsetMs =
                      gr.startMs > 0 && Math.abs(gr.startMs - waterfall.minStart) < 120_000
                        ? Math.max(0, gr.startMs - waterfall.minStart)
                        : waterfall.totalDur * 0.15;
                    const leftPct = Math.max(
                      0,
                      Math.min(92, (offsetMs / waterfall.totalDur) * 100),
                    );
                    const widthPct = Math.max(
                      2,
                      Math.min(100 - leftPct, (gr.latencyMs / waterfall.totalDur) * 100),
                    );
                    const hasToolErr = Boolean(gr.toolError) || isErrorStatus(gr.status);

                    return (
                      <div
                        key={gr.runId}
                        data-testid="waterfall-genai-row"
                        onClick={() => setInspectorTab('genai')}
                        className={`flex items-center px-3 py-1.5 text-xs font-mono cursor-pointer transition ${
                          inspectorTab === 'genai'
                            ? 'bg-[#1a1626]'
                            : 'bg-[#12101a] hover:bg-[#181523]'
                        }`}
                      >
                        <div className="w-76 lg:w-96 shrink-0 pr-2 flex items-center gap-1.5 truncate">
                          <span className="px-1 py-[0.5px] rounded-[2px] bg-[#231d36] border border-[#45386b] text-[#c4b5fd] text-[9.5px] shrink-0">
                            GenAI
                          </span>
                          <span className="text-[#c4b5fd] text-[11px] shrink-0">{gr.agentName}</span>
                          <span className="text-[#ededf0] truncate">{gr.model}</span>
                          {hasToolErr && (
                            <span className="px-1 rounded-[2px] bg-[#2c1518] border border-[#5c262a] text-[#ef6461] text-[9.5px] shrink-0">
                              tool fault
                            </span>
                          )}
                        </div>

                        <div className="w-20 shrink-0 text-right pr-3 text-[10.5px] text-[#c4b5fd]">
                          ${gr.costUsd.toFixed(4)}
                        </div>

                        <div className="flex-1 relative h-5 bg-[#0b0a10] rounded-[2px] overflow-hidden border border-[#221d33]">
                          <div
                            style={{
                              left: `${leftPct}%`,
                              width: `${widthPct}%`,
                              backgroundColor: hasToolErr ? '#ef6461' : '#a78bfa',
                            }}
                            className="absolute top-1.5 bottom-1.5 rounded-[1px] opacity-85"
                          />
                          <span
                            style={{ left: `${Math.min(leftPct + widthPct + 0.8, 68)}%` }}
                            className="absolute top-0.5 text-[10.5px] text-[#c4b5fd] truncate"
                          >
                            {gr.totalTokens.toLocaleString()} tok ({gr.promptTokens}p+{gr.reasoningTokens}r+
                            {gr.completionTokens}c)
                            {gr.toolError ? ` · ${gr.toolError}` : ''}
                          </span>
                        </div>
                      </div>
                    );
                  })}
                </div>
              </div>
            ) : (
              /* Interactive Icicle Flamegraph Canvas */
              <div className="flex-1 overflow-auto bg-[#0f0f12] p-4 space-y-2">
                <div className="flex items-center justify-between text-[11px] font-mono text-[#787884] mb-1">
                  <span>
                    icicle execution frames (width = share of {waterfall.totalDur.toFixed(1)}ms trace)
                  </span>
                  {activeNode && (
                    <span className="text-[#c8c8d0]">
                      selected: <strong className="text-white">{activeNode.service}</strong> ·{' '}
                      {activeNode.name} ({activeNode.durationMs.toFixed(1)}ms total /{' '}
                      {activeNode.selfMs.toFixed(1)}ms self)
                    </span>
                  )}
                </div>

                <div className="relative w-full border border-[#202026] rounded bg-[#0b0b0e] p-2 overflow-x-auto">
                  <div
                    className="relative min-w-[560px]"
                    style={{ height: `${(waterfall.maxDepth + 1) * 32 + 8}px` }}
                  >
                    {waterfall.nodes.map((node) => {
                      const rawOffset =
                        node.startMs > 0 ? node.startMs - waterfall.minStart : 0;
                      const leftPct = Math.max(
                        0,
                        Math.min(99, (rawOffset / waterfall.totalDur) * 100),
                      );
                      const widthPct = Math.max(
                        1.2,
                        Math.min(100 - leftPct, (node.durationMs / waterfall.totalDur) * 100),
                      );
                      const isErr = isErrorStatus(node.status, node.httpStatus);
                      const bg = isErr ? '#ef6461' : toneForService(node.service);
                      const isSelected = activeNode?.spanId === node.spanId;

                      return (
                        <button
                          key={node.spanId}
                          type="button"
                          onClick={() => {
                            setActiveSpanId(node.spanId);
                            setInspectorTab('span');
                          }}
                          title={`${node.service} :: ${node.name} — ${node.durationMs.toFixed(1)}ms (${node.selfMs.toFixed(1)}ms self)`}
                          style={{
                            position: 'absolute',
                            top: `${node.depth * 32 + 4}px`,
                            left: `${leftPct}%`,
                            width: `calc(${widthPct}% - 2px)`,
                            height: '26px',
                            backgroundColor: `${bg}26`,
                            borderColor: isSelected ? '#ffffff' : `${bg}88`,
                          }}
                          className="border rounded-[2px] px-1.5 text-left font-mono text-[11px] text-[#ededf0] truncate hover:brightness-125 transition cursor-pointer"
                        >
                          <span className="font-medium">{node.service}</span>{' '}
                          <span className="text-[#a0a0ab]">{node.name}</span>
                        </button>
                      );
                    })}
                  </div>
                </div>
              </div>
            )}

            {/* Bottom 4-Tab Cross-Domain Inspector */}
            <div className="h-60 shrink-0 border-t border-[#202026] bg-[#0c0c0f] flex flex-col overflow-hidden">
              <div className="h-8 px-3 border-b border-[#1c1c22] bg-[#111115] flex items-center gap-4 text-[11.5px] overflow-x-auto">
                {(
                  [
                    ['span', 'Span attributes', 'trace-tab-span'],
                    [
                      'genai',
                      `GenAI trajectories (${genaiRuns.length})`,
                      'trace-tab-genai',
                    ],
                    [
                      'logs',
                      `Correlated logs (${detail.correlated_logs?.length || 0})`,
                      'trace-tab-logs',
                    ],
                    [
                      'business',
                      `Business & revenue (${businessEvents.length})`,
                      'trace-tab-business',
                    ],
                  ] as const
                ).map(([key, label, testId]) => (
                  <button
                    key={key}
                    type="button"
                    data-testid={testId}
                    onClick={() => setInspectorTab(key)}
                    className={`h-full border-b-2 font-medium transition cursor-pointer shrink-0 ${
                      inspectorTab === key
                        ? 'border-[#e5a93c] text-white'
                        : 'border-transparent text-[#787884] hover:text-[#c8c8d0]'
                    }`}
                  >
                    {label}
                  </button>
                ))}
              </div>

              <div className="flex-1 overflow-y-auto p-3 text-[11.5px] font-mono">
                {inspectorTab === 'span' && activeNode && (
                  <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
                    <div className="space-y-1">
                      <div className="micro-label mb-1">
                        {activeNode.service} :: {activeNode.name}
                      </div>
                      {activeNode.spanAttrs['gen_ai.reasoning.summary'] && (
                        <div className="p-2 mb-1.5 rounded bg-[#16141f] border border-[#31294a] text-[#dcd4f7]">
                          reasoning: {activeNode.spanAttrs['gen_ai.reasoning.summary']}
                        </div>
                      )}
                      {Object.entries(activeNode.spanAttrs).length === 0 ? (
                        <div className="text-[#585864] py-1">no additional span attributes</div>
                      ) : (
                        Object.entries(activeNode.spanAttrs).map(([k, v]) => (
                          <div
                            key={k}
                            className="flex justify-between border-b border-[#18181e] py-0.5 gap-2"
                          >
                            <span className="text-[#787884]">{k}</span>
                            <span
                              className={`break-all text-right ${
                                v.includes('[REDACTED') ? 'text-[#c4b5fd]' : 'text-[#ededf0]'
                              }`}
                            >
                              {v}
                            </span>
                          </div>
                        ))
                      )}
                    </div>
                    <div className="space-y-1">
                      <div className="micro-label mb-1">timing & context</div>
                      <div className="flex justify-between border-b border-[#18181e] py-0.5">
                        <span className="text-[#787884]">status</span>
                        <span
                          className={
                            isErrorStatus(activeNode.status, activeNode.httpStatus)
                              ? 'text-[#ef6461]'
                              : 'text-[#34d399]'
                          }
                        >
                          {activeNode.status}
                          {activeNode.httpStatus ? ` (HTTP ${activeNode.httpStatus})` : ''}
                        </span>
                      </div>
                      <div className="flex justify-between border-b border-[#18181e] py-0.5">
                        <span className="text-[#787884]">total / exclusive self</span>
                        <span className="text-[#ededf0]">
                          {activeNode.durationMs.toFixed(2)}ms / {activeNode.selfMs.toFixed(2)}ms
                        </span>
                      </div>
                      <div className="flex justify-between border-b border-[#18181e] py-0.5">
                        <span className="text-[#787884]">span_id</span>
                        <span className="text-[#c8c8d0]">{activeNode.spanId}</span>
                      </div>
                      <div className="flex justify-between border-b border-[#18181e] py-0.5">
                        <span className="text-[#787884]">parent_span_id</span>
                        <span className="text-[#c8c8d0]">{activeNode.parentSpanId || 'root'}</span>
                      </div>
                      {Object.entries(activeNode.resAttrs).map(([k, v]) => (
                        <div
                          key={k}
                          className="flex justify-between border-b border-[#18181e] py-0.5 gap-2"
                        >
                          <span className="text-[#787884]">{k}</span>
                          <span className="text-[#c8c8d0]">{v}</span>
                        </div>
                      ))}
                    </div>
                  </div>
                )}

                {inspectorTab === 'genai' && (
                  <div data-testid="trace-genai-panel" className="space-y-2">
                    {genaiRuns.length === 0 ? (
                      <div className="text-[#666672] py-4 text-center">
                        no correlated genai.agent_runs trajectories for this trace
                      </div>
                    ) : (
                      genaiRuns.map((gr) => {
                        const hasFault = Boolean(gr.toolError) || isErrorStatus(gr.status);
                        const pPct =
                          gr.totalTokens > 0 ? (gr.promptTokens / gr.totalTokens) * 100 : 0;
                        const rPct =
                          gr.totalTokens > 0 ? (gr.reasoningTokens / gr.totalTokens) * 100 : 0;
                        const cPct = Math.max(0, 100 - pPct - rPct);

                        return (
                          <div
                            key={gr.runId}
                            className="p-2.5 rounded bg-[#13121a] border border-[#2a243d] space-y-2"
                          >
                            <div className="flex flex-wrap items-center justify-between gap-2">
                              <div className="flex items-center gap-2">
                                <Cpu className="w-3.5 h-3.5 text-[#c4b5fd]" />
                                <span className="text-white font-semibold">{gr.agentName}</span>
                                <span className="px-1.5 py-0.5 rounded bg-[#1e192e] border border-[#3a3059] text-[#c4b5fd] text-[10.5px]">
                                  {gr.model}
                                </span>
                                <span
                                  className={`px-1.5 py-0.5 rounded text-[10px] ${
                                    hasFault
                                      ? 'bg-[#2a1517] text-[#ef6461]'
                                      : 'bg-[#12241d] text-[#34d399]'
                                  }`}
                                >
                                  {gr.status}
                                </span>
                              </div>
                              <div className="flex items-center gap-3 text-[#a0a0ab]">
                                <span>
                                  tokens{' '}
                                  <strong className="text-white">
                                    {gr.totalTokens.toLocaleString()}
                                  </strong>{' '}
                                  <span className="text-[#787884]">
                                    (prompt {gr.promptTokens} · reasoning {gr.reasoningTokens} ·
                                    completion {gr.completionTokens})
                                  </span>
                                </span>
                                <span>·</span>
                                <span className="text-[#e5a93c] font-semibold">
                                  ${gr.costUsd.toFixed(4)}
                                </span>
                                <span>·</span>
                                <span>{gr.latencyMs.toFixed(0)}ms</span>
                              </div>
                            </div>

                            {/* Segmented Token Budget Bar */}
                            <div className="h-1.5 w-full rounded-[1px] bg-[#0b0a10] overflow-hidden flex">
                              <div
                                style={{ width: `${pPct}%` }}
                                className="h-full bg-[#93c5fd]"
                                title={`Prompt tokens: ${gr.promptTokens}`}
                              />
                              <div
                                style={{ width: `${rPct}%` }}
                                className="h-full bg-[#c4b5fd]"
                                title={`Reasoning tokens: ${gr.reasoningTokens}`}
                              />
                              <div
                                style={{ width: `${cPct}%` }}
                                className="h-full bg-[#34d399]"
                                title={`Completion tokens: ${gr.completionTokens}`}
                              />
                            </div>

                            {gr.toolError && (
                              <div className="flex items-center gap-2 px-2 py-1 rounded bg-[#211214] border border-[#4a2025] text-[#f28b82] text-[11px]">
                                <AlertTriangle className="w-3.5 h-3.5 shrink-0 text-[#ef6461]" />
                                <span>tool_error: {gr.toolError}</span>
                              </div>
                            )}
                          </div>
                        );
                      })
                    )}
                  </div>
                )}

                {inspectorTab === 'logs' && (
                  <div data-testid="trace-logs-panel" className="divide-y divide-[#18181e]">
                    {(detail.correlated_logs || []).length === 0 ? (
                      <div className="text-[#666672] py-4 text-center">
                        no correlated log records for trace_id
                      </div>
                    ) : (
                      (detail.correlated_logs || []).map((lg, idx) => {
                        const lvl = String(
                          lg.severity_text || lg.level || lg.SeverityText || 'INFO',
                        ).toUpperCase();
                        const svc = String(lg.service_name || lg.service || lg.ServiceName || '');
                        const msg = String(lg.body || lg.message || lg.Body || '');
                        return (
                          <div key={idx} className="py-1.5 flex items-start gap-3">
                            <span
                              className={`w-14 shrink-0 font-semibold ${
                                lvl.includes('ERR') || lvl.includes('FATAL')
                                  ? 'text-[#ef6461]'
                                  : lvl.includes('WARN')
                                    ? 'text-[#e5a93c]'
                                    : 'text-[#787884]'
                              }`}
                            >
                              {lvl}
                            </span>
                            <span className="w-36 shrink-0 text-[#a0a0ab] truncate">{svc}</span>
                            <span className="text-[#ededf0] flex-1 break-words">{msg}</span>
                          </div>
                        );
                      })
                    )}
                  </div>
                )}

                {inspectorTab === 'business' && (
                  <div data-testid="trace-business-panel" className="space-y-2">
                    {businessEvents.length === 0 ? (
                      <div className="text-[#666672] py-4 text-center">
                        no linked commerce orders or settlement ledger events
                      </div>
                    ) : (
                      businessEvents.map((ev, idx) => (
                        <div
                          key={idx}
                          className="p-2.5 rounded bg-[#131317] border border-[#24242d] space-y-2"
                        >
                          <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[#1d1d25] pb-1.5">
                            <div className="flex items-center gap-2">
                              <span className="text-[#e5a93c] font-semibold">{ev.orderId}</span>
                              {ev.checkoutStatus && (
                                <span
                                  className={`px-1.5 py-0.5 rounded text-[10.5px] ${
                                    isErrorStatus(ev.checkoutStatus)
                                      ? 'bg-[#2a1517] text-[#ef6461]'
                                      : 'bg-[#12241d] text-[#34d399]'
                                  }`}
                                >
                                  {ev.checkoutStatus}
                                </span>
                              )}
                            </div>
                            {ev.amountUsd !== null && (
                              <span className="text-sm font-semibold text-[#e5a93c]">
                                $
                                {ev.amountUsd.toLocaleString(undefined, {
                                  minimumFractionDigits: 2,
                                  maximumFractionDigits: 2,
                                })}
                              </span>
                            )}
                          </div>

                          <div className="grid grid-cols-2 sm:grid-cols-4 gap-2">
                            {Object.entries(ev.raw)
                              .filter(([k]) => !k.startsWith('_') && k !== 'trace_id')
                              .slice(0, 10)
                              .map(([k, v]) => {
                                const strVal =
                                  typeof v === 'object' ? JSON.stringify(v) : String(v ?? '—');
                                const isRedacted = strVal.includes('[REDACTED');
                                return (
                                  <div key={k} className="truncate">
                                    <span className="block text-[9.5px] text-[#666672]">{k}</span>
                                    <span
                                      className={
                                        isRedacted
                                          ? 'text-[#c4b5fd]'
                                          : k === 'amount_usd' || k === 'order_total_usd'
                                            ? 'text-[#e5a93c]'
                                            : 'text-[#ededf0]'
                                      }
                                    >
                                      {(k === 'amount_usd' || k === 'order_total_usd') &&
                                      !Number.isNaN(Number(v))
                                        ? `$${Number(v).toLocaleString(undefined, {
                                            minimumFractionDigits: 2,
                                            maximumFractionDigits: 2,
                                          })}`
                                        : strVal}
                                    </span>
                                  </div>
                                );
                              })}
                          </div>
                        </div>
                      ))
                    )}
                  </div>
                )}
              </div>
            </div>
          </>
        )}
      </div>
    </div>
  );
};

/**
 * ServiceTopologyCanvas computes a clean layered left-to-right DAG layout over
 * ClickHouse-inferred service nodes & directed RPC/agent edges with zero external graph library bloat.
 */
const ServiceTopologyCanvas: React.FC<{
  graph: TopologyGraph | null;
  loading: boolean;
  activeService: string;
  onSelectService: (svc: string) => void;
}> = ({ graph, loading, activeService, onSelectService }) => {
  const layout = useMemo(() => {
    if (!graph || graph.nodes.length === 0) return null;

    const incomingCount = new Map<string, number>();
    const adj = new Map<string, string[]>();
    graph.nodes.forEach((n) => {
      incomingCount.set(n.service, 0);
      adj.set(n.service, []);
    });

    graph.edges.forEach((e) => {
      if (adj.has(e.source) && incomingCount.has(e.target)) {
        adj.get(e.source)!.push(e.target);
        incomingCount.set(e.target, (incomingCount.get(e.target) || 0) + 1);
      }
    });

    const layerOf = new Map<string, number>();
    const queue: string[] = [];
    graph.nodes.forEach((n) => {
      if ((incomingCount.get(n.service) || 0) === 0) {
        layerOf.set(n.service, 0);
        queue.push(n.service);
      }
    });
    if (queue.length === 0) {
      layerOf.set(graph.nodes[0].service, 0);
      queue.push(graph.nodes[0].service);
    }

    while (queue.length > 0) {
      const cur = queue.shift()!;
      const curLayer = layerOf.get(cur) || 0;
      for (const nxt of adj.get(cur) || []) {
        const candidate = Math.min(curLayer + 1, 4);
        if (!layerOf.has(nxt) || candidate > (layerOf.get(nxt) || 0)) {
          layerOf.set(nxt, candidate);
          queue.push(nxt);
        }
      }
    }

    const byLayer = new Map<number, TopologyNode[]>();
    let maxLayer = 0;
    graph.nodes.forEach((n) => {
      const l = layerOf.get(n.service) ?? 1;
      if (l > maxLayer) maxLayer = l;
      const arr = byLayer.get(l) || [];
      arr.push(n);
      byLayer.set(l, arr);
    });

    const width = 860;
    const height = 430;
    const nodeW = 192;
    const nodeH = 66;
    const colSpan = maxLayer === 0 ? 0 : (width - nodeW - 80) / maxLayer;

    const coords = new Map<string, { x: number; y: number; node: TopologyNode }>();
    for (let l = 0; l <= maxLayer; l++) {
      const colNodes = byLayer.get(l) || [];
      const spacing = height / (colNodes.length + 1);
      colNodes.forEach((n, idx) => {
        coords.set(n.service, {
          x: 40 + l * colSpan,
          y: spacing * (idx + 1) - nodeH / 2,
          node: n,
        });
      });
    }

    return { width, height, nodeW, nodeH, coords, edges: graph.edges };
  }, [graph]);

  if (loading && !layout) {
    return (
      <div className="flex-1 flex items-center justify-center text-xs font-mono text-[#666672]">
        inferring service call graph from ClickHouse spans...
      </div>
    );
  }

  if (!layout) {
    return (
      <div className="flex-1 flex items-center justify-center text-xs font-mono text-[#666672]">
        no cross-service span edges in window
      </div>
    );
  }

  return (
    <div className="flex-1 overflow-auto bg-[#0c0c0f] p-4 flex flex-col justify-between">
      <div className="flex-1 flex items-center justify-center min-w-[760px]">
        <svg
          viewBox={`0 0 ${layout.width} ${layout.height}`}
          className="w-full max-w-[960px] h-auto select-none"
        >
          <defs>
            <marker
              id="edge-arrow-ok"
              viewBox="0 0 10 10"
              refX="9"
              refY="5"
              markerWidth="5"
              markerHeight="5"
              orient="auto-start-reverse"
            >
              <path d="M 0 1 L 10 5 L 0 9 z" fill="#52525e" />
            </marker>
            <marker
              id="edge-arrow-fault"
              viewBox="0 0 10 10"
              refX="9"
              refY="5"
              markerWidth="5"
              markerHeight="5"
              orient="auto-start-reverse"
            >
              <path d="M 0 1 L 10 5 L 0 9 z" fill="#ef6461" />
            </marker>
          </defs>

          {layout.edges.map((e) => {
            const src = layout.coords.get(e.source);
            const dst = layout.coords.get(e.target);
            if (!src || !dst) return null;

            const x1 = src.x + layout.nodeW;
            const y1 = src.y + layout.nodeH / 2;
            const x2 = dst.x;
            const y2 = dst.y + layout.nodeH / 2;
            const dx = Math.max(Math.abs(x2 - x1) * 0.5, 40);
            const pathD = `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`;
            const degraded = e.error_pct >= 1.0;
            const midX = (x1 + x2) / 2;
            const midY = (y1 + y2) / 2 - 6;

            return (
              <g key={`${e.source}->${e.target}`}>
                <path
                  d={pathD}
                  fill="none"
                  stroke={degraded ? '#ef6461' : '#3a3a46'}
                  strokeWidth={degraded ? 2 : 1.35}
                  markerEnd={degraded ? 'url(#edge-arrow-fault)' : 'url(#edge-arrow-ok)'}
                />
                <text
                  x={midX}
                  y={midY}
                  textAnchor="middle"
                  fill={degraded ? '#f28b82' : '#787884'}
                  fontSize="10"
                  fontFamily="IBM Plex Mono, monospace"
                >
                  {e.calls} calls · p95 {e.p95_ms}ms{degraded ? ` (${e.error_pct}% err)` : ''}
                </text>
              </g>
            );
          })}

          {Array.from(layout.coords.values()).map(({ x, y, node }) => {
            const isSelected = activeService === node.service;
            const degraded = node.error_pct >= 1.0;
            const tone = toneForService(node.service);

            return (
              <g
                key={node.service}
                transform={`translate(${x}, ${y})`}
                onClick={() => onSelectService(node.service)}
                className="cursor-pointer"
              >
                <rect
                  width={layout.nodeW}
                  height={layout.nodeH}
                  rx="5"
                  fill="#131318"
                  stroke={isSelected ? '#e5a93c' : degraded ? '#7f2d30' : '#2a2a34'}
                  strokeWidth={isSelected ? 1.8 : 1.2}
                />
                <rect
                  x="0"
                  y="0"
                  width="3.5"
                  height={layout.nodeH}
                  rx="2"
                  fill={degraded ? '#ef6461' : tone}
                />

                <text
                  x="12"
                  y="21"
                  fill="#ededf0"
                  fontSize="12"
                  fontWeight="600"
                  fontFamily="IBM Plex Mono, monospace"
                >
                  {node.service}
                </text>

                <text
                  x="12"
                  y="39"
                  fill="#8a8a96"
                  fontSize="10.5"
                  fontFamily="IBM Plex Mono, monospace"
                >
                  {node.spans.toLocaleString()} spans · p95 {node.p95_ms}ms
                </text>

                <text
                  x="12"
                  y="54"
                  fill={degraded ? '#f28b82' : node.ai_model ? '#c4b5fd' : '#585864'}
                  fontSize="10"
                  fontFamily="IBM Plex Mono, monospace"
                >
                  {degraded
                    ? `${node.error_pct}% error rate`
                    : node.ai_model
                      ? `llm: ${node.ai_model}`
                      : 'nominal'}
                </text>
              </g>
            );
          })}
        </svg>
      </div>

      <div className="text-[11px] font-mono text-[#666672] text-center">
        click any service node to filter left trace stream · inferred live via ClickHouse span join
      </div>
    </div>
  );
};
