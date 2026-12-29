import React, { useEffect, useMemo, useState } from 'react';
import { RefreshCw, Search } from 'lucide-react';
import { TopologyGraph, TopologyNode, TraceDetail, TraceSummary } from '../types/api';
import { api } from '../lib/api';
import { SelectMenu } from './ui/SelectMenu';

interface TracesViewProps {
  selectedTraceId: string | null;
  onSelectTraceId: (id: string) => void;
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
  depth: number;
  isBottleneck: boolean;
  spanAttrs: Record<string, string>;
  resAttrs: Record<string, string>;
}

const SERVICE_TONES: Record<string, string> = {
  'anycast-ingress': '#7dd3fc',
  'ledger-sequencer': '#e5a93c',
  'quorum-raft': '#34d399',
  'gpu-meter': '#5eead4',
  'rail-gateway': '#fb923c',
  'arbiter-agent': '#c4b5fd',
};

function toneForService(svc: string): string {
  if (SERVICE_TONES[svc]) return SERVICE_TONES[svc];
  let hash = 0;
  for (let i = 0; i < svc.length; i++) hash = (hash * 31 + svc.charCodeAt(i)) | 0;
  const tones = ['#93c5fd', '#e5a93c', '#34d399', '#c4b5fd', '#fda4af'];
  return tones[Math.abs(hash) % tones.length];
}

export const TracesView: React.FC<TracesViewProps> = ({
  selectedTraceId,
  onSelectTraceId,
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
  const [inspectorTab, setInspectorTab] = useState<'span' | 'logs' | 'ledger'>('span');

  const loadList = async () => {
    setLoadingList(true);
    try {
      const res = await api.listTraces({
        lookback,
        service: serviceFilter,
        errors_only: errorsOnly,
        ai_only: aiOnly,
      });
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
      const g = await api.fetchTopology(lookback);
      setTopology(g);
    } catch (err: unknown) {
      onToast(err instanceof Error ? err.message : 'Failed to compute service topology');
    } finally {
      setLoadingTopo(false);
    }
  };

  useEffect(() => {
    loadList();
    loadTopology();
  }, [lookback, serviceFilter, errorsOnly, aiOnly]);

  useEffect(() => {
    if (!selectedTraceId) return;
    setLoadingDetail(true);
    api
      .getTraceDetail(selectedTraceId)
      .then((d) => {
        setDetail(d);
        const first = d.spans?.[0];
        setActiveSpanId(first ? String(first.span_id || first.SpanId || '') : null);
      })
      .catch((err) => onToast(err.message))
      .finally(() => setLoadingDetail(false));
  }, [selectedTraceId]);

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

  const waterfall = useMemo(() => {
    if (!detail || !detail.spans || detail.spans.length === 0) {
      return { nodes: [] as WaterfallNode[], minStart: 0, totalDur: 1, maxDepth: 0 };
    }

    const parseBag = (v: unknown): Record<string, string> => {
      if (!v) return {};
      if (typeof v === 'string') {
        try {
          return JSON.parse(v);
        } catch {
          return {};
        }
      }
      if (typeof v === 'object') {
        const out: Record<string, string> = {};
        for (const [k, val] of Object.entries(v as Record<string, unknown>)) out[k] = String(val);
        return out;
      }
      return {};
    };

    const rawNodes: WaterfallNode[] = detail.spans.map((s) => {
      const tsStr = String(s.start_time || s.Timestamp || s.timestamp || '');
      const startMs = new Date(tsStr).getTime() || 0;
      const durMs =
        typeof s.duration_ms === 'number'
          ? s.duration_ms
          : typeof s.DurationMs === 'number'
            ? s.DurationMs
            : typeof s.duration_ns === 'number'
              ? s.duration_ns / 1e6
              : Number(s.duration_ms || 1);

      return {
        spanId: String(s.span_id || s.SpanId || ''),
        parentSpanId: String(s.parent_span_id || s.ParentSpanId || ''),
        service: String(s.service || s.ServiceName || 'service'),
        name: String(s.operation || s.SpanName || 'span'),
        startMs,
        durationMs: Math.max(durMs, 0.2),
        selfMs: Math.max(durMs, 0.2),
        status: String(s.status || s.StatusCode || 'OK'),
        depth: 0,
        isBottleneck: false,
        spanAttrs: parseBag(s.span_attrs || s.SpanAttributes),
        resAttrs: parseBag(s.resource || s.ResourceAttributes),
      };
    });

    const byId = new Map<string, WaterfallNode>();
    rawNodes.forEach((n) => byId.set(n.spanId, n));

    const childrenMap = new Map<string, WaterfallNode[]>();
    const roots: WaterfallNode[] = [];
    for (const n of rawNodes) {
      if (!n.parentSpanId || !byId.has(n.parentSpanId)) roots.push(n);
      else {
        const list = childrenMap.get(n.parentSpanId) || [];
        list.push(n);
        childrenMap.set(n.parentSpanId, list);
      }
    }
    roots.sort((a, b) => a.startMs - b.startMs);
    for (const list of childrenMap.values()) list.sort((a, b) => a.startMs - b.startMs);

    // Compute exclusive self-time (`duration - sum(direct_children_duration)` clamped >= 0)
    let maxSelfMs = 0;
    let bottleneckId = '';
    const ordered: WaterfallNode[] = [];
    let maxDepth = 0;

    const visit = (node: WaterfallNode, depth: number) => {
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

    let minStart = Infinity;
    let maxEnd = -Infinity;
    for (const n of ordered) {
      if (n.spanId === bottleneckId && ordered.length > 1) {
        n.isBottleneck = true;
      }
      if (n.startMs < minStart) minStart = n.startMs;
      if (n.startMs + n.durationMs > maxEnd) maxEnd = n.startMs + n.durationMs;
    }

    return { nodes: ordered, minStart, totalDur: Math.max(maxEnd - minStart, 1), maxDepth };
  }, [detail]);

  const activeNode = useMemo(
    () => waterfall.nodes.find((n) => n.spanId === activeSpanId) || waterfall.nodes[0] || null,
    [waterfall.nodes, activeSpanId],
  );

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
                arbiter llm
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
                  loadList();
                  loadTopology();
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

        <div className="flex-1 overflow-y-auto divide-y divide-[#1a1a20]">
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
                      <span className="text-[#787884]">{Number(tr.ai_tokens || 0).toLocaleString()} tok</span>
                    </div>
                  )}
                </div>
              );
            })
          )}
        </div>
      </aside>

      {/* Right: Waterfall / Icicle Flamegraph / Zero-Collector Service Topology */}
      <div className="flex-1 flex flex-col min-w-0 overflow-hidden">
        {/* Header Mode Switcher */}
        <div className="h-10 px-4 border-b border-[#202026] bg-[#111115] flex items-center justify-between gap-4 shrink-0">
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
                    canvasMode === m ? 'bg-[#26262f] text-white font-medium' : 'text-[#787884] hover:text-[#c8c8d0]'
                  }`}
                >
                  {label}
                </button>
              ))}
            </div>

            {canvasMode !== 'topology' && detail && (
              <span className="text-[11px] font-mono text-[#666672] truncate hidden md:inline">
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
              <div className="flex items-center gap-3 text-[11px] font-mono text-[#8a8a96] shrink-0">
                <span>
                  <strong className="text-white">{waterfall.totalDur.toFixed(1)}</strong>ms
                </span>
                <span>·</span>
                <span>
                  <strong className="text-white">{waterfall.nodes.length}</strong> spans
                </span>
                <span>·</span>
                <span>
                  <strong className="text-white">{detail.correlated_logs?.length || 0}</strong> logs
                </span>
                <span>·</span>
                <span>
                  <strong className="text-[#e5a93c]">{detail.business_events?.length || 0}</strong> ledger
                </span>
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
            {loadingDetail ? 'loading trace spans...' : 'select a trace'}
          </div>
        ) : (
          <>
            {canvasMode === 'waterfall' ? (
              <div className="flex-1 overflow-auto bg-[#0f0f12]">
                <div className="sticky top-0 z-10 flex items-center bg-[#131317] border-b border-[#202026] px-3 py-1.5 text-[10px] font-mono text-[#666672]">
                  <div className="w-76 lg:w-92 shrink-0 uppercase tracking-wider">call hierarchy</div>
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
                    const leftPct = Math.max(
                      0,
                      Math.min(98, ((node.startMs - waterfall.minStart) / waterfall.totalDur) * 100),
                    );
                    const widthPct = Math.max(
                      0.7,
                      Math.min(100 - leftPct, (node.durationMs / waterfall.totalDur) * 100),
                    );
                    const isErr = node.status.includes('ERROR');
                    const barColor = isErr ? '#ef6461' : toneForService(node.service);
                    const isSelected = activeNode?.spanId === node.spanId;

                    return (
                      <div
                        key={node.spanId}
                        onClick={() => {
                          setActiveSpanId(node.spanId);
                          setInspectorTab('span');
                        }}
                        className={`flex items-center px-3 py-1.5 text-xs font-mono cursor-pointer transition ${
                          isSelected ? 'bg-[#1c1a16]' : 'hover:bg-[#15151a]'
                        }`}
                      >
                        <div
                          className="w-76 lg:w-92 shrink-0 pr-2 flex items-center gap-2 truncate"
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
                            style={{ left: `${Math.min(leftPct + widthPct + 0.8, 88)}%` }}
                            className="absolute top-0.5 text-[10.5px] text-[#8a8a96]"
                          >
                            {node.durationMs.toFixed(1)}ms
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
                  <span>icicle execution frames (width = share of {waterfall.totalDur.toFixed(1)}ms trace)</span>
                  {activeNode && (
                    <span className="text-[#c8c8d0]">
                      selected: <strong className="text-white">{activeNode.service}</strong> · {activeNode.name} (
                      {activeNode.durationMs.toFixed(1)}ms total / {activeNode.selfMs.toFixed(1)}ms self)
                    </span>
                  )}
                </div>

                <div className="relative w-full border border-[#202026] rounded bg-[#0b0b0e] p-2 overflow-x-auto">
                  <div
                    className="relative min-w-[560px]"
                    style={{ height: `${(waterfall.maxDepth + 1) * 32 + 8}px` }}
                  >
                    {waterfall.nodes.map((node) => {
                      const leftPct = Math.max(
                        0,
                        Math.min(99, ((node.startMs - waterfall.minStart) / waterfall.totalDur) * 100),
                      );
                      const widthPct = Math.max(
                        1.2,
                        Math.min(100 - leftPct, (node.durationMs / waterfall.totalDur) * 100),
                      );
                      const isErr = node.status.includes('ERROR');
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

            {/* Bottom Cross-Domain Inspector */}
            <div className="h-56 shrink-0 border-t border-[#202026] bg-[#0c0c0f] flex flex-col overflow-hidden">
              <div className="h-8 px-3 border-b border-[#1c1c22] bg-[#111115] flex items-center gap-4 text-[11.5px]">
                {(
                  [
                    ['span', 'Span attributes'],
                    ['logs', `Correlated logs (${detail.correlated_logs?.length || 0})`],
                    ['ledger', `Linked ledger rows (${detail.business_events?.length || 0})`],
                  ] as const
                ).map(([key, label]) => (
                  <button
                    key={key}
                    type="button"
                    onClick={() => setInspectorTab(key)}
                    className={`h-full border-b-2 font-medium transition cursor-pointer ${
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
                          arbiter reasoning: {activeNode.spanAttrs['gen_ai.reasoning.summary']}
                        </div>
                      )}
                      {Object.entries(activeNode.spanAttrs).map(([k, v]) => (
                        <div key={k} className="flex justify-between border-b border-[#18181e] py-0.5 gap-2">
                          <span className="text-[#787884]">{k}</span>
                          <span className="text-[#ededf0] break-all text-right">{v}</span>
                        </div>
                      ))}
                    </div>
                    <div className="space-y-1">
                      <div className="micro-label mb-1">timing & context</div>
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
                        <div key={k} className="flex justify-between border-b border-[#18181e] py-0.5 gap-2">
                          <span className="text-[#787884]">{k}</span>
                          <span className="text-[#c8c8d0]">{v}</span>
                        </div>
                      ))}
                    </div>
                  </div>
                )}

                {inspectorTab === 'logs' && (
                  <div className="divide-y divide-[#18181e]">
                    {(detail.correlated_logs || []).map((lg, idx) => {
                      const lvl = String(lg.level || lg.SeverityText || 'INFO');
                      return (
                        <div key={idx} className="py-1.5 flex items-start gap-3">
                          <span
                            className={`w-12 shrink-0 ${
                              lvl === 'ERROR'
                                ? 'text-[#ef6461]'
                                : lvl === 'WARN'
                                  ? 'text-[#e5a93c]'
                                  : 'text-[#787884]'
                            }`}
                          >
                            {lvl}
                          </span>
                          <span className="w-36 shrink-0 text-[#a0a0ab] truncate">
                            {String(lg.service || lg.ServiceName || '')}
                          </span>
                          <span className="text-[#ededf0] flex-1">
                            {String(lg.message || lg.Body || '')}
                          </span>
                        </div>
                      );
                    })}
                  </div>
                )}

                {inspectorTab === 'ledger' && (
                  <div className="space-y-2">
                    {(detail.business_events || []).map((ev, idx) => (
                      <div
                        key={idx}
                        className="p-2.5 rounded bg-[#131317] border border-[#24242d] grid grid-cols-2 sm:grid-cols-4 gap-2"
                      >
                        {Object.entries(ev)
                          .filter(([k]) => !k.startsWith('_') && k !== 'trace_id')
                          .slice(0, 8)
                          .map(([k, v]) => (
                            <div key={k} className="truncate">
                              <span className="block text-[9.5px] text-[#666672]">{k}</span>
                              <span className="text-[#ededf0]">
                                {k === 'amount_usd' && !Number.isNaN(Number(v))
                                  ? `$${Number(v).toLocaleString()}`
                                  : typeof v === 'object'
                                    ? JSON.stringify(v)
                                    : String(v)}
                              </span>
                            </div>
                          ))}
                      </div>
                    ))}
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

    // Assign topological rank (layer 0 = ingress/roots -> downstream layers)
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

          {/* Directed Call Edges */}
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

          {/* Service Nodes */}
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
                <rect x="0" y="0" width="3.5" height={layout.nodeH} rx="2" fill={degraded ? '#ef6461' : tone} />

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
