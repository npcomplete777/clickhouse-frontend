import React, { useEffect, useMemo, useState } from 'react';
import { RefreshCw } from 'lucide-react';
import { TraceDetail, TraceSummary } from '../types/api';
import { api } from '../lib/api';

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
  status: string;
  depth: number;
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
  const [errorsOnly, setErrorsOnly] = useState<boolean>(false);
  const [aiOnly, setAiOnly] = useState<boolean>(false);
  const [loadingList, setLoadingList] = useState<boolean>(false);

  const [detail, setDetail] = useState<TraceDetail | null>(null);
  const [loadingDetail, setLoadingDetail] = useState<boolean>(false);
  const [activeSpanId, setActiveSpanId] = useState<string | null>(null);
  const [inspectorTab, setInspectorTab] = useState<'span' | 'logs' | 'ledger'>('span');

  const loadList = async () => {
    setLoadingList(true);
    try {
      const res = await api.listTraces({
        lookback,
        errors_only: errorsOnly,
        ai_only: aiOnly,
      });
      const list = res.traces || [];
      setTraces(list);
      if (!selectedTraceId && list.length > 0) {
        onSelectTraceId(list[0].trace_id);
      }
    } catch (err: unknown) {
      onToast(err instanceof Error ? err.message : 'Failed to load traces');
    } finally {
      setLoadingList(false);
    }
  };

  useEffect(() => {
    loadList();
  }, [lookback, errorsOnly, aiOnly]);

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

  const waterfall = useMemo(() => {
    if (!detail || !detail.spans || detail.spans.length === 0) {
      return { nodes: [] as WaterfallNode[], minStart: 0, totalDur: 1 };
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
        status: String(s.status || s.StatusCode || 'OK'),
        depth: 0,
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

    const ordered: WaterfallNode[] = [];
    const visit = (node: WaterfallNode, depth: number) => {
      ordered.push({ ...node, depth });
      (childrenMap.get(node.spanId) || []).forEach((k) => visit(k, depth + 1));
    };
    roots.forEach((r) => visit(r, 0));

    let minStart = Infinity;
    let maxEnd = -Infinity;
    for (const n of ordered) {
      if (n.startMs < minStart) minStart = n.startMs;
      if (n.startMs + n.durationMs > maxEnd) maxEnd = n.startMs + n.durationMs;
    }

    return { nodes: ordered, minStart, totalDur: Math.max(maxEnd - minStart, 1) };
  }, [detail]);

  const activeNode = useMemo(
    () => waterfall.nodes.find((n) => n.spanId === activeSpanId) || waterfall.nodes[0] || null,
    [waterfall.nodes, activeSpanId],
  );

  return (
    <div className="flex h-full bg-[#0f0f12] overflow-hidden">
      {/* Left: Trace Index */}
      <aside className="w-80 lg:w-88 shrink-0 border-r border-[#202026] bg-[#0d0d10] flex flex-col overflow-hidden">
        <div className="h-10 px-3 border-b border-[#202026] bg-[#111115] flex items-center justify-between gap-2">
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

          <div className="flex items-center gap-1.5">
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
              onClick={loadList}
              className="p-1 text-[#787884] hover:text-white cursor-pointer"
            >
              <RefreshCw className={`w-3 h-3 ${loadingList ? 'animate-spin' : ''}`} />
            </button>
          </div>
        </div>

        <div className="flex-1 overflow-y-auto divide-y divide-[#1a1a20]">
          {traces.map((tr) => {
            const isSelected = tr.trace_id === selectedTraceId;
            const hasErr = Number(tr.error_spans) > 0;
            return (
              <div
                key={tr.trace_id}
                onClick={() => onSelectTraceId(tr.trace_id)}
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
          })}
        </div>
      </aside>

      {/* Right: Causality Waterfall & Cross-Table Correlation */}
      <div className="flex-1 flex flex-col min-w-0 overflow-hidden">
        {loadingDetail || !detail ? (
          <div className="flex-1 flex items-center justify-center text-xs font-mono text-[#666672]">
            {loadingDetail ? 'loading trace spans...' : 'select a trace'}
          </div>
        ) : (
          <>
            {/* Header Strip */}
            <div className="h-10 px-4 border-b border-[#202026] bg-[#111115] flex items-center justify-between gap-4 shrink-0">
              <div className="flex items-center gap-2.5 min-w-0">
                <span className="text-xs font-semibold text-white truncate">
                  {waterfall.nodes[0]?.name || 'Trace'}
                </span>
                <span className="text-[11px] font-mono text-[#666672] truncate">{detail.trace_id}</span>
              </div>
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
                  <strong className="text-[#e5a93c]">{detail.business_events?.length || 0}</strong> ledger rows
                </span>
              </div>
            </div>

            {/* Waterfall Timeline */}
            <div className="flex-1 overflow-auto bg-[#0f0f12]">
              <div className="sticky top-0 z-10 flex items-center bg-[#131317] border-b border-[#202026] px-3 py-1.5 text-[10px] font-mono text-[#666672]">
                <div className="w-76 lg:w-92 shrink-0 uppercase tracking-wider">call hierarchy</div>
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
                        className="w-76 lg:w-92 shrink-0 pr-3 flex items-center gap-2 truncate"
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
                      <div className="micro-label mb-1">span context</div>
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
                                {k === 'amount_usd'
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
