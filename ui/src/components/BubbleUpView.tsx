import React, { useEffect, useState } from 'react';
import { ArrowUpRight, Play } from 'lucide-react';
import { BubbleUpResult, DatasetLens, SimGovernanceProfile } from '../types/api';
import { api } from '../lib/api';
import { SelectMenu } from './ui/SelectMenu';

interface BubbleUpViewProps {
  lenses: DatasetLens[];
  initialLensId: string;
  initialPredicate: string;
  governance?: SimGovernanceProfile;
  onInvestigateInExplorer: (lensId: string, pipedQuery: string) => void;
  onToast: (msg: string) => void;
}

function defaultPredicateForLens(lens?: DatasetLens): string {
  if (!lens) return 'status == "ERROR"';
  if (lens.table === 'orders_wide' || lens.table === 'commerce.orders_wide') {
    return 'checkout_status == "gateway_502_abandoned"';
  }
  if (lens.table === 'traces' || lens.table === 'otel.traces') {
    return 'status_code == "ERROR"';
  }
  if (lens.table === 'logs' || lens.table === 'otel.logs') {
    return 'severity_text == "ERROR"';
  }
  if (lens.table === 'agent_runs' || lens.table === 'genai.agent_runs') {
    return 'status == "error"';
  }
  if (lens.table === 'settlement_ledger') {
    return 'settlement_status == "rail_timeout"';
  }
  if (lens.kind === 'logs') return 'level == "ERROR"';
  return 'status == "ERROR"';
}

export const BubbleUpView: React.FC<BubbleUpViewProps> = ({
  lenses,
  initialLensId,
  initialPredicate,
  governance,
  onInvestigateInExplorer,
  onToast,
}) => {
  const eligibleLenses = lenses.filter((l) => l.database !== 'system');
  const [datasetId, setDatasetId] = useState<string>(initialLensId || eligibleLenses[0]?.id || '');
  const [predicate, setPredicate] = useState<string>(
    initialPredicate || defaultPredicateForLens(lenses.find((l) => l.id === initialLensId) || eligibleLenses[0]),
  );
  const [lookback, setLookback] = useState<string>('6h');
  const [result, setResult] = useState<BubbleUpResult | null>(null);
  const [loading, setLoading] = useState<boolean>(false);
  const [showSQL, setShowSQL] = useState<boolean>(false);

  useEffect(() => {
    if (initialLensId) setDatasetId(initialLensId);
    if (initialPredicate) setPredicate(initialPredicate);
  }, [initialLensId, initialPredicate]);

  const activeLens = lenses.find((l) => l.id === datasetId);

  const runAnalysis = async (ds = datasetId, pred = predicate) => {
    if (!ds || !pred.trim()) return;
    setLoading(true);
    try {
      const res = await api.runBubbleUp(
        {
          dataset_id: ds,
          anomaly_predicate: pred,
          lookback,
        },
        governance,
      );
      setResult(res);
    } catch (err: unknown) {
      onToast(err instanceof Error ? err.message : 'Differential query failed');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    if (datasetId && predicate) {
      void runAnalysis(datasetId, predicate);
    }
  }, [datasetId, lookback, governance?.id]);

  const presets = (): string[] => {
    if (!activeLens) return [];
    if (activeLens.table === 'orders_wide' || activeLens.table === 'commerce.orders_wide') {
      return [
        'checkout_status == "gateway_502_abandoned"',
        'order_total_cents >= 50000',
        'payment_gateway == "stripe-eu-fallback"',
      ];
    }
    if (activeLens.table === 'traces' || activeLens.table === 'otel.traces') {
      return ['status_code == "ERROR"', 'http_status >= 500', 'duration_ms >= 800'];
    }
    if (activeLens.table === 'logs' || activeLens.table === 'otel.logs') {
      return ['severity_text == "ERROR"', 'severity_text == "WARN"'];
    }
    if (activeLens.table === 'agent_runs' || activeLens.table === 'genai.agent_runs') {
      return ['status == "error"', 'latency_ms >= 1500'];
    }
    if (activeLens.table === 'settlement_ledger') {
      return [
        'settlement_status == "rail_timeout"',
        'latency_ms >= 950',
        'attempt >= 2',
      ];
    }
    if (activeLens.kind === 'logs') {
      return ['level == "ERROR"', 'attrs.http.status_code >= 500'];
    }
    return ['status == "ERROR"', 'duration_ms >= 600'];
  };

  return (
    <div className="flex flex-col h-full bg-[#0f0f12] overflow-hidden">
      {/* Top Bar */}
      <div className="px-4 py-2.5 border-b border-[#202026] bg-[#111115] space-y-2 shrink-0">
        <div className="flex flex-wrap items-center gap-2">
          <SelectMenu
            compact
            value={datasetId}
            onChange={(nextId) => {
              setDatasetId(nextId);
              const nextLens = lenses.find((l) => l.id === nextId);
              setPredicate(defaultPredicateForLens(nextLens));
            }}
            widthClass="w-72"
            options={eligibleLenses.map((l) => ({
              value: l.id,
              label: `${l.database}.${l.table}`,
              meta: l.kind,
            }))}
          />

          <div className="flex-1 min-w-[240px] flex items-center gap-2 bg-[#0b0b0e] border border-[#25252d] focus-within:border-[#e5a93c] rounded px-2.5 py-1">
            <span className="text-[11px] font-mono text-[#787884] shrink-0">cohort | where</span>
            <input
              type="text"
              value={predicate}
              onChange={(e) => setPredicate(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === 'Enter') void runAnalysis();
              }}
              className="flex-1 bg-transparent text-xs font-mono text-[#ededf0] focus:outline-none"
            />
          </div>

          <div className="inline-flex rounded bg-[#151519] border border-[#25252d] p-0.5">
            {['1h', '6h', '24h'].map((w) => (
              <button
                key={w}
                type="button"
                onClick={() => setLookback(w)}
                className={`px-2 py-0.5 text-[11px] font-mono rounded-sm cursor-pointer ${
                  lookback === w ? 'bg-[#26262f] text-white' : 'text-[#787884]'
                }`}
              >
                {w}
              </button>
            ))}
          </div>

          <button
            type="button"
            onClick={() => setShowSQL((s) => !s)}
            className="px-2.5 py-1 rounded bg-[#151519] border border-[#25252d] text-[11px] font-mono text-[#a0a0ab] hover:text-white cursor-pointer"
          >
            {showSQL ? 'Hide SQL' : 'SQL'}
          </button>

          <button
            type="button"
            onClick={() => void runAnalysis()}
            disabled={loading}
            className="inline-flex items-center gap-1.5 px-3 py-1 rounded bg-[#e5a93c] hover:bg-[#f0b84d] text-[#0a0a0c] font-semibold text-xs cursor-pointer"
          >
            <Play className="w-3 h-3 fill-current" />
            {loading ? 'Running' : 'Compare'}
          </button>
        </div>

        <div className="flex items-center gap-1.5 flex-wrap">
          <span className="micro-label mr-1">presets</span>
          {presets().map((p) => (
            <button
              key={p}
              type="button"
              onClick={() => {
                setPredicate(p);
                void runAnalysis(datasetId, p);
              }}
              className={`px-2 py-0.5 rounded text-[11px] font-mono border cursor-pointer ${
                predicate === p
                  ? 'bg-[#201d16] border-[#4f3d1d] text-[#e5a93c]'
                  : 'bg-[#141418] border-[#22222a] text-[#8a8a96] hover:text-white'
              }`}
            >
              {p}
            </button>
          ))}
        </div>

        {showSQL && result?.executed_sql && (
          <pre className="text-[11px] font-mono text-[#b8b8c2] bg-[#09090b] border border-[#202026] rounded p-2.5 overflow-x-auto max-h-40">
            {result.executed_sql}
          </pre>
        )}
      </div>

      {/* Telemetry Summary Strip */}
      {result && (
        <div className="h-9 px-4 border-b border-[#202026] bg-[#0c0c0f] flex items-center justify-between text-[11.5px] font-mono shrink-0">
          <div className="flex items-center gap-4">
            <span className="inline-flex items-center gap-1.5 text-[#ededf0]">
              <span className="w-2 h-2 rounded-[1px] bg-[#e5a93c]" />
              cohort <strong>{result.anomaly_rows.toLocaleString()}</strong>
            </span>
            <span className="inline-flex items-center gap-1.5 text-[#8a8a96]">
              <span className="w-2 h-2 rounded-[1px] bg-[#4a5568]" />
              baseline <strong>{result.baseline_rows.toLocaleString()}</strong>
            </span>
            <span className="text-[#666672]">{result.elapsed_ms}ms</span>
          </div>
          {result.dimensions[0] && (
            <div className="text-[#a0a0ab] hidden md:block">
              top divergence:{' '}
              <strong className="text-[#e5a93c]">{result.dimensions[0].piped_filter}</strong> (+
              {result.dimensions[0].max_abs_delta}%)
            </div>
          )}
        </div>
      )}

      {/* Divergent Dimension Grid */}
      <div className="flex-1 overflow-y-auto p-4">
        {result && (
          <div className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-3 gap-3">
            {result.dimensions.map((dim) => (
              <div
                key={dim.field}
                className="bg-[#121216] border border-[#22222a] rounded-md p-3.5 flex flex-col justify-between gap-3"
              >
                <div>
                  <div className="flex items-center justify-between gap-2">
                    <span
                      className="font-mono text-xs font-semibold text-white truncate"
                      title={dim.field}
                    >
                      {dim.field}
                    </span>
                    <span className="text-[10px] font-mono text-[#666672] lowercase">
                      {dim.source_type.replace('_', ' ')}
                    </span>
                  </div>
                  <div className="text-[11px] font-mono text-[#8a8a96] mt-0.5 mb-3">
                    Δ <strong className="text-[#e5a93c]">+{dim.max_abs_delta}%</strong> ·{' '}
                    {dim.top_divergent}
                  </div>

                  <div className="space-y-2.5">
                    {dim.values.slice(0, 5).map((v) => (
                      <div key={v.value} className="space-y-1 text-[11px] font-mono">
                        <div className="flex items-center justify-between gap-2">
                          <span className="text-[#d4d4dc] truncate" title={v.value}>
                            {v.value}
                          </span>
                          <span className="text-[#8a8a96] shrink-0">
                            <strong
                              className={v.delta_pct > 10 ? 'text-[#ededf0]' : 'text-[#8a8a96]'}
                            >
                              {v.anomaly_pct}%
                            </strong>{' '}
                            <span className="text-[#585864]">vs {v.baseline_pct}%</span>
                          </span>
                        </div>
                        <div className="space-y-0.5">
                          <div className="h-1.5 bg-[#1a1a20] rounded-[1px] overflow-hidden">
                            <div
                              className="h-full bg-[#e5a93c]"
                              style={{ width: `${Math.min(v.anomaly_pct, 100)}%` }}
                            />
                          </div>
                          <div className="h-1 bg-[#1a1a20] rounded-[1px] overflow-hidden">
                            <div
                              className="h-full bg-[#4a5568]"
                              style={{ width: `${Math.min(v.baseline_pct, 100)}%` }}
                            />
                          </div>
                        </div>
                      </div>
                    ))}
                  </div>
                </div>

                <button
                  type="button"
                  onClick={() => {
                    const tbl =
                      activeLens?.database && !activeLens.table.includes('.')
                        ? `${activeLens.database}.${activeLens.table}`
                        : activeLens?.table || '';
                    const whereLines = [
                      result.anomaly_predicate ? `| where ${result.anomaly_predicate}` : '',
                      `| where ${dim.piped_filter}`,
                    ]
                      .filter(Boolean)
                      .join('\n');
                    const q = `${tbl}\n${whereLines}\n| limit 250`;
                    onInvestigateInExplorer(datasetId, q);
                  }}
                  className="w-full inline-flex items-center justify-between px-2.5 py-1.5 rounded bg-[#18181e] hover:bg-[#22222b] border border-[#282832] text-xs text-[#d4d4dc] hover:text-white transition cursor-pointer"
                >
                  <span className="font-mono text-[11px] truncate">
                    Filter {dim.top_divergent}
                  </span>
                  <ArrowUpRight className="w-3.5 h-3.5 text-[#8a8a96] shrink-0" />
                </button>
              </div>
            ))}
          </div>
        )}
      </div>
    </div>
  );
};
