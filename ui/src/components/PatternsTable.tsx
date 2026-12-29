import React from 'react';
import { ArrowUpRight } from 'lucide-react';
import { PatternClusterResult } from '../types/api';

interface PatternsTableProps {
  result: PatternClusterResult | null;
  loading: boolean;
  onFilterAnchor: (field: string, anchor: string) => void;
  onPivotTrace: (traceId: string) => void;
}

function renderTokenizedSignature(sig: string): React.ReactNode[] {
  const parts = sig.split(/(<(?:hex|sha|id|ip|num)>)/g);
  return parts.map((part, idx) => {
    if (/^<(?:hex|sha|id|ip|num)>$/.test(part)) {
      return (
        <span
          key={idx}
          className="px-1 py-[1px] mx-[1px] rounded-[2px] bg-[#1e1e26] border border-[#2d2d38] text-[#e5a93c] text-[10.5px]"
        >
          {part}
        </span>
      );
    }
    return <span key={idx}>{part}</span>;
  });
}

const MiniSparkline: React.FC<{ points: number[]; isFault: boolean }> = ({ points, isFault }) => {
  if (!points || points.length === 0) return null;
  const max = Math.max(...points, 1);
  const w = 72;
  const h = 18;
  const coords = points.map((v, idx) => {
    const x = (idx / Math.max(points.length - 1, 1)) * w;
    const y = h - 2 - (v / max) * (h - 4);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });
  const stroke = isFault ? '#ef6461' : '#8b9bb4';

  return (
    <svg width={w} height={h} viewBox={`0 0 ${w} ${h}`} className="shrink-0">
      <polyline
        fill="none"
        stroke={stroke}
        strokeWidth="1.4"
        strokeLinejoin="round"
        strokeLinecap="round"
        points={coords.join(' ')}
      />
    </svg>
  );
};

export const PatternsTable: React.FC<PatternsTableProps> = ({
  result,
  loading,
  onFilterAnchor,
  onPivotTrace,
}) => {
  if (loading && !result) {
    return (
      <div className="flex-1 flex items-center justify-center text-xs font-mono text-[#666672]">
        clustering structural signatures in ClickHouse...
      </div>
    );
  }

  if (!result || result.clusters.length === 0) {
    return (
      <div className="flex-1 flex items-center justify-center text-xs font-mono text-[#666672]">
        no text signatures in current window
      </div>
    );
  }

  return (
    <div className="flex-1 overflow-auto">
      <div className="sticky top-0 z-10 flex items-center bg-[#131317] border-b border-[#22222a] px-3 py-1.5 text-[10.5px] font-mono text-[#787884]">
        <div className="w-24 shrink-0">trend</div>
        <div className="w-28 shrink-0 text-right pr-4">events</div>
        <div className="w-24 shrink-0">share</div>
        <div className="w-36 shrink-0">service</div>
        <div className="flex-1">structural signature ({result.field})</div>
        <div className="w-24 shrink-0 text-right">actions</div>
      </div>

      <div className="divide-y divide-[#18181d]">
        {result.clusters.map((c, idx) => {
          const sev = c.top_severity || '';
          const isFault =
            sev === 'ERROR' || sev === 'rail_timeout' || sev === 'declined' || sev === 'STATUS_CODE_ERROR';
          const isWarn = sev === 'WARN' || sev === 'quorum_reject';

          return (
            <div
              key={idx}
              className="flex items-center px-3 py-2 text-xs font-mono hover:bg-[#15151a] transition"
            >
              <div className="w-24 shrink-0">
                <MiniSparkline points={c.sparkline} isFault={isFault} />
              </div>

              <div className="w-28 shrink-0 text-right pr-4 text-[#ededf0] font-medium">
                {c.count.toLocaleString()}
              </div>

              <div className="w-24 shrink-0 pr-3 flex items-center gap-1.5">
                <div className="w-10 h-1.5 bg-[#1b1b22] rounded-[1px] overflow-hidden shrink-0">
                  <div
                    className="h-full"
                    style={{
                      width: `${Math.min(c.share_pct, 100)}%`,
                      backgroundColor: isFault ? '#ef6461' : '#e5a93c',
                    }}
                  />
                </div>
                <span className="text-[11px] text-[#8a8a96]">{c.share_pct}%</span>
              </div>

              <div className="w-36 shrink-0 pr-2 flex items-center gap-1.5 truncate">
                <span
                  className="w-1.5 h-1.5 rounded-full shrink-0"
                  style={{
                    backgroundColor: isFault ? '#ef6461' : isWarn ? '#e5a93c' : '#34d399',
                  }}
                />
                <span className="text-[#a0a0ab] truncate">{c.top_service || '—'}</span>
              </div>

              <div className="flex-1 min-w-0 pr-3 text-[#d8d8e0] truncate" title={c.sample_body}>
                {renderTokenizedSignature(c.signature)}
              </div>

              <div className="w-24 shrink-0 flex items-center justify-end gap-1.5">
                {c.filter_anchor && (
                  <button
                    type="button"
                    onClick={() => onFilterAnchor(result.field, c.filter_anchor)}
                    className="px-2 py-0.5 rounded bg-[#191920] hover:bg-[#e5a93c] hover:text-black border border-[#2a2a34] text-[10.5px] text-[#d4d4dc] transition cursor-pointer"
                    title={`Filter ${result.field} contains "${c.filter_anchor}"`}
                  >
                    Filter
                  </button>
                )}
                {c.sample_trace_id && (
                  <button
                    type="button"
                    onClick={() => onPivotTrace(c.sample_trace_id!)}
                    className="p-1 rounded text-[#8a8a96] hover:text-[#e5a93c] hover:bg-[#22222a] cursor-pointer"
                    title={`Open sample trace ${c.sample_trace_id}`}
                  >
                    <ArrowUpRight className="w-3.5 h-3.5" />
                  </button>
                )}
              </div>
            </div>
          );
        })}
      </div>
    </div>
  );
};
