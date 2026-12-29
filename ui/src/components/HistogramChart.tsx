import React, { useEffect, useMemo, useRef, useState } from 'react';
import { GitCompare } from 'lucide-react';
import uPlot from 'uplot';
import { HistogramRow } from '../types/api';
import { pickSpikeWindowFromHistogram } from '../lib/arrowWorkerClient';

interface HistogramChartProps {
  rows: HistogramRow[];
  onBrushRange?: (startISO: string, endISO: string) => void;
  onQuickSpikeDiff?: (startISO: string, endISO: string) => void;
}

const SERIES_PALETTE: Record<string, { stroke: string; fill: string }> = {
  settled: { stroke: '#34d399', fill: 'rgba(52, 211, 153, 0.16)' },
  completed: { stroke: '#34d399', fill: 'rgba(52, 211, 153, 0.16)' },
  approved: { stroke: '#34d399', fill: 'rgba(52, 211, 153, 0.16)' },
  OK: { stroke: '#34d399', fill: 'rgba(52, 211, 153, 0.16)' },
  STATUS_CODE_OK: { stroke: '#34d399', fill: 'rgba(52, 211, 153, 0.16)' },
  INFO: { stroke: '#8b9bb4', fill: 'rgba(139, 155, 180, 0.16)' },
  QueryFinish: { stroke: '#8b9bb4', fill: 'rgba(139, 155, 180, 0.16)' },
  WARN: { stroke: '#e5a93c', fill: 'rgba(229, 169, 60, 0.24)' },
  quorum_reject: { stroke: '#e5a93c', fill: 'rgba(229, 169, 60, 0.26)' },
  timeout: { stroke: '#e5a93c', fill: 'rgba(229, 169, 60, 0.26)' },
  rail_timeout: { stroke: '#ef6461', fill: 'rgba(239, 100, 97, 0.30)' },
  gateway_502_abandoned: { stroke: '#ef6461', fill: 'rgba(239, 100, 97, 0.32)' },
  '502': { stroke: '#ef6461', fill: 'rgba(239, 100, 97, 0.32)' },
  declined: { stroke: '#ef6461', fill: 'rgba(239, 100, 97, 0.30)' },
  ERROR: { stroke: '#ef6461', fill: 'rgba(239, 100, 97, 0.30)' },
  STATUS_CODE_ERROR: { stroke: '#ef6461', fill: 'rgba(239, 100, 97, 0.30)' },
};

const FALLBACKS = [
  { stroke: '#93c5fd', fill: 'rgba(147, 197, 253, 0.16)' },
  { stroke: '#e5a93c', fill: 'rgba(229, 169, 60, 0.20)' },
  { stroke: '#34d399', fill: 'rgba(52, 211, 153, 0.16)' },
  { stroke: '#c4b5fd', fill: 'rgba(196, 181, 253, 0.18)' },
  { stroke: '#ef6461', fill: 'rgba(239, 100, 97, 0.22)' },
];

export const HistogramChart: React.FC<HistogramChartProps> = ({
  rows,
  onBrushRange,
  onQuickSpikeDiff,
}) => {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const plotRef = useRef<uPlot | null>(null);
  const [hoverInfo, setHoverInfo] = useState<{
    ts: string;
    items: { name: string; val: number; color: string }[];
  } | null>(null);

  const prepared = useMemo(() => {
    if (!rows || rows.length === 0) {
      return { seriesNames: [] as string[], data: [[]] as uPlot.AlignedData, totalEvents: 0 };
    }

    const tsSet = new Set<number>();
    const groupTotals = new Map<string, number>();
    let totalEvents = 0;

    for (const r of rows) {
      const sec = Math.floor(new Date(r.bucket_ts).getTime() / 1000);
      if (!Number.isNaN(sec) && sec > 0) {
        tsSet.add(sec);
        const g = r.series_group || 'events';
        const c = Number(r.count || 0);
        totalEvents += c;
        groupTotals.set(g, (groupTotals.get(g) || 0) + c);
      }
    }

    const timestamps = Array.from(tsSet).sort((a, b) => a - b);
    const tsIndex = new Map<number, number>();
    timestamps.forEach((t, idx) => tsIndex.set(t, idx));

    const seriesNames = Array.from(groupTotals.entries())
      .sort((a, b) => b[1] - a[1])
      .slice(0, 5)
      .map(([g]) => g);

    const vectors: number[][] = seriesNames.map(() => new Array(timestamps.length).fill(0));
    for (const r of rows) {
      const sec = Math.floor(new Date(r.bucket_ts).getTime() / 1000);
      const tIdx = tsIndex.get(sec);
      const sIdx = seriesNames.indexOf(r.series_group || 'events');
      if (tIdx !== undefined && sIdx !== -1) {
        vectors[sIdx][tIdx] += Number(r.count || 0);
      }
    }

    const data: uPlot.AlignedData = [
      Float64Array.from(timestamps),
      ...vectors.map((v) => Float64Array.from(v)),
    ];

    return { seriesNames, data, totalEvents };
  }, [rows]);

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;

    if (plotRef.current) {
      plotRef.current.destroy();
      plotRef.current = null;
    }

    if (prepared.seriesNames.length === 0 || prepared.data[0].length === 0) return;

    const seriesConfig: uPlot.Series[] = [
      {},
      ...prepared.seriesNames.map((name, i) => {
        const theme = SERIES_PALETTE[name] || FALLBACKS[i % FALLBACKS.length];
        return {
          label: name,
          stroke: theme.stroke,
          fill: theme.fill,
          width: 1.5,
          points: { show: prepared.data[0].length < 20, size: 3.5 },
        };
      }),
    ];

    const opts: uPlot.Options = {
      width: Math.max(el.clientWidth, 300),
      height: 108,
      padding: [6, 10, 0, 2],
      cursor: {
        drag: { x: true, y: false, setScale: false },
      },
      axes: [
        {
          stroke: '#666672',
          grid: { stroke: 'rgba(255,255,255,0.035)', width: 1 },
          ticks: { stroke: 'rgba(255,255,255,0.06)', size: 3 },
          font: '10px "IBM Plex Mono", monospace',
        },
        {
          stroke: '#666672',
          size: 44,
          grid: { stroke: 'rgba(255,255,255,0.035)', width: 1 },
          ticks: { show: false },
          font: '10px "IBM Plex Mono", monospace',
        },
      ],
      series: seriesConfig,
      hooks: {
        setCursor: [
          (u) => {
            const idx = u.cursor.idx;
            if (idx === null || idx === undefined || idx < 0 || idx >= u.data[0].length) {
              setHoverInfo(null);
              return;
            }
            const tsSec = u.data[0][idx];
            const tsStr = new Date(tsSec * 1000).toISOString().slice(11, 19) + 'Z';
            const items = prepared.seriesNames.map((name, sIdx) => {
              const theme = SERIES_PALETTE[name] || FALLBACKS[sIdx % FALLBACKS.length];
              return {
                name,
                val: Number(u.data[sIdx + 1][idx] || 0),
                color: theme.stroke,
              };
            });
            setHoverInfo({ ts: tsStr, items });
          },
        ],
        setSelect: [
          (u) => {
            if (u.select.width >= 4 && onBrushRange) {
              const rawMin = u.posToVal(u.select.left, 'x');
              const rawMax = u.posToVal(u.select.left + u.select.width, 'x');
              const minSec = Math.min(rawMin, rawMax);
              const maxSec = Math.max(rawMin, rawMax, minSec + 1);
              u.setSelect({ left: 0, width: 0, top: 0, height: 0 }, false);
              onBrushRange(
                new Date(minSec * 1000).toISOString(),
                new Date(maxSec * 1000).toISOString(),
              );
            }
          },
        ],
      },
    };

    const chart = new uPlot(opts, prepared.data, el);
    plotRef.current = chart;

    const ro = new ResizeObserver(() => {
      if (containerRef.current && plotRef.current) {
        plotRef.current.setSize({
          width: Math.max(containerRef.current.clientWidth, 300),
          height: 108,
        });
      }
    });
    ro.observe(el);

    return () => {
      ro.disconnect();
      chart.destroy();
      plotRef.current = null;
    };
  }, [prepared, onBrushRange]);

  const handleSpikeDiffClick = () => {
    const picked = pickSpikeWindowFromHistogram(rows);
    const handler = onQuickSpikeDiff || onBrushRange;
    if (!handler) return;
    if (picked) {
      handler(picked.startISO, picked.endISO);
    } else {
      const now = Date.now();
      handler(new Date(now - 15 * 60_000).toISOString(), new Date(now).toISOString());
    }
  };

  if (prepared.seriesNames.length === 0) {
    return (
      <div
        data-testid="histogram-chart"
        className="h-20 flex items-center justify-center text-[11px] text-[#666672] font-mono border-b border-[#202026] bg-[#0c0c0f]"
      >
        no bucketed events in window
      </div>
    );
  }

  return (
    <div
      data-testid="histogram-chart"
      className="bg-[#0c0c0f] border-b border-[#202026] px-3 pt-1.5 pb-1 shrink-0"
    >
      <div className="flex items-center justify-between gap-2 text-[11px] font-mono mb-0.5">
        <div className="flex items-center gap-3 flex-wrap">
          <span className="text-[#666672]">
            volume{' '}
            <strong className="text-[#c8c8d0] font-medium">
              {prepared.totalEvents.toLocaleString()}
            </strong>
          </span>
          {prepared.seriesNames.map((name, i) => {
            const theme = SERIES_PALETTE[name] || FALLBACKS[i % FALLBACKS.length];
            return (
              <span key={name} className="inline-flex items-center gap-1.5 text-[#a0a0ab]">
                <span className="w-1.5 h-1.5 rounded-full" style={{ backgroundColor: theme.stroke }} />
                {name}
              </span>
            );
          })}
        </div>

        <div className="flex items-center gap-2.5 shrink-0">
          {hoverInfo ? (
            <div className="hidden md:flex items-center gap-3 text-[11px]">
              <span className="text-[#787884]">{hoverInfo.ts}</span>
              {hoverInfo.items.map((it) => (
                <span key={it.name} style={{ color: it.color }}>
                  {it.name} <strong>{it.val.toLocaleString()}</strong>
                </span>
              ))}
            </div>
          ) : (
            <span className="text-[10.5px] text-[#52525e] hidden sm:inline">
              drag spike to diff root cause
            </span>
          )}

          {(onQuickSpikeDiff || onBrushRange) && (
            <button
              type="button"
              data-testid="histogram-spike-diff-btn"
              onClick={handleSpikeDiffClick}
              title="Run BubbleUp differential diagnosis against peak spike window"
              className="inline-flex items-center gap-1 px-2 py-0.5 rounded bg-[#191611] hover:bg-[#242016] border border-[#3d311b] text-[#e5a93c] text-[10.5px] font-mono transition cursor-pointer"
            >
              <GitCompare className="w-3 h-3" />
              Spike Diff
            </button>
          )}
        </div>
      </div>
      <div
        ref={containerRef}
        data-testid="histogram-canvas-container"
        className="w-full overflow-hidden"
      />
    </div>
  );
};
