import React, { useEffect, useMemo, useRef, useState } from 'react';
import uPlot from 'uplot';
import { ArrowColumnStore } from '../lib/arrowClient';

interface AggregationChartProps {
  store: ArrowColumnStore | null;
  onDrillGroup?: (field: string, value: string) => void;
}

const METRIC_COLORS = ['#e5a93c', '#34d399', '#93c5fd', '#c4b5fd'];

/**
 * AggregationChart inspects Arrow result vectors from `| summarize` or `GROUP BY`
 * queries and renders either:
 *   1. A multi-series uPlot line/area chart when grouped by a time bucket (`bin(ts, 5m)`), or
 *   2. A compact comparative horizontal bar breakdown when grouped by categorical keys.
 */
export const AggregationChart: React.FC<AggregationChartProps> = ({ store, onDrillGroup }) => {
  const plotContainerRef = useRef<HTMLDivElement | null>(null);
  const plotRef = useRef<uPlot | null>(null);
  const [selectedMetricIdx, setSelectedMetricIdx] = useState<number>(0);

  const shape = useMemo(() => {
    if (!store || store.numRows < 2 || store.columns.length < 2) return null;

    const tsColIdx = store.columns.findIndex((c) => c.isTimestamp);
    const numCols = store.columns
      .map((c, idx) => ({ col: c, idx }))
      .filter((x) => x.col.isNumeric);
    const catCols = store.columns
      .map((c, idx) => ({ col: c, idx }))
      .filter((x) => !x.col.isNumeric && !x.col.isTimestamp && !x.col.isJSON);

    if (numCols.length === 0) return null;

    if (tsColIdx !== -1) {
      // Build chronological aligned vectors for uPlot
      const rows: { sec: number; vals: number[] }[] = [];
      const activeMetrics = numCols.slice(0, 4);
      for (let r = 0; r < store.numRows; r++) {
        const ms = Number(store.getValue(r, tsColIdx) || 0);
        if (ms > 0) {
          rows.push({
            sec: Math.floor(ms / 1000),
            vals: activeMetrics.map((m) => Number(store.getValue(r, m.idx) || 0)),
          });
        }
      }
      rows.sort((a, b) => a.sec - b.sec);
      if (rows.length >= 2) {
        const aligned: uPlot.AlignedData = [
          Float64Array.from(rows.map((r) => r.sec)),
          ...activeMetrics.map((_, mIdx) => Float64Array.from(rows.map((r) => r.vals[mIdx]))),
        ];
        return {
          kind: 'timeseries' as const,
          metrics: activeMetrics.map((m) => m.col.name),
          aligned,
        };
      }
    }

    if (catCols.length > 0) {
      const safeMetricOffset = Math.min(selectedMetricIdx, numCols.length - 1);
      const metric = numCols[safeMetricOffset];
      const primaryCat = catCols[0];

      const bars: { label: string; primaryVal: string; primaryField: string; numVal: number }[] = [];
      let maxVal = 0;
      const limit = Math.min(store.numRows, 8);
      for (let r = 0; r < limit; r++) {
        const pVal = String(store.getValue(r, primaryCat.idx) ?? '—');
        const label = catCols.map((c) => String(store.getValue(r, c.idx) ?? '—')).join(' · ');
        const numVal = Number(store.getValue(r, metric.idx) || 0);
        if (numVal > maxVal) maxVal = numVal;
        bars.push({
          label,
          primaryVal: pVal,
          primaryField: primaryCat.col.name,
          numVal,
        });
      }

      return {
        kind: 'categorical' as const,
        metrics: numCols.map((m) => m.col.name),
        activeMetric: metric.col.name,
        activeMetricOffset: safeMetricOffset,
        bars,
        maxVal: Math.max(maxVal, 1),
      };
    }

    return null;
  }, [store, selectedMetricIdx]);

  useEffect(() => {
    const el = plotContainerRef.current;
    if (plotRef.current) {
      plotRef.current.destroy();
      plotRef.current = null;
    }
    if (!el || !shape || shape.kind !== 'timeseries') return;

    const opts: uPlot.Options = {
      width: Math.max(el.clientWidth, 300),
      height: 116,
      padding: [8, 12, 0, 2],
      axes: [
        {
          stroke: '#666672',
          grid: { stroke: 'rgba(255,255,255,0.035)', width: 1 },
          ticks: { stroke: 'rgba(255,255,255,0.06)', size: 3 },
          font: '10px "IBM Plex Mono", monospace',
        },
        {
          stroke: '#666672',
          size: 50,
          grid: { stroke: 'rgba(255,255,255,0.035)', width: 1 },
          ticks: { show: false },
          font: '10px "IBM Plex Mono", monospace',
        },
      ],
      series: [
        {},
        ...shape.metrics.map((name, idx) => ({
          label: name,
          stroke: METRIC_COLORS[idx % METRIC_COLORS.length],
          fill: `${METRIC_COLORS[idx % METRIC_COLORS.length]}22`,
          width: 1.75,
        })),
      ],
    };

    const chart = new uPlot(opts, shape.aligned, el);
    plotRef.current = chart;

    const ro = new ResizeObserver(() => {
      if (plotContainerRef.current && plotRef.current) {
        plotRef.current.setSize({
          width: Math.max(plotContainerRef.current.clientWidth, 300),
          height: 116,
        });
      }
    });
    ro.observe(el);

    return () => {
      ro.disconnect();
      chart.destroy();
      plotRef.current = null;
    };
  }, [shape]);

  if (!shape) return null;

  if (shape.kind === 'timeseries') {
    return (
      <div className="bg-[#0c0c0f] border-b border-[#202026] px-3 pt-1.5 pb-1 shrink-0">
        <div className="flex items-center gap-3 text-[11px] font-mono mb-0.5">
          <span className="micro-label">time-binned rollup</span>
          {shape.metrics.map((m, i) => (
            <span key={m} className="inline-flex items-center gap-1.5 text-[#c8c8d0]">
              <span
                className="w-1.5 h-1.5 rounded-full"
                style={{ backgroundColor: METRIC_COLORS[i % METRIC_COLORS.length] }}
              />
              {m}
            </span>
          ))}
        </div>
        <div ref={plotContainerRef} className="w-full overflow-hidden" />
      </div>
    );
  }

  return (
    <div className="bg-[#0c0c0f] border-b border-[#202026] px-3.5 py-2.5 shrink-0 space-y-2">
      <div className="flex items-center justify-between gap-2">
        <span className="micro-label">olap group breakdown</span>
        {shape.metrics.length > 1 && (
          <div className="inline-flex rounded bg-[#141418] border border-[#24242c] p-0.5 text-[10.5px] font-mono">
            {shape.metrics.map((m, idx) => (
              <button
                key={m}
                type="button"
                onClick={() => setSelectedMetricIdx(idx)}
                className={`px-2 py-0.5 rounded-sm cursor-pointer ${
                  shape.activeMetricOffset === idx
                    ? 'bg-[#26262f] text-white'
                    : 'text-[#787884] hover:text-[#c8c8d0]'
                }`}
              >
                {m}
              </button>
            ))}
          </div>
        )}
      </div>

      <div className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-4 gap-x-4 gap-y-1.5">
        {shape.bars.map((b, idx) => {
          const pct = Math.max(1.5, Math.min(100, (b.numVal / shape.maxVal) * 100));
          return (
            <button
              key={`${b.label}-${idx}`}
              type="button"
              onClick={() => onDrillGroup?.(b.primaryField, b.primaryVal)}
              title={`Click to drill into ${b.primaryField} == "${b.primaryVal}"`}
              className="text-left group py-0.5 cursor-pointer"
            >
              <div className="flex items-center justify-between gap-2 text-[11px] font-mono mb-0.5">
                <span className="text-[#c8c8d0] group-hover:text-white truncate">{b.label}</span>
                <span className="text-[#ededf0] shrink-0">
                  {Number.isInteger(b.numVal)
                    ? b.numVal.toLocaleString()
                    : b.numVal.toLocaleString(undefined, { maximumFractionDigits: 2 })}
                </span>
              </div>
              <div className="h-1.5 bg-[#18181f] rounded-[1px] overflow-hidden">
                <div
                  className="h-full bg-[#e5a93c] group-hover:bg-[#f0b84d] transition-all"
                  style={{ width: `${pct}%` }}
                />
              </div>
            </button>
          );
        })}
      </div>
    </div>
  );
};
