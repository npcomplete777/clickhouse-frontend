import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { DatasetLens } from '../types/api';
import { ArrowColumnInfo, ArrowColumnStore } from '../lib/arrowClient';
import {
  classifyCellTone,
  columnBadgeForMeta,
  ColumnIndexBadgeInfo,
} from '../lib/arrowWorkerClient';

export const CANVAS_ROW_HEIGHT = 28;
const HEADER_HEIGHT = 30;
const TRACE_GUTTER_WIDTH = 40;

export interface CanvasEventGridProps {
  store: ArrowColumnStore;
  lens: DatasetLens | null;
  selectedRowIdx: number | null;
  onSelectRow: (rowIdx: number | null) => void;
  onPivotTrace: (traceId: string) => void;
}

interface LayoutColumn {
  index: number;
  info: ArrowColumnInfo;
  badgeInfo: ColumnIndexBadgeInfo;
  shortType: string;
  x: number;
  width: number;
  isTraceCol: boolean;
  maxNumeric: number;
}

function shortTypeTag(chType: string): string {
  if (chType.includes('DateTime')) return 'ts';
  if (chType.includes('LowCardinality')) return 'dict';
  if (chType === 'JSON' || chType.startsWith('JSON(')) return 'json';
  if (chType.startsWith('Map(')) return 'map';
  if (chType.startsWith('Float') || chType.startsWith('Decimal')) return 'f64';
  if (chType.startsWith('UInt8')) return 'u8';
  if (chType.startsWith('UInt') || chType.startsWith('Int')) return 'i64';
  return 'str';
}

function computeColumnPixelWidth(col: ArrowColumnInfo): number {
  const lower = col.name.toLowerCase();
  if (
    lower === 'message' ||
    lower === 'body' ||
    lower === 'query' ||
    lower === 'sample_query' ||
    lower === 'tool_error'
  ) {
    return 380;
  }
  if (col.isJSON) return 268;
  if (col.isTimestamp) return 188;
  if (lower.includes('email')) return 208;
  if (lower.includes('trace_id') || lower.includes('span_id') || lower.includes('order_id')) {
    return 184;
  }
  if (col.isNumeric) return 124;
  return 156;
}

function formatStructuredCellPreview(raw: string): string {
  if (!raw || (!raw.startsWith('{') && !raw.startsWith('['))) return raw;
  try {
    const parsed = JSON.parse(raw);
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
      const pairs: string[] = [];
      const walk = (obj: Record<string, unknown>, prefix = '') => {
        for (const [k, v] of Object.entries(obj)) {
          if (pairs.length >= 4) return;
          const path = prefix ? `${prefix}.${k}` : k;
          if (v !== null && typeof v === 'object' && !Array.isArray(v)) {
            walk(v as Record<string, unknown>, path);
          } else {
            pairs.push(`${path}=${String(v)}`);
          }
        }
      };
      walk(parsed as Record<string, unknown>);
      return pairs.join('  ');
    }
  } catch {
    return raw;
  }
  return raw;
}

function truncateMono(text: string, maxChars: number): string {
  if (text.length <= maxChars) return text;
  if (maxChars <= 2) return text.slice(0, maxChars);
  return `${text.slice(0, maxChars - 1)}…`;
}

function isTraceColumnName(name: string, mappedTraceCol?: string): boolean {
  if (mappedTraceCol && name === mappedTraceCol) return true;
  return (
    name === 'trace_id' ||
    name === 'cart_trace_id' ||
    name === 'TraceId' ||
    name.endsWith('_trace_id')
  );
}

/**
 * Virtualized High-DPI HTML5 `<canvas>` Wide-Event Grid.
 * Paints only the ~30 visible rows per animation frame at native Retina DPR,
 * sustaining 50,000+ rows with zero DOM churn while exposing an accessible a11y slice.
 */
export const CanvasEventGrid: React.FC<CanvasEventGridProps> = ({
  store,
  lens,
  selectedRowIdx,
  onSelectRow,
  onPivotTrace,
}) => {
  const scrollContainerRef = useRef<HTMLDivElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const rafRef = useRef<number | null>(null);

  const scrollPosRef = useRef<{ top: number; left: number }>({ top: 0, left: 0 });
  const hoverStateRef = useRef<{ rowIdx: number; colIdx: number; inTraceAction: boolean }>({
    rowIdx: -1,
    colIdx: -1,
    inTraceAction: false,
  });

  const [viewportSize, setViewportSize] = useState<{ width: number; height: number }>({
    width: 960,
    height: 460,
  });
  const [a11yStartRow, setA11yStartRow] = useState<number>(0);
  const [cursorPointer, setCursorPointer] = useState<boolean>(true);

  const layout = useMemo(() => {
    const mappedTrace = lens?.fields.trace_id;
    let primaryTraceColIdx = -1;
    store.columns.forEach((col, idx) => {
      if (primaryTraceColIdx === -1 && isTraceColumnName(col.name, mappedTrace)) {
        primaryTraceColIdx = idx;
      }
    });

    const hasTraceGutter = primaryTraceColIdx !== -1;
    const sampleRows = Math.min(store.numRows, 1200);

    let x = hasTraceGutter ? TRACE_GUTTER_WIDTH : 0;
    const cols: LayoutColumn[] = store.columns.map((col, idx) => {
      const width = computeColumnPixelWidth(col);
      const badgeInfo = columnBadgeForMeta(col.name, lens, col.chType);
      const isTraceCol = isTraceColumnName(col.name, mappedTrace);

      let maxNumeric = 0;
      if (col.isNumeric && sampleRows > 0) {
        for (let r = 0; r < sampleRows; r++) {
          const v = Number(store.getValue(r, idx) || 0);
          if (v > maxNumeric) maxNumeric = v;
        }
      }

      const item: LayoutColumn = {
        index: idx,
        info: col,
        badgeInfo,
        shortType: shortTypeTag(col.chType),
        x,
        width,
        isTraceCol,
        maxNumeric,
      };
      x += width;
      return item;
    });

    return {
      cols,
      primaryTraceColIdx,
      hasTraceGutter,
      contentWidth: x,
    };
  }, [store, lens]);

  const totalGridWidth = Math.max(layout.contentWidth, viewportSize.width);
  const totalBodyHeight = Math.max(store.numRows * CANVAS_ROW_HEIGHT, CANVAS_ROW_HEIGHT);
  const canvasCssWidth = Math.max(1, viewportSize.width);
  const canvasCssHeight = Math.max(
    1,
    Math.min(totalBodyHeight, Math.max(viewportSize.height - HEADER_HEIGHT, CANVAS_ROW_HEIGHT)),
  );

  const formatCellForDisplay = useCallback(
    (rowIdx: number, col: LayoutColumn): string => {
      const rawVal = store.getValue(rowIdx, col.index);
      if (rawVal === null || rawVal === undefined) return '—';
      if (col.info.isJSON && typeof rawVal === 'string') {
        return formatStructuredCellPreview(rawVal);
      }
      return store.formatCell(rowIdx, col.index);
    },
    [store],
  );

  const paintCanvas = useCallback(() => {
    rafRef.current = null;
    const canvas = canvasRef.current;
    if (!canvas) return;
    const ctx = canvas.getContext('2d');
    if (!ctx) return;

    const dpr = Math.min(window.devicePixelRatio || 1, 3);
    const targetW = Math.max(1, Math.round(canvasCssWidth * dpr));
    const targetH = Math.max(1, Math.round(canvasCssHeight * dpr));
    if (canvas.width !== targetW || canvas.height !== targetH) {
      canvas.width = targetW;
      canvas.height = targetH;
    }

    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.fillStyle = '#0f0f12';
    ctx.fillRect(0, 0, canvasCssWidth, canvasCssHeight);

    const { top: scrollTop, left: scrollLeft } = scrollPosRef.current;
    const { rowIdx: hoverRow, inTraceAction: hoverTrace } = hoverStateRef.current;

    const firstRow = Math.max(0, Math.floor(scrollTop / CANVAS_ROW_HEIGHT));
    const lastRow = Math.min(
      store.numRows - 1,
      Math.ceil((scrollTop + canvasCssHeight) / CANVAS_ROW_HEIGHT),
    );

    ctx.font = '11.5px "IBM Plex Mono", "SF Mono", Menlo, Consolas, monospace';
    ctx.textBaseline = 'middle';

    for (let r = firstRow; r <= lastRow; r++) {
      const y = r * CANVAS_ROW_HEIGHT - scrollTop;
      if (y + CANVAS_ROW_HEIGHT < 0 || y > canvasCssHeight) continue;

      const isSelected = selectedRowIdx === r;
      const isHovered = hoverRow === r;

      // Row surface fill
      if (isSelected) {
        ctx.fillStyle = '#1f1d18';
      } else if (isHovered) {
        ctx.fillStyle = '#16161c';
      } else {
        ctx.fillStyle = r % 2 === 0 ? '#0f0f12' : '#111115';
      }
      ctx.fillRect(0, y, canvasCssWidth, CANVAS_ROW_HEIGHT);

      // Selected brass left edge indicator
      if (isSelected) {
        ctx.fillStyle = '#e5a93c';
        ctx.fillRect(0, y, 2, CANVAS_ROW_HEIGHT);
      }

      // Bottom hairline
      ctx.fillStyle = '#18181d';
      ctx.fillRect(0, y + CANVAS_ROW_HEIGHT - 1, canvasCssWidth, 1);

      // Optional leading trace pivot gutter
      if (layout.hasTraceGutter) {
        const gx = -scrollLeft;
        if (gx + TRACE_GUTTER_WIDTH > 0 && gx < canvasCssWidth) {
          const rawTrace = store.getValue(r, layout.primaryTraceColIdx);
          const hasTrace = rawTrace !== null && rawTrace !== undefined && String(rawTrace) !== '';
          ctx.fillStyle = hasTrace
            ? isHovered && hoverTrace
              ? '#e5a93c'
              : '#9a9aa6'
            : '#3a3a44';
          ctx.textAlign = 'center';
          ctx.fillText(hasTrace ? '↗' : '·', gx + TRACE_GUTTER_WIDTH / 2, y + CANVAS_ROW_HEIGHT / 2);

          ctx.fillStyle = '#18181d';
          ctx.fillRect(gx + TRACE_GUTTER_WIDTH - 1, y, 1, CANVAS_ROW_HEIGHT);
        }
      }

      // Visible columns
      for (let c = 0; c < layout.cols.length; c++) {
        const col = layout.cols[c];
        const cx = col.x - scrollLeft;
        if (cx + col.width < 0) continue;
        if (cx > canvasCssWidth) break;

        // Column right border
        ctx.fillStyle = '#18181d';
        ctx.fillRect(cx + col.width - 1, y, 1, CANVAS_ROW_HEIGHT);

        const rawVal = store.getValue(r, col.index);
        const text = formatCellForDisplay(r, col);

        // Numeric proportional sparkbar
        if (col.info.isNumeric && col.maxNumeric > 0 && typeof rawVal === 'number' && rawVal > 0) {
          const ratio = Math.min(1, Math.max(0, rawVal / col.maxNumeric));
          const barW = Math.round((col.width - 6) * ratio);
          if (barW > 1) {
            const isHighLatency =
              (col.info.name.includes('latency') || col.info.name.includes('duration')) &&
              rawVal >= 800;
            ctx.fillStyle = isHighLatency
              ? 'rgba(239, 100, 97, 0.18)'
              : 'rgba(229, 169, 60, 0.13)';
            ctx.fillRect(cx + col.width - 3 - barW, y + 4, barW, CANVAS_ROW_HEIGHT - 8);
          }
        }

        const toneStyle = classifyCellTone(col.info.name, text, {
          isTimestamp: col.info.isTimestamp,
          isJSON: col.info.isJSON,
        });

        const padX = 9;
        const maxChars = Math.max(4, Math.floor((col.width - padX * 2) / 6.9));
        let displayStr = truncateMono(text, maxChars);

        if (col.isTraceCol && text !== '—' && text !== '') {
          displayStr = truncateMono(`${text} ↗`, maxChars);
        }

        const centerY = y + CANVAS_ROW_HEIGHT / 2;

        if (toneStyle.tone === 'redacted' && toneStyle.pillBg) {
          // Violet PII redaction pill (`[REDACTED_EMAIL]`, `[REDACTED]`)
          const pillW = Math.min(col.width - 12, Math.max(48, displayStr.length * 7.1 + 12));
          const pillH = 18;
          const pillX = cx + 6;
          const pillY = centerY - pillH / 2;

          ctx.fillStyle = toneStyle.pillBg;
          ctx.fillRect(pillX, pillY, pillW, pillH);
          if (toneStyle.pillBorder) {
            ctx.strokeStyle = toneStyle.pillBorder;
            ctx.lineWidth = 1;
            ctx.strokeRect(pillX + 0.5, pillY + 0.5, pillW - 1, pillH - 1);
          }
          ctx.fillStyle = toneStyle.color;
          ctx.textAlign = 'left';
          ctx.fillText(displayStr, pillX + 6, centerY + 0.5);
        } else if (col.info.isNumeric) {
          ctx.fillStyle = isSelected ? '#ffffff' : toneStyle.color;
          ctx.textAlign = 'right';
          ctx.fillText(displayStr, cx + col.width - padX, centerY + 0.5);
        } else {
          let textX = cx + padX;
          if (
            toneStyle.tone === 'fault' ||
            toneStyle.tone === 'warn' ||
            toneStyle.tone === 'ok'
          ) {
            // Crisp 5px semantic status indicator dot
            ctx.fillStyle = toneStyle.color;
            ctx.beginPath();
            ctx.arc(cx + padX + 2.5, centerY, 2.5, 0, Math.PI * 2);
            ctx.fill();
            textX += 10;
          }

          if (col.isTraceCol && text !== '—' && text !== '') {
            ctx.fillStyle = isHovered && hoverTrace ? '#e5a93c' : '#d8c49e';
          } else if (
            toneStyle.tone === 'fault' ||
            toneStyle.tone === 'warn' ||
            toneStyle.tone === 'ok'
          ) {
            ctx.fillStyle = toneStyle.color;
          } else {
            ctx.fillStyle = isSelected ? '#ffffff' : toneStyle.color;
          }

          ctx.textAlign = 'left';
          ctx.fillText(displayStr, textX, centerY + 0.5);
        }
      }
    }
  }, [
    canvasCssWidth,
    canvasCssHeight,
    store,
    selectedRowIdx,
    layout,
    formatCellForDisplay,
  ]);

  const schedulePaint = useCallback(() => {
    if (rafRef.current !== null) return;
    rafRef.current = window.requestAnimationFrame(paintCanvas);
  }, [paintCanvas]);

  // Repaint whenever store, selection, or canvas dimensions change
  useEffect(() => {
    paintCanvas();
  }, [paintCanvas]);

  useEffect(() => {
    return () => {
      if (rafRef.current !== null) {
        window.cancelAnimationFrame(rafRef.current);
      }
    };
  }, []);

  // Reset scroll position when a new ArrowColumnStore arrives
  useEffect(() => {
    const el = scrollContainerRef.current;
    if (el) {
      el.scrollTop = 0;
    }
    scrollPosRef.current = { top: 0, left: scrollPosRef.current.left };
    setA11yStartRow(0);
    schedulePaint();
  }, [store, schedulePaint]);

  // Observe viewport resize
  useEffect(() => {
    const el = scrollContainerRef.current;
    if (!el) return;
    const updateSize = () => {
      if (!scrollContainerRef.current) return;
      setViewportSize({
        width: Math.max(scrollContainerRef.current.clientWidth, 320),
        height: Math.max(scrollContainerRef.current.clientHeight, 180),
      });
    };
    updateSize();
    const ro = new ResizeObserver(updateSize);
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  // Ensure keyboard-stepped selected row stays visible inside scroll container
  useEffect(() => {
    if (selectedRowIdx === null) return;
    const vp = scrollContainerRef.current;
    if (!vp) return;
    const rowTop = selectedRowIdx * CANVAS_ROW_HEIGHT;
    const rowBottom = rowTop + CANVAS_ROW_HEIGHT + HEADER_HEIGHT;
    if (rowTop < vp.scrollTop) {
      vp.scrollTop = rowTop;
    } else if (rowBottom > vp.scrollTop + vp.clientHeight) {
      vp.scrollTop = rowBottom - vp.clientHeight;
    }
  }, [selectedRowIdx]);

  const hitTestCanvas = (
    clientX: number,
    clientY: number,
  ): { rowIdx: number; col: LayoutColumn | null; traceId: string | null } => {
    const canvas = canvasRef.current;
    if (!canvas) return { rowIdx: -1, col: null, traceId: null };
    const rect = canvas.getBoundingClientRect();
    const localX = clientX - rect.left;
    const localY = clientY - rect.top;
    const bodyX = localX + scrollPosRef.current.left;
    const bodyY = localY + scrollPosRef.current.top;

    const rowIdx = Math.floor(bodyY / CANVAS_ROW_HEIGHT);
    if (rowIdx < 0 || rowIdx >= store.numRows) {
      return { rowIdx: -1, col: null, traceId: null };
    }

    if (layout.hasTraceGutter && bodyX >= 0 && bodyX < TRACE_GUTTER_WIDTH) {
      const raw = store.getValue(rowIdx, layout.primaryTraceColIdx);
      const tid = raw !== null && raw !== undefined && String(raw) !== '' ? String(raw) : null;
      return { rowIdx, col: null, traceId: tid };
    }

    for (let i = 0; i < layout.cols.length; i++) {
      const col = layout.cols[i];
      if (bodyX >= col.x && bodyX < col.x + col.width) {
        if (col.isTraceCol) {
          const raw = store.getValue(rowIdx, col.index);
          const tid =
            raw !== null && raw !== undefined && String(raw) !== '' && String(raw) !== '—'
              ? String(raw)
              : null;
          return { rowIdx, col, traceId: tid };
        }
        return { rowIdx, col, traceId: null };
      }
    }

    return { rowIdx, col: null, traceId: null };
  };

  const handleCanvasMouseMove = (e: React.MouseEvent<HTMLCanvasElement>) => {
    const hit = hitTestCanvas(e.clientX, e.clientY);
    const prev = hoverStateRef.current;
    const colIdx = hit.col ? hit.col.index : -1;
    const inTraceAction = Boolean(hit.traceId);
    if (
      prev.rowIdx !== hit.rowIdx ||
      prev.colIdx !== colIdx ||
      prev.inTraceAction !== inTraceAction
    ) {
      hoverStateRef.current = {
        rowIdx: hit.rowIdx,
        colIdx,
        inTraceAction,
      };
      setCursorPointer(hit.rowIdx >= 0);
      schedulePaint();
    }
  };

  const handleCanvasMouseLeave = () => {
    if (hoverStateRef.current.rowIdx !== -1) {
      hoverStateRef.current = { rowIdx: -1, colIdx: -1, inTraceAction: false };
      schedulePaint();
    }
  };

  const handleCanvasClick = (e: React.MouseEvent<HTMLCanvasElement>) => {
    const hit = hitTestCanvas(e.clientX, e.clientY);
    if (hit.rowIdx < 0 || hit.rowIdx >= store.numRows) return;
    if (hit.traceId) {
      onPivotTrace(hit.traceId);
      return;
    }
    onSelectRow(hit.rowIdx);
  };

  // Accessible / Playwright preview of the first 6 visible rows
  const a11yRows = useMemo(() => {
    const count = Math.min(6, Math.max(0, store.numRows - a11yStartRow));
    const list: number[] = [];
    for (let i = 0; i < count; i++) {
      list.push(a11yStartRow + i);
    }
    return list;
  }, [store, a11yStartRow]);

  return (
    <div
      ref={scrollContainerRef}
      data-testid="canvas-event-grid"
      data-row-count={store.numRows}
      data-col-count={store.columns.length}
      onScroll={(e) => {
        const top = e.currentTarget.scrollTop;
        const left = e.currentTarget.scrollLeft;
        scrollPosRef.current = { top, left };
        schedulePaint();
        const nextStart = Math.max(0, Math.floor(top / CANVAS_ROW_HEIGHT));
        if (Math.abs(nextStart - a11yStartRow) >= 3 || (nextStart === 0 && a11yStartRow !== 0)) {
          setA11yStartRow(nextStart);
        }
      }}
      className="flex-1 overflow-auto relative bg-[#0f0f12]"
    >
      {/* Sticky Physical Column Header Bar */}
      <div
        style={{ width: totalGridWidth, height: HEADER_HEIGHT }}
        className="sticky top-0 z-20 flex items-center bg-[#131317] border-b border-[#22222a] text-[11px] font-mono text-[#a0a0ab] select-none"
      >
        {layout.hasTraceGutter && (
          <div
            style={{ width: TRACE_GUTTER_WIDTH }}
            className="h-full shrink-0 px-1.5 flex items-center justify-center border-r border-[#1e1e24] text-[10px] text-[#666672]"
          >
            trc
          </div>
        )}
        {layout.cols.map((col) => {
          const badge = col.badgeInfo.badge;
          const badgeTone =
            col.badgeInfo.tier === 'pk'
              ? 'text-[#34d399] bg-[#11221c] border-[#1f4234]'
              : col.badgeInfo.tier === 'lowcard'
                ? 'text-[#93c5fd] bg-[#131b29] border-[#22324d]'
                : col.badgeInfo.tier === 'json'
                  ? 'text-[#e5a93c] bg-[#211b11] border-[#45351a]'
                  : col.badgeInfo.tier === 'partition'
                    ? 'text-[#c4b5fd] bg-[#1b1729] border-[#352c52]'
                    : '';

          return (
            <div
              key={col.info.name}
              style={{ width: col.width }}
              title={`${col.info.name} (${col.info.chType})`}
              className={`h-full shrink-0 px-2.5 flex items-center gap-1.5 border-r border-[#1e1e24] truncate ${
                col.info.isNumeric ? 'justify-end' : 'justify-between'
              }`}
            >
              <span className="text-[#d4d4dc] font-medium truncate">{col.info.name}</span>
              {badge ? (
                <span
                  className={`px-1 py-[0.5px] rounded-[2px] border text-[9.5px] leading-tight shrink-0 ${badgeTone}`}
                >
                  {badge}
                </span>
              ) : (
                <span className="text-[9.5px] text-[#585864] shrink-0">{col.shortType}</span>
              )}
            </div>
          );
        })}
      </div>

      {/* Screen-Reader & Playwright Deterministic Accessible Row Mirror (first visible rows) */}
      <div data-testid="canvas-a11y-rows" role="rowgroup" className="sr-only">
        {a11yRows.map((rIdx) => {
          const traceVal =
            layout.primaryTraceColIdx !== -1
              ? String(store.getValue(rIdx, layout.primaryTraceColIdx) || '')
              : '';
          return (
            <div
              key={rIdx}
              role="row"
              tabIndex={0}
              data-testid={`canvas-a11y-row-${rIdx}`}
              data-row-index={rIdx}
              onClick={() => onSelectRow(rIdx)}
              onKeyDown={(e) => {
                if (e.key === 'Enter' || e.key === ' ') {
                  e.preventDefault();
                  onSelectRow(rIdx);
                }
              }}
            >
              {traceVal && (
                <button
                  type="button"
                  data-testid={`canvas-a11y-trace-${rIdx}`}
                  onClick={(e) => {
                    e.stopPropagation();
                    onPivotTrace(traceVal);
                  }}
                >
                  Trace {traceVal}
                </button>
              )}
              {layout.cols.map((col) => (
                <span
                  key={col.info.name}
                  role="gridcell"
                  data-col={col.info.name}
                  onClick={
                    col.isTraceCol
                      ? (e) => {
                          const cellVal = formatCellForDisplay(rIdx, col);
                          if (cellVal && cellVal !== '—') {
                            e.stopPropagation();
                            onPivotTrace(cellVal);
                          }
                        }
                      : undefined
                  }
                >
                  {formatCellForDisplay(rIdx, col)}{' '}
                </span>
              ))}
            </div>
          );
        })}
      </div>

      {/* Virtual Scroll Height Spacer + Sticky Viewport-Sized Retina Canvas */}
      <div
        style={{
          width: totalGridWidth,
          height: totalBodyHeight,
          position: 'relative',
        }}
      >
        <div
          style={{
            position: 'sticky',
            top: HEADER_HEIGHT,
            left: 0,
            width: canvasCssWidth,
            height: canvasCssHeight,
            overflow: 'hidden',
          }}
        >
          <canvas
            ref={canvasRef}
            onMouseMove={handleCanvasMouseMove}
            onMouseLeave={handleCanvasMouseLeave}
            onClick={handleCanvasClick}
            style={{
              width: canvasCssWidth,
              height: canvasCssHeight,
              display: 'block',
              cursor: cursorPointer ? 'pointer' : 'default',
            }}
          />
        </div>
      </div>
    </div>
  );
};
