import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  ArrowUpRight,
  BookmarkPlus,
  Copy,
  Download,
  GitCompare,
  Play,
  Plus,
  Square,
  X,
} from 'lucide-react';
import {
  DatasetLens,
  ExecutionEvent,
  HistogramRow,
  LensTimeBounds,
  PatternClusterResult,
  PreflightReport,
  QueryMode,
  SavedView,
  SimGovernanceProfile,
} from '../types/api';
import { api } from '../lib/api';
import {
  appendPipedFilter,
  ArrowColumnInfo,
  ArrowColumnStore,
  ColumnFacetSummary,
  formatBytes,
  triggerBrowserDownload,
} from '../lib/arrowClient';
import { HistogramChart } from './HistogramChart';
import { AggregationChart } from './AggregationChart';
import { PatternsTable } from './PatternsTable';
import { SelectMenu } from './ui/SelectMenu';
import { GranuleTape } from './ui/GranuleTape';
import { QueryEditor } from './ui/QueryEditor';

interface ExplorerViewProps {
  lenses: DatasetLens[];
  activeLensId: string;
  onSelectLens: (id: string) => void;
  savedViews: SavedView[];
  onRefreshViews: () => Promise<void>;
  externalQueryPatch: { lensId: string; query: string; nonce: number } | null;
  governance: SimGovernanceProfile;
  onPivotTrace: (traceId: string) => void;
  onPivotBubbleUp: (lensId: string, predicate: string) => void;
  onToast: (msg: string) => void;
}

const ROW_HEIGHT = 31;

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

export const ExplorerView: React.FC<ExplorerViewProps> = ({
  lenses,
  activeLensId,
  onSelectLens,
  savedViews,
  onRefreshViews,
  externalQueryPatch,
  governance,
  onPivotTrace,
  onPivotBubbleUp,
  onToast,
}) => {
  const activeLens = useMemo(
    () => lenses.find((l) => l.id === activeLensId) || lenses[0] || null,
    [lenses, activeLensId],
  );

  const [queryMode, setQueryMode] = useState<QueryMode>('piped');
  const [queryText, setQueryText] = useState<string>('');
  const [lookback, setLookback] = useState<string>('6h');
  const [customWindow, setCustomWindow] = useState<{ start: string; end: string } | null>(null);

  const [preflight, setPreflight] = useState<PreflightReport | null>(null);
  const [preflightError, setPreflightError] = useState<string | null>(null);
  const [showCompiledSQL, setShowCompiledSQL] = useState<boolean>(false);

  const [arrowStore, setArrowStore] = useState<ArrowColumnStore | null>(null);
  const [arrowBytes, setArrowBytes] = useState<number>(0);
  const [execElapsedMs, setExecElapsedMs] = useState<number>(0);
  const [liveProgress, setLiveProgress] = useState<ExecutionEvent | null>(null);
  const [isExecuting, setIsExecuting] = useState<boolean>(false);
  const [execError, setExecError] = useState<string | null>(null);
  const [activeQueryId, setActiveQueryId] = useState<string | null>(null);

  const [histogramRows, setHistogramRows] = useState<HistogramRow[]>([]);
  const [selectedRowIdx, setSelectedRowIdx] = useState<number | null>(null);
  const [scrollTop, setScrollTop] = useState<number>(0);
  const [showFacets, setShowFacets] = useState<boolean>(true);
  const [surfaceView, setSurfaceView] = useState<'rows' | 'patterns'>('rows');
  const [patternsResult, setPatternsResult] = useState<PatternClusterResult | null>(null);
  const [loadingPatterns, setLoadingPatterns] = useState<boolean>(false);
  const [emptyBounds, setEmptyBounds] = useState<LensTimeBounds | null>(null);

  const [addingFilter, setAddingFilter] = useState<boolean>(false);
  const [newFilterField, setNewFilterField] = useState<string>('');
  const [newFilterOp, setNewFilterOp] = useState<string>('==');
  const [newFilterVal, setNewFilterVal] = useState<string>('');

  const [savingView, setSavingView] = useState<boolean>(false);
  const [newViewTitle, setNewViewTitle] = useState<string>('');

  // Prevents lens-change effect from clobbering an explicit cross-lens SavedView or CommandPalette load
  const pendingCrossLensRef = useRef<string | null>(null);

  const abortRef = useRef<AbortController | null>(null);
  const gridViewportRef = useRef<HTMLDivElement | null>(null);
  const [viewportHeight, setViewportHeight] = useState<number>(460);

  // Initialize default query when lens changes manually
  useEffect(() => {
    if (!activeLens) return;
    if (pendingCrossLensRef.current === activeLens.id) {
      pendingCrossLensRef.current = null;
      return;
    }
    if (externalQueryPatch && externalQueryPatch.lensId === activeLens.id) return;
    const def = activeLens.default_query || `${activeLens.table}\n| limit 200`;
    setQueryMode('piped');
    setQueryText(def);
    setSelectedRowIdx(null);
    setCustomWindow(null);
  }, [activeLens?.id]);

  // Apply external query patches (from CommandPalette, Runbook, or Cohort Diff)
  useEffect(() => {
    if (!externalQueryPatch) return;
    if (externalQueryPatch.lensId && externalQueryPatch.lensId !== activeLensId) {
      pendingCrossLensRef.current = externalQueryPatch.lensId;
      onSelectLens(externalQueryPatch.lensId);
    }
    setQueryMode('piped');
    setQueryText(externalQueryPatch.query);
    setSelectedRowIdx(null);
  }, [externalQueryPatch]);

  useEffect(() => {
    const el = gridViewportRef.current;
    if (!el) return;
    const ro = new ResizeObserver(() => {
      if (gridViewportRef.current) {
        setViewportHeight(Math.max(gridViewportRef.current.clientHeight, 240));
      }
    });
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  // Keyboard ArrowUp / ArrowDown row stepping when a record is open in the inspector
  useEffect(() => {
    if (selectedRowIdx === null || !arrowStore) return;
    const onKey = (e: KeyboardEvent) => {
      const tag = (e.target as HTMLElement)?.tagName;
      if (tag === 'INPUT' || tag === 'TEXTAREA') return;
      if (e.key === 'ArrowDown') {
        e.preventDefault();
        setSelectedRowIdx((prev) => {
          const next = Math.min((prev ?? 0) + 1, arrowStore.numRows - 1);
          ensureRowVisible(next);
          return next;
        });
      } else if (e.key === 'ArrowUp') {
        e.preventDefault();
        setSelectedRowIdx((prev) => {
          const next = Math.max((prev ?? 0) - 1, 0);
          ensureRowVisible(next);
          return next;
        });
      } else if (e.key === 'Escape') {
        setSelectedRowIdx(null);
      }
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [selectedRowIdx, arrowStore]);

  const ensureRowVisible = (rowIdx: number) => {
    const vp = gridViewportRef.current;
    if (!vp) return;
    const rowTop = rowIdx * ROW_HEIGHT;
    const rowBottom = rowTop + ROW_HEIGHT + 34;
    if (rowTop < vp.scrollTop) {
      vp.scrollTop = rowTop;
    } else if (rowBottom > vp.scrollTop + vp.clientHeight) {
      vp.scrollTop = rowBottom - vp.clientHeight;
    }
  };

  // Debounced Pre-Flight EXPLAIN indexes = 1 analysis
  useEffect(() => {
    if (!activeLens || !queryText.trim()) return;
    const ac = new AbortController();
    const timer = setTimeout(() => {
      api
        .preflightQuery(
          {
            dataset_id: activeLens.id,
            mode: queryMode,
            query: queryText,
            lookback,
            start_time: customWindow?.start,
            end_time: customWindow?.end,
            limit: 500,
          },
          governance,
          ac.signal,
        )
        .then((rep) => {
          setPreflight(rep);
          setPreflightError(null);
        })
        .catch((err) => {
          if (err.name === 'AbortError') return;
          setPreflightError(err.message);
        });
    }, 150);

    return () => {
      clearTimeout(timer);
      ac.abort();
    };
  }, [activeLens?.id, queryMode, queryText, lookback, customWindow, governance]);

  const executeQuery = useCallback(
    async (overrideText?: string, overrideMode?: QueryMode, overrideDatasetId?: string, overrideLookback?: string) => {
      const targetDatasetId = overrideDatasetId || activeLens?.id;
      if (!targetDatasetId) return;
      const q = overrideText ?? queryText;
      const m = overrideMode ?? queryMode;
      const lb = overrideLookback ?? lookback;
      if (!q.trim()) return;

      abortRef.current?.abort();
      const ac = new AbortController();
      abortRef.current = ac;

      const qid = `grn_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`;
      setActiveQueryId(qid);
      setIsExecuting(true);
      setExecError(null);
      setLiveProgress(null);

      try {
        const [arrowRes, histRes] = await Promise.all([
          api.executeArrowQuery(
            {
              query_id: qid,
              dataset_id: targetDatasetId,
              mode: m,
              query: q,
              lookback: lb,
              start_time: customWindow?.start,
              end_time: customWindow?.end,
              limit: 500,
            },
            governance,
            (ev) => setLiveProgress(ev),
            ac.signal,
          ),
          m === 'piped'
            ? api
                .fetchHistogram(
                  {
                    dataset_id: targetDatasetId,
                    mode: m,
                    query: q,
                    lookback: lb,
                    start_time: customWindow?.start,
                    end_time: customWindow?.end,
                  },
                  governance,
                  ac.signal,
                )
                .catch(() => ({ sql: '', rows: [] as HistogramRow[] }))
            : Promise.resolve({ sql: '', rows: [] as HistogramRow[] }),
        ]);

        setArrowStore(arrowRes.store);
        setArrowBytes(arrowRes.byteLength);
        setExecElapsedMs(arrowRes.elapsedMs);
        setHistogramRows(histRes.rows || []);
        setScrollTop(0);
        if (gridViewportRef.current) gridViewportRef.current.scrollTop = 0;

        // If 0 rows matched active window, probe table min/max timestamps so user can jump to historical data in 1 click
        if (arrowRes.store.numRows === 0) {
          api
            .getLensTimeBounds(targetDatasetId)
            .then((tb) => setEmptyBounds(tb.total_rows > 0 ? tb : null))
            .catch(() => setEmptyBounds(null));
        } else {
          setEmptyBounds(null);
        }
      } catch (err: unknown) {
        if (err instanceof Error && err.name === 'AbortError') return;
        setExecError(err instanceof Error ? err.message : String(err));
      } finally {
        setIsExecuting(false);
        setActiveQueryId(null);
      }
    },
    [activeLens?.id, queryText, queryMode, lookback, customWindow, governance],
  );

  const autoRunKey = `${activeLens?.id || ''}::${lookback}::${customWindow?.start || ''}::${governance.id}::${externalQueryPatch?.nonce || 0}`;
  const lastAutoRunRef = useRef<string>('');
  useEffect(() => {
    if (!activeLens || !queryText.trim()) return;
    if (lastAutoRunRef.current === autoRunKey) return;
    lastAutoRunRef.current = autoRunKey;
    executeQuery(queryText, queryMode, activeLens.id, lookback);
  }, [autoRunKey, queryText, queryMode, activeLens, lookback, executeQuery]);

  // Fetch vectorized pattern signatures whenever user activates Patterns tab
  useEffect(() => {
    if (surfaceView !== 'patterns' || !activeLens) return;
    const ac = new AbortController();
    setLoadingPatterns(true);
    api
      .fetchPatterns(
        {
          dataset_id: activeLens.id,
          query: queryMode === 'piped' ? queryText : activeLens.table,
          lookback,
          start_time: customWindow?.start,
          end_time: customWindow?.end,
          limit: 35,
        },
        governance,
        ac.signal,
      )
      .then((res) => setPatternsResult(res))
      .catch((err) => {
        if (err.name !== 'AbortError') onToast(err.message);
      })
      .finally(() => setLoadingPatterns(false));
    return () => ac.abort();
  }, [surfaceView, activeLens?.id, queryText, queryMode, lookback, customWindow, governance]);

  const facets: ColumnFacetSummary[] = useMemo(() => {
    if (!arrowStore || !activeLens) return [];
    const candidates =
      activeLens.suggestions?.map((s) => ({ field: s.field, badge: s.badge })) ||
      arrowStore.columns.map((c) => ({ field: c.name, badge: 'COL' }));
    return arrowStore.computeFacets(candidates);
  }, [arrowStore, activeLens]);

  const columnMaxima = useMemo(() => {
    const maxima = new Map<number, number>();
    if (!arrowStore || arrowStore.numRows === 0) return maxima;
    const sample = Math.min(arrowStore.numRows, 1000);
    arrowStore.columns.forEach((col, cIdx) => {
      if (!col.isNumeric) return;
      let max = 0;
      for (let r = 0; r < sample; r++) {
        const v = Number(arrowStore.getValue(r, cIdx) || 0);
        if (v > max) max = v;
      }
      if (max > 0) maxima.set(cIdx, max);
    });
    return maxima;
  }, [arrowStore]);

  const handleApplyFacetFilter = (field: string, op: '==' | '!=', val: string) => {
    if (queryMode !== 'piped') {
      onToast('Switch to Piped mode to append filter clauses');
      return;
    }
    const next = appendPipedFilter(queryText, field, op, val);
    setQueryText(next);
    executeQuery(next, 'piped');
  };

  // Lossless server-backed AST chip removal (handles `in (...)`, compound `and`, single/double quotes)
  const handleRemoveChip = async (chipId: string) => {
    try {
      const res = await api.mutateQuery(queryText, chipId);
      setQueryText(res.query);
      executeQuery(res.query, 'piped');
    } catch (err: unknown) {
      onToast(err instanceof Error ? err.message : 'Failed to update AST filter');
    }
  };

  const handleOneClickPKFix = () => {
    if (!preflight?.suggested_piped_patch) return;
    const pkCol = preflight.suggested_piped_patch;
    const facetMatch = facets.find((f) => f.field === pkCol);
    const sampleVal =
      facetMatch?.buckets[0]?.value ||
      (pkCol === 'account_tier' ? 'principal' : pkCol === 'service' ? 'rail-gateway' : '');
    const next = appendPipedFilter(queryText, pkCol, '==', sampleVal);
    setQueryMode('piped');
    setQueryText(next);
    executeQuery(next, 'piped');
    onToast(`Constrained leading sorting key: ${pkCol} == "${sampleVal}"`);
  };

  // Race-free cross-lens Saved Query loader
  const handleLoadView = (viewId: string) => {
    const view = savedViews.find((v) => v.id === viewId);
    if (!view) return;
    const targetLensId = view.dataset_id || activeLens?.id || '';
    const targetMode = view.query_mode || 'piped';
    const targetLookback = view.time_range || lookback;

    if (targetLensId && targetLensId !== activeLens?.id) {
      pendingCrossLensRef.current = targetLensId;
      onSelectLens(targetLensId);
    }
    setQueryMode(targetMode);
    setQueryText(view.query_text);
    setLookback(targetLookback);
    setCustomWindow(null);
    setSelectedRowIdx(null);
    lastAutoRunRef.current = `${targetLensId}::${targetLookback}::::${governance.id}::${externalQueryPatch?.nonce || 0}`;
    executeQuery(view.query_text, targetMode, targetLensId, targetLookback);
  };

  const handleSaveCurrentView = async () => {
    if (!activeLens || !newViewTitle.trim()) return;
    try {
      await api.upsertView({
        name: newViewTitle.trim(),
        dataset_id: activeLens.id,
        query_mode: queryMode,
        query_text: queryText,
        time_range: lookback,
      });
      await onRefreshViews();
      setSavingView(false);
      setNewViewTitle('');
      onToast(`Saved query "${newViewTitle.trim()}"`);
    } catch (err: unknown) {
      onToast(err instanceof Error ? err.message : 'Failed to save query');
    }
  };

  const handleDrillFromAggregation = (field: string, value: string) => {
    if (!activeLens) return;
    // Strip `| summarize ...` stage to drill straight into underlying raw rows for that group!
    const baseLines = queryText
      .split('\n')
      .filter((l) => {
        const tl = l.trim().toLowerCase();
        return !tl.startsWith('| summarize ') && !tl.startsWith('| stats ') && !tl.startsWith('| sort ');
      });
    const next = appendPipedFilter(baseLines.join('\n'), field, '==', value);
    setQueryMode('piped');
    setQueryText(next);
    executeQuery(next, 'piped');
    onToast(`Drilled into ${field} == "${value}"`);
  };

  const handleExport = (fmt: string) => {
    if (!arrowStore || arrowStore.numRows === 0) return;
    const baseName = `${activeLens?.table || 'granule'}_${new Date().toISOString().slice(0, 19).replace(/[:T]/g, '-')}`;
    if (fmt === 'csv') {
      triggerBrowserDownload([arrowStore.toCSV()], 'text/csv;charset=utf-8', `${baseName}.csv`);
      onToast(`Exported ${arrowStore.numRows.toLocaleString()} rows as CSV`);
    } else if (fmt === 'ndjson') {
      triggerBrowserDownload([arrowStore.toNDJSON()], 'application/x-ndjson', `${baseName}.jsonl`);
      onToast(`Exported ${arrowStore.numRows.toLocaleString()} rows as NDJSON`);
    } else if (fmt === 'arrow') {
      triggerBrowserDownload([arrowStore.rawIPC], 'application/vnd.apache.arrow.stream', `${baseName}.arrow`);
      onToast(`Downloaded raw Apache Arrow IPC stream (${formatBytes(arrowBytes)})`);
    }
  };

  const totalRows = arrowStore?.numRows || 0;
  const startRow = Math.max(0, Math.floor(scrollTop / ROW_HEIGHT) - 8);
  const visibleCount = Math.ceil(viewportHeight / ROW_HEIGHT) + 16;
  const endRow = Math.min(totalRows, startRow + visibleCount);

  const traceColIdx = useMemo(() => {
    if (!arrowStore || !activeLens?.fields.trace_id) return -1;
    return arrowStore.columns.findIndex((c) => c.name === activeLens.fields.trace_id);
  }, [arrowStore, activeLens]);

  const severityColIdx = useMemo(() => {
    if (!arrowStore || !activeLens?.fields.severity) return -1;
    return arrowStore.columns.findIndex((c) => c.name === activeLens.fields.severity);
  }, [arrowStore, activeLens]);

  const selectedRowObj = useMemo(() => {
    if (selectedRowIdx === null || !arrowStore || selectedRowIdx >= arrowStore.numRows) return null;
    return arrowStore.getRowObject(selectedRowIdx);
  }, [selectedRowIdx, arrowStore]);

  const colWidthClass = (col: ArrowColumnInfo): string => {
    if (col.name === 'message' || col.name === 'Body' || col.name === 'query') return 'w-[420px]';
    if (col.isJSON) return 'w-72';
    if (col.isTimestamp) return 'w-48';
    if (col.isNumeric) return 'w-32 text-right';
    return 'w-40';
  };

  return (
    <div className="flex flex-col h-full bg-[#0f0f12] overflow-hidden">
      {/* 1. Flush Workbench Context Header */}
      <div className="h-10 shrink-0 px-3 border-b border-[#202026] bg-[#111115] flex items-center justify-between gap-2">
        <div className="flex items-center gap-2 min-w-0">
          <SelectMenu
            compact
            value={activeLens?.id || ''}
            onChange={onSelectLens}
            widthClass="w-80"
            options={lenses.map((l) => ({
              value: l.id,
              label: `${l.database}.${l.table}`,
              meta: l.kind,
              description: l.description,
            }))}
          />

          {activeLens?.physical?.sorting_key && (
            <span className="hidden 2xl:inline-flex items-center gap-1.5 text-[11px] font-mono text-[#787884] truncate">
              <span className="text-[#52525e]">order</span>
              <span className="text-[#a0a0ab]">({activeLens.physical.sorting_key})</span>
            </span>
          )}

          <div className="h-3.5 w-[1px] bg-[#24242c] mx-0.5 hidden sm:block" />

          <SelectMenu
            compact
            value=""
            placeholder="Saved queries"
            onChange={handleLoadView}
            widthClass="w-88"
            options={savedViews.map((v) => ({
              value: v.id,
              label: v.name,
              meta: v.time_range,
              description: v.description,
            }))}
          />

          {!savingView ? (
            <button
              type="button"
              onClick={() => setSavingView(true)}
              title="Save current query to SQLite ControlStore"
              className="inline-flex items-center gap-1 px-2 py-1 rounded bg-[#151519] hover:bg-[#1d1d24] border border-[#25252d] text-[11px] text-[#a0a0ab] hover:text-white cursor-pointer"
            >
              <BookmarkPlus className="w-3.5 h-3.5" />
              <span className="hidden lg:inline">Save</span>
            </button>
          ) : (
            <div className="inline-flex items-center gap-1 bg-[#16161b] border border-[#3a3a46] rounded px-2 py-0.5">
              <input
                type="text"
                autoFocus
                value={newViewTitle}
                onChange={(e) => setNewViewTitle(e.target.value)}
                placeholder="Query title..."
                onKeyDown={(e) => {
                  if (e.key === 'Enter') handleSaveCurrentView();
                  else if (e.key === 'Escape') setSavingView(false);
                }}
                className="bg-transparent text-xs text-white w-36 focus:outline-none"
              />
              <button
                type="button"
                onClick={handleSaveCurrentView}
                className="text-[11px] px-1.5 py-0.5 rounded bg-[#e5a93c] text-black font-semibold cursor-pointer"
              >
                save
              </button>
              <button
                type="button"
                onClick={() => setSavingView(false)}
                className="text-[#71717a] hover:text-white cursor-pointer"
              >
                <X className="w-3 h-3" />
              </button>
            </div>
          )}
        </div>

        <div className="flex items-center gap-2 shrink-0">
          {activeLens && activeLens.capabilities.includes('bubbleup') && (
            <button
              type="button"
              onClick={() => {
                const pred =
                  activeLens.table === 'settlement_ledger'
                    ? 'settlement_status == "rail_timeout"'
                    : activeLens.kind === 'logs'
                      ? 'level == "ERROR"'
                      : 'duration_ms >= 800';
                onPivotBubbleUp(activeLens.id, pred);
              }}
              className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded bg-[#17171c] hover:bg-[#202027] border border-[#282830] text-[#d4d4dc] text-[11.5px] font-medium transition cursor-pointer"
            >
              <GitCompare className="w-3.5 h-3.5 text-[#e5a93c]" />
              Diff cohort
            </button>
          )}

          {customWindow ? (
            <div className="inline-flex items-center gap-1.5 px-2 py-1 rounded bg-[#1d1912] border border-[#4a391b] text-[#e5a93c] text-[11px] font-mono">
              <span>
                {customWindow.start.slice(11, 19)}–{customWindow.end.slice(11, 19)}Z
              </span>
              <button
                type="button"
                onClick={() => setCustomWindow(null)}
                className="hover:text-white cursor-pointer"
              >
                <X className="w-3 h-3" />
              </button>
            </div>
          ) : (
            <div className="inline-flex rounded bg-[#151519] border border-[#25252d] p-0.5">
              {['15m', '1h', '6h', '24h', '7d'].map((w) => (
                <button
                  key={w}
                  type="button"
                  onClick={() => setLookback(w)}
                  className={`px-2 py-0.5 text-[11px] font-mono rounded-sm transition cursor-pointer ${
                    lookback === w
                      ? 'bg-[#26262f] text-white font-medium'
                      : 'text-[#787884] hover:text-[#c8c8d0]'
                  }`}
                >
                  {w}
                </button>
              ))}
            </div>
          )}
        </div>
      </div>

      {/* 2. Flush Bi-Directional Query & AST Bar */}
      <div className="border-b border-[#202026] bg-[#0d0d10] shrink-0">
        <div className="px-3 py-1.5 border-b border-[#1b1b21] flex items-center justify-between gap-2">
          <div className="flex items-center gap-1.5 flex-wrap min-w-0">
            <span className="micro-label mr-1">filters</span>
            {preflight?.chips && preflight.chips.length > 0 ? (
              preflight.chips.map((chip) => {
                const sugg = activeLens?.suggestions?.find((s) => s.field === chip.field);
                const isPK = sugg?.index_tier === 'pk_prefix' || sugg?.index_tier === 'sorting_key';
                return (
                  <span
                    key={chip.id}
                    className="inline-flex items-center gap-1.5 px-2 py-0.5 rounded bg-[#16161b] border border-[#272730] text-[11.5px] font-mono"
                  >
                    <span
                      className="w-1.5 h-1.5 rounded-full shrink-0"
                      style={{ backgroundColor: isPK ? '#34d399' : '#71717a' }}
                      title={isPK ? `Indexed (${sugg?.badge})` : 'Column / path filter'}
                    />
                    <span className="text-[#c8c8d0]">{chip.field}</span>
                    <span className="text-[#666672]">{chip.op}</span>
                    {chip.value && <span className="text-[#e5a93c]">{chip.value}</span>}
                    {queryMode === 'piped' && (
                      <button
                        type="button"
                        onClick={() => handleRemoveChip(chip.id)}
                        className="text-[#666672] hover:text-[#ef6461] ml-0.5 cursor-pointer"
                        title="Remove predicate from AST"
                      >
                        <X className="w-3 h-3" />
                      </button>
                    )}
                  </span>
                );
              })
            ) : (
              <span className="text-[11px] font-mono text-[#585864]">unfiltered window</span>
            )}

            {queryMode === 'piped' && !addingFilter && (
              <button
                type="button"
                onClick={() => {
                  setNewFilterField(activeLens?.suggestions?.[0]?.field || '');
                  setNewFilterVal('');
                  setAddingFilter(true);
                }}
                className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded text-[11px] text-[#8a8a96] hover:text-white hover:bg-[#19191f] transition cursor-pointer"
              >
                <Plus className="w-3 h-3" />
                filter
              </button>
            )}

            {addingFilter && (
              <div className="inline-flex items-center gap-1.5 bg-[#16161b] border border-[#3a3a46] rounded px-2 py-0.5">
                <SelectMenu
                  compact
                  value={newFilterField}
                  onChange={setNewFilterField}
                  widthClass="w-56"
                  options={(activeLens?.suggestions || []).map((s) => ({
                    value: s.field,
                    label: s.field,
                    meta: s.badge,
                  }))}
                />
                <SelectMenu
                  compact
                  value={newFilterOp}
                  onChange={setNewFilterOp}
                  widthClass="w-32"
                  options={['==', '!=', '>=', '<=', '>', '<', 'contains', 'is not null'].map((op) => ({
                    value: op,
                    label: op,
                  }))}
                />
                {newFilterOp !== 'is null' && newFilterOp !== 'is not null' && (
                  <input
                    type="text"
                    value={newFilterVal}
                    onChange={(e) => setNewFilterVal(e.target.value)}
                    placeholder="value"
                    autoFocus
                    className="bg-[#0e0e11] border border-[#272730] text-xs font-mono text-[#ededf0] px-2 py-0.5 rounded w-28 focus:outline-none focus:border-[#e5a93c]"
                    onKeyDown={(e) => {
                      if (e.key === 'Enter' && newFilterField && newFilterVal) {
                        const next = appendPipedFilter(queryText, newFilterField, newFilterOp, newFilterVal);
                        setQueryText(next);
                        setAddingFilter(false);
                        executeQuery(next, 'piped');
                      } else if (e.key === 'Escape') {
                        setAddingFilter(false);
                      }
                    }}
                  />
                )}
                <button
                  type="button"
                  onClick={() => {
                    const needsVal = newFilterOp !== 'is null' && newFilterOp !== 'is not null';
                    if (newFilterField && (!needsVal || newFilterVal)) {
                      const next = appendPipedFilter(queryText, newFilterField, newFilterOp, newFilterVal);
                      setQueryText(next);
                      setAddingFilter(false);
                      executeQuery(next, 'piped');
                    }
                  }}
                  className="text-[11px] px-2 py-0.5 bg-[#e5a93c] text-[#0a0a0c] font-semibold rounded cursor-pointer"
                >
                  add
                </button>
                <button
                  type="button"
                  onClick={() => setAddingFilter(false)}
                  className="text-[#71717a] hover:text-white cursor-pointer"
                >
                  <X className="w-3 h-3" />
                </button>
              </div>
            )}
          </div>

          <div className="flex items-center gap-2 shrink-0">
            <div className="inline-flex rounded bg-[#141418] border border-[#24242c] p-0.5 text-[11px] font-mono">
              <button
                type="button"
                onClick={() => setQueryMode('piped')}
                className={`px-2 py-0.5 rounded-sm cursor-pointer ${
                  queryMode === 'piped' ? 'bg-[#24242d] text-white' : 'text-[#787884] hover:text-[#c8c8d0]'
                }`}
              >
                Piped
              </button>
              <button
                type="button"
                onClick={() => {
                  if (queryMode === 'piped' && preflight?.compiled_sql) {
                    setQueryText(preflight.compiled_sql);
                  }
                  setQueryMode('sql');
                }}
                className={`px-2 py-0.5 rounded-sm cursor-pointer ${
                  queryMode === 'sql' ? 'bg-[#24242d] text-white' : 'text-[#787884] hover:text-[#c8c8d0]'
                }`}
              >
                SQL
              </button>
            </div>

            <button
              type="button"
              onClick={() => setShowCompiledSQL((s) => !s)}
              className={`px-2 py-1 rounded text-[11px] font-mono border transition cursor-pointer ${
                showCompiledSQL
                  ? 'bg-[#1e1e26] border-[#383846] text-white'
                  : 'bg-[#141418] border-[#24242c] text-[#8a8a96] hover:text-white'
              }`}
            >
              Compiled SQL
            </button>

            {isExecuting ? (
              <button
                type="button"
                onClick={() => {
                  if (activeQueryId) api.killQuery(activeQueryId).catch(() => {});
                  abortRef.current?.abort();
                  setIsExecuting(false);
                  onToast('Query cancelled');
                }}
                className="inline-flex items-center gap-1.5 px-3 py-1 rounded bg-[#2c1618] border border-[#5c262a] text-[#f28b82] text-xs font-medium cursor-pointer"
              >
                <Square className="w-3 h-3 fill-current" />
                Stop
              </button>
            ) : (
              <button
                type="button"
                onClick={() => executeQuery()}
                className="inline-flex items-center gap-1.5 px-3 py-1 rounded bg-[#e5a93c] hover:bg-[#f0b84d] text-[#0a0a0c] text-xs font-semibold transition cursor-pointer"
              >
                <Play className="w-3 h-3 fill-current" />
                Run
                <span className="text-[10px] font-mono opacity-75 ml-0.5">⌘↵</span>
              </button>
            )}
          </div>
        </div>

        {/* Guttered Zero-Drift Syntax Editor + Optional Compiled SQL Split */}
        <div className="grid grid-cols-1 lg:grid-cols-12">
          <div className={showCompiledSQL ? 'lg:col-span-7 border-r border-[#202026]' : 'lg:col-span-12'}>
            <QueryEditor
              value={queryText}
              onChange={setQueryText}
              onExecute={() => executeQuery()}
              placeholder="settlement_ledger | where account_tier == 'principal' | limit 250"
            />

            {activeLens?.suggestions && activeLens.suggestions.length > 0 && (
              <div className="px-3 py-1 bg-[#0d0d10] border-t border-[#18181e] flex items-center gap-2 overflow-x-auto">
                <span className="micro-label shrink-0">keys</span>
                {activeLens.suggestions.slice(0, 8).map((s) => {
                  const isPK = s.index_tier === 'pk_prefix' || s.index_tier === 'sorting_key';
                  return (
                    <button
                      key={s.field}
                      type="button"
                      onClick={() =>
                        setQueryText((prev) => `${prev}${prev.endsWith(' ') ? '' : ' '}${s.field}`)
                      }
                      className="inline-flex items-center gap-1 text-[11px] font-mono text-[#8a8a96] hover:text-[#ededf0] shrink-0 cursor-pointer"
                      title={`${s.field} (${s.physical_type})`}
                    >
                      <span className={isPK ? 'text-[#34d399]' : 'text-[#585864]'}>
                        {s.badge.toLowerCase()}
                      </span>
                      <span>{s.field}</span>
                    </button>
                  );
                })}
              </div>
            )}
          </div>

          {showCompiledSQL && (
            <div className="lg:col-span-5 bg-[#09090b] p-2.5 flex flex-col justify-between">
              <div className="flex items-center justify-between mb-1">
                <span className="micro-label">clickhouse target sql</span>
                <button
                  type="button"
                  onClick={() => {
                    if (preflight?.compiled_sql) {
                      navigator.clipboard.writeText(preflight.compiled_sql);
                      onToast('Copied target ClickHouse SQL');
                    }
                  }}
                  className="inline-flex items-center gap-1 text-[11px] font-mono text-[#787884] hover:text-white cursor-pointer"
                >
                  <Copy className="w-3 h-3" />
                  copy
                </button>
              </div>
              <pre className="text-[11px] font-mono text-[#c8c8d0] overflow-auto max-h-36 leading-relaxed">
                {preflight?.compiled_sql || '-- compiling...'}
              </pre>
            </div>
          )}
        </div>

        {/* Physical 32-Slot MergeTree Granule Register Strip */}
        <GranuleTape
          preflight={preflight}
          error={preflightError}
          onApplyFix={
            preflight?.suggested_piped_patch && queryMode === 'piped'
              ? handleOneClickPKFix
              : undefined
          }
        />
      </div>

      {/* 3. Adaptive Visualization Strip: Event Histogram OR OLAP Summarize Chart */}
      {preflight?.has_aggregation ? (
        <AggregationChart store={arrowStore} onDrillGroup={handleDrillFromAggregation} />
      ) : (
        (queryMode === 'piped' || histogramRows.length > 0) && (
          <HistogramChart
            rows={histogramRows}
            onBrushRange={(startISO, endISO) => {
              setCustomWindow({ start: startISO, end: endISO });
            }}
          />
        )
      )}

      {/* 4. Flush 3-Pane Columnar Data Surface */}
      <div className="flex-1 flex min-h-0 overflow-hidden">
        {showFacets && facets.length > 0 && (
          <aside className="hidden md:flex w-56 shrink-0 flex-col border-r border-[#202026] bg-[#0d0d10] overflow-hidden">
            <div className="h-8 px-3 border-b border-[#1c1c22] flex items-center justify-between">
              <span className="micro-label">distributions</span>
              <button
                type="button"
                onClick={() => setShowFacets(false)}
                className="text-[10px] font-mono text-[#666672] hover:text-white cursor-pointer"
              >
                hide
              </button>
            </div>
            <div className="flex-1 overflow-y-auto p-2.5 space-y-3.5">
              {facets.map((facet) => (
                <div key={facet.field} className="space-y-1">
                  <div className="flex items-center justify-between text-[11px] font-mono">
                    <span className="text-[#d4d4dc] font-medium truncate">{facet.field}</span>
                    <span className="text-[9.5px] text-[#666672] lowercase">{facet.badge}</span>
                  </div>
                  <div className="space-y-0.5">
                    {facet.buckets.map((b) => (
                      <div
                        key={b.value}
                        className="group relative rounded-sm px-1.5 py-0.5 text-[11px] font-mono hover:bg-[#19191f] overflow-hidden"
                      >
                        <div
                          className="absolute inset-y-0 left-0 bg-[#1c1c24] pointer-events-none"
                          style={{ width: `${Math.min(b.pct, 100)}%` }}
                        />
                        <div className="relative flex items-center justify-between gap-1">
                          <span className="text-[#b8b8c2] group-hover:text-white truncate" title={b.value}>
                            {b.value}
                          </span>
                          <span className="text-[#666672] group-hover:hidden">{b.pct}%</span>
                          <div className="hidden group-hover:inline-flex items-center gap-1">
                            <button
                              type="button"
                              onClick={() => handleApplyFacetFilter(facet.field, '==', b.value)}
                              className="px-1 rounded bg-[#272730] text-[#ededf0] hover:bg-[#e5a93c] hover:text-black cursor-pointer"
                              title="Include"
                            >
                              +
                            </button>
                            <button
                              type="button"
                              onClick={() => handleApplyFacetFilter(facet.field, '!=', b.value)}
                              className="px-1 rounded bg-[#272730] text-[#a0a0ab] hover:bg-[#ef6461] hover:text-black cursor-pointer"
                              title="Exclude"
                            >
                              −
                            </button>
                          </div>
                        </div>
                      </div>
                    ))}
                  </div>
                </div>
              ))}
            </div>
          </aside>
        )}

        {/* Center: Virtualized Arrow Columnar Grid OR Vectorized Pattern Signatures */}
        <div className="flex-1 flex flex-col min-w-0 bg-[#0f0f12] overflow-hidden">
          <div className="h-8 px-3 border-b border-[#1c1c22] bg-[#111115] flex items-center justify-between text-[11px] font-mono text-[#787884]">
            <div className="flex items-center gap-3">
              {!showFacets && facets.length > 0 && (
                <button
                  type="button"
                  onClick={() => setShowFacets(true)}
                  className="text-[#a0a0ab] hover:text-white underline cursor-pointer"
                >
                  distributions
                </button>
              )}

              {activeLens?.fields.body && !preflight?.has_aggregation && (
                <div className="inline-flex rounded bg-[#16161b] border border-[#26262f] p-0.5 text-[10.5px]">
                  <button
                    type="button"
                    onClick={() => setSurfaceView('rows')}
                    className={`px-2 py-[1px] rounded-sm cursor-pointer ${
                      surfaceView === 'rows' ? 'bg-[#282833] text-white' : 'text-[#787884]'
                    }`}
                  >
                    Rows
                  </button>
                  <button
                    type="button"
                    onClick={() => setSurfaceView('patterns')}
                    className={`px-2 py-[1px] rounded-sm cursor-pointer ${
                      surfaceView === 'patterns' ? 'bg-[#282833] text-white' : 'text-[#787884]'
                    }`}
                  >
                    Patterns
                  </button>
                </div>
              )}

              {surfaceView === 'patterns' && patternsResult ? (
                <span>
                  <strong className="text-[#ededf0] font-medium">
                    {patternsResult.clusters.length}
                  </strong>{' '}
                  signatures across {patternsResult.total_events.toLocaleString()} events ·{' '}
                  {patternsResult.elapsed_ms}ms
                </span>
              ) : (
                <>
                  <span>
                    <strong className="text-[#ededf0] font-medium">{totalRows.toLocaleString()}</strong> rows
                  </span>
                  <span>·</span>
                  <span>arrow {formatBytes(arrowBytes)}</span>
                  {execElapsedMs > 0 && (
                    <>
                      <span>·</span>
                      <span className="text-[#a0a0ab]">{execElapsedMs}ms</span>
                    </>
                  )}
                </>
              )}
              {liveProgress && liveProgress.rows_read > 0 && surfaceView === 'rows' && (
                <span className="hidden lg:inline text-[#666672]">
                  (scanned {liveProgress.rows_read.toLocaleString()} rows)
                </span>
              )}
            </div>

            {totalRows > 0 && (
              <div className="flex items-center gap-2 text-[10.5px]">
                <span className="text-[#52525e] hidden sm:inline">export</span>
                <button
                  type="button"
                  onClick={() => handleExport('csv')}
                  className="text-[#8a8a96] hover:text-white cursor-pointer"
                >
                  csv
                </button>
                <span className="text-[#34343e]">·</span>
                <button
                  type="button"
                  onClick={() => handleExport('ndjson')}
                  className="text-[#8a8a96] hover:text-white cursor-pointer"
                >
                  jsonl
                </button>
                <span className="text-[#34343e]">·</span>
                <button
                  type="button"
                  onClick={() => handleExport('arrow')}
                  className="inline-flex items-center gap-1 text-[#8a8a96] hover:text-[#e5a93c] cursor-pointer"
                >
                  <Download className="w-3 h-3" />
                  .arrow
                </button>
              </div>
            )}
          </div>

          {surfaceView === 'patterns' && !preflight?.has_aggregation ? (
            <PatternsTable
              result={patternsResult}
              loading={loadingPatterns}
              onFilterAnchor={(field, anchor) => {
                const next = appendPipedFilter(queryText, field, 'contains', anchor);
                setSurfaceView('rows');
                setQueryMode('piped');
                setQueryText(next);
                executeQuery(next, 'piped');
              }}
              onPivotTrace={onPivotTrace}
            />
          ) : execError ? (
            <div className="p-4 m-3 rounded bg-[#1b1113] border border-[#3b1d21] text-xs font-mono text-[#f28b82]">
              {execError}
            </div>
          ) : !arrowStore || arrowStore.columns.length === 0 || arrowStore.numRows === 0 ? (
            <div className="flex-1 flex flex-col items-center justify-center gap-2 text-xs font-mono text-[#666672]">
              <span>{isExecuting ? 'streaming arrow batches...' : 'no records in active time window'}</span>
              {!isExecuting && emptyBounds?.max_time && (
                <button
                  type="button"
                  onClick={() => {
                    const maxD = new Date(emptyBounds.max_time!);
                    const endISO = new Date(maxD.getTime() + 60_000).toISOString();
                    const startISO = new Date(maxD.getTime() - 6 * 3600_000).toISOString();
                    setCustomWindow({ start: startISO, end: endISO });
                  }}
                  className="px-3 py-1.5 rounded bg-[#191815] hover:bg-[#e5a93c] hover:text-black border border-[#4a391b] text-[#e5a93c] transition cursor-pointer"
                >
                  Jump to latest table data ({emptyBounds.total_rows.toLocaleString()} rows ending{' '}
                  {emptyBounds.max_time.slice(0, 16).replace('T', ' ')}Z)
                </button>
              )}
            </div>
          ) : (
            <div
              ref={gridViewportRef}
              onScroll={(e) => setScrollTop(e.currentTarget.scrollTop)}
              className="flex-1 overflow-auto relative"
            >
              <div className="sticky top-0 z-10 flex bg-[#131317] border-b border-[#22222a] text-[11px] font-mono text-[#a0a0ab] min-w-max">
                {traceColIdx !== -1 && (
                  <div className="w-14 shrink-0 px-2 py-1.5 border-r border-[#1e1e24] text-[#666672]">
                    trace
                  </div>
                )}
                {arrowStore.columns.map((col) => (
                  <div
                    key={col.name}
                    className={`${colWidthClass(col)} shrink-0 px-2.5 py-1.5 border-r border-[#1e1e24] truncate`}
                    title={`${col.name} (${col.chType})`}
                  >
                    <span className="text-[#d4d4dc] font-medium">{col.name}</span>
                    <span className="ml-1.5 text-[9.5px] text-[#585864]">{shortTypeTag(col.chType)}</span>
                  </div>
                ))}
              </div>

              <div style={{ height: totalRows * ROW_HEIGHT, position: 'relative' }} className="min-w-max">
                {Array.from({ length: Math.max(0, endRow - startRow) }, (_, offset) => {
                  const rIdx = startRow + offset;
                  const isSelected = selectedRowIdx === rIdx;
                  const sevVal =
                    severityColIdx !== -1 ? String(arrowStore.getValue(rIdx, severityColIdx) || '') : '';
                  const isFault =
                    sevVal === 'rail_timeout' ||
                    sevVal === 'declined' ||
                    sevVal === 'ERROR' ||
                    sevVal === 'STATUS_CODE_ERROR';
                  const isWarn = sevVal === 'WARN' || sevVal === 'quorum_reject' || sevVal === 'timeout';
                  const traceVal =
                    traceColIdx !== -1 ? String(arrowStore.getValue(rIdx, traceColIdx) || '') : '';

                  return (
                    <div
                      key={rIdx}
                      onClick={() => setSelectedRowIdx(rIdx)}
                      style={{
                        position: 'absolute',
                        top: rIdx * ROW_HEIGHT,
                        height: ROW_HEIGHT,
                        left: 0,
                        right: 0,
                      }}
                      className={`flex items-center border-b border-[#18181d] text-[12px] font-mono cursor-pointer transition-colors ${
                        isSelected ? 'bg-[#1f1d18] text-white' : 'hover:bg-[#16161b] text-[#d0d0d8]'
                      }`}
                    >
                      {traceColIdx !== -1 && (
                        <div className="w-14 shrink-0 px-2 border-r border-[#18181d] flex justify-center">
                          {traceVal ? (
                            <button
                              type="button"
                              onClick={(e) => {
                                e.stopPropagation();
                                onPivotTrace(traceVal);
                              }}
                              className="p-0.5 rounded text-[#8a8a96] hover:text-[#e5a93c] hover:bg-[#22222a] cursor-pointer"
                              title={`Inspect trace ${traceVal}`}
                            >
                              <ArrowUpRight className="w-3.5 h-3.5" />
                            </button>
                          ) : (
                            <span className="text-[#3a3a44]">·</span>
                          )}
                        </div>
                      )}

                      {arrowStore.columns.map((col, cIdx) => {
                        const rawVal = arrowStore.getValue(rIdx, cIdx);
                        let formatted = arrowStore.formatCell(rIdx, cIdx);
                        if (col.isJSON && typeof rawVal === 'string') {
                          formatted = formatStructuredCellPreview(rawVal);
                        }

                        const isSev = cIdx === severityColIdx;
                        const maxNum = columnMaxima.get(cIdx) || 0;
                        const pctBar =
                          col.isNumeric && maxNum > 0 && typeof rawVal === 'number'
                            ? Math.min(100, Math.max(0, (rawVal / maxNum) * 100))
                            : 0;

                        return (
                          <div
                            key={col.name}
                            className={`relative ${colWidthClass(col)} shrink-0 px-2.5 truncate border-r border-[#18181d] ${
                              col.isJSON || col.isTimestamp ? 'text-[#8a8a96]' : ''
                            }`}
                          >
                            {pctBar > 1 && (
                              <div
                                className="absolute inset-y-1 right-0 pointer-events-none opacity-20"
                                style={{
                                  width: `${pctBar}%`,
                                  backgroundColor:
                                    col.name.includes('latency') && Number(rawVal) >= 800
                                      ? '#ef6461'
                                      : '#e5a93c',
                                }}
                              />
                            )}
                            <span className="relative inline-flex items-center gap-1.5">
                              {isSev && (
                                <span
                                  className="w-1.5 h-1.5 rounded-full shrink-0"
                                  style={{
                                    backgroundColor: isFault
                                      ? '#ef6461'
                                      : isWarn
                                        ? '#e5a93c'
                                        : '#34d399',
                                  }}
                                />
                              )}
                              <span
                                className={
                                  isSev && isFault
                                    ? 'text-[#f28b82]'
                                    : isSev && isWarn
                                      ? 'text-[#e5a93c]'
                                      : ''
                                }
                              >
                                {formatted}
                              </span>
                            </span>
                          </div>
                        );
                      })}
                    </div>
                  );
                })}
              </div>
            </div>
          )}
        </div>

        {/* Right: Flush Record & JSON Path Inspector (↑/↓ keyboard navigable) */}
        {selectedRowObj && (
          <aside className="w-84 xl:w-96 shrink-0 flex flex-col border-l border-[#202026] bg-[#0d0d10] overflow-hidden">
            <div className="h-8 px-3 border-b border-[#1c1c22] flex items-center justify-between">
              <span className="micro-label">
                record #{selectedRowIdx} <span className="text-[#52525e] ml-1">(↑↓)</span>
              </span>
              <div className="flex items-center gap-2">
                <button
                  type="button"
                  onClick={() => {
                    navigator.clipboard.writeText(JSON.stringify(selectedRowObj, null, 2));
                    onToast('Copied record JSON');
                  }}
                  className="text-[#787884] hover:text-white cursor-pointer"
                  title="Copy JSON"
                >
                  <Copy className="w-3.5 h-3.5" />
                </button>
                <button
                  type="button"
                  onClick={() => setSelectedRowIdx(null)}
                  className="text-[#787884] hover:text-white cursor-pointer"
                >
                  <X className="w-3.5 h-3.5" />
                </button>
              </div>
            </div>

            {activeLens?.fields.trace_id && Boolean(selectedRowObj[activeLens.fields.trace_id]) && (
              <div className="px-3 py-2 border-b border-[#1c1c22] bg-[#131318] flex items-center justify-between">
                <span className="text-[11px] font-mono text-[#a0a0ab] truncate mr-2">
                  trace {String(selectedRowObj[activeLens.fields.trace_id]).slice(0, 14)}…
                </span>
                <button
                  type="button"
                  onClick={() => {
                    const tidCol = activeLens.fields.trace_id;
                    if (tidCol) onPivotTrace(String(selectedRowObj[tidCol]));
                  }}
                  className="inline-flex items-center gap-1 px-2 py-1 rounded bg-[#1e1e26] hover:bg-[#e5a93c] hover:text-black text-[#ededf0] border border-[#2e2e38] text-[11px] font-medium transition cursor-pointer shrink-0"
                >
                  Trace waterfall
                  <ArrowUpRight className="w-3 h-3" />
                </button>
              </div>
            )}

            <div className="flex-1 overflow-y-auto p-3 space-y-2 text-[11.5px] font-mono">
              {Object.entries(selectedRowObj).map(([key, val]) => {
                if (val && typeof val === 'object' && !Array.isArray(val)) {
                  const flatPaths = flattenNestedJSON(val as Record<string, unknown>, key);
                  return (
                    <div key={key} className="pt-1.5">
                      <div className="micro-label mb-1">{key}</div>
                      <div className="border border-[#1f1f26] rounded bg-[#111115] divide-y divide-[#1a1a20]">
                        {flatPaths.map(({ path, leaf }) => (
                          <div
                            key={path}
                            className="group flex items-center justify-between gap-2 px-2 py-1 hover:bg-[#18181e]"
                          >
                            <span className="text-[#8a8a96] truncate" title={path}>
                              {path}
                            </span>
                            <div className="flex items-center gap-1.5 shrink-0">
                              <span className="text-[#ededf0] truncate max-w-[140px]">
                                {String(leaf)}
                              </span>
                              <button
                                type="button"
                                onClick={() => handleApplyFacetFilter(path, '==', String(leaf))}
                                className="opacity-0 group-hover:opacity-100 px-1 rounded bg-[#272730] text-[#e5a93c] text-[10px] cursor-pointer"
                              >
                                +
                              </button>
                            </div>
                          </div>
                        ))}
                      </div>
                    </div>
                  );
                }

                return (
                  <div
                    key={key}
                    className="group flex items-start justify-between gap-2 py-1 border-b border-[#19191f]"
                  >
                    <span className="text-[#787884] shrink-0">{key}</span>
                    <div className="flex items-center gap-1.5 min-w-0">
                      <span className="text-[#ededf0] break-all text-right">{String(val ?? '—')}</span>
                      {val !== null && val !== undefined && val !== '' && (
                        <button
                          type="button"
                          onClick={() => handleApplyFacetFilter(key, '==', String(val))}
                          className="opacity-0 group-hover:opacity-100 px-1 rounded bg-[#272730] text-[#e5a93c] text-[10px] shrink-0 cursor-pointer"
                        >
                          +
                        </button>
                      )}
                    </div>
                  </div>
                );
              })}
            </div>
          </aside>
        )}
      </div>
    </div>
  );
};

function flattenNestedJSON(
  obj: Record<string, unknown>,
  prefix: string,
): { path: string; leaf: string | number | boolean }[] {
  const out: { path: string; leaf: string | number | boolean }[] = [];
  for (const [k, v] of Object.entries(obj)) {
    const nextPath = `${prefix}.${k}`;
    if (v !== null && typeof v === 'object' && !Array.isArray(v)) {
      out.push(...flattenNestedJSON(v as Record<string, unknown>, nextPath));
    } else if (v !== null && v !== undefined) {
      out.push({
        path: nextPath,
        leaf: typeof v === 'object' ? JSON.stringify(v) : (v as string | number | boolean),
      });
    }
  }
  return out;
}
