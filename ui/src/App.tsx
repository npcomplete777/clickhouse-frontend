import React, { useCallback, useEffect, useMemo, useState } from 'react';
import {
  Activity,
  BookOpen,
  Cpu,
  GitCompare,
  Layers,
  Radio,
  Search,
  Shield,
  Terminal,
} from 'lucide-react';
import {
  ConnectionView,
  DatasetLens,
  GOVERNANCE_PROFILES,
  SavedView,
  SimGovernanceProfile,
} from './types/api';
import { api } from './lib/api';
import { ExplorerView } from './components/ExplorerView';
import { TracesView } from './components/TracesView';
import { BubbleUpView } from './components/BubbleUpView';
import { SchemaMapperView } from './components/SchemaMapperView';
import { FinOpsMcpView } from './components/FinOpsMcpView';
import { CommandPalette } from './components/CommandPalette';
import { FieldGuideDrawer } from './components/FieldGuideDrawer';
import { SelectMenu } from './components/ui/SelectMenu';

type TabKey = 'explorer' | 'traces' | 'bubbleup' | 'mapper' | 'finops';

/**
 * GranuleMark: 3x3 sparse matrix SVG where 3 lit brass cells represent selected MergeTree
 * index granules and 6 muted graphite cells represent pruned marks.
 */
const GranuleMark: React.FC = () => (
  <svg width="18" height="18" viewBox="0 0 18 18" fill="none" aria-hidden="true">
    <rect x="1" y="1" width="4" height="4" rx="0.8" fill="#2c2c35" />
    <rect x="7" y="1" width="4" height="4" rx="0.8" fill="#e5a93c" />
    <rect x="13" y="1" width="4" height="4" rx="0.8" fill="#2c2c35" />
    <rect x="1" y="7" width="4" height="4" rx="0.8" fill="#e5a93c" />
    <rect x="7" y="7" width="4" height="4" rx="0.8" fill="#e5a93c" />
    <rect x="13" y="7" width="4" height="4" rx="0.8" fill="#2c2c35" />
    <rect x="1" y="13" width="4" height="4" rx="0.8" fill="#2c2c35" />
    <rect x="7" y="13" width="4" height="4" rx="0.8" fill="#2c2c35" />
    <rect x="13" y="13" width="4" height="4" rx="0.8" fill="#2c2c35" />
  </svg>
);

function compactRowCount(n?: number): string {
  if (!n) return '';
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}m`;
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}k`;
  return String(n);
}

function pickInitialLens(fetchedLenses: DatasetLens[]): DatasetLens | undefined {
  const byQualified = (q: string) =>
    fetchedLenses.find((l) => `${l.database}.${l.table}` === q || l.table === q);
  return (
    byQualified('otel.traces') ||
    byQualified('commerce.orders_wide') ||
    fetchedLenses.find((l) => l.table === 'orders_wide') ||
    fetchedLenses.find((l) => l.table === 'settlement_ledger') ||
    fetchedLenses[0]
  );
}

export const App: React.FC = () => {
  const [activeTab, setActiveTab] = useState<TabKey>('explorer');
  const [connections, setConnections] = useState<ConnectionView[]>([]);
  const [lenses, setLenses] = useState<DatasetLens[]>([]);
  const [views, setViews] = useState<SavedView[]>([]);
  const [activeLensId, setActiveLensId] = useState<string>('');
  const [governance, setGovernance] = useState<SimGovernanceProfile>(GOVERNANCE_PROFILES[0]);

  const [selectedTraceId, setSelectedTraceId] = useState<string | null>(null);
  const [bubbleUpSeed, setBubbleUpSeed] = useState<{ lensId: string; predicate: string }>({
    lensId: '',
    predicate: 'status_code == "ERROR"',
  });
  const [explorerPatch, setExplorerPatch] = useState<{
    lensId: string;
    query: string;
    nonce: number;
  } | null>(null);

  const [paletteOpen, setPaletteOpen] = useState<boolean>(false);
  const [guideOpen, setGuideOpen] = useState<boolean>(false);
  const [toast, setToast] = useState<string | null>(null);
  const [emittingOTLP, setEmittingOTLP] = useState<boolean>(false);

  const showToast = useCallback((msg: string) => {
    setToast(msg);
    setTimeout(() => {
      setToast((cur) => (cur === msg ? null : cur));
    }, 3200);
  }, []);

  const loadBootstrap = useCallback(async () => {
    try {
      const [connRes, lensRes, viewRes] = await Promise.all([
        api.listConnections(),
        api.listLenses(),
        api.listViews(),
      ]);
      setConnections(connRes.connections || []);
      setViews(viewRes.views || []);
      const fetchedLenses = lensRes.lenses || [];
      setLenses(fetchedLenses);
      setActiveLensId((prev) => {
        if (prev && fetchedLenses.some((l) => l.id === prev)) return prev;
        return pickInitialLens(fetchedLenses)?.id || '';
      });
    } catch (err: unknown) {
      showToast(err instanceof Error ? err.message : 'Backend unreachable');
    }
  }, [showToast]);

  useEffect(() => {
    void loadBootstrap();
  }, [loadBootstrap]);

  // Global Keyboard Shortcuts: ⌘K command palette, ? field notes, 1-5 workspace tabs
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
        e.preventDefault();
        setPaletteOpen((v) => !v);
        return;
      }
      const tag = (e.target as HTMLElement)?.tagName;
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return;
      if (e.metaKey || e.ctrlKey || e.altKey) return;

      if (e.key === '1') setActiveTab('explorer');
      else if (e.key === '2') setActiveTab('traces');
      else if (e.key === '3') setActiveTab('bubbleup');
      else if (e.key === '4') setActiveTab('mapper');
      else if (e.key === '5') setActiveTab('finops');
      else if (e.key === '?') setGuideOpen((v) => !v);
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, []);

  const handleEmitLiveOTLP = async () => {
    setEmittingOTLP(true);
    try {
      const res = await api.emitOTLPBurst();
      setSelectedTraceId(res.trace_id);
      setActiveTab('traces');
      showToast(
        `OTLP ingested: ${res.ingested_spans} spans + ${res.ingested_logs} logs + 1 ledger row`,
      );
    } catch (err: unknown) {
      showToast(err instanceof Error ? err.message : 'OTLP ingest failed');
    } finally {
      setEmittingOTLP(false);
    }
  };

  const hasMultiDb = useMemo(() => {
    const dbs = new Set(lenses.map((l) => l.database).filter(Boolean));
    return dbs.size > 1;
  }, [lenses]);

  const primaryConn = connections[0];
  const primaryLens =
    pickInitialLens(lenses) ||
    lenses.find((l) => l.table === 'settlement_ledger') ||
    lenses[0];

  return (
    <div className="h-screen w-screen flex bg-[#0a0a0c] text-[#ededf0] overflow-hidden">
      {/* Left Architectural Studio Rail */}
      <aside className="w-52 shrink-0 border-r border-[#1f1f24] bg-[#0c0c0f] flex flex-col justify-between select-none">
        <div className="p-2.5 space-y-3 overflow-y-auto">
          {/* Brand Header */}
          <div className="px-1.5 py-1 flex items-center justify-between">
            <div className="flex items-center gap-2">
              <GranuleMark />
              <span className="font-semibold text-sm tracking-tight text-white">Granule</span>
            </div>
            <span className="text-[10px] font-mono text-[#666672]">0.1</span>
          </div>

          {/* ⌘K Trigger */}
          <button
            type="button"
            onClick={() => setPaletteOpen(true)}
            className="w-full px-2.5 py-1.5 rounded bg-[#141418] hover:bg-[#1a1a20] border border-[#23232b] flex items-center justify-between text-xs text-[#8a8a96] transition cursor-pointer"
          >
            <span className="inline-flex items-center gap-2">
              <Search className="w-3.5 h-3.5" />
              <span>Command</span>
            </span>
            <span className="kbd-hint">⌘K</span>
          </button>

          {/* Primary Workspaces */}
          <nav className="space-y-0.5">
            {(
              [
                { id: 'explorer', label: 'Workbench', key: '1', icon: Terminal },
                { id: 'traces', label: 'Traces', key: '2', icon: Activity },
                { id: 'bubbleup', label: 'Cohort Diff', key: '3', icon: GitCompare },
                { id: 'mapper', label: 'Schema', key: '4', icon: Layers },
                { id: 'finops', label: 'Internals', key: '5', icon: Cpu },
              ] as const
            ).map((item) => {
              const Icon = item.icon;
              const active = activeTab === item.id;
              return (
                <button
                  key={item.id}
                  type="button"
                  data-testid={`nav-tab-${item.id}`}
                  onClick={() => setActiveTab(item.id)}
                  className={`w-full px-2.5 py-1.5 rounded flex items-center justify-between text-xs transition cursor-pointer ${
                    active
                      ? 'bg-[#1b1b22] text-white font-medium'
                      : 'text-[#8e8e9a] hover:text-[#ededf0] hover:bg-[#141419]'
                  }`}
                >
                  <span className="inline-flex items-center gap-2">
                    <Icon
                      className={`w-3.5 h-3.5 ${active ? 'text-[#e5a93c]' : 'text-[#6e6e7a]'}`}
                    />
                    {item.label}
                  </span>
                  <span className="text-[10px] font-mono text-[#52525e]">{item.key}</span>
                </button>
              );
            })}
          </nav>

          {/* Direct Mounted Datasets Tree */}
          <div className="pt-2 border-t border-[#1a1a20]">
            <div className="px-2 pb-1.5 micro-label">mounted tables</div>
            <div className="space-y-0.5">
              {lenses.map((l) => {
                const isCur = activeTab === 'explorer' && l.id === activeLensId;
                const displayLabel =
                  hasMultiDb && l.database && !l.table.includes('.')
                    ? `${l.database}.${l.table}`
                    : l.table;
                return (
                  <button
                    key={l.id}
                    type="button"
                    data-testid={`mounted-lens-${l.database}.${l.table}`}
                    onClick={() => {
                      setActiveLensId(l.id);
                      setActiveTab('explorer');
                    }}
                    className={`w-full px-2 py-1 rounded flex items-center justify-between text-[11.5px] font-mono transition cursor-pointer ${
                      isCur
                        ? 'bg-[#18181e] text-[#ededf0]'
                        : 'text-[#7c7c88] hover:text-[#d4d4dc] hover:bg-[#131317]'
                    }`}
                  >
                    <span className="truncate" title={`${l.database}.${l.table}`}>
                      {displayLabel}
                    </span>
                    <span className="text-[10px] text-[#585864] ml-1 shrink-0">
                      {compactRowCount(l.physical?.total_rows)}
                    </span>
                  </button>
                );
              })}
            </div>
          </div>
        </div>

        {/* Bottom Rail Controls: Incident #409 Field Notes, Live OTLP, Governance Persona & Cluster Status */}
        <div className="p-2.5 border-t border-[#1a1a20] space-y-2">
          <button
            type="button"
            onClick={() => setGuideOpen(true)}
            className="w-full px-2.5 py-1.5 rounded bg-[#161512] hover:bg-[#201d16] border border-[#332b1b] flex items-center justify-between text-[11.5px] text-[#e5a93c] transition cursor-pointer"
          >
            <span className="inline-flex items-center gap-1.5 font-medium">
              <BookOpen className="w-3.5 h-3.5" />
              INC-409 Runbook
            </span>
            <span className="text-[10px] font-mono opacity-75">?</span>
          </button>

          <button
            type="button"
            onClick={handleEmitLiveOTLP}
            disabled={emittingOTLP}
            className="w-full px-2.5 py-1.5 rounded bg-[#141418] hover:bg-[#1b1b21] border border-[#24242c] flex items-center justify-between text-[11.5px] text-[#c8c8d0] transition cursor-pointer"
          >
            <span className="inline-flex items-center gap-1.5">
              <Radio
                className={`w-3.5 h-3.5 text-[#34d399] ${emittingOTLP ? 'animate-ping' : ''}`}
              />
              {emittingOTLP ? 'Ingesting...' : 'Send OTLP Pulse'}
            </span>
            <span className="text-[10px] font-mono text-[#666672]">:4318</span>
          </button>

          {/* Governance Persona Selector */}
          <div data-testid="governance-selector" className="pt-1">
            <SelectMenu
              compact
              value={governance.id}
              onChange={(id) => {
                const prof =
                  GOVERNANCE_PROFILES.find((p) => p.id === id) || GOVERNANCE_PROFILES[0];
                setGovernance(prof);
                showToast(`Persona: ${prof.label}`);
              }}
              prefix={
                <Shield
                  className={`w-3 h-3 ${
                    governance.simEnterprise ? 'text-[#c4b5fd]' : 'text-[#6e6e7a]'
                  }`}
                />
              }
              widthClass="w-80"
              options={GOVERNANCE_PROFILES.map((p) => ({
                value: p.id,
                label: p.shortLabel,
                description: p.label,
              }))}
            />
          </div>

          {primaryConn && (
            <div
              onClick={() => setActiveTab('mapper')}
              className="px-1.5 pt-1 flex items-center justify-between text-[10.5px] font-mono text-[#666672] hover:text-[#a0a0ab] cursor-pointer"
            >
              <span className="inline-flex items-center gap-1.5 truncate">
                <span
                  className="w-1.5 h-1.5 rounded-full shrink-0"
                  style={{ backgroundColor: primaryConn.connected ? '#34d399' : '#ef6461' }}
                />
                ClickHouse{' '}
                {primaryConn.capabilities?.server_version?.split('.').slice(0, 2).join('.') || ''}
              </span>
              <span>{primaryConn.protocol}</span>
            </div>
          )}
        </div>
      </aside>

      {/* Main Flush Workbench Surface */}
      <main className="flex-1 min-w-0 h-full overflow-hidden">
        {activeTab === 'explorer' && (
          <ExplorerView
            lenses={lenses}
            activeLensId={activeLensId}
            onSelectLens={setActiveLensId}
            savedViews={views}
            onRefreshViews={async () => {
              const res = await api.listViews();
              setViews(res.views || []);
            }}
            externalQueryPatch={explorerPatch}
            governance={governance}
            onPivotTrace={(tid) => {
              setSelectedTraceId(tid);
              setActiveTab('traces');
            }}
            onPivotBubbleUp={(lid, pred) => {
              setBubbleUpSeed({ lensId: lid, predicate: pred });
              setActiveTab('bubbleup');
            }}
            onToast={showToast}
          />
        )}

        {activeTab === 'traces' && (
          <TracesView
            selectedTraceId={selectedTraceId}
            onSelectTraceId={setSelectedTraceId}
            governance={governance}
            onToast={showToast}
          />
        )}

        {activeTab === 'bubbleup' && (
          <BubbleUpView
            lenses={lenses}
            initialLensId={bubbleUpSeed.lensId || activeLensId}
            initialPredicate={bubbleUpSeed.predicate}
            governance={governance}
            onInvestigateInExplorer={(lid, q) => {
              setActiveLensId(lid);
              setExplorerPatch({ lensId: lid, query: q, nonce: Date.now() });
              setActiveTab('explorer');
            }}
            onToast={showToast}
          />
        )}

        {activeTab === 'mapper' && (
          <SchemaMapperView
            connections={connections}
            lenses={lenses}
            onRefreshAll={loadBootstrap}
            onOpenLensInExplorer={(lid) => {
              setActiveLensId(lid);
              setActiveTab('explorer');
            }}
            onToast={showToast}
          />
        )}

        {activeTab === 'finops' && <FinOpsMcpView governance={governance} onToast={showToast} />}
      </main>

      {/* ⌘K Command Palette */}
      <CommandPalette
        open={paletteOpen}
        onClose={() => setPaletteOpen(false)}
        lenses={lenses}
        views={views}
        onSelectTab={setActiveTab}
        onSelectLens={setActiveLensId}
        onLoadQuery={(lid, q) => {
          setActiveLensId(lid);
          setExplorerPatch({ lensId: lid, query: q, nonce: Date.now() });
          setActiveTab('explorer');
        }}
        onOpenFieldGuide={() => setGuideOpen(true)}
        onEmitOTLP={handleEmitLiveOTLP}
        onSetGovernance={(g) => {
          setGovernance(g);
          showToast(`Persona: ${g.label}`);
        }}
      />

      {/* Incident #409 Interactive SRE Runbook Drawer */}
      <FieldGuideDrawer
        open={guideOpen}
        onClose={() => setGuideOpen(false)}
        ledgerLensId={primaryLens?.id || activeLensId}
        onRunExplorerQuery={(lid, q) => {
          setActiveLensId(lid);
          setExplorerPatch({ lensId: lid, query: q, nonce: Date.now() });
          setActiveTab('explorer');
        }}
        onOpenBubbleUp={(lid, pred) => {
          setBubbleUpSeed({ lensId: lid, predicate: pred });
          setActiveTab('bubbleup');
        }}
        onOpenTraces={() => setActiveTab('traces')}
        onSetGovernance={(g) => {
          setGovernance(g);
          showToast(`Persona: ${g.label}`);
        }}
      />

      {/* Minimal Graphite Toast */}
      {toast && (
        <div className="fixed bottom-3.5 right-3.5 z-50 px-3 py-1.5 rounded bg-[#18181e] border border-[#2f2f3a] text-[#ededf0] text-xs font-mono shadow-xl">
          {toast}
        </div>
      )}
    </div>
  );
};
