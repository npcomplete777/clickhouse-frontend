import React, { useEffect, useMemo, useState } from 'react';
import { Search } from 'lucide-react';
import { DatasetLens, GOVERNANCE_PROFILES, SavedView, SimGovernanceProfile } from '../types/api';

export interface CommandAction {
  id: string;
  group: string;
  label: string;
  hint?: string;
  run: () => void;
}

interface CommandPaletteProps {
  open: boolean;
  onClose: () => void;
  lenses: DatasetLens[];
  views: SavedView[];
  onSelectTab: (tab: 'explorer' | 'traces' | 'bubbleup' | 'mapper' | 'finops') => void;
  onLoadQuery: (lensId: string, query: string) => void;
  onSelectLens: (lensId: string) => void;
  onOpenFieldGuide: () => void;
  onEmitOTLP: () => void;
  onSetGovernance: (g: SimGovernanceProfile) => void;
}

export const CommandPalette: React.FC<CommandPaletteProps> = ({
  open,
  onClose,
  lenses,
  views,
  onSelectTab,
  onLoadQuery,
  onSelectLens,
  onOpenFieldGuide,
  onEmitOTLP,
  onSetGovernance,
}) => {
  const [search, setSearch] = useState('');
  const [activeIdx, setActiveIdx] = useState(0);

  useEffect(() => {
    if (open) {
      setSearch('');
      setActiveIdx(0);
    }
  }, [open]);

  const actions: CommandAction[] = useMemo(() => {
    const list: CommandAction[] = [
      {
        id: 'guide-409',
        group: 'Runbooks',
        label: 'Open Incident #409 Field Notes (Interactive Walkthrough)',
        hint: '?',
        run: onOpenFieldGuide,
      },
      {
        id: 'emit-otlp',
        group: 'Runbooks',
        label: 'Ingest Live OTLP Arbiter Failover Trace (/v1/traces)',
        hint: 'OTLP',
        run: onEmitOTLP,
      },
      ...views.map((v) => ({
        id: `view-${v.id}`,
        group: 'Saved Queries',
        label: v.name,
        hint: v.time_range,
        run: () => onLoadQuery(v.dataset_id, v.query_text),
      })),
      ...lenses.map((l) => ({
        id: `lens-${l.id}`,
        group: 'Datasets',
        label: `${l.database}.${l.table}`,
        hint: l.kind,
        run: () => {
          onSelectLens(l.id);
          onSelectTab('explorer');
        },
      })),
      {
        id: 'nav-explorer',
        group: 'Workspaces',
        label: 'Switch to Workbench',
        hint: '1',
        run: () => onSelectTab('explorer'),
      },
      {
        id: 'nav-traces',
        group: 'Workspaces',
        label: 'Switch to Distributed Traces & Arbiter Waterfall',
        hint: '2',
        run: () => onSelectTab('traces'),
      },
      {
        id: 'nav-bubbleup',
        group: 'Workspaces',
        label: 'Switch to Cohort Diff (BubbleUp)',
        hint: '3',
        run: () => onSelectTab('bubbleup'),
      },
      {
        id: 'nav-mapper',
        group: 'Workspaces',
        label: 'Switch to Semantic Schema Mapper',
        hint: '4',
        run: () => onSelectTab('mapper'),
      },
      {
        id: 'nav-finops',
        group: 'Workspaces',
        label: 'Switch to MergeTree Internals & MCP Harness',
        hint: '5',
        run: () => onSelectTab('finops'),
      },
      ...GOVERNANCE_PROFILES.map((g) => ({
        id: `gov-${g.id}`,
        group: 'Governance Personas',
        label: `Assume Persona: ${g.label}`,
        hint: g.shortLabel,
        run: () => onSetGovernance(g),
      })),
    ];

    if (!search.trim()) return list;
    const q = search.toLowerCase();
    return list.filter(
      (a) =>
        a.label.toLowerCase().includes(q) ||
        a.group.toLowerCase().includes(q) ||
        (a.hint && a.hint.toLowerCase().includes(q)),
    );
  }, [
    search,
    views,
    lenses,
    onOpenFieldGuide,
    onEmitOTLP,
    onLoadQuery,
    onSelectLens,
    onSelectTab,
    onSetGovernance,
  ]);

  useEffect(() => {
    setActiveIdx(0);
  }, [search]);

  if (!open) return null;

  return (
    <div
      onClick={onClose}
      className="fixed inset-0 z-50 bg-black/65 backdrop-blur-[2px] flex items-start justify-center pt-[13vh] px-4"
    >
      <div
        onClick={(e) => e.stopPropagation()}
        className="w-full max-w-xl rounded-lg bg-[#141418] border border-[#2d2d37] shadow-2xl overflow-hidden"
      >
        <div className="flex items-center gap-2.5 px-3.5 py-2.5 border-b border-[#23232c]">
          <Search className="w-4 h-4 text-[#787884] shrink-0" />
          <input
            type="text"
            autoFocus
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            placeholder="Jump to dataset, saved query, governance persona, or workspace..."
            onKeyDown={(e) => {
              if (e.key === 'Escape') {
                onClose();
              } else if (e.key === 'ArrowDown') {
                e.preventDefault();
                setActiveIdx((i) => Math.min(i + 1, Math.max(actions.length - 1, 0)));
              } else if (e.key === 'ArrowUp') {
                e.preventDefault();
                setActiveIdx((i) => Math.max(i - 1, 0));
              } else if (e.key === 'Enter' && actions[activeIdx]) {
                e.preventDefault();
                actions[activeIdx].run();
                onClose();
              }
            }}
            className="flex-1 bg-transparent text-sm text-white placeholder-[#666672] focus:outline-none"
          />
          <span className="kbd-hint">esc</span>
        </div>

        <div className="max-h-88 overflow-y-auto py-1.5">
          {actions.length === 0 ? (
            <div className="px-4 py-6 text-center text-xs font-mono text-[#666672]">
              No matching commands
            </div>
          ) : (
            actions.map((act, idx) => {
              const prevGroup = idx > 0 ? actions[idx - 1].group : null;
              const isSelected = idx === activeIdx;
              return (
                <React.Fragment key={act.id}>
                  {act.group !== prevGroup && (
                    <div className="px-3.5 pt-2 pb-1 micro-label">{act.group}</div>
                  )}
                  <button
                    type="button"
                    onMouseEnter={() => setActiveIdx(idx)}
                    onClick={() => {
                      act.run();
                      onClose();
                    }}
                    className={`w-full px-3.5 py-1.5 flex items-center justify-between gap-3 text-left text-xs transition cursor-pointer ${
                      isSelected ? 'bg-[#22222b] text-white' : 'text-[#c8c8d0]'
                    }`}
                  >
                    <span className="truncate">{act.label}</span>
                    {act.hint && (
                      <span className="text-[10.5px] font-mono text-[#787884] shrink-0">
                        {act.hint}
                      </span>
                    )}
                  </button>
                </React.Fragment>
              );
            })
          )}
        </div>
      </div>
    </div>
  );
};
