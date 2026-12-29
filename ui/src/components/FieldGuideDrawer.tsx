import React from 'react';
import { ArrowUpRight, X } from 'lucide-react';
import { GOVERNANCE_PROFILES, SimGovernanceProfile } from '../types/api';

interface FieldGuideDrawerProps {
  open: boolean;
  onClose: () => void;
  ledgerLensId: string;
  onRunExplorerQuery: (lensId: string, query: string) => void;
  onOpenBubbleUp: (lensId: string, predicate: string) => void;
  onOpenTraces: (aiOnly?: boolean) => void;
  onSetGovernance: (g: SimGovernanceProfile) => void;
}

export const FieldGuideDrawer: React.FC<FieldGuideDrawerProps> = ({
  open,
  onClose,
  ledgerLensId,
  onRunExplorerQuery,
  onOpenBubbleUp,
  onOpenTraces,
  onSetGovernance,
}) => {
  if (!open) return null;

  return (
    <div className="fixed inset-y-0 right-0 z-40 w-[400px] max-w-[92vw] bg-[#121216] border-l border-[#282832] shadow-2xl flex flex-col">
      <div className="h-10 px-4 border-b border-[#202026] flex items-center justify-between">
        <span className="text-xs font-mono font-semibold text-white">
          INC-409 · Virginia Clearing Stall
        </span>
        <button
          type="button"
          onClick={onClose}
          className="text-[#787884] hover:text-white cursor-pointer"
        >
          <X className="w-4 h-4" />
        </button>
      </div>

      <div className="flex-1 overflow-y-auto p-4 space-y-4 text-xs leading-relaxed text-[#b8b8c2]">
        <div className="p-3 rounded bg-[#0c0c0f] border border-[#1f1f26] font-mono text-[11px] space-y-1">
          <div className="text-[#e5a93c]">POST-MORTEM ARTIFACT · MERIDIAN GRID</div>
          <div className="text-[#8a8a96]">
            Window: T−75m to T−12m · Cluster: ClickHouse 25.12 (MergeTree + Native JSON)
          </div>
          <div className="text-[#c8c8d0] pt-1">
            At 16:40 UTC, principal H200 compute settlements began timing out at 1.9s p99. Walk
            through the four checks below to see how Granule diagnoses the fault without touching an
            OTel collector config.
          </div>
        </div>

        {/* Step 1 */}
        <div className="border border-[#22222a] rounded p-3 space-y-2 bg-[#141419]">
          <div className="flex items-center justify-between">
            <span className="font-mono text-[11px] text-[#e5a93c]">01 / MERGETREE GRANULE GUARDRAIL</span>
          </div>
          <p>
            Run an unindexed tail-latency scan (<code className="text-white">latency_ms &gt;= 950</code>)
            on <code className="text-white">settlement_ledger</code>. Watch the 32-slot Granule Tape
            flag an off-key scan across all 49 marks, then click{' '}
            <strong className="text-white">Constrain account_tier</strong> to prune ~50% of marks via
            binary search.
          </p>
          <button
            type="button"
            onClick={() => {
              onRunExplorerQuery(
                ledgerLensId,
                'settlement_ledger\n| where latency_ms >= 950\n| sort by latency_ms desc\n| limit 150',
              );
              onClose();
            }}
            className="inline-flex items-center gap-1 text-[11.5px] font-mono text-[#ededf0] hover:text-[#e5a93c] cursor-pointer"
          >
            Load off-key scan in Workbench <ArrowUpRight className="w-3.5 h-3.5" />
          </button>
        </div>

        {/* Step 2 */}
        <div className="border border-[#22222a] rounded p-3 space-y-2 bg-[#141419]">
          <div className="font-mono text-[11px] text-[#e5a93c]">02 / VECTORIZED COHORT DIFF</div>
          <p>
            Compare <code className="text-white">settlement_status == &quot;rail_timeout&quot;</code>{' '}
            against baseline. Granule introspects ClickHouse 25.12{' '}
            <code className="text-white">JSONAllPaths(context)</code> and{' '}
            <code className="text-white">mapKeys(labels)</code> in one pass, surfacing{' '}
            <code className="text-white">context.tls.resumed == false</code> (+98.7%) on release{' '}
            <code className="text-white">9f4c1a2</code>.
          </p>
          <button
            type="button"
            onClick={() => {
              onOpenBubbleUp(ledgerLensId, 'settlement_status == "rail_timeout"');
              onClose();
            }}
            className="inline-flex items-center gap-1 text-[11.5px] font-mono text-[#ededf0] hover:text-[#e5a93c] cursor-pointer"
          >
            Run Cohort Diff <ArrowUpRight className="w-3.5 h-3.5" />
          </button>
        </div>

        {/* Step 3 */}
        <div className="border border-[#22222a] rounded p-3 space-y-2 bg-[#141419]">
          <div className="font-mono text-[11px] text-[#e5a93c]">03 / ARBITER AGENT & LEDGER WATERFALL</div>
          <p>
            Inspect traces where <code className="text-white">arbiter-agent</code> woke on 504 socket
            exhaustion, reasoned via Claude/o3, called{' '}
            <code className="text-white">shift_clearing_weight</code>, and correlated directly back to
            the <code className="text-white">$USD</code> row in <code className="text-white">settlement_ledger</code>.
          </p>
          <button
            type="button"
            onClick={() => {
              onOpenTraces();
              onClose();
            }}
            className="inline-flex items-center gap-1 text-[11.5px] font-mono text-[#ededf0] hover:text-[#e5a93c] cursor-pointer"
          >
            Inspect causality waterfall <ArrowUpRight className="w-3.5 h-3.5" />
          </button>
        </div>

        {/* Step 4 */}
        <div className="border border-[#22222a] rounded p-3 space-y-2 bg-[#141419]">
          <div className="font-mono text-[11px] text-[#e5a93c]">04 / AST ROW-LEVEL RBAC & MASKING</div>
          <p>
            Assume the <strong className="text-white">Support Auditor</strong> persona to watch the Go
            AST proxy mask <code className="text-white">amount_usd</code> and{' '}
            <code className="text-white">operator_handle</code> to <code className="text-white">[REDACTED]</code>{' '}
            before Arrow serialization.
          </p>
          <button
            type="button"
            onClick={() => {
              const auditor = GOVERNANCE_PROFILES.find((p) => p.id === 'ee-auditor-masked');
              if (auditor) onSetGovernance(auditor);
              onRunExplorerQuery(
                ledgerLensId,
                'settlement_ledger\n| where account_tier == "principal"\n| limit 100',
              );
              onClose();
            }}
            className="inline-flex items-center gap-1 text-[11.5px] font-mono text-[#ededf0] hover:text-[#e5a93c] cursor-pointer"
          >
            Simulate Auditor persona <ArrowUpRight className="w-3.5 h-3.5" />
          </button>
        </div>
      </div>
    </div>
  );
};
