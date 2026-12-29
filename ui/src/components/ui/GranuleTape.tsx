import React, { useState } from 'react';
import { PreflightReport } from '../../types/api';
import { formatBytes } from '../../lib/arrowClient';

interface GranuleTapeProps {
  preflight: PreflightReport | null;
  error: string | null;
  onApplyFix?: () => void;
}

const TAPE_SLOTS = 32;

/**
 * GranuleTape renders a physical 32-slot MergeTree mark register showing
 * exactly what fraction of sparse primary-index granules ClickHouse will read vs prune.
 */
export const GranuleTape: React.FC<GranuleTapeProps> = ({ preflight, error, onApplyFix }) => {
  const [inspectOpen, setInspectOpen] = useState(false);

  if (error) {
    return (
      <div className="px-3 py-1.5 bg-[#1b1113] border-t border-[#3b1d21] flex items-center justify-between text-[11.5px] font-mono text-[#f28b82]">
        <span className="truncate">syntax / preflight: {error}</span>
      </div>
    );
  }

  if (!preflight) {
    return (
      <div className="px-3 py-1.5 bg-[#0d0d10] border-t border-[#202026] flex items-center text-[11px] font-mono text-[#666672]">
        inspecting MergeTree index marks...
      </div>
    );
  }

  const total = Math.max(preflight.total_granules, 1);
  const selected = Math.min(preflight.selected_granules, total);
  const ratio = preflight.total_granules > 0 ? selected / total : 0;
  const activeSlots = preflight.total_granules === 0 ? 0 : Math.max(1, Math.round(ratio * TAPE_SLOTS));

  const statusColor =
    preflight.risk === 'blocked'
      ? '#ef6461'
      : preflight.risk === 'elevated'
        ? '#e5a93c'
        : '#34d399';

  const statusLabel =
    preflight.risk === 'blocked'
      ? 'circuit-breaker'
      : preflight.risk === 'elevated'
        ? 'off-key scan'
        : preflight.primary_key_hit
          ? 'pk binary-search'
          : 'bounded';

  return (
    <div className="relative bg-[#0d0d10] border-t border-[#202026] px-3 py-1.5 flex flex-wrap items-center justify-between gap-3 text-[11.5px] font-mono">
      <div className="flex items-center gap-3 flex-wrap">
        {/* Status Indicator Dot + Terse Technical Label */}
        <button
          type="button"
          onClick={() => setInspectOpen((v) => !v)}
          className="inline-flex items-center gap-2 hover:text-white transition cursor-pointer"
          title="Click to inspect ClickHouse EXPLAIN indexes = 1 plan"
        >
          <span
            className="w-2 h-2 rounded-full shrink-0"
            style={{ backgroundColor: statusColor }}
          />
          <span className="text-[#ededf0] font-medium">{statusLabel}</span>
        </button>

        {/* Physical 32-Cell MergeTree Granule Register Strip */}
        <div
          onClick={() => setInspectOpen((v) => !v)}
          title={`${preflight.selected_granules} of ${preflight.total_granules} MergeTree marks selected (${preflight.pruning_ratio_pct.toFixed(1)}% pruned)`}
          className="hidden sm:inline-flex items-center gap-[2px] px-1.5 py-1 rounded bg-[#141418] border border-[#23232b] cursor-pointer"
        >
          {Array.from({ length: TAPE_SLOTS }, (_, idx) => {
            // Binary search clusters selected marks cleanly at prefix offset; generic exclusion scatters across parts
            let isLit = false;
            if (activeSlots >= TAPE_SLOTS) {
              isLit = true;
            } else if (preflight.search_algorithm === 'binary search') {
              const startOffset = 4;
              isLit = idx >= startOffset && idx < startOffset + activeSlots;
            } else {
              // Spread evenly to illustrate scattered part reads
              const stride = TAPE_SLOTS / Math.max(activeSlots, 1);
              isLit = Math.floor(idx % stride) === 0 && idx / stride < activeSlots;
            }
            return (
              <span
                key={idx}
                className="w-[3px] h-2.5 rounded-[1px] transition-colors duration-150"
                style={{
                  backgroundColor: isLit ? statusColor : '#22222a',
                  opacity: isLit ? 0.92 : 0.65,
                }}
              />
            );
          })}
        </div>

        {/* Crisp Monospace Metrics with Dimmed Units */}
        <div className="flex items-center gap-3 text-[#a0a0ab]">
          <span>
            <strong className="text-[#ededf0] font-medium">{preflight.selected_granules}</strong>
            <span className="text-[#666672]">/{preflight.total_granules} marks</span>
          </span>
          <span className="text-[#34343e]">·</span>
          <span>
            <strong className="text-[#ededf0] font-medium">
              {formatBytes(preflight.estimated_bytes_to_read)}
            </strong>
            <span className="text-[#666672]"> est</span>
          </span>
          <span className="text-[#34343e] hidden md:inline">·</span>
          <span className="text-[#666672] hidden md:inline">
            explain {preflight.explain_latency_ms.toFixed(1)}ms
          </span>
        </div>

        {/* Governance mutations if active */}
        {preflight.policy_rules && preflight.policy_rules.length > 0 && (
          <span className="px-1.5 py-0.5 rounded bg-[#1c1926] border border-[#362e4c] text-[#c4b5fd] text-[10.5px]">
            {preflight.policy_rules.join(' · ')}
          </span>
        )}
      </div>

      {/* Right Actionable Guardrail Fix */}
      <div className="flex items-center gap-2.5">
        {preflight.warnings && preflight.warnings.length > 0 && (
          <span className="text-[11px] text-[#d4a048] truncate max-w-md">
            {preflight.suggested_fix || preflight.warnings[0]}
          </span>
        )}

        {preflight.suggested_piped_patch && onApplyFix && (
          <button
            type="button"
            onClick={onApplyFix}
            className="px-2 py-0.5 rounded bg-[#e5a93c] hover:bg-[#f0b84d] text-[#0a0a0c] font-sans font-semibold text-[11px] transition cursor-pointer shrink-0"
          >
            Constrain {preflight.suggested_piped_patch}
          </button>
        )}
      </div>

      {/* Popover: Raw EXPLAIN indexes = 1 Breakdown */}
      {inspectOpen && (
        <div className="absolute left-3 top-full mt-1 z-40 w-[440px] max-w-[92vw] rounded-md bg-[#15151a] border border-[#2e2e38] shadow-2xl p-3 text-xs font-mono space-y-2">
          <div className="flex items-center justify-between border-b border-[#24242c] pb-1.5">
            <span className="text-[#ededf0] font-semibold">EXPLAIN indexes = 1</span>
            <button
              type="button"
              onClick={() => setInspectOpen(false)}
              className="text-[#71717a] hover:text-white cursor-pointer"
            >
              esc
            </button>
          </div>
          {preflight.sorting_key && (
            <div className="text-[11px] text-[#a0a0ab]">
              <span className="text-[#666672]">table order: </span>({preflight.sorting_key})
            </div>
          )}
          {preflight.key_condition && (
            <div className="text-[11px] text-[#34d399] break-all">
              <span className="text-[#666672]">condition: </span>
              {preflight.key_condition}
            </div>
          )}
          {preflight.indexes && preflight.indexes.length > 0 && (
            <div className="space-y-1 pt-1">
              {preflight.indexes.map((idx, i) => (
                <div
                  key={i}
                  className="flex items-center justify-between bg-[#0f0f13] px-2 py-1 rounded border border-[#22222a] text-[11px]"
                >
                  <span className="text-[#ededf0]">{idx.Type}</span>
                  <span className="text-[#8a8a96]">{idx['Search Algorithm'] || idx.Condition || 'scan'}</span>
                  <span className="text-[#e5a93c]">
                    {idx['Selected Granules']}/{idx['Initial Granules']} marks
                  </span>
                </div>
              ))}
            </div>
          )}
          {preflight.applied_rewrites && preflight.applied_rewrites.length > 0 && (
            <div className="pt-1 border-t border-[#24242c] space-y-0.5 text-[10.5px] text-[#8a8a96]">
              {preflight.applied_rewrites.map((rw, i) => (
                <div key={i}>↳ {rw}</div>
              ))}
            </div>
          )}
        </div>
      )}
    </div>
  );
};
