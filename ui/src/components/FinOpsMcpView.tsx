import React, { useEffect, useState } from 'react';
import { Copy, Play, RefreshCw } from 'lucide-react';
import { AuditEntry, FinOpsSnapshot, MCPToolDescriptor, SimGovernanceProfile } from '../types/api';
import { api } from '../lib/api';
import { formatBytes } from '../lib/arrowClient';
import { SelectMenu } from './ui/SelectMenu';

interface FinOpsMcpViewProps {
  governance: SimGovernanceProfile;
  onToast: (msg: string) => void;
}

export const FinOpsMcpView: React.FC<FinOpsMcpViewProps> = ({ governance, onToast }) => {
  const [snapshot, setSnapshot] = useState<FinOpsSnapshot | null>(null);
  const [audits, setAudits] = useState<AuditEntry[]>([]);
  const [loading, setLoading] = useState<boolean>(false);

  const [tools, setTools] = useState<MCPToolDescriptor[]>([]);
  const [selectedTool, setSelectedTool] = useState<string>('preflight_query');
  const [toolArgsText, setToolArgsText] = useState<string>('{}');
  const [mcpOutput, setMcpOutput] = useState<string>('');
  const [mcpRunning, setMcpRunning] = useState<boolean>(false);

  const loadFinOps = async () => {
    setLoading(true);
    try {
      const [finRes, mcpRes] = await Promise.all([api.getFinOpsSnapshot(''), api.listMCPTools()]);
      setSnapshot(finRes.snapshot);
      setAudits(finRes.audits || []);
      const tList = mcpRes.tools || [];
      setTools(tList);
      if (tList.length > 0) {
        const match = tList.find((t) => t.name === selectedTool) || tList[0];
        setSelectedTool(match.name);
        setToolArgsText(JSON.stringify(match.sample_args || {}, null, 2));
      }
    } catch (err: unknown) {
      onToast(err instanceof Error ? err.message : 'Failed to load cluster internals');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    loadFinOps();
  }, []);

  const handleSelectTool = (name: string) => {
    setSelectedTool(name);
    const desc = tools.find((t) => t.name === name);
    if (desc) setToolArgsText(JSON.stringify(desc.sample_args || {}, null, 2));
  };

  const handleInvokeMCP = async () => {
    setMcpRunning(true);
    try {
      const parsed = JSON.parse(toolArgsText || '{}');
      const res = await api.callMCPTool(selectedTool, parsed, governance);
      setMcpOutput(JSON.stringify(res.result, null, 2));
    } catch (err: unknown) {
      setMcpOutput(
        JSON.stringify({ error: err instanceof Error ? err.message : String(err) }, null, 2),
      );
    } finally {
      setMcpRunning(false);
    }
  };

  return (
    <div className="flex flex-col h-full bg-[#0f0f12] overflow-y-auto">
      {/* Flush Architectural 5-Column Telemetry Strip */}
      <div className="grid grid-cols-2 lg:grid-cols-5 border-b border-[#202026] bg-[#111115] divide-x divide-[#202026] shrink-0">
        <div className="px-4 py-3">
          <span className="micro-label block">compressed disk</span>
          <div className="text-lg font-mono font-semibold text-white mt-0.5">
            {formatBytes(snapshot?.total_compressed_bytes || 0)}
          </div>
          <span className="text-[11px] font-mono text-[#666672]">
            raw {formatBytes(snapshot?.total_uncompressed_bytes || 0)}
          </span>
        </div>

        <div className="px-4 py-3">
          <span className="micro-label block">codec ratio</span>
          <div className="text-lg font-mono font-semibold text-[#34d399] mt-0.5">
            {snapshot?.overall_compression || 1}×
          </div>
          <span className="text-[11px] font-mono text-[#666672]">
            {snapshot?.total_active_parts || 0} active parts
          </span>
        </div>

        <div className="px-4 py-3">
          <span className="micro-label block">server memory</span>
          <div className="text-lg font-mono font-semibold text-white mt-0.5">
            {formatBytes(snapshot?.vitals?.memory_tracking_bytes || 0)}
          </div>
          <span className="text-[11px] font-mono text-[#666672]">
            mark cache {formatBytes(snapshot?.vitals?.mark_cache_bytes || 0)}
          </span>
        </div>

        <div className="px-4 py-3">
          <span className="micro-label block">runtime pool</span>
          <div className="text-lg font-mono font-semibold text-white mt-0.5">
            {snapshot?.running_processes?.length || 0} queries
          </div>
          <span className="text-[11px] font-mono text-[#666672]">
            {snapshot?.vitals?.active_merges || 0} active merges
          </span>
        </div>

        <div className="px-4 py-3 flex items-center justify-between col-span-2 lg:col-span-1">
          <div>
            <span className="micro-label block">recommended ddl</span>
            <div className="text-lg font-mono font-semibold text-[#e5a93c] mt-0.5">
              {snapshot?.recommendations?.length || 0}
            </div>
            <span className="text-[11px] font-mono text-[#666672]">projections & rollups</span>
          </div>
          <button
            type="button"
            onClick={loadFinOps}
            className="p-1.5 rounded bg-[#18181e] border border-[#26262f] text-[#a0a0ab] hover:text-white cursor-pointer"
          >
            <RefreshCw className={`w-3.5 h-3.5 ${loading ? 'animate-spin' : ''}`} />
          </button>
        </div>
      </div>

      {/* Live In-Flight system.processes Banner (shown whenever queries are active) */}
      {snapshot?.running_processes && snapshot.running_processes.length > 0 && (
        <div className="px-4 py-2.5 border-b border-[#202026] bg-[#141310] space-y-1.5 shrink-0">
          <span className="micro-label block text-[#e5a93c]">
            in-flight processes (system.processes)
          </span>
          {snapshot.running_processes.map((proc) => (
            <div
              key={proc.query_id}
              className="flex items-center justify-between gap-3 text-xs font-mono bg-[#0d0d10] border border-[#26241d] rounded px-2.5 py-1.5"
            >
              <span className="text-[#ededf0] truncate flex-1">{proc.query_preview}</span>
              <span className="text-[#8a8a96] shrink-0">
                {proc.elapsed_ms}ms · {formatBytes(proc.read_bytes)} · mem {formatBytes(proc.memory_usage)}
              </span>
              <button
                type="button"
                onClick={async () => {
                  await api.killQuery(proc.query_id);
                  onToast(`Sent KILL QUERY for ${proc.query_id}`);
                  loadFinOps();
                }}
                className="px-2 py-0.5 rounded bg-[#2c1618] border border-[#5c262a] text-[#f28b82] text-[11px] cursor-pointer shrink-0"
              >
                Kill
              </button>
            </div>
          ))}
        </div>
      )}

      {/* Middle Split: MergeTree Part & Column Footprint | Projection & MV DDL */}
      <div className="grid grid-cols-1 xl:grid-cols-12 border-b border-[#202026] divide-y xl:divide-y-0 xl:divide-x divide-[#202026]">
        <div className="xl:col-span-7 p-4 space-y-4">
          <span className="micro-label block">mergetree storage & column footprint</span>
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs font-mono">
              <thead>
                <tr className="text-[10px] uppercase text-[#666672] border-b border-[#1f1f26]">
                  <th className="py-1.5 pr-2 font-medium">table</th>
                  <th className="py-1.5 px-2 font-medium text-right">rows</th>
                  <th className="py-1.5 px-2 font-medium text-right">marks</th>
                  <th className="py-1.5 px-2 font-medium text-right">disk</th>
                  <th className="py-1.5 px-2 font-medium text-right">ratio</th>
                  <th className="py-1.5 pl-3 font-medium">sorting key</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[#18181e]">
                {(snapshot?.tables || []).map((t) => (
                  <tr key={`${t.database}.${t.table}`}>
                    <td className="py-1.5 pr-2 text-[#ededf0]">
                      {t.database}.{t.table}
                    </td>
                    <td className="py-1.5 px-2 text-right text-[#b8b8c2]">
                      {t.total_rows.toLocaleString()}
                    </td>
                    <td className="py-1.5 px-2 text-right text-[#b8b8c2]">
                      {t.total_marks.toLocaleString()}
                    </td>
                    <td className="py-1.5 px-2 text-right text-[#ededf0]">
                      {formatBytes(t.compressed_bytes)}
                    </td>
                    <td className="py-1.5 px-2 text-right text-[#34d399]">{t.compression_ratio}×</td>
                    <td className="py-1.5 pl-3 text-[#787884] truncate max-w-[200px]">
                      {t.sorting_key}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          <div className="space-y-1.5 pt-2">
            <span className="micro-label block">heaviest physical columns</span>
            {(snapshot?.top_columns || []).slice(0, 6).map((c) => (
              <div
                key={`${c.table}.${c.column}`}
                className="flex items-center gap-3 text-[11.5px] font-mono py-1"
              >
                <span className="w-44 truncate text-[#d4d4dc]">
                  {c.table}.<span className="text-white">{c.column}</span>
                </span>
                <span className="w-36 truncate text-[#666672]">{c.type}</span>
                <div className="flex-1 h-1.5 bg-[#19191f] rounded-[1px] overflow-hidden">
                  <div
                    className="h-full bg-[#e5a93c]"
                    style={{ width: `${Math.min(c.share_of_table_pct, 100)}%` }}
                  />
                </div>
                <span className="w-16 text-right text-[#a0a0ab]">
                  {formatBytes(c.compressed_bytes)}
                </span>
              </div>
            ))}
          </div>
        </div>

        <div className="xl:col-span-5 p-4 space-y-3">
          <span className="micro-label block">synthesized projections & materialized views</span>
          <div className="space-y-3 max-h-80 overflow-y-auto pr-1">
            {(snapshot?.recommendations || []).map((rec) => (
              <div
                key={rec.id}
                className="bg-[#121216] border border-[#22222a] rounded p-3 space-y-1.5"
              >
                <div className="flex items-center justify-between text-[10.5px] font-mono">
                  <span className="text-[#e5a93c] lowercase">{rec.kind}</span>
                  <span className="text-[#34d399]">{rec.estimated_savings}</span>
                </div>
                <div className="text-xs font-medium text-white">{rec.title}</div>
                <div className="relative">
                  <pre className="text-[10.5px] font-mono text-[#b8b8c2] bg-[#0a0a0c] border border-[#1d1d23] rounded p-2 overflow-x-auto">
                    {rec.ddl}
                  </pre>
                  <button
                    type="button"
                    onClick={() => {
                      navigator.clipboard.writeText(rec.ddl);
                      onToast('Copied ClickHouse DDL');
                    }}
                    className="absolute top-1.5 right-1.5 inline-flex items-center gap-1 px-1.5 py-0.5 rounded bg-[#1b1b22] hover:bg-[#272730] text-[10px] font-mono text-[#d4d4dc] cursor-pointer"
                  >
                    <Copy className="w-2.5 h-2.5" />
                    copy
                  </button>
                </div>
              </div>
            ))}
          </div>
        </div>
      </div>

      {/* Bottom Split: MCP Guarded Agent Harness | Query Audit Log */}
      <div className="grid grid-cols-1 xl:grid-cols-12 divide-y xl:divide-y-0 xl:divide-x divide-[#202026]">
        <div className="xl:col-span-6 p-4 space-y-2.5">
          <div className="flex items-center justify-between gap-2">
            <span className="micro-label">mcp agent harness (granule mcp)</span>
            <div className="flex items-center gap-2">
              <SelectMenu
                compact
                value={selectedTool}
                onChange={handleSelectTool}
                widthClass="w-64"
                options={tools.map((t) => ({
                  value: t.name,
                  label: t.name,
                }))}
              />
              <button
                type="button"
                onClick={handleInvokeMCP}
                disabled={mcpRunning}
                className="inline-flex items-center gap-1.5 px-2.5 py-1 rounded bg-[#e5a93c] hover:bg-[#f0b84d] text-black font-semibold text-xs cursor-pointer"
              >
                <Play className="w-3 h-3 fill-current" />
                Invoke
              </button>
            </div>
          </div>

          <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
            <textarea
              value={toolArgsText}
              onChange={(e) => setToolArgsText(e.target.value)}
              rows={8}
              spellCheck={false}
              className="code-font w-full bg-[#0a0a0c] border border-[#202026] rounded p-2.5 text-[11px] font-mono text-[#d4d4dc] focus:outline-none focus:border-[#e5a93c]"
            />
            <pre className="w-full h-[170px] overflow-auto bg-[#0a0a0c] border border-[#202026] rounded p-2.5 text-[10.5px] font-mono text-[#b8b8c2]">
              {mcpOutput || '// invoke tool to inspect cost-bounded agent response'}
            </pre>
          </div>
        </div>

        <div className="xl:col-span-6 p-4 space-y-3">
          {snapshot?.expensive_queries && snapshot.expensive_queries.length > 0 && (
            <div className="space-y-1.5">
              <span className="micro-label block">heaviest recent scans (system.query_log)</span>
              <div className="max-h-36 overflow-y-auto divide-y divide-[#18181e] text-[11px] font-mono">
                {snapshot.expensive_queries.slice(0, 6).map((q) => (
                  <div key={q.query_id} className="py-1.5 flex items-center justify-between gap-2">
                    <span
                      className={`px-1.5 py-0.5 rounded text-[10px] shrink-0 ${
                        q.efficiency_grade === 'A'
                          ? 'bg-[#13261f] text-[#34d399]'
                          : q.efficiency_grade === 'B'
                            ? 'bg-[#1f2018] text-[#e5a93c]'
                            : 'bg-[#281517] text-[#ef6461]'
                      }`}
                      title={`Scan ratio: ${q.rows_per_result} rows read per result row`}
                    >
                      {q.efficiency_grade}
                    </span>
                    <span className="text-[#b8b8c2] truncate flex-1" title={q.query_preview}>
                      {q.query_preview}
                    </span>
                    <span className="text-[#666672] shrink-0">
                      {formatBytes(q.read_bytes)} · {q.duration_ms}ms
                    </span>
                  </div>
                ))}
              </div>
            </div>
          )}

          <div className="space-y-1.5">
            <span className="micro-label block">control-plane governance audit log</span>
            <div className="max-h-40 overflow-y-auto divide-y divide-[#18181e] text-[11.5px] font-mono">
              {audits.slice(0, 12).map((a) => (
                <div key={a.query_id} className="py-1.5 space-y-0.5">
                  <div className="flex items-center justify-between">
                    <span className="inline-flex items-center gap-2">
                      <span
                        className="w-1.5 h-1.5 rounded-full"
                        style={{
                          backgroundColor:
                            a.risk_level === 'optimal'
                              ? '#34d399'
                              : a.risk_level === 'elevated'
                                ? '#e5a93c'
                                : '#ef6461',
                        }}
                      />
                      <span className="text-[#c8c8d0]">
                        {a.team || 'root'}/{a.principal_id}
                      </span>
                    </span>
                    <span className="text-[#666672]">
                      {a.result_rows} rows · {formatBytes(a.estimated_bytes)} · {a.elapsed_ms}ms
                    </span>
                  </div>
                  <div className="text-[#8a8a96] truncate">{a.input_query.replace(/\s+/g, ' ')}</div>
                </div>
              ))}
            </div>
          </div>
        </div>
      </div>
    </div>
  );
};
