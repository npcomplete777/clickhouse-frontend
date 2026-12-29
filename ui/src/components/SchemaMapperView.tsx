import React, { useEffect, useState } from 'react';
import { Plus, RefreshCw } from 'lucide-react';
import { ConnectionView, DatasetLens, SignalKind, TablePhysicalMeta } from '../types/api';
import { api } from '../lib/api';
import { formatBytes } from '../lib/arrowClient';
import { SelectMenu } from './ui/SelectMenu';

interface SchemaMapperViewProps {
  connections: ConnectionView[];
  lenses: DatasetLens[];
  onRefreshAll: () => Promise<void>;
  onOpenLensInExplorer: (lensId: string) => void;
  onToast: (msg: string) => void;
}

export const SchemaMapperView: React.FC<SchemaMapperViewProps> = ({
  connections,
  lenses,
  onRefreshAll,
  onOpenLensInExplorer,
  onToast,
}) => {
  const [tables, setTables] = useState<TablePhysicalMeta[]>([]);
  const [activeConnId, setActiveConnId] = useState<string>(connections[0]?.id || 'default');
  const [loadingTables, setLoadingTables] = useState<boolean>(false);
  const [selectedTable, setSelectedTable] = useState<TablePhysicalMeta | null>(null);
  const [draftLens, setDraftLens] = useState<DatasetLens | null>(null);
  const [yamlMode, setYamlMode] = useState<boolean>(false);
  const [yamlText, setYamlText] = useState<string>('');

  const [showConnForm, setShowConnForm] = useState<boolean>(false);
  const [connName, setConnName] = useState<string>('BYOC Replica');
  const [connEndpoint, setConnEndpoint] = useState<string>('127.0.0.1:9000');
  const [connProto, setConnProto] = useState<string>('native');
  const [connDB, setConnDB] = useState<string>('meridian');
  const [connUser, setConnUser] = useState<string>('default');
  const [connPass, setConnPass] = useState<string>('');

  const loadCatalog = async (refresh = false, connOverride = activeConnId) => {
    setLoadingTables(true);
    try {
      const res = await api.listCatalogTables(connOverride, '', refresh);
      const filtered = (res.tables || []).filter(
        (t) => t.database !== 'system' || t.name === 'query_log' || t.name === 'part_log',
      );
      setTables(filtered);
      if (!selectedTable && filtered.length > 0) {
        handlePickTable(filtered[0]);
      }
    } catch (err: unknown) {
      onToast(err instanceof Error ? err.message : 'Catalog introspection failed');
    } finally {
      setLoadingTables(false);
    }
  };

  useEffect(() => {
    loadCatalog(false);
  }, []);

  const handlePickTable = async (tbl: TablePhysicalMeta) => {
    setSelectedTable(tbl);
    const existing = lenses.find((l) => l.database === tbl.database && l.table === tbl.name);
    if (existing) {
      setDraftLens(existing);
      setYamlText(existing.yaml || '');
      return;
    }
    try {
      const connId = connections[0]?.id || 'default';
      const det = await api.detectLens(connId, tbl.database, tbl.name);
      setDraftLens(det.lens);
      setYamlText(det.yaml);
    } catch (err: unknown) {
      onToast(err instanceof Error ? err.message : 'Auto-detect failed');
    }
  };

  const handleAutoDetect = async () => {
    if (!selectedTable) return;
    try {
      const connId = connections[0]?.id || 'default';
      const det = await api.detectLens(connId, selectedTable.database, selectedTable.name);
      setDraftLens(det.lens);
      setYamlText(det.yaml);
      onToast(`Inferred ${det.lens.preset || det.lens.kind} mapping`);
    } catch (err: unknown) {
      onToast(err instanceof Error ? err.message : 'Auto-detect failed');
    }
  };

  const handleToggleYAMLMode = async () => {
    if (!yamlMode && draftLens) {
      try {
        const res = await api.lensToYAML(draftLens);
        setYamlText(res.yaml);
      } catch (err: unknown) {
        onToast(err instanceof Error ? err.message : 'Failed to serialize YAML');
      }
      setYamlMode(true);
    } else if (yamlMode) {
      try {
        const res = await api.lensFromYAML(yamlText);
        setDraftLens({
          ...draftLens,
          ...res.lens,
          capabilities: draftLens?.capabilities || [],
        });
        setYamlMode(false);
      } catch (err: unknown) {
        onToast(err instanceof Error ? err.message : 'Invalid YAML specification');
      }
    }
  };

  const handleDeleteCurrentLens = async () => {
    if (!draftLens?.id) return;
    try {
      await api.deleteLens(draftLens.id);
      await onRefreshAll();
      onToast(`Unmounted lens ${draftLens.name}`);
    } catch (err: unknown) {
      onToast(err instanceof Error ? err.message : 'Failed to delete lens');
    }
  };

  const handleSaveLens = async () => {
    try {
      let savedId = '';
      if (yamlMode) {
        const res = await api.importLensYAML(yamlText);
        savedId = res.lens.id;
      } else if (draftLens) {
        const res = await api.upsertLens(draftLens);
        savedId = res.lens.id;
        setYamlText(res.yaml);
      }
      await onRefreshAll();
      onToast('Saved semantic lens');
      if (savedId) onOpenLensInExplorer(savedId);
    } catch (err: unknown) {
      onToast(err instanceof Error ? err.message : 'Failed to save lens');
    }
  };

  const handleAddConnection = async () => {
    try {
      const res = await api.upsertConnection({
        name: connName,
        mode: 'byoc_cluster',
        protocol: connProto,
        endpoints: [connEndpoint],
        database: connDB,
        auth: { username: connUser, password: connPass },
        read_only: true,
      });
      await api.testConnection(res.id);
      await onRefreshAll();
      setShowConnForm(false);
      onToast(`Registered read-only endpoint ${connEndpoint}`);
    } catch (err: unknown) {
      onToast(err instanceof Error ? err.message : 'Connection failed');
    }
  };

  const colOptions = [
    { value: '', label: '— unmapped —' },
    ...(selectedTable?.columns.map((c) => ({
      value: c.name,
      label: c.name,
      meta: c.type,
    })) || []),
  ];

  return (
    <div className="flex flex-col h-full bg-[#0f0f12] overflow-hidden">
      {/* Top Endpoints Strip */}
      <div className="px-4 py-2 border-b border-[#202026] bg-[#111115] shrink-0">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-2.5 flex-wrap text-xs font-mono">
            <span className="micro-label mr-1">endpoints</span>
            {connections.map((c) => (
              <span
                key={c.id}
                onClick={() => {
                  setActiveConnId(c.id);
                  loadCatalog(false, c.id);
                }}
                className={`inline-flex items-center gap-2 px-2.5 py-1 rounded border cursor-pointer ${
                  activeConnId === c.id
                    ? 'bg-[#1c1a16] border-[#e5a93c]/60'
                    : 'bg-[#16161b] border-[#26262f]'
                }`}
              >
                <span
                  className="w-1.5 h-1.5 rounded-full"
                  style={{ backgroundColor: c.connected ? '#34d399' : '#ef6461' }}
                />
                <span className="text-[#ededf0]">{c.name}</span>
                <span className="text-[#666672]">{c.endpoints.join(',')}</span>
                {c.capabilities && (
                  <span className="text-[#8a8a96]">v{c.capabilities.server_version}</span>
                )}
                {c.id !== 'default' && (
                  <button
                    type="button"
                    onClick={async (e) => {
                      e.stopPropagation();
                      await api.deleteConnection(c.id);
                      await onRefreshAll();
                      setActiveConnId('default');
                      loadCatalog(true, 'default');
                      onToast(`Removed connection ${c.name}`);
                    }}
                    className="text-[#666672] hover:text-[#ef6461] ml-1 cursor-pointer"
                    title="Remove connection"
                  >
                    ×
                  </button>
                )}
              </span>
            ))}
          </div>

          <button
            type="button"
            onClick={() => setShowConnForm((v) => !v)}
            className="inline-flex items-center gap-1 px-2.5 py-1 rounded bg-[#16161b] hover:bg-[#1e1e26] border border-[#282832] text-xs text-[#d4d4dc] cursor-pointer"
          >
            <Plus className="w-3.5 h-3.5" />
            Add BYOC Cluster
          </button>
        </div>

        {showConnForm && (
          <div className="mt-2.5 pt-2.5 border-t border-[#1e1e24] grid grid-cols-1 sm:grid-cols-6 gap-2 items-end text-xs">
            <div>
              <span className="micro-label block mb-1">label</span>
              <input
                value={connName}
                onChange={(e) => setConnName(e.target.value)}
                className="w-full bg-[#0b0b0e] border border-[#26262f] rounded px-2 py-1 text-white"
              />
            </div>
            <div>
              <span className="micro-label block mb-1">host:port</span>
              <input
                value={connEndpoint}
                onChange={(e) => setConnEndpoint(e.target.value)}
                className="w-full bg-[#0b0b0e] border border-[#26262f] rounded px-2 py-1 font-mono text-white"
              />
            </div>
            <div>
              <span className="micro-label block mb-1">protocol</span>
              <SelectMenu
                compact
                value={connProto}
                onChange={setConnProto}
                widthClass="w-44"
                options={[
                  { value: 'native', label: 'native (:9000)' },
                  { value: 'native_tls', label: 'native_tls (:9440)' },
                  { value: 'http', label: 'http (:8123)' },
                  { value: 'http_tls', label: 'https (:8443)' },
                ]}
              />
            </div>
            <div>
              <span className="micro-label block mb-1">database</span>
              <input
                value={connDB}
                onChange={(e) => setConnDB(e.target.value)}
                className="w-full bg-[#0b0b0e] border border-[#26262f] rounded px-2 py-1 font-mono text-white"
              />
            </div>
            <div>
              <span className="micro-label block mb-1">credentials</span>
              <div className="flex gap-1">
                <input
                  value={connUser}
                  onChange={(e) => setConnUser(e.target.value)}
                  placeholder="user"
                  className="w-1/2 bg-[#0b0b0e] border border-[#26262f] rounded px-2 py-1 font-mono text-white"
                />
                <input
                  type="password"
                  value={connPass}
                  onChange={(e) => setConnPass(e.target.value)}
                  placeholder="pass"
                  className="w-1/2 bg-[#0b0b0e] border border-[#26262f] rounded px-2 py-1 font-mono text-white"
                />
              </div>
            </div>
            <button
              type="button"
              onClick={handleAddConnection}
              className="px-3 py-1 rounded bg-[#e5a93c] text-black font-semibold cursor-pointer"
            >
              Verify & Save
            </button>
          </div>
        )}
      </div>

      {/* Main Split: Physical Tables | Semantic Lens Contract */}
      <div className="flex-1 flex min-h-0 overflow-hidden">
        <aside className="w-80 lg:w-88 shrink-0 border-r border-[#202026] bg-[#0d0d10] flex flex-col overflow-hidden">
          <div className="h-9 px-3 border-b border-[#1e1e24] flex items-center justify-between">
            <span className="micro-label">system.tables ({tables.length})</span>
            <button
              type="button"
              onClick={() => loadCatalog(true)}
              className="text-[#787884] hover:text-white cursor-pointer"
            >
              <RefreshCw className={`w-3 h-3 ${loadingTables ? 'animate-spin' : ''}`} />
            </button>
          </div>

          <div className="flex-1 overflow-y-auto divide-y divide-[#18181e]">
            {tables.map((t) => {
              const key = `${t.database}.${t.name}`;
              const isSelected = selectedTable?.database === t.database && selectedTable?.name === t.name;
              const isMapped = lenses.some((l) => l.database === t.database && l.table === t.name);

              return (
                <div
                  key={key}
                  onClick={() => handlePickTable(t)}
                  className={`px-3 py-2.5 cursor-pointer transition ${
                    isSelected
                      ? 'bg-[#191815] border-l-2 border-l-[#e5a93c]'
                      : 'hover:bg-[#141419]'
                  }`}
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-xs font-mono font-medium text-[#ededf0] truncate">{key}</span>
                    {isMapped && (
                      <span className="w-1.5 h-1.5 rounded-full bg-[#34d399]" title="Lens mounted" />
                    )}
                  </div>
                  <div className="flex items-center justify-between mt-1 text-[11px] font-mono text-[#666672]">
                    <span>{t.engine}</span>
                    <span>
                      {Number(t.total_rows).toLocaleString()} · {formatBytes(t.total_bytes)}
                    </span>
                  </div>
                  {t.sorting_key && (
                    <div className="mt-1 text-[10.5px] font-mono text-[#8a8a96] truncate">
                      ({t.sorting_key})
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        </aside>

        <div className="flex-1 flex flex-col min-w-0 overflow-hidden">
          {!selectedTable || !draftLens ? (
            <div className="flex-1 flex items-center justify-center text-xs font-mono text-[#666672]">
              select a physical table
            </div>
          ) : (
            <>
              <div className="h-10 px-4 border-b border-[#202026] bg-[#111115] flex items-center justify-between gap-2 shrink-0">
                <div className="flex items-center gap-2 font-mono text-xs">
                  <span className="text-[#787884]">{selectedTable.database}.</span>
                  <span className="text-white font-semibold">{selectedTable.name}</span>
                </div>

                <div className="flex items-center gap-2">
                  {lenses.some((l) => l.id === draftLens.id) && lenses.length > 1 && (
                    <button
                      type="button"
                      onClick={handleDeleteCurrentLens}
                      className="px-2.5 py-1 rounded bg-[#1b1214] hover:bg-[#2a171a] border border-[#3d1e22] text-xs text-[#f28b82] cursor-pointer"
                    >
                      Unmount
                    </button>
                  )}
                  <button
                    type="button"
                    onClick={handleAutoDetect}
                    className="px-2.5 py-1 rounded bg-[#16161b] hover:bg-[#1e1e26] border border-[#282832] text-xs text-[#c8c8d0] cursor-pointer"
                  >
                    Infer roles
                  </button>
                  <button
                    type="button"
                    onClick={handleToggleYAMLMode}
                    className="px-2.5 py-1 rounded bg-[#16161b] hover:bg-[#1e1e26] border border-[#282832] text-xs font-mono text-[#c8c8d0] cursor-pointer"
                  >
                    {yamlMode ? 'Form' : 'YAML'}
                  </button>
                  <button
                    type="button"
                    onClick={handleSaveLens}
                    className="px-3 py-1 rounded bg-[#e5a93c] hover:bg-[#f0b84d] text-[#0a0a0c] font-semibold text-xs cursor-pointer"
                  >
                    Mount Lens
                  </button>
                </div>
              </div>

              <div className="flex-1 overflow-y-auto p-4 space-y-5">
                {yamlMode ? (
                  <textarea
                    value={yamlText}
                    onChange={(e) => setYamlText(e.target.value)}
                    spellCheck={false}
                    className="code-font w-full h-[420px] bg-[#0b0b0e] border border-[#22222a] rounded p-3 text-xs font-mono text-[#d4d4dc] focus:outline-none focus:border-[#e5a93c]"
                  />
                ) : (
                  <>
                    <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
                      <div className="md:col-span-2">
                        <span className="micro-label block mb-1">display name</span>
                        <input
                          value={draftLens.name}
                          onChange={(e) => setDraftLens({ ...draftLens, name: e.target.value })}
                          className="w-full bg-[#131317] border border-[#25252d] rounded px-2.5 py-1.5 text-xs text-white focus:outline-none focus:border-[#e5a93c]"
                        />
                      </div>
                      <div>
                        <span className="micro-label block mb-1">signal class</span>
                        <SelectMenu
                          value={draftLens.kind}
                          onChange={(val) => setDraftLens({ ...draftLens, kind: val as SignalKind })}
                          widthClass="w-64"
                          options={[
                            { value: 'wide_events', label: 'wide_events' },
                            { value: 'logs', label: 'logs' },
                            { value: 'traces', label: 'traces' },
                            { value: 'ai_traces', label: 'ai_traces' },
                            { value: 'metrics', label: 'metrics' },
                          ]}
                        />
                      </div>
                    </div>

                    <div>
                      <span className="micro-label block mb-2">canonical column bindings</span>
                      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-2.5">
                        {(
                          [
                            ['timestamp', 'timestamp'],
                            ['service', 'service / entity'],
                            ['severity', 'status / level'],
                            ['body', 'summary / message'],
                            ['trace_id', 'trace_id'],
                            ['span_id', 'span_id'],
                            ['parent_span_id', 'parent_span_id'],
                            ['duration_ms', 'duration_ms'],
                            ['cost_usd', 'amount_usd'],
                          ] as const
                        ).map(([roleKey, label]) => (
                          <div
                            key={roleKey}
                            className="bg-[#121216] border border-[#202026] rounded p-2.5 flex flex-col gap-1"
                          >
                            <span className="text-[10.5px] font-mono text-[#787884]">{label}</span>
                            <SelectMenu
                              compact
                              value={draftLens.fields[roleKey] || ''}
                              onChange={(val) =>
                                setDraftLens({
                                  ...draftLens,
                                  fields: { ...draftLens.fields, [roleKey]: val },
                                })
                              }
                              widthClass="w-64"
                              options={colOptions}
                            />
                          </div>
                        ))}
                      </div>
                    </div>

                    <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
                      <div className="bg-[#121216] border border-[#202026] rounded p-3 space-y-2.5">
                        <span className="micro-label block">attribute bags & scan budget</span>
                        {draftLens.attribute_bags && draftLens.attribute_bags.length > 0 ? (
                          draftLens.attribute_bags.map((bag, i) => (
                            <div
                              key={i}
                              className="flex items-center justify-between px-2.5 py-1.5 rounded bg-[#0c0c0f] border border-[#1d1d23] text-xs font-mono"
                            >
                              <span className="text-[#ededf0]">{bag.column}</span>
                              <span className="text-[#8a8a96]">{bag.storage}</span>
                            </div>
                          ))
                        ) : (
                          <div className="text-xs font-mono text-[#666672]">no JSON/Map columns</div>
                        )}

                        <div className="pt-2">
                          <span className="text-[10.5px] font-mono text-[#787884] block mb-1">
                            max_bytes_per_query circuit breaker
                          </span>
                          <SelectMenu
                            compact
                            value={String(draftLens.guardrails.max_bytes_per_query || 5368709120)}
                            onChange={(val) =>
                              setDraftLens({
                                ...draftLens,
                                guardrails: {
                                  ...draftLens.guardrails,
                                  max_bytes_per_query: Number(val),
                                },
                              })
                            }
                            widthClass="w-64"
                            options={[
                              { value: '1048576', label: '1 MiB', meta: 'strict test' },
                              { value: '268435456', label: '256 MiB', meta: 'interactive' },
                              { value: '1073741824', label: '1 GiB', meta: 'team default' },
                              { value: '5368709120', label: '5 GiB', meta: 'heavy olap' },
                            ]}
                          />
                        </div>
                      </div>

                      <div className="bg-[#121216] border border-[#202026] rounded p-3">
                        <span className="micro-label block mb-2">physical schema & index rank</span>
                        <div className="max-h-52 overflow-y-auto divide-y divide-[#1a1a20] text-[11.5px] font-mono">
                          {selectedTable.columns.map((c) => (
                            <div key={c.name} className="py-1 flex items-center justify-between gap-2">
                              <span className="text-[#ededf0]">{c.name}</span>
                              <div className="flex items-center gap-3">
                                <span className="text-[#666672]">{c.type}</span>
                                <span
                                  className={`text-[10px] w-24 text-right ${
                                    c.index_tier === 'pk_prefix' || c.index_tier === 'sorting_key'
                                      ? 'text-[#34d399]'
                                      : 'text-[#666672]'
                                  }`}
                                >
                                  {c.index_tier}
                                </span>
                              </div>
                            </div>
                          ))}
                        </div>
                      </div>
                    </div>
                  </>
                )}
              </div>
            </>
          )}
        </div>
      </div>
    </div>
  );
};
