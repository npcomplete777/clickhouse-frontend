export type SignalKind = 'wide_events' | 'logs' | 'traces' | 'metrics' | 'ai_traces';
export type QueryMode = 'piped' | 'sql' | 'promql';
export type RiskLevel = 'optimal' | 'elevated' | 'blocked';

export interface Capabilities {
  mode: string;
  server_version: string;
  supports_native_json: boolean;
  supports_time_series: boolean;
  supports_progress_push: boolean;
  allow_telemetry_ingest: boolean;
}

export interface ConnectionView {
  id: string;
  name: string;
  mode: string;
  protocol: string;
  endpoints: string[];
  database: string;
  auth: {
    username: string;
    password?: string;
    token?: string;
  };
  read_only: boolean;
  capabilities?: Capabilities;
  connected: boolean;
  status_error?: string;
}

export interface ColumnPhysicalMeta {
  name: string;
  type: string;
  is_in_partition_key: boolean;
  is_in_sorting_key: boolean;
  is_in_primary_key: boolean;
  sorting_key_index: number;
  is_low_cardinality: boolean;
  is_json: boolean;
  is_map: boolean;
  compressed_bytes: number;
  uncompressed_bytes: number;
  index_tier: 'pk_prefix' | 'sorting_key' | 'partition_key' | 'low_cardinality' | 'attribute_bag' | 'unindexed';
}

export interface TablePhysicalMeta {
  database: string;
  name: string;
  engine: string;
  partition_key: string;
  sorting_key: string;
  primary_key: string;
  sorting_key_columns: string[];
  total_rows: number;
  total_bytes: number;
  uncompressed_bytes: number;
  total_marks: number;
  active_parts: number;
  columns: ColumnPhysicalMeta[];
}

export interface CanonicalMappings {
  timestamp: string;
  service?: string;
  severity?: string;
  body?: string;
  trace_id?: string;
  span_id?: string;
  parent_span_id?: string;
  duration_ns?: string;
  duration_ms?: string;
  metric_name?: string;
  metric_value?: string;
  cost_usd?: string;
}

export interface AttributeBag {
  column: string;
  prefix?: string;
  storage: 'native_json' | 'map_string' | 'json_string';
}

export interface DatasetGuardrails {
  require_time_filter: boolean;
  max_lookback_window?: string;
  max_bytes_per_query?: number;
  max_rows_per_query?: number;
}

export interface FieldSuggestion {
  field: string;
  physical_type: string;
  index_tier: string;
  sorting_key_index: number;
  semantic_role?: string;
  badge: string;
  score: number;
}

export interface DatasetLens {
  id: string;
  name: string;
  description?: string;
  connection_id: string;
  database: string;
  table: string;
  kind: SignalKind;
  preset?: string;
  fields: CanonicalMappings;
  attribute_bags?: AttributeBag[];
  guardrails: DatasetGuardrails;
  default_query?: string;
  capabilities: string[];
  physical?: TablePhysicalMeta;
  suggestions?: FieldSuggestion[];
  yaml?: string;
}

export interface SavedView {
  id: string;
  name: string;
  description?: string;
  dataset_id: string;
  query_mode: QueryMode;
  query_text: string;
  time_range: string;
}

export interface FilterChip {
  id: string;
  field: string;
  op: string;
  value: string;
  values?: string[];
  enabled: boolean;
}

export interface ExplainIndexUsage {
  Type: string;
  Keys?: string[];
  Condition?: string;
  'Search Algorithm'?: string;
  'Initial Parts': number;
  'Selected Parts': number;
  'Initial Granules': number;
  'Selected Granules': number;
}

export interface PreflightReport {
  compiled_sql: string;
  histogram_sql?: string;
  normalized_piped?: string;
  chips?: FilterChip[];
  has_aggregation: boolean;
  risk: RiskLevel;
  primary_key_hit: boolean;
  partition_hit: boolean;
  search_algorithm?: string;
  key_condition?: string;
  sorting_key?: string;
  selected_parts: number;
  total_parts: number;
  selected_granules: number;
  total_granules: number;
  pruning_ratio_pct: number;
  estimated_bytes_to_read: number;
  budget_bytes_limit: number;
  explain_latency_ms: number;
  warnings?: string[];
  suggested_fix?: string;
  suggested_piped_patch?: string;
  applied_rewrites?: string[];
  policy_rules?: string[];
  indexes?: ExplainIndexUsage[];
}

export interface ExecutionEvent {
  query_id: string;
  stage: 'running' | 'streaming' | 'completed' | 'error';
  rows_read: number;
  bytes_read: number;
  total_rows_approx: number;
  result_rows: number;
  elapsed_ms: number;
  profile_blocks?: number;
  error?: string;
}

export interface ArrowWireProgress {
  wireBytes: number;
  chunks: number;
  preflight?: PreflightReport | null;
}

export interface ArrowWireMetrics {
  wireBytes: number;
  chunks: number;
  decodeMs: number;
  totalElapsedMs: number;
  rowCount: number;
  rowsPerSec: number;
  viaWorker: boolean;
  preflight?: PreflightReport | null;
}

export interface HistogramRow {
  bucket_ts: string;
  series_group: string;
  count: number;
}

export interface LensTimeBounds {
  total_rows: number;
  min_time?: string;
  max_time?: string;
}

export interface PatternCluster {
  signature: string;
  count: number;
  share_pct: number;
  top_service?: string;
  top_severity?: string;
  sample_body: string;
  sample_trace_id?: string;
  filter_anchor: string;
  sparkline: number[];
}

export interface PatternClusterResult {
  field: string;
  total_events: number;
  elapsed_ms: number;
  executed_sql: string;
  clusters: PatternCluster[];
}

export interface TopologyNode {
  service: string;
  spans: number;
  errors: number;
  error_pct: number;
  p95_ms: number;
  ai_model?: string;
  ai_tokens?: number;
}

export interface TopologyEdge {
  source: string;
  target: string;
  calls: number;
  errors: number;
  error_pct: number;
  avg_ms: number;
  p95_ms: number;
}

export interface TopologyGraph {
  lens_id: string;
  elapsed_ms: number;
  nodes: TopologyNode[];
  edges: TopologyEdge[];
}

export interface TraceSummary {
  trace_id: string;
  start_time: string;
  root_service: string;
  root_span_name: string;
  duration_ms: number;
  span_count: number;
  error_spans: number;
  services: string[];
  ai_model: string;
  ai_tokens: number;
}

export interface TraceDetail {
  trace_id: string;
  spans: Record<string, unknown>[];
  correlated_logs: Record<string, unknown>[];
  genai_runs?: Record<string, unknown>[];
  business_events: Record<string, unknown>[];
}

export interface BubbleUpValueDiff {
  value: string;
  anomaly_count: number;
  baseline_count: number;
  anomaly_pct: number;
  baseline_pct: number;
  delta_pct: number;
  lift_ratio: number;
}

export interface BubbleUpDimensionDiff {
  field: string;
  source_type: string;
  max_abs_delta: number;
  top_divergent: string;
  piped_filter: string;
  values: BubbleUpValueDiff[];
}

export interface BubbleUpResult {
  anomaly_predicate: string;
  spike_start?: string;
  spike_end?: string;
  anomaly_rows: number;
  baseline_rows: number;
  elapsed_ms: number;
  executed_sql: string;
  dimensions: BubbleUpDimensionDiff[];
}

export interface PKMissEntry {
  table: string;
  sorting_key: string;
  missing_prefix_col: string;
  execution_count: number;
  wasted_read_bytes: number;
  wasted_read_rows: number;
  read_to_result_ratio: number;
  waste_severity_pct: number;
  sample_query: string;
}

export interface DDLRecommendation {
  id: string;
  target_table: string;
  kind: string;
  title: string;
  rationale: string;
  estimated_savings: string;
  ddl: string;
  explain_validated?: boolean;
  validation_summary?: string;
}

export interface VerifiedDDLRecommendation extends DDLRecommendation {
  explain_validated?: boolean;
  validation_summary?: string;
  before_bytes?: number;
  after_bytes?: number;
}

export interface FinOpsSnapshot {
  vitals?: {
    uptime_seconds: number;
    memory_tracking_bytes: number;
    active_queries: number;
    active_merges: number;
    mark_cache_bytes: number;
  };
  running_processes?: {
    query_id: string;
    user: string;
    elapsed_ms: number;
    read_rows: number;
    read_bytes: number;
    memory_usage: number;
    query_preview: string;
  }[];
  total_compressed_bytes: number;
  total_uncompressed_bytes: number;
  overall_compression: number;
  total_active_parts: number;
  tables: {
    database: string;
    table: string;
    engine: string;
    sorting_key: string;
    active_parts: number;
    total_rows: number;
    total_marks: number;
    compressed_bytes: number;
    uncompressed_bytes: number;
    compression_ratio: number;
    health_status: string;
    advisory?: string;
  }[];
  top_columns: {
    database: string;
    table: string;
    column: string;
    type: string;
    in_sorting_key: boolean;
    compressed_bytes: number;
    uncompressed_bytes: number;
    compression_ratio: number;
    share_of_table_pct: number;
  }[];
  expensive_queries: {
    query_id: string;
    event_time: string;
    user: string;
    duration_ms: number;
    read_rows: number;
    read_bytes: number;
    result_rows: number;
    memory_usage: number;
    rows_per_result: number;
    efficiency_grade: string;
    query_preview: string;
  }[];
  pk_miss_heatmap?: PKMissEntry[];
  verified_recommendations?: VerifiedDDLRecommendation[];
  recommendations: DDLRecommendation[];
}

export interface AuditEntry {
  query_id: string;
  connection_id: string;
  dataset_id?: string;
  principal_id: string;
  team?: string;
  query_mode: string;
  input_query: string;
  compiled_sql: string;
  risk_level: string;
  estimated_bytes: number;
  actual_bytes: number;
  result_rows: number;
  elapsed_ms: number;
  status: string;
  created_at: string;
}

export interface MCPToolDescriptor {
  name: string;
  description: string;
  sample_args: Record<string, unknown>;
}

export interface SimGovernanceProfile {
  id: string;
  label: string;
  shortLabel: string;
  simEnterprise: boolean;
  headers: Record<string, string>;
}

export const GOVERNANCE_PROFILES: SimGovernanceProfile[] = [
  {
    id: 'oss-root',
    label: 'Root Principal (Unrestricted)',
    shortLabel: 'root · unrestricted',
    simEnterprise: false,
    headers: {},
  },
  {
    id: 'ee-acme-analyst',
    label: 'Enterprise RBAC: Acme Corp Analyst (tenant_id=acme-corp, PII Email Masked)',
    shortLabel: 'EE: Acme Analyst (Masked)',
    simEnterprise: true,
    headers: {
      'X-Granule-Sim-Tenant': 'acme-corp',
      'X-Granule-Sim-Role': 'tenant_analyst',
      'X-Granule-Sim-Team': 'checkout-analytics',
    },
  },
  {
    id: 'ee-principal-tier',
    label: 'Tenant Policy · Principal Accounts',
    shortLabel: 'rbac · tier=principal',
    simEnterprise: true,
    headers: {
      'X-Granule-Sim-Role': 'tenant_analyst',
      'X-Granule-Sim-Team': 'principal-ops',
      'X-Granule-Sim-Tier': 'principal',
    },
  },
  {
    id: 'ee-burst-tier',
    label: 'Tenant Policy · Burst Accounts Only',
    shortLabel: 'rbac · tier=burst',
    simEnterprise: true,
    headers: {
      'X-Granule-Sim-Role': 'tenant_analyst',
      'X-Granule-Sim-Team': 'burst-ops',
      'X-Granule-Sim-Tier': 'burst',
    },
  },
  {
    id: 'ee-clearing-sre',
    label: 'Team Scope · Clearing Rail SRE (2 GiB Cap)',
    shortLabel: 'rbac · clearing-sre',
    simEnterprise: true,
    headers: {
      'X-Granule-Sim-Role': 'clearing_sre',
      'X-Granule-Sim-Team': 'clearing',
    },
  },
  {
    id: 'ee-auditor-masked',
    label: 'Support Auditor ($USD & Operator Redacted)',
    shortLabel: 'rbac · pii-redacted',
    simEnterprise: true,
    headers: {
      'X-Granule-Sim-Role': 'support_viewer',
      'X-Granule-Sim-Team': 'audit',
    },
  },
];
