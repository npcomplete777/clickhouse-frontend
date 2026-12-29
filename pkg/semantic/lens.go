package semantic

import (
	"fmt"
	"strings"

	"gopkg.in/yaml.v3"
)

// SignalKind defines the primary semantic domain of a ClickHouse dataset lens.
type SignalKind string

const (
	SignalWideEvents SignalKind = "wide_events"
	SignalLogs       SignalKind = "logs"
	SignalTraces     SignalKind = "traces"
	SignalMetrics    SignalKind = "metrics"
	SignalAITraces   SignalKind = "ai_traces"
)

// AttributeStorageType defines how dynamic key-value attributes are physically stored in ClickHouse.
const (
	StorageNativeJSON = "native_json" // Modern ClickHouse JSON column type (max_dynamic_paths)
	StorageMapString  = "map_string"  // Map(LowCardinality(String), String) or Map(String, String)
	StorageJSONString = "json_string" // Raw String containing JSON (extracted via JSONExtract*)
)

// DatasetLens maps any physical ClickHouse table or view to visual and analytical primitives
// without forcing data re-ingestion into a rigid schema.
type DatasetLens struct {
	ID            string            `yaml:"id" json:"id"`
	Name          string            `yaml:"name" json:"name"`
	Description   string            `yaml:"description,omitempty" json:"description,omitempty"`
	ConnectionID  string            `yaml:"connection_id" json:"connection_id"`
	Database      string            `yaml:"database" json:"database"`
	Table         string            `yaml:"table" json:"table"`
	Kind          SignalKind        `yaml:"kind" json:"kind"`
	Preset        string            `yaml:"preset,omitempty" json:"preset,omitempty"`
	Fields        CanonicalMappings `yaml:"fields" json:"fields"`
	AttributeBags []AttributeBag    `yaml:"attribute_bags,omitempty" json:"attribute_bags,omitempty"`
	Guardrails    DatasetGuardrails `yaml:"guardrails" json:"guardrails"`
	DefaultQuery  string            `yaml:"default_query,omitempty" json:"default_query,omitempty"`
}

// CanonicalMappings binds domain roles to physical ClickHouse column names or expressions.
type CanonicalMappings struct {
	Timestamp    string   `yaml:"timestamp" json:"timestamp"`
	Service      string   `yaml:"service,omitempty" json:"service,omitempty"`
	Severity     string   `yaml:"severity,omitempty" json:"severity,omitempty"`
	Body         string   `yaml:"body,omitempty" json:"body,omitempty"`
	TraceID      string   `yaml:"trace_id,omitempty" json:"trace_id,omitempty"`
	SpanID       string   `yaml:"span_id,omitempty" json:"span_id,omitempty"`
	ParentSpanID string   `yaml:"parent_span_id,omitempty" json:"parent_span_id,omitempty"`
	DurationNs   string   `yaml:"duration_ns,omitempty" json:"duration_ns,omitempty"`
	DurationMs   string   `yaml:"duration_ms,omitempty" json:"duration_ms,omitempty"`
	MetricName   string   `yaml:"metric_name,omitempty" json:"metric_name,omitempty"`
	MetricValue  string   `yaml:"metric_value,omitempty" json:"metric_value,omitempty"`
	CostUSD      string   `yaml:"cost_usd,omitempty" json:"cost_usd,omitempty"`
	RevenueCents string   `yaml:"revenue_cents,omitempty" json:"revenue_cents,omitempty"`
	TenantID     string   `yaml:"tenant_id,omitempty" json:"tenant_id,omitempty"`
	JoinKeys     []string `yaml:"join_keys,omitempty" json:"join_keys,omitempty"`
}

// AttributeBag instructs the AST SQL compiler how to extract high-cardinality dynamic paths.
type AttributeBag struct {
	Column  string `yaml:"column" json:"column"`
	Prefix  string `yaml:"prefix,omitempty" json:"prefix,omitempty"` // Optional alias prefix in piped DSL (e.g. "attr" or "res")
	Storage string `yaml:"storage" json:"storage"`                   // "native_json" | "map_string" | "json_string"
}

// DatasetGuardrails defines per-dataset scan safety boundaries.
type DatasetGuardrails struct {
	RequireTimeFilter bool   `yaml:"require_time_filter" json:"require_time_filter"`
	MaxLookbackWindow string `yaml:"max_lookback_window,omitempty" json:"max_lookback_window,omitempty"`
	MaxBytesPerQuery  uint64 `yaml:"max_bytes_per_query,omitempty" json:"max_bytes_per_query,omitempty"`
	MaxRowsPerQuery   uint64 `yaml:"max_rows_per_query,omitempty" json:"max_rows_per_query,omitempty"`
}

// Capabilities returns the active UI capabilities unlocked by this lens's field mappings.
func (l *DatasetLens) Capabilities() []string {
	var caps []string
	if l.Fields.Timestamp != "" {
		caps = append(caps, "time_indexed", "histogram", "bubbleup")
	}
	if l.Fields.Body != "" || l.Kind == SignalLogs {
		caps = append(caps, "log_stream")
	}
	if l.Fields.TraceID != "" {
		caps = append(caps, "trace_pivot")
	}
	if (l.Kind == SignalTraces || l.Kind == SignalAITraces) && l.Fields.TraceID != "" && l.Fields.SpanID != "" {
		caps = append(caps, "trace_waterfall")
	}
	if l.Kind == SignalAITraces {
		caps = append(caps, "ai_trajectory")
	}
	if l.Fields.DurationNs != "" || l.Fields.DurationMs != "" {
		caps = append(caps, "latency_quantiles")
	}
	if len(l.AttributeBags) > 0 {
		caps = append(caps, "dynamic_attributes")
	}
	return caps
}

// Validate checks that mandatory fields are configured.
func (l *DatasetLens) Validate() error {
	if strings.TrimSpace(l.Database) == "" || strings.TrimSpace(l.Table) == "" {
		return fmt.Errorf("database and table are required")
	}
	if strings.TrimSpace(l.Name) == "" {
		l.Name = fmt.Sprintf("%s.%s", l.Database, l.Table)
	}
	if l.Kind == "" {
		l.Kind = SignalWideEvents
	}
	for _, bag := range l.AttributeBags {
		switch bag.Storage {
		case StorageNativeJSON, StorageMapString, StorageJSONString:
		default:
			return fmt.Errorf("unsupported attribute bag storage %q for column %q", bag.Storage, bag.Column)
		}
	}
	return nil
}

// ToYAML serializes the DatasetLens for GitOps / config-as-code export.
func (l *DatasetLens) ToYAML() (string, error) {
	b, err := yaml.Marshal(l)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// FromYAML parses a YAML DatasetLens specification.
func FromYAML(raw string) (*DatasetLens, error) {
	var lens DatasetLens
	if err := yaml.Unmarshal([]byte(raw), &lens); err != nil {
		return nil, err
	}
	if err := lens.Validate(); err != nil {
		return nil, err
	}
	return &lens, nil
}
