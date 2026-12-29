package storage

import (
	"context"
	"io"
	"net"
	"time"
)

// DeploymentMode distinguishes local embedded/sandbox engines from remote clusters.
type DeploymentMode string

const (
	ModeLocalChDB   DeploymentMode = "local_chdb"
	ModeBYOCCluster DeploymentMode = "byoc_cluster"
	ModeManagedSaaS DeploymentMode = "managed_saas"
)

// Capabilities advertises what an underlying ClickHouse endpoint supports.
type Capabilities struct {
	Mode                 DeploymentMode `json:"mode"`
	ServerVersion        string         `json:"server_version"`
	SupportsNativeJSON   bool           `json:"supports_native_json"`
	SupportsTimeSeries   bool           `json:"supports_time_series"`
	SupportsProgressPush bool           `json:"supports_progress_push"`
	AllowTelemetryIngest bool           `json:"allow_telemetry_ingest"`
}

// DialContextFunc allows EE BYOC deployments to route connections over an outbound
// customer-VPC reverse tunnel without changing the query engine.
type DialContextFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// AuthCredentials holds credentials decrypted from ControlStore at connection open time.
type AuthCredentials struct {
	Username string `json:"username"`
	Password string `json:"password,omitempty"`
	Token    string `json:"token,omitempty"`
}

// ConnectionConfig describes how to connect to a ClickHouse cluster or local session.
type ConnectionConfig struct {
	ID              string          `json:"id"`
	Name            string          `json:"name"`
	Mode            DeploymentMode  `json:"mode"`
	Protocol        string          `json:"protocol"` // "native", "native_tls", "http", "http_tls", "chdb"
	Endpoints       []string        `json:"endpoints"`
	Database        string          `json:"database"`
	Auth            AuthCredentials `json:"auth"`
	ReadOnly        bool            `json:"read_only"`
	InitialWakeWait time.Duration   `json:"initial_wake_wait"`
	QueryTimeout    time.Duration   `json:"query_timeout"`
	CustomDialer    DialContextFunc `json:"-"`
}

// StorageProvider resolves connection configurations into executable EngineConns.
type StorageProvider interface {
	Mode() DeploymentMode
	Open(ctx context.Context, cfg ConnectionConfig) (EngineConn, error)
	Close() error
}

// ManagedProvisioner is an optional extension implemented only for a full Managed SaaS tier,
// keeping BYOC and local builds completely decoupled from cloud provisioning.
type ManagedProvisioner interface {
	StorageProvider
	ProvisionWorkspace(ctx context.Context, tenantID, region string) (ConnectionConfig, error)
	TeardownWorkspace(ctx context.Context, tenantID string) error
}

// EngineConn represents a pooled, governed handle to a ClickHouse cluster or local engine.
type EngineConn interface {
	Ping(ctx context.Context) error
	Capabilities(ctx context.Context) (Capabilities, error)

	// IntrospectCatalog queries system.tables, system.columns, and system.parts for schema mapping.
	IntrospectCatalog(ctx context.Context, dbFilter string) ([]TablePhysicalMeta, error)

	// ExplainPreflight runs EXPLAIN indexes = 1, json = 1 to estimate granules/bytes before execution.
	ExplainPreflight(ctx context.Context, sql string, params map[string]any) (*PreflightPlan, error)

	// QueryArrowStream executes a guarded query and streams Apache Arrow IPC RecordBatches,
	// invoking onEvent asynchronously as ClickHouse reports progress and profile info.
	QueryArrowStream(
		ctx context.Context,
		req QueryExecutionRequest,
		onEvent func(ExecutionEvent),
	) (io.ReadCloser, error)

	// QueryJSONRows executes a lightweight analytical metadata query (e.g. BubbleUp / FinOps)
	// returning structured row maps while still enforcing ExecutionLimits.
	QueryJSONRows(
		ctx context.Context,
		req QueryExecutionRequest,
	) ([]map[string]any, []ColumnMetaLite, error)

	// KillQuery cancels an in-flight query via context cancellation and KILL QUERY.
	KillQuery(ctx context.Context, queryID string) error

	Close() error
}

// WritableEngineConn is optionally implemented by local / dev mode connections to support
// zero-dependency OTLP telemetry ingestion and sample dataset seeding.
type WritableEngineConn interface {
	EngineConn
	ExecDDL(ctx context.Context, sql string) error
	InsertRows(ctx context.Context, table string, columns []string, rows [][]any) error
}

// ColumnMetaLite carries column name and physical ClickHouse type.
type ColumnMetaLite struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// QueryExecutionRequest encapsulates a single governed query execution.
type QueryExecutionRequest struct {
	QueryID  string          `json:"query_id"`
	QuotaKey string          `json:"quota_key,omitempty"`
	SQL      string          `json:"sql"`
	Params   map[string]any  `json:"params,omitempty"`
	Limits   ExecutionLimits `json:"limits"`
}

// ExecutionLimits maps directly to ClickHouse session/query safety settings.
type ExecutionLimits struct {
	MaxBytesToRead   uint64        `json:"max_bytes_to_read"`
	MaxRowsToRead    uint64        `json:"max_rows_to_read"`
	MaxExecutionTime time.Duration `json:"max_execution_time"`
	ReadOnlyMode     uint8         `json:"read_only_mode"` // 2 on BYOC connections; 0 on local writable sandbox
}

// DefaultExecutionLimits provides safe interactive defaults for exploratory UI queries.
func DefaultExecutionLimits(readOnly bool) ExecutionLimits {
	ro := uint8(0)
	if readOnly {
		ro = 2
	}
	return ExecutionLimits{
		MaxBytesToRead:   10 * 1024 * 1024 * 1024, // 10 GiB default ceiling
		MaxRowsToRead:    50_000_000,              // 50M rows ceiling
		MaxExecutionTime: 30 * time.Second,
		ReadOnlyMode:     ro,
	}
}

// ExecutionEvent reports live progress packets from ClickHouse during query execution.
type ExecutionEvent struct {
	QueryID         string        `json:"query_id"`
	Stage           string        `json:"stage"` // "running", "streaming", "completed", "error"
	RowsRead        uint64        `json:"rows_read"`
	BytesRead       uint64        `json:"bytes_read"`
	TotalRowsApprox uint64        `json:"total_rows_approx"`
	ResultRows      uint64        `json:"result_rows"`
	ElapsedMs       int64         `json:"elapsed_ms"`
	Elapsed         time.Duration `json:"-"`
	ProfileBlocks   uint64        `json:"profile_blocks,omitempty"`
	Error           string        `json:"error,omitempty"`
}
