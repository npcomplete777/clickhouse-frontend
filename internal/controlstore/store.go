package controlstore

import (
	"context"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

// SavedView persists an engineer's investigation query, visualization mode, and time window.
type SavedView struct {
	ID           string    `json:"id"`
	Name         string    `json:"name"`
	Description  string    `json:"description,omitempty"`
	DatasetID    string    `json:"dataset_id"`
	QueryMode    string    `json:"query_mode"` // "piped" | "sql"
	QueryText    string    `json:"query_text"`
	TimeRange    string    `json:"time_range"` // e.g., "1h", "6h", "24h"
	VisualConfig string    `json:"visual_config,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// AuditEntry records governed query executions for cost attribution and FinOps review.
type AuditEntry struct {
	QueryID        string    `json:"query_id"`
	ConnectionID   string    `json:"connection_id"`
	DatasetID      string    `json:"dataset_id,omitempty"`
	PrincipalID    string    `json:"principal_id"`
	Team           string    `json:"team,omitempty"`
	QueryMode      string    `json:"query_mode"`
	InputQuery     string    `json:"input_query"`
	CompiledSQL    string    `json:"compiled_sql"`
	RiskLevel      string    `json:"risk_level"`
	EstimatedBytes uint64    `json:"estimated_bytes"`
	ActualBytes    uint64    `json:"actual_bytes"`
	ResultRows     uint64    `json:"result_rows"`
	ElapsedMs      int64     `json:"elapsed_ms"`
	Status         string    `json:"status"` // "ok" | "blocked" | "error"
	CreatedAt      time.Time `json:"created_at"`
}

// ControlStore abstracts control-plane metadata persistence across pure-Go SQLite
// (local / single-node) and PostgreSQL (stateless multi-tenant enterprise control plane).
type ControlStore interface {
	// Connections
	UpsertConnection(ctx context.Context, cfg storage.ConnectionConfig) error
	GetConnection(ctx context.Context, id string) (*storage.ConnectionConfig, error)
	ListConnections(ctx context.Context) ([]storage.ConnectionConfig, error)
	DeleteConnection(ctx context.Context, id string) error

	// Semantic Dataset Lenses
	UpsertLens(ctx context.Context, lens semantic.DatasetLens) error
	GetLens(ctx context.Context, id string) (*semantic.DatasetLens, error)
	ListLenses(ctx context.Context, connectionID string) ([]semantic.DatasetLens, error)
	DeleteLens(ctx context.Context, id string) error

	// Saved Views
	UpsertSavedView(ctx context.Context, view SavedView) error
	ListSavedViews(ctx context.Context, datasetID string) ([]SavedView, error)
	DeleteSavedView(ctx context.Context, id string) error

	// Query Governance Audit Log
	RecordAudit(ctx context.Context, entry AuditEntry) error
	ListAudit(ctx context.Context, limit int) ([]AuditEntry, error)

	Close() error
}
