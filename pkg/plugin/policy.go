package plugin

import (
	"context"
	"net/http"
	"os"
	"time"
)

// Principal represents the authenticated caller executing queries against the control plane.
type Principal struct {
	UserID   string            `json:"user_id"`
	Email    string            `json:"email,omitempty"`
	TenantID string            `json:"tenant_id"`
	Team     string            `json:"team,omitempty"`
	Roles    []string          `json:"roles"`
	Attrs    map[string]string `json:"attrs,omitempty"`
}

// DefaultLocalPrincipal returns the single-user principal, honoring optional EE default
// tenant/role environment variables when configured.
func DefaultLocalPrincipal() Principal {
	tenant := os.Getenv("GRANULE_DEFAULT_TENANT")
	if tenant == "" {
		tenant = "default"
	}
	role := os.Getenv("GRANULE_DEFAULT_ROLE")
	if role == "" {
		role = "admin"
	}
	team := os.Getenv("GRANULE_DEFAULT_TEAM")
	if team == "" {
		team = "platform"
	}
	return Principal{
		UserID:   "local-dev",
		TenantID: tenant,
		Team:     team,
		Roles:    []string{role},
		Attrs:    map[string]string{"mode": "oss"},
	}
}

// QueryLimits mirrors execution caps so plugins can tighten budgets without circular imports.
type QueryLimits struct {
	MaxBytesToRead   uint64        `json:"max_bytes_to_read"`
	MaxRowsToRead    uint64        `json:"max_rows_to_read"`
	MaxExecutionTime time.Duration `json:"max_execution_time"`
	ReadOnlyMode     uint8         `json:"read_only_mode"`
}

// PolicyMutation describes row-level predicates, masked columns, and budget overrides
// injected by an Enterprise governance plugin before SQL compilation.
type PolicyMutation struct {
	MandatoryPredicates []RowPredicate `json:"mandatory_predicates,omitempty"`
	RedactedColumns     []string       `json:"redacted_columns,omitempty"`
	QuotaKey            string         `json:"quota_key,omitempty"`
	AppliedRules        []string       `json:"applied_rules,omitempty"`
}

// RowPredicate enforces a mandatory equality or IN constraint at the AST/SQL boundary.
type RowPredicate struct {
	Field    string   `json:"field"`
	Operator string   `json:"operator"` // "==" or "in"
	Value    string   `json:"value,omitempty"`
	Values   []string `json:"values,omitempty"`
}

// ASTPolicyMutator is a no-op in OSS builds. Enterprise builds register RBAC and quota
// mutators to enforce multi-tenant isolation over shared ClickHouse clusters.
type ASTPolicyMutator interface {
	Name() string
	EvaluatePolicy(ctx context.Context, p Principal, datasetID, database, table string) (PolicyMutation, error)
	EnforceLimits(ctx context.Context, p Principal, base QueryLimits) (QueryLimits, error)
}

// AuthProvider extracts a Principal from incoming HTTP requests (OIDC/JWT in EE; local principal in OSS).
type AuthProvider interface {
	Authenticate(r *http.Request) (Principal, error)
}

// NoopPolicyMutator is the default open-source policy implementation.
type NoopPolicyMutator struct{}

func (NoopPolicyMutator) Name() string { return "oss-noop" }

func (NoopPolicyMutator) EvaluatePolicy(_ context.Context, _ Principal, _, _, _ string) (PolicyMutation, error) {
	return PolicyMutation{}, nil
}

func (NoopPolicyMutator) EnforceLimits(_ context.Context, _ Principal, base QueryLimits) (QueryLimits, error) {
	return base, nil
}

// ColumnView describes a single physical table column for SQL policy rewriting.
type ColumnView struct {
	Name      string `json:"name"`
	Type      string `json:"type"`
	IsNumeric bool   `json:"is_numeric"`
}

// TableSchemaView exposes lightweight physical table metadata to policy plugins without cyclic imports.
type TableSchemaView struct {
	Database string       `json:"database"`
	Table    string       `json:"table"`
	Engine   string       `json:"engine"`
	Columns  []ColumnView `json:"columns"`
}

// SchemaResolver looks up physical table columns during multi-table SQL AST rewriting.
type SchemaResolver func(database, table string) *TableSchemaView

// SQLPolicyRewriter is an optional extension implemented by Enterprise RBAC plugins to
// parse and rewrite multi-table SQL ASTs (CTEs, subqueries, UNION ALL, JOINs) for
// mandatory tenant isolation and PII masking.
type SQLPolicyRewriter interface {
	RewriteGovernedSQL(
		ctx context.Context,
		p Principal,
		defaultDB string,
		sql string,
		resolveSchema SchemaResolver,
	) (rewrittenSQL string, appliedRules []string, err error)
}

// PreflightMetrics supplies EXPLAIN indexes = 1 mark and byte scan metrics to quota plugins.
type PreflightMetrics struct {
	Database         string   `json:"database"`
	Table            string   `json:"table"`
	SortingKey       string   `json:"sorting_key"`
	SortingKeyCols   []string `json:"sorting_key_cols"`
	PrimaryKeyHit    bool     `json:"primary_key_hit"`
	SelectedGranules uint64   `json:"selected_granules"`
	TotalGranules    uint64   `json:"total_granules"`
	EstimatedBytes   uint64   `json:"estimated_bytes"`
}

// QuotaDecision reports whether a pre-flight plan passes per-team mark/byte circuit breakers.
type QuotaDecision struct {
	Allowed             bool   `json:"allowed"`
	Reason              string `json:"reason,omitempty"`
	SuggestedFix        string `json:"suggested_fix,omitempty"`
	SuggestedPipedPatch string `json:"suggested_piped_patch,omitempty"`
	MaxMarksAllowed     uint64 `json:"max_marks_allowed,omitempty"`
	MaxBytesAllowed     uint64 `json:"max_bytes_allowed,omitempty"`
}

// PreflightQuotaChecker is an optional extension implemented by ee/quotas.
type PreflightQuotaChecker interface {
	CheckPreflightQuota(ctx context.Context, p Principal, metrics PreflightMetrics) QuotaDecision
}

// HeaderSimAuthProvider resolves the local principal by default, while allowing governance
// headers (X-Granule-Tenant / X-Granule-Role / X-Granule-Sim-*) in EE and governance previews.
type HeaderSimAuthProvider struct{}

func firstHeader(r *http.Request, keys ...string) string {
	for _, k := range keys {
		if v := r.Header.Get(k); v != "" {
			return v
		}
	}
	return ""
}

func (HeaderSimAuthProvider) Authenticate(r *http.Request) (Principal, error) {
	p := DefaultLocalPrincipal()
	if p.Attrs == nil {
		p.Attrs = map[string]string{}
	}
	if team := firstHeader(r, "X-Granule-Team", "X-Granule-Sim-Team"); team != "" {
		p.Team = team
	}
	if tenant := firstHeader(r, "X-Granule-Tenant", "X-Granule-Sim-Tenant"); tenant != "" {
		p.TenantID = tenant
	}
	if role := firstHeader(r, "X-Granule-Role", "X-Granule-Sim-Role"); role != "" {
		p.Roles = []string{role}
	}
	if tier := firstHeader(r, "X-Granule-Tier", "X-Granule-Sim-Tier"); tier != "" {
		p.Attrs["allowed_tier"] = tier
	}
	if maxMarks := firstHeader(r, "X-Granule-Max-Marks", "X-Granule-Sim-Max-Marks"); maxMarks != "" {
		p.Attrs["max_marks"] = maxMarks
	}
	if maxBytes := firstHeader(r, "X-Granule-Max-Bytes", "X-Granule-Sim-Max-Bytes"); maxBytes != "" {
		p.Attrs["max_bytes"] = maxBytes
	}
	return p, nil
}
