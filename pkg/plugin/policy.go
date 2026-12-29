package plugin

import (
	"context"
	"net/http"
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

// DefaultLocalPrincipal returns the unrestricted single-user principal for local/OSS runs.
func DefaultLocalPrincipal() Principal {
	return Principal{
		UserID:   "local-dev",
		TenantID: "default",
		Team:     "platform",
		Roles:    []string{"admin"},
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

// HeaderSimAuthProvider resolves the local principal by default, while allowing optional
// governance simulation headers (X-Granule-Sim-Team / X-Granule-Sim-Role) in demo/EE previews.
type HeaderSimAuthProvider struct{}

func (HeaderSimAuthProvider) Authenticate(r *http.Request) (Principal, error) {
	p := DefaultLocalPrincipal()
	if team := r.Header.Get("X-Granule-Sim-Team"); team != "" {
		p.Team = team
	}
	if tenant := r.Header.Get("X-Granule-Sim-Tenant"); tenant != "" {
		p.TenantID = tenant
	}
	if role := r.Header.Get("X-Granule-Sim-Role"); role != "" {
		p.Roles = []string{role}
	}
	if tier := r.Header.Get("X-Granule-Sim-Tier"); tier != "" {
		if p.Attrs == nil {
			p.Attrs = map[string]string{}
		}
		p.Attrs["allowed_tier"] = tier
	}
	return p, nil
}
