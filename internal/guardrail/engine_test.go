package guardrail

import (
	"context"
	"errors"
	"testing"

	"github.com/npcomplete777/clickhouse-frontend/internal/ql"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
)

// denyingPolicy is an ASTPolicyMutator + SQLPolicyRewriter that rejects every raw SQL query,
// standing in for ee/rbac refusing e.g. system.query_log for a tenant principal.
type denyingPolicy struct{ plugin.NoopPolicyMutator }

func (denyingPolicy) RewriteGovernedSQL(context.Context, plugin.Principal, string, string, plugin.SchemaResolver) (string, []string, error) {
	return "", nil, errors.New("RBAC policy blocks tenant access to system.query_log")
}

// Blocked queries must come back with a non-nil request stub and an explicit block kind.
// A nil request here previously crashed the Arrow handler (HTTP 500) while auditing the denial.
func TestBlockedQueriesReturnRequestStubAndBlockKind(t *testing.T) {
	ctx := context.Background()

	t.Run("policy denial", func(t *testing.T) {
		eng := NewEngine(denyingPolicy{})
		req, rep, err := eng.CompileAndPreflight(ctx, plugin.DefaultLocalPrincipal(),
			ql.QueryInput{Mode: ql.ModeRawSQL, Query: "SELECT query FROM system.query_log LIMIT 5"},
			nil, nil, nil, true)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if req == nil || req.QueryID == "" {
			t.Fatalf("expected non-nil request stub with QueryID, got %+v", req)
		}
		if rep.Risk != RiskBlocked || rep.BlockKind != BlockPolicy || !rep.IsAuthorizationBlock() {
			t.Fatalf("expected policy authorization block, got risk=%s kind=%q", rep.Risk, rep.BlockKind)
		}
		if rep.BlockReason == "" {
			t.Fatalf("expected a block reason")
		}
	})

	t.Run("mutating SQL", func(t *testing.T) {
		eng := NewEngine(nil)
		req, rep, err := eng.CompileAndPreflight(ctx, plugin.DefaultLocalPrincipal(),
			ql.QueryInput{Mode: ql.ModeRawSQL, Query: "DROP TABLE otel.traces"},
			nil, nil, nil, true)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if req == nil || req.QueryID == "" {
			t.Fatalf("expected non-nil request stub, got %+v", req)
		}
		if rep.BlockKind != BlockReadOnly || !rep.IsAuthorizationBlock() {
			t.Fatalf("expected readonly authorization block, got kind=%q", rep.BlockKind)
		}
	})

	t.Run("cost blocks are overridable", func(t *testing.T) {
		for _, k := range []string{BlockBudget, BlockQuota} {
			if (&PreflightReport{BlockKind: k}).IsAuthorizationBlock() {
				t.Fatalf("%s must not be treated as an authorization block", k)
			}
		}
	})
}
