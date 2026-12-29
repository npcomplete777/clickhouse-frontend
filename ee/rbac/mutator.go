package rbac

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
)

// EnterprisePolicyMutator implements AST-enforced multi-tenant row-level RBAC,
// financial/PII column redaction, and role-tiered byte scan budgets for BYOC deployments.
type EnterprisePolicyMutator struct{}

func NewMutator() *EnterprisePolicyMutator {
	return &EnterprisePolicyMutator{}
}

func (m *EnterprisePolicyMutator) Name() string {
	return "ee-rbac-governance"
}

func (m *EnterprisePolicyMutator) EvaluatePolicy(
	_ context.Context,
	p plugin.Principal,
	_, _, table string,
) (plugin.PolicyMutation, error) {
	role := "admin"
	if len(p.Roles) > 0 {
		role = strings.ToLower(p.Roles[0])
	}

	if role == "admin" && (p.Attrs == nil || p.Attrs["allowed_tier"] == "") {
		return plugin.PolicyMutation{
			QuotaKey: p.Team + ":" + p.UserID,
		}, nil
	}

	mut := plugin.PolicyMutation{
		QuotaKey: p.Team + ":" + role,
	}

	lowerTbl := strings.ToLower(table)

	// 1. Row-level tenant tier isolation injected into MergeTree PREWHERE / WHERE
	if tier := p.Attrs["allowed_tier"]; tier != "" {
		if strings.Contains(lowerTbl, "ledger") {
			mut.MandatoryPredicates = append(mut.MandatoryPredicates, plugin.RowPredicate{
				Field:    "account_tier",
				Operator: "==",
				Value:    tier,
			})
			mut.AppliedRules = append(mut.AppliedRules, fmt.Sprintf("row-scope: account_tier == %q", tier))
		} else if strings.Contains(lowerTbl, "checkout") {
			mut.MandatoryPredicates = append(mut.MandatoryPredicates, plugin.RowPredicate{
				Field:    "merchant_tier",
				Operator: "==",
				Value:    tier,
			})
			mut.AppliedRules = append(mut.AppliedRules, fmt.Sprintf("row-scope: merchant_tier == %q", tier))
		}
	} else if role == "clearing_sre" || role == "payments_sre" {
		if strings.Contains(lowerTbl, "logs") || strings.Contains(lowerTbl, "spans") {
			mut.MandatoryPredicates = append(mut.MandatoryPredicates, plugin.RowPredicate{
				Field:    "service",
				Operator: "in",
				Values:   []string{"rail-gateway", "ledger-sequencer", "quorum-raft"},
			})
			mut.AppliedRules = append(mut.AppliedRules, "team-scope: clearing services only")
		}
	}

	// 2. Column-level financial & operator PII masking
	if role == "support_viewer" || role == "auditor_masked" {
		if strings.Contains(lowerTbl, "ledger") {
			mut.RedactedColumns = append(mut.RedactedColumns, "amount_usd", "operator_handle")
			mut.AppliedRules = append(mut.AppliedRules, "redacted: amount_usd, operator_handle")
		} else if strings.Contains(lowerTbl, "checkout") {
			mut.RedactedColumns = append(mut.RedactedColumns, "cart_usd", "customer_email")
			mut.AppliedRules = append(mut.AppliedRules, "redacted: cart_usd, customer_email")
		}
	}

	return mut, nil
}

func (m *EnterprisePolicyMutator) EnforceLimits(
	_ context.Context,
	p plugin.Principal,
	base plugin.QueryLimits,
) (plugin.QueryLimits, error) {
	role := "admin"
	if len(p.Roles) > 0 {
		role = strings.ToLower(p.Roles[0])
	}

	out := base
	switch role {
	case "support_viewer", "auditor_masked":
		const capBytes = 250 * 1024 * 1024
		if out.MaxBytesToRead == 0 || out.MaxBytesToRead > capBytes {
			out.MaxBytesToRead = capBytes
		}
		if out.MaxExecutionTime > 10*time.Second {
			out.MaxExecutionTime = 10 * time.Second
		}
	case "clearing_sre", "payments_sre":
		const capBytes = 2 * 1024 * 1024 * 1024
		if out.MaxBytesToRead == 0 || out.MaxBytesToRead > capBytes {
			out.MaxBytesToRead = capBytes
		}
	}
	return out, nil
}
