package rbac

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
)

var (
	_ plugin.ASTPolicyMutator  = (*EnterprisePolicyMutator)(nil)
	_ plugin.SQLPolicyRewriter = (*EnterprisePolicyMutator)(nil)
)

// EnterprisePolicyMutator implements AST-enforced multi-tenant row-level RBAC,
// multi-table SQL AST rewriting, financial/PII column redaction, and role-tiered
// byte scan budgets for BYOC and multi-tenant Enterprise deployments.
type EnterprisePolicyMutator struct{}

// NewMutator creates a ready-to-use EnterprisePolicyMutator implementing both
// plugin.ASTPolicyMutator and plugin.SQLPolicyRewriter.
func NewMutator() *EnterprisePolicyMutator {
	return &EnterprisePolicyMutator{}
}

func (m *EnterprisePolicyMutator) Name() string {
	return "ee-rbac-governance"
}

func isScopedTenant(p plugin.Principal) bool {
	tid := strings.TrimSpace(p.TenantID)
	return tid != "" && !strings.EqualFold(tid, "default")
}

func primaryRole(p plugin.Principal) string {
	for _, r := range p.Roles {
		trimmed := strings.ToLower(strings.TrimSpace(r))
		if trimmed != "" {
			return trimmed
		}
	}
	if isScopedTenant(p) {
		return "viewer"
	}
	return "admin"
}

func normalizeDBTable(database, table string) (string, string) {
	db := strings.Trim(strings.TrimSpace(database), "`\"")
	tbl := strings.Trim(strings.TrimSpace(table), "`\"")
	if db == "" && strings.Contains(tbl, ".") {
		parts := strings.SplitN(tbl, ".", 2)
		db = strings.Trim(strings.TrimSpace(parts[0]), "`\"")
		tbl = strings.Trim(strings.TrimSpace(parts[1]), "`\"")
	}
	return db, tbl
}

func isSystemCatalogDB(db string) bool {
	return strings.EqualFold(db, "system") || strings.EqualFold(db, "information_schema")
}

// EvaluatePolicy computes mandatory row-level predicates and redacted PII/financial
// columns for Piped DSL and single-table DatasetLens queries.
func (m *EnterprisePolicyMutator) EvaluatePolicy(
	_ context.Context,
	p plugin.Principal,
	_, database, table string,
) (plugin.PolicyMutation, error) {
	db, tbl := normalizeDBTable(database, table)
	if isScopedTenant(p) && isSystemCatalogDB(db) {
		return plugin.PolicyMutation{}, fmt.Errorf(
			"rbac policy denied: tenant %q is prohibited from querying %s.%s",
			p.TenantID, db, tbl,
		)
	}
	return m.evaluateForSchema(p, db, tbl, nil)
}

func (m *EnterprisePolicyMutator) evaluateForSchema(
	p plugin.Principal,
	database, table string,
	schema *plugin.TableSchemaView,
) (plugin.PolicyMutation, error) {
	db, tbl := normalizeDBTable(database, table)
	scopedTenant := isScopedTenant(p)
	if scopedTenant && isSystemCatalogDB(db) {
		return plugin.PolicyMutation{}, fmt.Errorf(
			"rbac policy denied: tenant %q is prohibited from querying %s.%s",
			p.TenantID, db, tbl,
		)
	}

	role := primaryRole(p)
	team := p.Team
	if team == "" {
		team = "default"
	}

	effectiveSchema := schema
	if effectiveSchema == nil {
		effectiveSchema = builtinFallbackSchema(db, tbl)
	}

	quotaKey := team + ":" + role
	if scopedTenant {
		quotaKey = fmt.Sprintf("%s:%s:%s", p.TenantID, team, role)
	} else if role == "admin" && (p.Attrs == nil || p.Attrs["allowed_tier"] == "") {
		quotaKey = team + ":" + p.UserID
	}

	mut := plugin.PolicyMutation{
		QuotaKey: quotaKey,
	}

	if tbl == "" {
		return mut, nil
	}

	lowerDB := strings.ToLower(db)
	lowerTbl := strings.ToLower(tbl)

	// 1. Multi-tenant isolation: ALWAYS enforce tenant_id == p.TenantID when scoped to a tenant
	// on any table carrying tenant_id (even if the tenant user holds an "admin" role within their tenant).
	if scopedTenant && tableCarriesTenantID(lowerDB, lowerTbl, effectiveSchema) {
		mut.MandatoryPredicates = append(mut.MandatoryPredicates, plugin.RowPredicate{
			Field:    "tenant_id",
			Operator: "==",
			Value:    p.TenantID,
		})
		mut.AppliedRules = append(mut.AppliedRules, fmt.Sprintf("tenant-scope: tenant_id == %q", p.TenantID))
	}

	// 2. Legacy Meridian row-level tier & SRE service isolation
	tier := ""
	if p.Attrs != nil {
		tier = p.Attrs["allowed_tier"]
	}
	if tier != "" {
		if strings.Contains(lowerTbl, "ledger") && (effectiveSchema == nil || schemaHasColumn(effectiveSchema, "account_tier")) {
			mut.MandatoryPredicates = append(mut.MandatoryPredicates, plugin.RowPredicate{
				Field:    "account_tier",
				Operator: "==",
				Value:    tier,
			})
			mut.AppliedRules = append(mut.AppliedRules, fmt.Sprintf("row-scope: account_tier == %q", tier))
		} else if strings.Contains(lowerTbl, "checkout") && (effectiveSchema == nil || schemaHasColumn(effectiveSchema, "merchant_tier")) {
			mut.MandatoryPredicates = append(mut.MandatoryPredicates, plugin.RowPredicate{
				Field:    "merchant_tier",
				Operator: "==",
				Value:    tier,
			})
			mut.AppliedRules = append(mut.AppliedRules, fmt.Sprintf("row-scope: merchant_tier == %q", tier))
		}
	} else if role == "clearing_sre" || role == "payments_sre" {
		if strings.Contains(lowerTbl, "logs") || strings.Contains(lowerTbl, "spans") {
			if (effectiveSchema != nil && schemaHasColumn(effectiveSchema, "service")) || (effectiveSchema == nil && lowerDB != "otel") {
				mut.MandatoryPredicates = append(mut.MandatoryPredicates, plugin.RowPredicate{
					Field:    "service",
					Operator: "in",
					Values:   []string{"rail-gateway", "ledger-sequencer", "quorum-raft"},
				})
				mut.AppliedRules = append(mut.AppliedRules, "team-scope: clearing services only")
			}
		}
	}

	// 3. Column-level PII & financial redaction
	redactedSeen := make(map[string]bool)
	addRedacted := func(cols ...string) {
		for _, c := range cols {
			key := strings.ToLower(c)
			if !redactedSeen[key] {
				redactedSeen[key] = true
				mut.RedactedColumns = append(mut.RedactedColumns, c)
			}
		}
	}

	if role == "support_viewer" || role == "auditor_masked" {
		if strings.Contains(lowerTbl, "ledger") {
			addRedacted("amount_usd", "operator_handle")
			mut.AppliedRules = append(mut.AppliedRules, "redacted: amount_usd, operator_handle")
		} else if strings.Contains(lowerTbl, "checkout") {
			addRedacted("cart_usd", "customer_email")
			mut.AppliedRules = append(mut.AppliedRules, "redacted: cart_usd, customer_email")
		}
	}

	// Redact PII customer_email whenever role != "admin" (including tenant_analyst, support_viewer,
	// auditor_masked, viewer, member, clearing_sre, etc.) on any table carrying customer_email.
	if role != "admin" && tableCarriesCustomerEmail(lowerDB, lowerTbl, effectiveSchema) {
		wasAlready := redactedSeen["customer_email"]
		addRedacted("customer_email")
		if !wasAlready {
			mut.AppliedRules = append(mut.AppliedRules, "redacted: customer_email")
		}
	}

	return mut, nil
}

func schemaHasColumn(s *plugin.TableSchemaView, colName string) bool {
	if s == nil {
		return false
	}
	for _, c := range s.Columns {
		if strings.EqualFold(c.Name, colName) {
			return true
		}
	}
	return false
}

func tableCarriesTenantID(lowerDB, lowerTbl string, schema *plugin.TableSchemaView) bool {
	if schema != nil {
		return schemaHasColumn(schema, "tenant_id")
	}
	// Known legacy non-tenant tables
	if lowerDB == "meridian" || lowerTbl == "settlement_ledger" || lowerTbl == "runtime_logs" || lowerTbl == "distributed_spans" || lowerTbl == "metrics" {
		return false
	}
	// Fail-closed: enforce tenant_id on known multi-tenant schemas & unknown tables under tenant scope.
	return true
}

func tableCarriesCustomerEmail(lowerDB, lowerTbl string, schema *plugin.TableSchemaView) bool {
	if schema != nil {
		return schemaHasColumn(schema, "customer_email")
	}
	_ = lowerDB
	return strings.Contains(lowerTbl, "orders") || strings.Contains(lowerTbl, "checkout") || strings.Contains(lowerTbl, "customer")
}

// EnforceLimits tightens ClickHouse byte, row, execution time, and read-only budgets per role and principal overrides.
func (m *EnterprisePolicyMutator) EnforceLimits(
	_ context.Context,
	p plugin.Principal,
	base plugin.QueryLimits,
) (plugin.QueryLimits, error) {
	role := primaryRole(p)
	out := base

	switch role {
	case "support_viewer", "auditor_masked", "viewer":
		const capBytes = 250 * 1024 * 1024
		if out.MaxBytesToRead == 0 || out.MaxBytesToRead > capBytes {
			out.MaxBytesToRead = capBytes
		}
		if out.MaxExecutionTime == 0 || out.MaxExecutionTime > 10*time.Second {
			out.MaxExecutionTime = 10 * time.Second
		}
	case "tenant_analyst", "member", "analyst":
		const capBytes = 1024 * 1024 * 1024
		if out.MaxBytesToRead == 0 || out.MaxBytesToRead > capBytes {
			out.MaxBytesToRead = capBytes
		}
		if out.MaxExecutionTime == 0 || out.MaxExecutionTime > 15*time.Second {
			out.MaxExecutionTime = 15 * time.Second
		}
	case "clearing_sre", "payments_sre":
		const capBytes = 2 * 1024 * 1024 * 1024
		if out.MaxBytesToRead == 0 || out.MaxBytesToRead > capBytes {
			out.MaxBytesToRead = capBytes
		}
	}

	if p.Attrs != nil {
		if rawBytes := strings.TrimSpace(p.Attrs["max_bytes"]); rawBytes != "" {
			if overrideBytes, err := strconv.ParseUint(rawBytes, 10, 64); err == nil && overrideBytes > 0 {
				if out.MaxBytesToRead == 0 || overrideBytes < out.MaxBytesToRead {
					out.MaxBytesToRead = overrideBytes
				}
			}
		}
	}

	if (role != "admin" || isScopedTenant(p)) && out.ReadOnlyMode == 0 {
		out.ReadOnlyMode = 2
	}

	return out, nil
}
