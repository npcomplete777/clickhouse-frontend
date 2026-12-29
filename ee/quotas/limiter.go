package quotas

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/ee/rbac"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
)

var (
	_ plugin.PreflightQuotaChecker = (*QuotaManager)(nil)
	_ plugin.ASTPolicyMutator      = (*CompositeEnterprisePolicy)(nil)
	_ plugin.SQLPolicyRewriter     = (*CompositeEnterprisePolicy)(nil)
	_ plugin.PreflightQuotaChecker = (*CompositeEnterprisePolicy)(nil)
)

// RoleBudget defines per-role mark, byte, row, runtime, and off-sorting-key circuit breaker ceilings.
type RoleBudget struct {
	MaxMarks            uint64
	MaxBytes            uint64
	MaxRows             uint64
	MaxExecutionTime    time.Duration
	OffKeyFullScanMarks uint64
}

// QuotaManager enforces per-team and per-role MergeTree mark and byte scan circuit breakers
// using ClickHouse EXPLAIN indexes = 1 pre-flight metrics.
type QuotaManager struct {
	mu          sync.RWMutex
	roleBudgets map[string]RoleBudget
	teamBudgets map[string]RoleBudget
}

// NewQuotaManager returns a QuotaManager configured with production-grade role budgets.
func NewQuotaManager() *QuotaManager {
	return &QuotaManager{
		roleBudgets: map[string]RoleBudget{
			"admin": {
				MaxMarks:            0, // unlimited unless overridden via Principal.Attrs
				MaxBytes:            10 * 1024 * 1024 * 1024,
				MaxRows:             50_000_000,
				MaxExecutionTime:    30 * time.Second,
				OffKeyFullScanMarks: 0,
			},
			"clearing_sre": {
				MaxMarks:            350,
				MaxBytes:            2 * 1024 * 1024 * 1024,
				MaxRows:             15_000_000,
				MaxExecutionTime:    20 * time.Second,
				OffKeyFullScanMarks: 200,
			},
			"payments_sre": {
				MaxMarks:            350,
				MaxBytes:            2 * 1024 * 1024 * 1024,
				MaxRows:             15_000_000,
				MaxExecutionTime:    20 * time.Second,
				OffKeyFullScanMarks: 200,
			},
			"tenant_analyst": {
				MaxMarks:            120,
				MaxBytes:            512 * 1024 * 1024,
				MaxRows:             5_000_000,
				MaxExecutionTime:    15 * time.Second,
				OffKeyFullScanMarks: 60,
			},
			"member": {
				MaxMarks:            120,
				MaxBytes:            512 * 1024 * 1024,
				MaxRows:             5_000_000,
				MaxExecutionTime:    15 * time.Second,
				OffKeyFullScanMarks: 60,
			},
			"support_viewer": {
				MaxMarks:            64,
				MaxBytes:            250 * 1024 * 1024,
				MaxRows:             1_000_000,
				MaxExecutionTime:    10 * time.Second,
				OffKeyFullScanMarks: 32,
			},
			"auditor_masked": {
				MaxMarks:            64,
				MaxBytes:            250 * 1024 * 1024,
				MaxRows:             1_000_000,
				MaxExecutionTime:    10 * time.Second,
				OffKeyFullScanMarks: 32,
			},
			"viewer": {
				MaxMarks:            64,
				MaxBytes:            250 * 1024 * 1024,
				MaxRows:             1_000_000,
				MaxExecutionTime:    10 * time.Second,
				OffKeyFullScanMarks: 32,
			},
		},
		teamBudgets: make(map[string]RoleBudget),
	}
}

// SetRoleBudget updates or registers a custom RoleBudget at runtime.
func (q *QuotaManager) SetRoleBudget(role string, budget RoleBudget) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.roleBudgets[strings.ToLower(strings.TrimSpace(role))] = budget
}

// SetTeamBudget updates or registers a custom per-team RoleBudget ceiling.
func (q *QuotaManager) SetTeamBudget(team string, budget RoleBudget) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.teamBudgets[strings.ToLower(strings.TrimSpace(team))] = budget
}

func (q *QuotaManager) resolveBudget(p plugin.Principal) (string, RoleBudget) {
	role := "admin"
	for _, r := range p.Roles {
		if trimmed := strings.ToLower(strings.TrimSpace(r)); trimmed != "" {
			role = trimmed
			break
		}
	}
	if len(p.Roles) == 0 && p.TenantID != "" && !strings.EqualFold(p.TenantID, "default") {
		role = "viewer"
	}

	q.mu.RLock()
	budget, ok := q.roleBudgets[role]
	if !ok {
		budget = q.roleBudgets["viewer"]
	}
	if teamKey := strings.ToLower(strings.TrimSpace(p.Team)); teamKey != "" {
		if tb, hasTeam := q.teamBudgets[teamKey]; hasTeam {
			if tb.MaxMarks > 0 && (budget.MaxMarks == 0 || tb.MaxMarks < budget.MaxMarks) {
				budget.MaxMarks = tb.MaxMarks
			}
			if tb.MaxBytes > 0 && (budget.MaxBytes == 0 || tb.MaxBytes < budget.MaxBytes) {
				budget.MaxBytes = tb.MaxBytes
			}
			if tb.MaxRows > 0 && (budget.MaxRows == 0 || tb.MaxRows < budget.MaxRows) {
				budget.MaxRows = tb.MaxRows
			}
			if tb.MaxExecutionTime > 0 && (budget.MaxExecutionTime == 0 || tb.MaxExecutionTime < budget.MaxExecutionTime) {
				budget.MaxExecutionTime = tb.MaxExecutionTime
			}
			if tb.OffKeyFullScanMarks > 0 && (budget.OffKeyFullScanMarks == 0 || tb.OffKeyFullScanMarks < budget.OffKeyFullScanMarks) {
				budget.OffKeyFullScanMarks = tb.OffKeyFullScanMarks
			}
		}
	}
	q.mu.RUnlock()

	if p.Attrs != nil {
		if rawMarks := strings.TrimSpace(p.Attrs["max_marks"]); rawMarks != "" {
			if v, err := strconv.ParseUint(rawMarks, 10, 64); err == nil && v > 0 {
				budget.MaxMarks = v
			}
		}
		if rawBytes := strings.TrimSpace(p.Attrs["max_bytes"]); rawBytes != "" {
			if v, err := strconv.ParseUint(rawBytes, 10, 64); err == nil && v > 0 {
				budget.MaxBytes = v
			}
		}
	}

	return role, budget
}

// EnforceLimits applies per-role, per-team, and Principal.Attrs execution ceilings to ClickHouse settings.
func (q *QuotaManager) EnforceLimits(_ context.Context, p plugin.Principal, base plugin.QueryLimits) (plugin.QueryLimits, error) {
	role, budget := q.resolveBudget(p)
	out := base

	if budget.MaxBytes > 0 && (out.MaxBytesToRead == 0 || budget.MaxBytes < out.MaxBytesToRead) {
		out.MaxBytesToRead = budget.MaxBytes
	}
	if budget.MaxRows > 0 && (out.MaxRowsToRead == 0 || budget.MaxRows < out.MaxRowsToRead) {
		out.MaxRowsToRead = budget.MaxRows
	}
	if budget.MaxExecutionTime > 0 && (out.MaxExecutionTime == 0 || budget.MaxExecutionTime < out.MaxExecutionTime) {
		out.MaxExecutionTime = budget.MaxExecutionTime
	}
	if (role != "admin" || (p.TenantID != "" && !strings.EqualFold(p.TenantID, "default"))) && out.ReadOnlyMode == 0 {
		out.ReadOnlyMode = 2
	}

	return out, nil
}

// CheckPreflightQuota evaluates ClickHouse EXPLAIN indexes = 1 mark and byte scan metrics
// against per-team/role circuit breakers, returning actionable ORDER BY prefix remedies when blocked.
func (q *QuotaManager) CheckPreflightQuota(
	_ context.Context,
	p plugin.Principal,
	metrics plugin.PreflightMetrics,
) plugin.QuotaDecision {
	role, budget := q.resolveBudget(p)
	leadKey := resolveLeadingSortingKeyCol(metrics)
	targetTable := metrics.Table
	if metrics.Database != "" && metrics.Table != "" {
		targetTable = metrics.Database + "." + metrics.Table
	}

	buildRemediation := func() (string, string) {
		if leadKey == "" {
			return "Narrow the query time window or filter on an indexed primary-key column to prune scanned MergeTree marks.", ""
		}
		sortDesc := metrics.SortingKey
		if sortDesc == "" {
			sortDesc = strings.Join(metrics.SortingKeyCols, ", ")
		}
		return fmt.Sprintf(
			"Add an equality or IN predicate on leading ORDER BY column '%s' (sorting key: %s) to enable O(log N) binary-search mark pruning.",
			leadKey, sortDesc,
		), leadKey
	}

	// 1. Mark / Granule circuit breaker check
	if budget.MaxMarks > 0 && metrics.SelectedGranules > budget.MaxMarks {
		fix, patch := buildRemediation()
		return plugin.QuotaDecision{
			Allowed: false,
			Reason: fmt.Sprintf(
				"Pre-flight circuit breaker blocked query on %s: selects %d/%d marks (team/role %q quota allows max %d marks).",
				targetTable, metrics.SelectedGranules, metrics.TotalGranules, role, budget.MaxMarks,
			),
			SuggestedFix:        fix,
			SuggestedPipedPatch: patch,
			MaxMarksAllowed:     budget.MaxMarks,
			MaxBytesAllowed:     budget.MaxBytes,
		}
	}

	// 2. Estimated byte scan circuit breaker check
	if budget.MaxBytes > 0 && metrics.EstimatedBytes > budget.MaxBytes {
		fix, patch := buildRemediation()
		return plugin.QuotaDecision{
			Allowed: false,
			Reason: fmt.Sprintf(
				"Pre-flight circuit breaker blocked query on %s: estimated scan %s exceeds team/role %q byte budget (%s).",
				targetTable, formatBytes(metrics.EstimatedBytes), role, formatBytes(budget.MaxBytes),
			),
			SuggestedFix:        fix,
			SuggestedPipedPatch: patch,
			MaxMarksAllowed:     budget.MaxMarks,
			MaxBytesAllowed:     budget.MaxBytes,
		}
	}

	// 3. Restricted role off-sorting-key full table scan circuit breaker
	isFullGranuleSweep := !metrics.PrimaryKeyHit &&
		metrics.TotalGranules > 1 &&
		metrics.SelectedGranules >= metrics.TotalGranules
	if role != "admin" && budget.OffKeyFullScanMarks > 0 && isFullGranuleSweep && metrics.SelectedGranules > budget.OffKeyFullScanMarks {
		fix, patch := buildRemediation()
		return plugin.QuotaDecision{
			Allowed: false,
			Reason: fmt.Sprintf(
				"Pre-flight circuit breaker blocked off-sorting-key full table scan on %s (%d/%d marks without leading key '%s'; role %q off-key threshold is %d marks).",
				targetTable, metrics.SelectedGranules, metrics.TotalGranules, leadKey, role, budget.OffKeyFullScanMarks,
			),
			SuggestedFix:        fix,
			SuggestedPipedPatch: patch,
			MaxMarksAllowed:     budget.MaxMarks,
			MaxBytesAllowed:     budget.MaxBytes,
		}
	}

	return plugin.QuotaDecision{
		Allowed:         true,
		MaxMarksAllowed: budget.MaxMarks,
		MaxBytesAllowed: budget.MaxBytes,
	}
}

func resolveLeadingSortingKeyCol(metrics plugin.PreflightMetrics) string {
	for _, col := range metrics.SortingKeyCols {
		cleaned := extractBaseColumnIdent(col)
		if cleaned != "" {
			return cleaned
		}
	}
	if strings.TrimSpace(metrics.SortingKey) == "" {
		return ""
	}
	depth := 0
	for i, r := range metrics.SortingKey {
		switch r {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				return extractBaseColumnIdent(metrics.SortingKey[:i])
			}
		}
	}
	return extractBaseColumnIdent(metrics.SortingKey)
}

func extractBaseColumnIdent(expr string) string {
	s := strings.TrimSpace(strings.Trim(expr, "() "))
	if idx := strings.IndexByte(s, '('); idx != -1 && strings.HasSuffix(s, ")") {
		inner := s[idx+1 : len(s)-1]
		if comma := strings.IndexByte(inner, ','); comma != -1 {
			inner = inner[:comma]
		}
		s = strings.TrimSpace(inner)
	}
	return strings.Trim(s, "`\" ")
}

func formatBytes(b uint64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := uint64(unit), 0
	for n := b / unit; n >= unit && exp < 5; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(b)/float64(div), "KMGTPE"[exp])
}

// CompositeEnterprisePolicy unifies rbac.EnterprisePolicyMutator and quotas.QuotaManager into a
// single plugin.ASTPolicyMutator that also implements plugin.SQLPolicyRewriter and
// plugin.PreflightQuotaChecker for cmd/granule-ee wiring.
type CompositeEnterprisePolicy struct {
	RBAC   *rbac.EnterprisePolicyMutator
	Quotas *QuotaManager
}

// NewCompositeEnterprisePolicy builds a unified Enterprise governance + quota policy engine.
func NewCompositeEnterprisePolicy(mutator *rbac.EnterprisePolicyMutator, quotas *QuotaManager) *CompositeEnterprisePolicy {
	if mutator == nil {
		mutator = rbac.NewMutator()
	}
	if quotas == nil {
		quotas = NewQuotaManager()
	}
	return &CompositeEnterprisePolicy{
		RBAC:   mutator,
		Quotas: quotas,
	}
}

func (c *CompositeEnterprisePolicy) Name() string {
	return "ee-composite-governance-quotas"
}

func (c *CompositeEnterprisePolicy) EvaluatePolicy(
	ctx context.Context,
	p plugin.Principal,
	datasetID, database, table string,
) (plugin.PolicyMutation, error) {
	return c.RBAC.EvaluatePolicy(ctx, p, datasetID, database, table)
}

func (c *CompositeEnterprisePolicy) EnforceLimits(
	ctx context.Context,
	p plugin.Principal,
	base plugin.QueryLimits,
) (plugin.QueryLimits, error) {
	afterRBAC, err := c.RBAC.EnforceLimits(ctx, p, base)
	if err != nil {
		return base, err
	}
	return c.Quotas.EnforceLimits(ctx, p, afterRBAC)
}

func (c *CompositeEnterprisePolicy) RewriteGovernedSQL(
	ctx context.Context,
	p plugin.Principal,
	defaultDB string,
	sql string,
	resolveSchema plugin.SchemaResolver,
) (string, []string, error) {
	return c.RBAC.RewriteGovernedSQL(ctx, p, defaultDB, sql, resolveSchema)
}

func (c *CompositeEnterprisePolicy) CheckPreflightQuota(
	ctx context.Context,
	p plugin.Principal,
	metrics plugin.PreflightMetrics,
) plugin.QuotaDecision {
	return c.Quotas.CheckPreflightQuota(ctx, p, metrics)
}
