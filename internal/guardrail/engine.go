package guardrail

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/internal/ql"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

// RiskLevel classifies pre-flight scan efficiency and cluster memory safety.
type RiskLevel string

const (
	RiskOptimal  RiskLevel = "optimal"  // Hits primary-key prefix (binary search) or tiny scan
	RiskElevated RiskLevel = "elevated" // Misses primary-key prefix or generic exclusion scan within budget
	RiskBlocked  RiskLevel = "blocked"  // Exceeds byte budget or violates read-only policy
)

// PreflightReport is returned to the UI and MCP callers before query execution.
type PreflightReport struct {
	CompiledSQL          string                      `json:"compiled_sql"`
	HistogramSQL         string                      `json:"histogram_sql,omitempty"`
	NormalizedPiped      string                      `json:"normalized_piped,omitempty"`
	Chips                []ql.FilterChip             `json:"chips,omitempty"`
	HasAggregation       bool                        `json:"has_aggregation"`
	Risk                 RiskLevel                   `json:"risk"`
	PrimaryKeyHit        bool                        `json:"primary_key_hit"`
	PartitionHit         bool                        `json:"partition_hit"`
	SearchAlgorithm      string                      `json:"search_algorithm,omitempty"`
	KeyCondition         string                      `json:"key_condition,omitempty"`
	SortingKey           string                      `json:"sorting_key,omitempty"`
	SelectedParts        uint64                      `json:"selected_parts"`
	TotalParts           uint64                      `json:"total_parts"`
	SelectedGranules     uint64                      `json:"selected_granules"`
	TotalGranules        uint64                      `json:"total_granules"`
	PruningRatioPct      float64                     `json:"pruning_ratio_pct"`
	EstimatedBytesToRead uint64                      `json:"estimated_bytes_to_read"`
	BudgetBytesLimit     uint64                      `json:"budget_bytes_limit"`
	ExplainLatencyMs     float64                     `json:"explain_latency_ms"`
	Warnings             []string                    `json:"warnings,omitempty"`
	BlockKind            string                      `json:"block_kind,omitempty"`   // "readonly" | "policy" | "budget" | "quota"
	BlockReason          string                      `json:"block_reason,omitempty"` // the check that actually blocked
	SuggestedFix         string                      `json:"suggested_fix,omitempty"`
	SuggestedPipedPatch  string                      `json:"suggested_piped_patch,omitempty"`
	AppliedRewrites      []string                    `json:"applied_rewrites,omitempty"`
	PolicyRules          []string                    `json:"policy_rules,omitempty"`
	Indexes              []storage.ExplainIndexUsage `json:"indexes,omitempty"`
}

// Engine compiles queries, injects governance policies, and runs EXPLAIN indexes = 1 pre-flights.
type Engine struct {
	policy plugin.ASTPolicyMutator
}

func NewEngine(policy plugin.ASTPolicyMutator) *Engine {
	if policy == nil {
		policy = plugin.NoopPolicyMutator{}
	}
	return &Engine{policy: policy}
}

func (e *Engine) SetPolicyMutator(policy plugin.ASTPolicyMutator) {
	if policy != nil {
		e.policy = policy
	}
}

func (e *Engine) CompileAndPreflight(
	ctx context.Context,
	principal plugin.Principal,
	input ql.QueryInput,
	lens *semantic.DatasetLens,
	phys *storage.TablePhysicalMeta,
	conn storage.EngineConn,
	readOnlyConn bool,
) (*storage.QueryExecutionRequest, *PreflightReport, error) {
	datasetID := ""
	dbName := ""
	tblName := ""
	if lens != nil {
		datasetID = lens.ID
		dbName = lens.Database
		tblName = lens.Table
	} else if phys != nil {
		dbName = phys.Database
		tblName = phys.Name
	}

	// 1. Evaluate open-core / Enterprise AST governance policy
	polMut, err := e.policy.EvaluatePolicy(ctx, principal, datasetID, dbName, tblName)
	if err != nil {
		return nil, nil, fmt.Errorf("policy evaluation failed: %w", err)
	}

	// 2. Enforce read-only safety on Raw SQL before touching ClickHouse
	if input.Mode == ql.ModeRawSQL && isMutatingSQL(input.Query) {
		msg := "Mutating DDL/DML statements (INSERT, ALTER, DROP, TRUNCATE, OPTIMIZE) are blocked in Explorer query pipeline."
		return blockedRequest(input.Query), &PreflightReport{
			CompiledSQL: input.Query,
			Risk:        RiskBlocked,
			Warnings:    []string{msg},
			BlockKind:   BlockReadOnly,
			BlockReason: msg,
		}, nil
	}

	sqlRewriter, hasSQLRewriter := e.policy.(plugin.SQLPolicyRewriter)
	upperInput := strings.ToUpper(input.Query)
	delegateToASTRewriter := hasSQLRewriter && (input.Mode == ql.ModeRawSQL || strings.Contains(upperInput, "| JOIN ") || strings.Contains(upperInput, "\n| JOIN "))

	compilePolicy := polMut
	if delegateToASTRewriter {
		// Let SQLPolicyRewriter handle multi-table / CTE / subquery / JOIN governance in one unified AST pass
		compilePolicy = plugin.PolicyMutation{QuotaKey: polMut.QuotaKey}
	}

	// 3. Compile Piped AST or Raw SQL
	compRes, err := ql.Compile(input, ql.CompileContext{
		Lens:         lens,
		Physical:     phys,
		Policy:       compilePolicy,
		StartTime:    input.StartTime,
		EndTime:      input.EndTime,
		DefaultLimit: input.Limit,
	})
	if err != nil {
		return nil, nil, err
	}

	appliedRules := append([]string{}, polMut.AppliedRules...)
	if delegateToASTRewriter {
		dbCache := make(map[string][]storage.TablePhysicalMeta)
		resolver := func(db, tbl string) *plugin.TableSchemaView {
			if phys != nil && strings.EqualFold(db, phys.Database) && strings.EqualFold(tbl, phys.Name) {
				return toSchemaView(phys)
			}
			if conn == nil {
				return nil
			}
			tables, cached := dbCache[db]
			if !cached {
				fetched, iErr := conn.IntrospectCatalog(ctx, db)
				if iErr == nil {
					tables = fetched
					dbCache[db] = tables
				}
			}
			for i := range tables {
				if strings.EqualFold(tables[i].Database, db) && strings.EqualFold(tables[i].Name, tbl) {
					return toSchemaView(&tables[i])
				}
			}
			return nil
		}

		defaultDB := dbName
		if defaultDB == "" {
			defaultDB = "default"
		}
		rewrittenSQL, rwRules, rwErr := sqlRewriter.RewriteGovernedSQL(ctx, principal, defaultDB, compRes.SQL, resolver)
		if rwErr != nil {
			return blockedRequest(compRes.SQL), &PreflightReport{
				CompiledSQL: compRes.SQL,
				Risk:        RiskBlocked,
				Warnings:    []string{rwErr.Error()},
				BlockKind:   BlockPolicy,
				BlockReason: rwErr.Error(),
				PolicyRules: appliedRules,
			}, nil
		}
		compRes.SQL = rewrittenSQL
		if len(rwRules) > 0 {
			appliedRules = rwRules
			compRes.AppliedRewrites = append(compRes.AppliedRewrites, "Applied multi-table AST governance & PII projection policy")
		}
	}

	// 4. Compute execution limits (merging defaults, DatasetLens guardrails, and EE role quotas)
	baseLimits := storage.DefaultExecutionLimits(readOnlyConn)
	if lens != nil {
		if lens.Guardrails.MaxBytesPerQuery > 0 && lens.Guardrails.MaxBytesPerQuery < baseLimits.MaxBytesToRead {
			baseLimits.MaxBytesToRead = lens.Guardrails.MaxBytesPerQuery
		}
		if lens.Guardrails.MaxRowsPerQuery > 0 && lens.Guardrails.MaxRowsPerQuery < baseLimits.MaxRowsToRead {
			baseLimits.MaxRowsToRead = lens.Guardrails.MaxRowsPerQuery
		}
	}

	pLimits, err := e.policy.EnforceLimits(ctx, principal, plugin.QueryLimits{
		MaxBytesToRead:   baseLimits.MaxBytesToRead,
		MaxRowsToRead:    baseLimits.MaxRowsToRead,
		MaxExecutionTime: baseLimits.MaxExecutionTime,
		ReadOnlyMode:     baseLimits.ReadOnlyMode,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("enforce execution limits: %w", err)
	}
	finalLimits := storage.ExecutionLimits{
		MaxBytesToRead:   pLimits.MaxBytesToRead,
		MaxRowsToRead:    pLimits.MaxRowsToRead,
		MaxExecutionTime: pLimits.MaxExecutionTime,
		ReadOnlyMode:     pLimits.ReadOnlyMode,
	}

	// 5. Execute lightweight ClickHouse EXPLAIN indexes = 1, json = 1 pre-flight
	plan, err := conn.ExplainPreflight(ctx, compRes.SQL, nil)
	if err != nil {
		return nil, nil, err
	}

	// A key condition alone isn't a "PK hit": a time bound on a non-leading sorting-key column
	// makes ClickHouse run a generic exclusion search that can still select every mark.
	// Only a leading-prefix binary search counts.
	prefixHit := plan.PrimaryKeyHit && !strings.EqualFold(plan.SearchAlgorithm, "generic exclusion search")

	report := &PreflightReport{
		CompiledSQL:      compRes.SQL,
		HistogramSQL:     compRes.HistogramSQL,
		NormalizedPiped:  compRes.NormalizedPiped,
		Chips:            compRes.Chips,
		HasAggregation:   compRes.HasAggregation,
		Risk:             RiskOptimal,
		PrimaryKeyHit:    prefixHit,
		PartitionHit:     plan.PartitionHit,
		SearchAlgorithm:  plan.SearchAlgorithm,
		KeyCondition:     plan.KeyCondition,
		SelectedParts:    plan.SelectedParts,
		TotalParts:       plan.InitialParts,
		SelectedGranules: plan.SelectedGranules,
		TotalGranules:    plan.InitialGranules,
		BudgetBytesLimit: finalLimits.MaxBytesToRead,
		ExplainLatencyMs: float64(plan.ExplainLatency.Microseconds()) / 1000.0,
		AppliedRewrites:  append([]string{}, compRes.AppliedRewrites...),
		PolicyRules:      appliedRules,
		Indexes:          plan.Indexes,
	}

	if phys != nil {
		report.SortingKey = phys.SortingKey
	}

	if report.TotalGranules > 0 {
		pruned := float64(report.TotalGranules - report.SelectedGranules)
		if pruned < 0 {
			pruned = 0
		}
		report.PruningRatioPct = (pruned / float64(report.TotalGranules)) * 100.0
	}

	// Estimate scanned bytes accurately from selected granules and table physical footprint
	report.EstimatedBytesToRead = estimateBytes(phys, plan)

	// 6. Inspect index efficiency & anti-patterns
	upperSQL := strings.ToUpper(compRes.SQL)
	if strings.Contains(upperSQL, " JOIN ") && !strings.Contains(upperSQL, "ANY JOIN") && !strings.Contains(upperSQL, "ASOF JOIN") {
		report.Warnings = append(report.Warnings, "Standard JOIN detected: prefer LEFT ANY JOIN in ClickHouse to prevent right-side hash-table memory spikes.")
		report.Risk = RiskElevated
	}

	if phys != nil && strings.Contains(phys.Engine, "MergeTree") && len(phys.SortingKeyColumns) > 0 && report.TotalGranules > 1 {
		pkPrefix := phys.SortingKeyColumns[0]
		if !plan.PrimaryKeyHit {
			report.Risk = RiskElevated
			report.Warnings = append(report.Warnings,
				fmt.Sprintf("Query misses ORDER BY primary key (%s) — scanning all %d/%d granules.", phys.SortingKey, report.SelectedGranules, report.TotalGranules),
			)
			report.SuggestedFix = fmt.Sprintf("Filter on ORDER BY prefix column '%s' to enable binary-search granule pruning.", pkPrefix)
			report.SuggestedPipedPatch = pkPrefix
		} else if strings.EqualFold(plan.SearchAlgorithm, "generic exclusion search") {
			if report.SelectedGranules == report.TotalGranules || float64(report.SelectedGranules)/float64(report.TotalGranules) > 0.65 {
				report.Risk = RiskElevated
			}
			report.Warnings = append(report.Warnings,
				fmt.Sprintf("Generic exclusion search: query filters on secondary sorting key without leading prefix '%s' (%d/%d granules selected).", pkPrefix, report.SelectedGranules, report.TotalGranules),
			)
			report.SuggestedFix = fmt.Sprintf("Add a filter on leading sorting key '%s' for O(log N) binary search.", pkPrefix)
			report.SuggestedPipedPatch = pkPrefix
		}
	}

	// 7. Hard byte-budget & optional plugin mark/byte quota circuit breaker check
	if finalLimits.MaxBytesToRead > 0 && report.EstimatedBytesToRead > finalLimits.MaxBytesToRead {
		msg := fmt.Sprintf("Estimated scan (%s) exceeds dataset/role guardrail budget (%s).",
			formatBytesHuman(report.EstimatedBytesToRead), formatBytesHuman(finalLimits.MaxBytesToRead))
		report.Risk = RiskBlocked
		report.Warnings = append(report.Warnings, msg)
		report.BlockKind = BlockBudget
		report.BlockReason = msg
	}

	if quotaChecker, ok := e.policy.(plugin.PreflightQuotaChecker); ok {
		var skCols []string
		sortingKey := ""
		if phys != nil {
			sortingKey = phys.SortingKey
			skCols = phys.SortingKeyColumns
		}
		qDec := quotaChecker.CheckPreflightQuota(ctx, principal, plugin.PreflightMetrics{
			Database:         dbName,
			Table:            tblName,
			SortingKey:       sortingKey,
			SortingKeyCols:   skCols,
			PrimaryKeyHit:    prefixHit,
			SelectedGranules: report.SelectedGranules,
			TotalGranules:    report.TotalGranules,
			EstimatedBytes:   report.EstimatedBytesToRead,
		})
		if !qDec.Allowed {
			report.Risk = RiskBlocked
			if report.BlockKind == "" {
				report.BlockKind = BlockQuota
				report.BlockReason = qDec.Reason
				if report.BlockReason == "" {
					report.BlockReason = "Scan exceeds the team/role mark or byte quota."
				}
			}
			if qDec.Reason != "" {
				report.Warnings = append(report.Warnings, qDec.Reason)
			}
			if qDec.SuggestedFix != "" {
				report.SuggestedFix = qDec.SuggestedFix
			}
			if qDec.SuggestedPipedPatch != "" {
				report.SuggestedPipedPatch = qDec.SuggestedPipedPatch
			}
		}
	}

	quotaKey := polMut.QuotaKey
	if quotaKey == "" {
		quotaKey = principal.UserID
	}

	execReq := &storage.QueryExecutionRequest{
		QueryID:  fmt.Sprintf("chs_%d", time.Now().UnixNano()),
		QuotaKey: quotaKey,
		SQL:      compRes.SQL,
		Limits:   finalLimits,
	}

	return execReq, report, nil
}

func estimateBytes(phys *storage.TablePhysicalMeta, plan *storage.PreflightPlan) uint64 {
	if plan == nil || plan.SelectedGranules == 0 {
		return 0
	}
	if phys == nil {
		return plan.SelectedGranules * 65536
	}
	baseBytes := phys.UncompressedBytes
	if baseBytes == 0 {
		baseBytes = phys.TotalBytes
	}
	if plan.InitialGranules > 0 && baseBytes > 0 {
		ratio := float64(plan.SelectedGranules) / float64(plan.InitialGranules)
		if ratio > 1.0 {
			ratio = 1.0
		}
		return uint64(float64(baseBytes) * ratio)
	}
	return plan.SelectedGranules * phys.BytesPerGranule()
}

func isMutatingSQL(raw string) bool {
	fields := strings.Fields(strings.ToUpper(strings.TrimSpace(raw)))
	if len(fields) == 0 {
		return false
	}
	switch fields[0] {
	case "INSERT", "ALTER", "DROP", "TRUNCATE", "CREATE", "RENAME", "OPTIMIZE", "KILL", "SYSTEM", "GRANT", "REVOKE":
		return true
	}
	return false
}

// Block kinds. Readonly and policy blocks are authorization decisions and can never be overridden;
// budget and quota blocks are cost decisions.
const (
	BlockReadOnly = "readonly"
	BlockPolicy   = "policy"
	BlockBudget   = "budget"
	BlockQuota    = "quota"
)

// IsAuthorizationBlock reports whether a blocked report must never be overridden by the caller.
func (r *PreflightReport) IsAuthorizationBlock() bool {
	return r != nil && (r.BlockKind == BlockReadOnly || r.BlockKind == BlockPolicy)
}

// blockedRequest returns a non-executable request stub so callers that audit or log a blocked
// query always have a QueryID and never dereference nil.
func blockedRequest(sql string) *storage.QueryExecutionRequest {
	return &storage.QueryExecutionRequest{
		QueryID: fmt.Sprintf("chs_blocked_%d", time.Now().UnixNano()),
		SQL:     sql,
	}
}

func toSchemaView(phys *storage.TablePhysicalMeta) *plugin.TableSchemaView {
	if phys == nil {
		return nil
	}
	cols := make([]plugin.ColumnView, 0, len(phys.Columns))
	for _, c := range phys.Columns {
		isNum := strings.HasPrefix(c.Type, "Int") ||
			strings.HasPrefix(c.Type, "UInt") ||
			strings.HasPrefix(c.Type, "Float") ||
			strings.HasPrefix(c.Type, "Decimal")
		cols = append(cols, plugin.ColumnView{
			Name:      c.Name,
			Type:      c.Type,
			IsNumeric: isNum,
		})
	}
	return &plugin.TableSchemaView{
		Database: phys.Database,
		Table:    phys.Name,
		Engine:   phys.Engine,
		Columns:  cols,
	}
}

func formatBytesHuman(b uint64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := uint64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(b)/float64(div), "KMGTPE"[exp])
}
