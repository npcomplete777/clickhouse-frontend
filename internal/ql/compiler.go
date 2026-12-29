package ql

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

// CompileResult holds the generated ClickHouse SQL, extracted chips, companion histogram SQL,
// and a human-readable list of AST optimizations applied by Granule.
type CompileResult struct {
	SQL             string       `json:"sql"`
	HistogramSQL    string       `json:"histogram_sql,omitempty"`
	NormalizedPiped string       `json:"normalized_piped,omitempty"`
	Chips           []FilterChip `json:"chips,omitempty"`
	AppliedRewrites []string     `json:"applied_rewrites,omitempty"`
	HasAggregation  bool         `json:"has_aggregation"`
}

// CompileContext supplies schema, semantic lens, time bounds, and governance policy to the compiler.
type CompileContext struct {
	Lens      *semantic.DatasetLens
	Physical  *storage.TablePhysicalMeta
	Policy    plugin.PolicyMutation
	StartTime time.Time
	EndTime   time.Time
	DefaultLimit int
}

// Compile translates a QueryInput (either Piped DSL or Raw SQL with macros) into guarded,
// PREWHERE-optimized ClickHouse SQL.
func Compile(input QueryInput, cctx CompileContext) (*CompileResult, error) {
	if cctx.DefaultLimit <= 0 {
		cctx.DefaultLimit = 500
	}

	switch input.Mode {
	case ModeRawSQL:
		return compileRawSQL(input, cctx)
	case ModePromQL:
		return compilePromQLPassThrough(input, cctx)
	default:
		return compilePiped(input, cctx)
	}
}

func compileRawSQL(input QueryInput, cctx CompileContext) (*CompileResult, error) {
	raw := strings.TrimSpace(strings.TrimRight(strings.TrimSpace(input.Query), ";"))
	if raw == "" {
		return nil, fmt.Errorf("SQL query is empty")
	}

	var rewrites []string
	// Expand $__timeFilter(col) macro if present
	if !cctx.StartTime.IsZero() && !cctx.EndTime.IsZero() {
		raw, rewrites = expandSQLMacros(raw, cctx.StartTime, cctx.EndTime, rewrites)
	}

	// Enforce EE row-level RBAC predicates on raw SQL by wrapping in a governed subquery if required
	if len(cctx.Policy.MandatoryPredicates) > 0 {
		var preds []string
		for _, p := range cctx.Policy.MandatoryPredicates {
			preds = append(preds, compilePolicyPredicate(p))
		}
		raw = fmt.Sprintf("SELECT * FROM (%s) AS _governed WHERE %s", raw, strings.Join(preds, " AND "))
		rewrites = append(rewrites, "Wrapped raw SQL with mandatory row-level governance policy")
	}

	return &CompileResult{
		SQL:             raw,
		AppliedRewrites: rewrites,
	}, nil
}

func compilePromQLPassThrough(input QueryInput, cctx CompileContext) (*CompileResult, error) {
	promExpr := strings.TrimSpace(input.Query)
	if promExpr == "" {
		return nil, fmt.Errorf("PromQL expression is empty")
	}
	db := "default"
	tbl := "metrics"
	if cctx.Lens != nil {
		db = cctx.Lens.Database
		tbl = cctx.Lens.Table
	}
	start := cctx.StartTime
	end := cctx.EndTime
	if end.IsZero() {
		end = time.Now().UTC()
	}
	if start.IsZero() {
		start = end.Add(-1 * time.Hour)
	}
	stepSec := computeHistogramStepSeconds(start, end)
	sql := fmt.Sprintf(
		"SELECT * FROM prometheusQueryRange(%s, %s, %s, toDateTime(%d), toDateTime(%d), %d)",
		quoteIdent(db), quoteIdent(tbl), quoteSQLString(promExpr),
		start.Unix(), end.Unix(), stepSec,
	)
	return &CompileResult{
		SQL:             sql,
		AppliedRewrites: []string{"Delegated PromQL to ClickHouse native prometheusQueryRange table function"},
		HasAggregation:  true,
	}, nil
}

func compilePiped(input QueryInput, cctx CompileContext) (*CompileResult, error) {
	queryText := strings.TrimSpace(input.Query)
	if queryText == "" && cctx.Lens != nil {
		queryText = cctx.Lens.Table
	}

	ast, err := ParsePipeline(queryText)
	if err != nil {
		return nil, err
	}

	// Append any extra enabled visual chips that aren't already in the query text
	// (Note: when the UI uses chips, it passes the canonical query text; if extra chips are passed separately, handle cleanly)
	chips := ExtractChips(ast)

	dbName, tableName := resolveTableRef(ast.Source, cctx.Lens, cctx.Physical)
	if tableName == "" {
		return nil, fmt.Errorf("dataset table is required (specify a source table or select a Dataset Lens)")
	}
	fullTable := fmt.Sprintf("%s.%s", quoteIdent(dbName), quoteIdent(tableName))
	if ast.Source == "" {
		ast.Source = tableName
	}

	colIndex := buildColumnLookup(cctx.Physical)
	redacted := make(map[string]bool)
	for _, rc := range cctx.Policy.RedactedColumns {
		redacted[strings.ToLower(rc)] = true
	}

	var rewrites []string
	var prewhereClauses []string
	var whereClauses []string
	var extendAliases []string
	extendExprs := make(map[string]string)

	var projectStage *ProjectStage
	var summarizeStage *SummarizeStage
	var sortStage *SortStage
	var limitCount int

	isMergeTree := cctx.Physical != nil && strings.Contains(cctx.Physical.Engine, "MergeTree")

	// 1. Inject mandatory EE RBAC row-level policy predicates first
	for _, mp := range cctx.Policy.MandatoryPredicates {
		predSQL := compilePolicyPredicate(mp)
		if isMergeTree && isPrewhereEligibleField(mp.Field, colIndex) {
			prewhereClauses = append(prewhereClauses, predSQL)
		} else {
			whereClauses = append(whereClauses, predSQL)
		}
		rewrites = append(rewrites, fmt.Sprintf("Injected RBAC predicate: %s", predSQL))
	}

	// 2. Inject time window bounds if configured and not explicitly overridden in query
	tsCol := ""
	if cctx.Lens != nil && cctx.Lens.Fields.Timestamp != "" {
		tsCol = cctx.Lens.Fields.Timestamp
	}
	if tsCol != "" && !cctx.StartTime.IsZero() && !cctx.EndTime.IsZero() && !astMentionsField(ast, tsCol) {
		timeBound := fmt.Sprintf(
			"%s >= toDateTime64(%s, 3) AND %s <= toDateTime64(%s, 3)",
			quoteIdent(tsCol),
			quoteSQLString(cctx.StartTime.UTC().Format("2006-01-02 15:04:05.000")),
			quoteIdent(tsCol),
			quoteSQLString(cctx.EndTime.UTC().Format("2006-01-02 15:04:05.000")),
		)
		if isMergeTree && isPrewhereEligibleField(tsCol, colIndex) {
			prewhereClauses = append(prewhereClauses, timeBound)
			rewrites = append(rewrites, fmt.Sprintf("Promoted time window bound on %s to PREWHERE", tsCol))
		} else {
			whereClauses = append(whereClauses, timeBound)
			rewrites = append(rewrites, fmt.Sprintf("Applied time window bound on %s", tsCol))
		}
	}

	// 3. Walk pipeline stages
	promotedCount := 0
	for _, st := range ast.Stages {
		switch st.Kind {
		case StageWhere:
			conjuncts := splitConjuncts(st.Where.Expr)
			for _, conj := range conjuncts {
				sqlCond, canPrewhere := compileExpr(conj, cctx, colIndex, extendExprs)
				if isMergeTree && canPrewhere {
					prewhereClauses = append(prewhereClauses, sqlCond)
					promotedCount++
				} else {
					whereClauses = append(whereClauses, sqlCond)
				}
			}

		case StageExtend:
			for _, a := range st.Extend.Assignments {
				sqlExpr, _ := compileExpr(a.Expr, cctx, colIndex, extendExprs)
				extendAliases = append(extendAliases, a.Alias)
				extendExprs[a.Alias] = sqlExpr
			}

		case StageProject:
			projectStage = st.Project

		case StageSummarize:
			summarizeStage = st.Summarize

		case StageSort:
			sortStage = st.Sort

		case StageLimit:
			limitCount = st.Limit.Count
		}
	}

	if promotedCount > 0 {
		rewrites = append(rewrites, fmt.Sprintf("Promoted %d indexed/LowCardinality filter(s) to MergeTree PREWHERE", promotedCount))
	}

	// 4. Build SELECT list
	var selectCols []string
	var groupByCols []string

	if summarizeStage != nil {
		for _, g := range summarizeStage.By {
			gExpr, _ := compileExpr(g.Expr, cctx, colIndex, extendExprs)
			if g.BinInterval != "" {
				sec := parseDurationSeconds(g.BinInterval)
				if sec <= 0 {
					sec = 60
				}
				alias := g.Alias
				if alias == "" {
					alias = "time_bucket"
				}
				selectCols = append(selectCols, fmt.Sprintf("toStartOfInterval(%s, INTERVAL %d SECOND) AS %s", gExpr, sec, quoteIdent(alias)))
				groupByCols = append(groupByCols, quoteIdent(alias))
			} else if g.Alias != "" {
				selectCols = append(selectCols, fmt.Sprintf("%s AS %s", gExpr, quoteIdent(g.Alias)))
				groupByCols = append(groupByCols, quoteIdent(g.Alias))
			} else {
				alias := inferAlias(g.Expr)
				if alias != "" && gExpr != quoteIdent(alias) {
					selectCols = append(selectCols, fmt.Sprintf("%s AS %s", gExpr, quoteIdent(alias)))
					groupByCols = append(groupByCols, quoteIdent(alias))
				} else {
					selectCols = append(selectCols, gExpr)
					groupByCols = append(groupByCols, gExpr)
				}
			}
		}

		for _, ag := range summarizeStage.Aggs {
			aggSQL := compileAgg(ag, cctx, colIndex, extendExprs)
			selectCols = append(selectCols, fmt.Sprintf("%s AS %s", aggSQL, quoteIdent(ag.Alias)))
		}
	} else if projectStage != nil {
		for _, pf := range projectStage.Fields {
			if pf.Expr.Kind == ExprIdent && redacted[strings.ToLower(pf.Expr.Ident)] {
				selectCols = append(selectCols, fmt.Sprintf("'[REDACTED]' AS %s", quoteIdent(pf.Expr.Ident)))
				continue
			}
			fSQL, _ := compileExpr(pf.Expr, cctx, colIndex, extendExprs)
			if pf.Alias != "" {
				selectCols = append(selectCols, fmt.Sprintf("%s AS %s", fSQL, quoteIdent(pf.Alias)))
			} else if alias := inferAlias(pf.Expr); alias != "" && fSQL != quoteIdent(alias) {
				selectCols = append(selectCols, fmt.Sprintf("%s AS %s", fSQL, quoteIdent(alias)))
			} else {
				selectCols = append(selectCols, fSQL)
			}
		}
	} else {
		// Default column projection: project explicit physical columns (wrapping native JSON via toJSONString
		// and masking any EE redacted columns) so schema discovery and Arrow streaming are 100% deterministic.
		if cctx.Physical != nil && len(cctx.Physical.Columns) > 0 {
			for _, col := range cctx.Physical.Columns {
				if redacted[strings.ToLower(col.Name)] {
					selectCols = append(selectCols, fmt.Sprintf("'[REDACTED]' AS %s", quoteIdent(col.Name)))
				} else if col.IsJSON {
					selectCols = append(selectCols, fmt.Sprintf("toJSONString(%s) AS %s", quoteIdent(col.Name), quoteIdent(col.Name)))
				} else {
					selectCols = append(selectCols, quoteIdent(col.Name))
				}
			}
		} else {
			selectCols = append(selectCols, "*")
		}
		for _, alias := range extendAliases {
			selectCols = append(selectCols, fmt.Sprintf("%s AS %s", extendExprs[alias], quoteIdent(alias)))
		}
	}

	// 5. Assemble formatted ClickHouse SQL
	var sqlBuilder strings.Builder
	sqlBuilder.WriteString("SELECT\n  ")
	sqlBuilder.WriteString(strings.Join(selectCols, ",\n  "))
	sqlBuilder.WriteString("\nFROM ")
	sqlBuilder.WriteString(fullTable)

	if len(prewhereClauses) > 0 {
		sqlBuilder.WriteString("\nPREWHERE ")
		sqlBuilder.WriteString(strings.Join(prewhereClauses, "\n  AND "))
	}
	if len(whereClauses) > 0 {
		sqlBuilder.WriteString("\nWHERE ")
		sqlBuilder.WriteString(strings.Join(whereClauses, "\n  AND "))
	}
	if len(groupByCols) > 0 {
		sqlBuilder.WriteString("\nGROUP BY ")
		sqlBuilder.WriteString(strings.Join(groupByCols, ", "))
	}

	// 6. ORDER BY
	if sortStage != nil && len(sortStage.Order) > 0 {
		var orders []string
		for _, o := range sortStage.Order {
			dir := "DESC"
			if !o.Desc {
				dir = "ASC"
			}
			orders = append(orders, fmt.Sprintf("%s %s", resolveSortIdent(o.Field, cctx, colIndex, extendExprs), dir))
		}
		sqlBuilder.WriteString("\nORDER BY ")
		sqlBuilder.WriteString(strings.Join(orders, ", "))
	} else if summarizeStage == nil && tsCol != "" {
		sqlBuilder.WriteString(fmt.Sprintf("\nORDER BY %s DESC", quoteIdent(tsCol)))
	}

	// 7. LIMIT guardrail
	if limitCount <= 0 {
		if input.Limit > 0 {
			limitCount = input.Limit
		} else {
			limitCount = cctx.DefaultLimit
		}
	}
	if limitCount > 10000 {
		limitCount = 10000
	}
	sqlBuilder.WriteString(fmt.Sprintf("\nLIMIT %d", limitCount))

	// 8. Synthesize companion histogram SQL when dataset is time-indexed
	histSQL := ""
	if tsCol != "" {
		histSQL = buildHistogramSQL(fullTable, tsCol, cctx, prewhereClauses, whereClauses)
	}

	return &CompileResult{
		SQL:             sqlBuilder.String(),
		HistogramSQL:    histSQL,
		NormalizedPiped: FormatPipeline(ast),
		Chips:           chips,
		AppliedRewrites: rewrites,
		HasAggregation:  summarizeStage != nil,
	}, nil
}

func buildHistogramSQL(fullTable, tsCol string, cctx CompileContext, prewhereClauses, whereClauses []string) string {
	start := cctx.StartTime
	end := cctx.EndTime
	if end.IsZero() {
		end = time.Now().UTC()
	}
	if start.IsZero() {
		start = end.Add(-1 * time.Hour)
	}
	stepSec := computeHistogramStepSeconds(start, end)

	groupCol := ""
	if cctx.Lens != nil {
		if cctx.Lens.Fields.Severity != "" {
			groupCol = cctx.Lens.Fields.Severity
		} else if cctx.Lens.Fields.Service != "" {
			groupCol = cctx.Lens.Fields.Service
		}
	}

	var sb strings.Builder
	sb.WriteString("SELECT\n  ")
	sb.WriteString(fmt.Sprintf("toStartOfInterval(%s, INTERVAL %d SECOND) AS bucket_ts,\n  ", quoteIdent(tsCol), stepSec))
	if groupCol != "" {
		sb.WriteString(fmt.Sprintf("toString(%s) AS series_group,\n  ", quoteIdent(groupCol)))
	} else {
		sb.WriteString("'events' AS series_group,\n  ")
	}
	sb.WriteString("count() AS count")
	sb.WriteString("\nFROM ")
	sb.WriteString(fullTable)
	if len(prewhereClauses) > 0 {
		sb.WriteString("\nPREWHERE ")
		sb.WriteString(strings.Join(prewhereClauses, " AND "))
	}
	if len(whereClauses) > 0 {
		sb.WriteString("\nWHERE ")
		sb.WriteString(strings.Join(whereClauses, " AND "))
	}
	sb.WriteString("\nGROUP BY bucket_ts, series_group\nORDER BY bucket_ts ASC\nLIMIT 5000")
	return sb.String()
}

func computeHistogramStepSeconds(start, end time.Time) int {
	dur := end.Sub(start)
	if dur <= 0 {
		return 60
	}
	// Aim for ~60 buckets across the selected time window
	sec := int(dur.Seconds()) / 60
	switch {
	case sec <= 1:
		return 1
	case sec <= 5:
		return 5
	case sec <= 10:
		return 10
	case sec <= 30:
		return 30
	case sec <= 60:
		return 60
	case sec <= 300:
		return 300
	case sec <= 900:
		return 900
	case sec <= 3600:
		return 3600
	default:
		return 14400
	}
}

func compileAgg(ag AggSpec, cctx CompileContext, colIndex map[string]storage.ColumnPhysicalMeta, extendExprs map[string]string) string {
	argSQL := ""
	if ag.Arg != nil {
		argSQL, _ = compileNumericOrRawExpr(*ag.Arg, cctx, colIndex, extendExprs, ag.Func)
	}
	switch ag.Func {
	case "count":
		if argSQL != "" {
			return fmt.Sprintf("count(%s)", argSQL)
		}
		return "count()"
	case "sum", "avg", "min", "max", "uniq":
		return fmt.Sprintf("%s(%s)", ag.Func, argSQL)
	case "quantile", "quantiletdigest":
		q := ag.Quantile
		if q <= 0 || q >= 1 {
			q = 0.99
		}
		return fmt.Sprintf("quantileTDigest(%g)(%s)", q, argSQL)
	default:
		if argSQL != "" {
			return fmt.Sprintf("%s(%s)", ag.Func, argSQL)
		}
		return fmt.Sprintf("%s()", ag.Func)
	}
}

func compileNumericOrRawExpr(e Expr, cctx CompileContext, colIndex map[string]storage.ColumnPhysicalMeta, extendExprs map[string]string, fn string) (string, bool) {
	// If aggregating sum/avg/quantile over a dynamic Map/JSON attribute string, auto-cast via toFloat64OrZero
	needsNum := fn == "sum" || fn == "avg" || fn == "quantile" || fn == "quantiletdigest"
	if needsNum && e.Kind == ExprIdent {
		if _, isDirect := colIndex[e.Ident]; !isDirect {
			rawExpr, _ := resolveIdent(e.Ident, cctx, colIndex, extendExprs, true)
			return rawExpr, false
		}
	}
	return compileExpr(e, cctx, colIndex, extendExprs)
}

func splitConjuncts(e Expr) []Expr {
	if e.Kind == ExprBinary && e.Op == "and" && e.Left != nil && e.Right != nil {
		return append(splitConjuncts(*e.Left), splitConjuncts(*e.Right)...)
	}
	return []Expr{e}
}

// compileExpr returns the compiled ClickHouse SQL expression and whether the predicate is eligible for PREWHERE promotion.
func compileExpr(e Expr, cctx CompileContext, colIndex map[string]storage.ColumnPhysicalMeta, extendExprs map[string]string) (string, bool) {
	switch e.Kind {
	case ExprIdent:
		return resolveIdent(e.Ident, cctx, colIndex, extendExprs, false)

	case ExprString:
		return quoteSQLString(e.Str), false

	case ExprNumber:
		if e.RawNum != "" {
			return e.RawNum, false
		}
		return strconv.FormatFloat(e.Num, 'f', -1, 64), false

	case ExprBool:
		if e.Bool {
			return "1", false
		}
		return "0", false

	case ExprDuration:
		sec := parseDurationSeconds(e.Str)
		return fmt.Sprintf("INTERVAL %d SECOND", sec), false

	case ExprUnary:
		sub, _ := compileExpr(*e.Left, cctx, colIndex, extendExprs)
		if e.Op == "not" {
			return fmt.Sprintf("NOT (%s)", sub), false
		}
		return fmt.Sprintf("%s(%s)", e.Op, sub), false

	case ExprIn:
		lhs, lhsPre := compileExpr(*e.Left, cctx, colIndex, extendExprs)
		var items []string
		for _, it := range e.List {
			itSQL, _ := compileExpr(it, cctx, colIndex, extendExprs)
			items = append(items, itSQL)
		}
		return fmt.Sprintf("%s IN (%s)", lhs, strings.Join(items, ", ")), lhsPre

	case ExprCall:
		fnLower := strings.ToLower(e.Func)
		if fnLower == "now" && len(e.Args) == 0 {
			return "now64(3)", false
		}
		var args []string
		for _, a := range e.Args {
			aSQL, _ := compileExpr(a, cctx, colIndex, extendExprs)
			args = append(args, aSQL)
		}
		return fmt.Sprintf("%s(%s)", e.Func, strings.Join(args, ", ")), false

	case ExprBinary:
		// Check if comparing dynamic attribute against a numeric literal (e.g. attributes.http.status_code >= 500)
		wantNumericLHS := e.Right != nil && e.Right.Kind == ExprNumber
		var lhs string
		var lhsPre bool
		if e.Left != nil && e.Left.Kind == ExprIdent {
			lhs, lhsPre = resolveIdent(e.Left.Ident, cctx, colIndex, extendExprs, wantNumericLHS)
		} else {
			lhs, lhsPre = compileExpr(*e.Left, cctx, colIndex, extendExprs)
		}
		rhs, _ := compileExpr(*e.Right, cctx, colIndex, extendExprs)

		switch e.Op {
		case "==":
			return fmt.Sprintf("%s = %s", lhs, rhs), lhsPre && isLiteralExpr(*e.Right)
		case "!=":
			return fmt.Sprintf("%s != %s", lhs, rhs), lhsPre && isLiteralExpr(*e.Right)
		case ">", ">=", "<", "<=":
			return fmt.Sprintf("%s %s %s", lhs, e.Op, rhs), lhsPre && (isLiteralExpr(*e.Right) || e.Right.Kind == ExprBinary)
		case "contains":
			return fmt.Sprintf("positionCaseInsensitive(toString(%s), %s) > 0", lhs, rhs), false
		case "!contains":
			return fmt.Sprintf("positionCaseInsensitive(toString(%s), %s) = 0", lhs, rhs), false
		case "startswith":
			return fmt.Sprintf("startsWith(toString(%s), %s)", lhs, rhs), lhsPre
		case "endswith":
			return fmt.Sprintf("endsWith(toString(%s), %s)", lhs, rhs), false
		case "=~":
			return fmt.Sprintf("match(toString(%s), %s)", lhs, rhs), false
		case "!~":
			return fmt.Sprintf("NOT match(toString(%s), %s)", lhs, rhs), false
		case "and":
			return fmt.Sprintf("(%s AND %s)", lhs, rhs), false
		case "or":
			return fmt.Sprintf("(%s OR %s)", lhs, rhs), false
		default:
			return fmt.Sprintf("(%s %s %s)", lhs, e.Op, rhs), false
		}
	}
	return "1", false
}

func resolveIdent(ident string, cctx CompileContext, colIndex map[string]storage.ColumnPhysicalMeta, extendExprs map[string]string, numericHint bool) (string, bool) {
	if ext, ok := extendExprs[ident]; ok {
		return ext, false
	}

	// Direct physical column match
	if col, ok := colIndex[ident]; ok {
		return quoteIdent(col.Name), isPrewhereEligibleColumn(col)
	}
	// Case-insensitive physical column fallback
	for _, col := range colIndex {
		if strings.EqualFold(col.Name, ident) {
			return quoteIdent(col.Name), isPrewhereEligibleColumn(col)
		}
	}

	// Dynamic attribute path extraction via SemanticLens AttributeBags!
	// Supports both explicit bag prefix (e.g. `SpanAttributes.gen_ai.request.model` or `metadata.gateway_region`)
	// and shorthand `attributes.<key>` / `attr.<key>` binding to the primary AttributeBag.
	if strings.Contains(ident, ".") && cctx.Lens != nil && len(cctx.Lens.AttributeBags) > 0 {
		parts := strings.SplitN(ident, ".", 2)
		prefix := parts[0]
		subKey := parts[1]

		var matchedBag *semantic.AttributeBag
		for i := range cctx.Lens.AttributeBags {
			b := &cctx.Lens.AttributeBags[i]
			if strings.EqualFold(b.Column, prefix) || (b.Prefix != "" && strings.EqualFold(b.Prefix, prefix)) {
				matchedBag = b
				break
			}
		}
		if matchedBag == nil && (strings.EqualFold(prefix, "attributes") || strings.EqualFold(prefix, "attr") || strings.EqualFold(prefix, "attrs")) {
			matchedBag = &cctx.Lens.AttributeBags[0]
		}

		if matchedBag != nil {
			expr := compileAttributeAccess(*matchedBag, subKey, numericHint)
			return expr, false
		}
	}

	// Also check if prefix matches a physical JSON or Map column even without an explicit lens bag
	if strings.Contains(ident, ".") {
		parts := strings.SplitN(ident, ".", 2)
		if col, ok := colIndex[parts[0]]; ok {
			if col.IsJSON {
				return compileAttributeAccess(semantic.AttributeBag{Column: col.Name, Storage: semantic.StorageNativeJSON}, parts[1], numericHint), false
			}
			if col.IsMap {
				return compileAttributeAccess(semantic.AttributeBag{Column: col.Name, Storage: semantic.StorageMapString}, parts[1], numericHint), false
			}
		}
	}

	return quoteIdent(ident), false
}

func compileAttributeAccess(bag semantic.AttributeBag, keyPath string, numericHint bool) string {
	switch bag.Storage {
	case semantic.StorageNativeJSON:
		// Native ClickHouse JSON column supports direct subcolumn path traversal: col.a.b
		var safeSegs []string
		for _, seg := range strings.Split(keyPath, ".") {
			safeSegs = append(safeSegs, quoteIdentIfSpecial(seg))
		}
		rawAccess := fmt.Sprintf("%s.%s", quoteIdent(bag.Column), strings.Join(safeSegs, "."))
		if numericHint {
			return fmt.Sprintf("toFloat64OrZero(coalesce(toString(%s), ''))", rawAccess)
		}
		return fmt.Sprintf("coalesce(toString(%s), '')", rawAccess)

	case semantic.StorageMapString:
		access := fmt.Sprintf("%s[%s]", quoteIdent(bag.Column), quoteSQLString(keyPath))
		if numericHint {
			return fmt.Sprintf("toFloat64OrZero(%s)", access)
		}
		return access

	default: // StorageJSONString
		if numericHint {
			return fmt.Sprintf("JSONExtractFloat(%s, %s)", quoteIdent(bag.Column), quoteSQLString(keyPath))
		}
		return fmt.Sprintf("JSONExtractString(%s, %s)", quoteIdent(bag.Column), quoteSQLString(keyPath))
	}
}

func resolveSortIdent(field string, cctx CompileContext, colIndex map[string]storage.ColumnPhysicalMeta, extendExprs map[string]string) string {
	if _, ok := extendExprs[field]; ok {
		return quoteIdent(field)
	}
	if strings.Contains(field, ".") {
		expr, _ := resolveIdent(field, cctx, colIndex, extendExprs, false)
		return expr
	}
	return quoteIdent(field)
}

func inferAlias(e Expr) string {
	if e.Kind == ExprIdent {
		return strings.ReplaceAll(e.Ident, ".", "_")
	}
	return ""
}

func buildColumnLookup(phys *storage.TablePhysicalMeta) map[string]storage.ColumnPhysicalMeta {
	m := make(map[string]storage.ColumnPhysicalMeta)
	if phys == nil {
		return m
	}
	for _, c := range phys.Columns {
		m[c.Name] = c
	}
	return m
}

func isPrewhereEligibleField(field string, colIndex map[string]storage.ColumnPhysicalMeta) bool {
	col, ok := colIndex[field]
	if !ok {
		return false
	}
	return isPrewhereEligibleColumn(col)
}

func isPrewhereEligibleColumn(col storage.ColumnPhysicalMeta) bool {
	if col.IsJSON || col.IsMap {
		return false
	}
	return col.IsInPrimaryKey || col.IsInSortingKey || col.IsInPartitionKey || col.IsLowCardinality
}

func resolveTableRef(source string, lens *semantic.DatasetLens, phys *storage.TablePhysicalMeta) (string, string) {
	if strings.Contains(source, ".") {
		parts := strings.SplitN(source, ".", 2)
		return parts[0], parts[1]
	}
	if lens != nil {
		if source == "" || strings.EqualFold(source, lens.Table) {
			return lens.Database, lens.Table
		}
		return lens.Database, source
	}
	if phys != nil {
		return phys.Database, phys.Name
	}
	return "default", source
}

func astMentionsField(ast *PipelineAST, field string) bool {
	var check func(e Expr) bool
	check = func(e Expr) bool {
		if e.Kind == ExprIdent && strings.EqualFold(e.Ident, field) {
			return true
		}
		if e.Left != nil && check(*e.Left) {
			return true
		}
		if e.Right != nil && check(*e.Right) {
			return true
		}
		for _, a := range e.Args {
			if check(a) {
				return true
			}
		}
		return false
	}
	for _, st := range ast.Stages {
		if st.Kind == StageWhere && st.Where != nil && check(st.Where.Expr) {
			return true
		}
	}
	return false
}

func parseDurationSeconds(dur string) int {
	dur = strings.TrimSpace(strings.ToLower(dur))
	var mult int
	var numStr string
	switch {
	case strings.HasSuffix(dur, "ms"):
		return 1
	case strings.HasSuffix(dur, "s"):
		mult = 1
		numStr = strings.TrimSuffix(dur, "s")
	case strings.HasSuffix(dur, "m"):
		mult = 60
		numStr = strings.TrimSuffix(dur, "m")
	case strings.HasSuffix(dur, "h"):
		mult = 3600
		numStr = strings.TrimSuffix(dur, "h")
	case strings.HasSuffix(dur, "d"):
		mult = 86400
		numStr = strings.TrimSuffix(dur, "d")
	case strings.HasSuffix(dur, "w"):
		mult = 604800
		numStr = strings.TrimSuffix(dur, "w")
	default:
		n, _ := strconv.Atoi(dur)
		return n
	}
	f, err := strconv.ParseFloat(numStr, 64)
	if err != nil || f <= 0 {
		return mult
	}
	return int(f * float64(mult))
}

func expandSQLMacros(sql string, start, end time.Time, rewrites []string) (string, []string) {
	// Expand $__timeFilter(column_name)
	for {
		idx := strings.Index(sql, "$__timeFilter(")
		if idx == -1 {
			break
		}
		rest := sql[idx+len("$__timeFilter("):]
		closeIdx := strings.IndexByte(rest, ')')
		if closeIdx == -1 {
			break
		}
		col := strings.TrimSpace(rest[:closeIdx])
		replacement := fmt.Sprintf(
			"(%s >= toDateTime64(%s, 3) AND %s <= toDateTime64(%s, 3))",
			col,
			quoteSQLString(start.UTC().Format("2006-01-02 15:04:05.000")),
			col,
			quoteSQLString(end.UTC().Format("2006-01-02 15:04:05.000")),
		)
		sql = sql[:idx] + replacement + rest[closeIdx+1:]
		rewrites = append(rewrites, fmt.Sprintf("Expanded $__timeFilter(%s) macro", col))
	}
	return sql, rewrites
}

func compilePolicyPredicate(p plugin.RowPredicate) string {
	if p.Operator == "in" && len(p.Values) > 0 {
		var vals []string
		for _, v := range p.Values {
			vals = append(vals, quoteSQLString(v))
		}
		return fmt.Sprintf("%s IN (%s)", quoteIdent(p.Field), strings.Join(vals, ", "))
	}
	return fmt.Sprintf("%s = %s", quoteIdent(p.Field), quoteSQLString(p.Value))
}

func quoteIdent(name string) string {
	clean := strings.ReplaceAll(name, "`", "")
	for _, r := range clean {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_') {
			return "`" + clean + "`"
		}
	}
	return clean
}

func quoteIdentIfSpecial(seg string) string {
	return quoteIdent(seg)
}

func quoteSQLString(val string) string {
	escaped := strings.ReplaceAll(val, "\\", "\\\\")
	escaped = strings.ReplaceAll(escaped, "'", "\\'")
	return "'" + escaped + "'"
}
