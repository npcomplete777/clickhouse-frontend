package ql

import (
	"fmt"
	"regexp"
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
	Lens         *semantic.DatasetLens
	Physical     *storage.TablePhysicalMeta
	Policy       plugin.PolicyMutation
	StartTime    time.Time
	EndTime      time.Time
	DefaultLimit int
}

// Compile translates a QueryInput (either Piped DSL or Raw SQL with macros) into guarded,
// PREWHERE-optimized ClickHouse SQL.
func Compile(input QueryInput, cctx CompileContext) (*CompileResult, error) {
	if cctx.DefaultLimit <= 0 {
		cctx.DefaultLimit = 500
	}
	if cctx.StartTime.IsZero() && !input.StartTime.IsZero() {
		cctx.StartTime = input.StartTime
	}
	if cctx.EndTime.IsZero() && !input.EndTime.IsZero() {
		cctx.EndTime = input.EndTime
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
	defaultTsCol := ""
	if cctx.Lens != nil && cctx.Lens.Fields.Timestamp != "" {
		defaultTsCol = cctx.Lens.Fields.Timestamp
	}
	if !cctx.StartTime.IsZero() && !cctx.EndTime.IsZero() {
		raw, rewrites = expandSQLMacros(raw, defaultTsCol, cctx.StartTime, cctx.EndTime, rewrites)
	}

	if len(cctx.Policy.MandatoryPredicates) > 0 || len(cctx.Policy.RedactedColumns) > 0 {
		var preds []string
		for _, p := range cctx.Policy.MandatoryPredicates {
			preds = append(preds, compilePolicyPredicate(p))
		}
		rewritten, ok := injectGovernedTableSubquery(raw, cctx, preds)
		if ok {
			raw = rewritten
			rewrites = append(rewrites, "Rewrote target table to governed RBAC/redaction inline view")
		} else if len(preds) > 0 {
			raw = fmt.Sprintf("SELECT * FROM (%s) AS _governed WHERE %s", raw, strings.Join(preds, " AND "))
			rewrites = append(rewrites, "Wrapped raw SQL with mandatory row-level governance policy")
		}
	}

	upper := strings.ToUpper(raw)
	hasAgg := strings.Contains(upper, "GROUP BY") || strings.Contains(upper, "COUNT(") || strings.Contains(upper, "QUANTILE")

	return &CompileResult{
		SQL:             raw,
		AppliedRewrites: rewrites,
		HasAggregation:  hasAgg,
	}, nil
}

// injectGovernedTableSubquery replaces references to the lens's physical table in FROM/JOIN
// clauses with an inline governed subquery that enforces row-level WHERE predicates and
// masks redacted columns BEFORE any outer GROUP BY or WHERE evaluation.
func injectGovernedTableSubquery(rawSQL string, cctx CompileContext, preds []string) (string, bool) {
	dbName := ""
	tblName := ""
	if cctx.Lens != nil {
		dbName = cctx.Lens.Database
		tblName = cctx.Lens.Table
	} else if cctx.Physical != nil {
		dbName = cctx.Physical.Database
		tblName = cctx.Physical.Name
	}
	if tblName == "" {
		return rawSQL, false
	}

	redacted := make(map[string]bool)
	for _, rc := range cctx.Policy.RedactedColumns {
		redacted[strings.ToLower(rc)] = true
	}

	upperRaw := strings.ToUpper(rawSQL)
	usesNumericAgg := strings.Contains(upperRaw, "SUM(") || strings.Contains(upperRaw, "AVG(") || strings.Contains(upperRaw, "QUANTILE")

	projCols := "*"
	if cctx.Physical != nil && len(cctx.Physical.Columns) > 0 {
		var cols []string
		for _, c := range cctx.Physical.Columns {
			if redacted[strings.ToLower(c.Name)] {
				isNum := strings.HasPrefix(c.Type, "Float") || strings.HasPrefix(c.Type, "Int") || strings.HasPrefix(c.Type, "UInt") || strings.HasPrefix(c.Type, "Decimal")
				if isNum && usesNumericAgg {
					cols = append(cols, fmt.Sprintf("0.0 AS %s", quoteIdent(c.Name)))
				} else {
					cols = append(cols, fmt.Sprintf("%s AS %s", redactedLiteral(c.Name), quoteIdent(c.Name)))
				}
			} else {
				cols = append(cols, quoteIdent(c.Name))
			}
		}
		projCols = strings.Join(cols, ", ")
	}

	fullSource := quoteIdent(tblName)
	if dbName != "" {
		fullSource = fmt.Sprintf("%s.%s", quoteIdent(dbName), quoteIdent(tblName))
	}

	whereClause := ""
	if len(preds) > 0 {
		kw := "WHERE"
		if cctx.Physical != nil && strings.Contains(cctx.Physical.Engine, "MergeTree") {
			kw = "PREWHERE"
		}
		whereClause = fmt.Sprintf(" %s %s", kw, strings.Join(preds, " AND "))
	}

	subquery := fmt.Sprintf("(SELECT %s FROM %s%s) AS %s", projCols, fullSource, whereClause, quoteIdent(tblName))

	// Match FROM/JOIN [db.]table (with optional backticks) followed by word boundary
	pattern := fmt.Sprintf(`(?i)\b(FROM|JOIN)\s+(?:`+"`?%s`?\\."+`)?`+"`?%s`?"+`\b`,
		regexp.QuoteMeta(dbName), regexp.QuoteMeta(tblName))
	re, err := regexp.Compile(pattern)
	if err != nil || !re.MatchString(rawSQL) {
		return rawSQL, false
	}
	replaced := re.ReplaceAllString(rawSQL, "$1 "+subquery)
	return replaced, true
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

type compiledJoin struct {
	alias      string
	db         string
	table      string
	fullTarget string
	sqlClause  string
}

type pipeScope struct {
	cctx        CompileContext
	srcDB       string
	srcTable    string
	colIndex    map[string]storage.ColumnPhysicalMeta
	extendExprs map[string]string
	joins       []compiledJoin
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

	// Pre-resolve joins so identifiers in any stage can resolve joined aliases cleanly.
	var joins []compiledJoin
	for _, st := range ast.Stages {
		if st.Kind != StageJoin || st.Join == nil {
			continue
		}
		alias := fmt.Sprintf("_j%d", len(joins)+1)
		jDB := dbName
		jTbl := st.Join.TargetTable
		if strings.Contains(st.Join.TargetTable, ".") {
			parts := strings.SplitN(st.Join.TargetTable, ".", 2)
			jDB = parts[0]
			jTbl = parts[1]
		}
		fullTarget := quoteIdent(jTbl)
		if jDB != "" {
			fullTarget = fmt.Sprintf("%s.%s", quoteIdent(jDB), quoteIdent(jTbl))
		}
		leftRef := resolveJoinKeyLeft(st.Join.LeftField, dbName, tableName, joins)
		rightRef := resolveJoinKeyRight(st.Join.RightField, jDB, jTbl, alias)
		clause := fmt.Sprintf("LEFT ANY JOIN %s AS %s ON %s = %s", fullTarget, alias, leftRef, rightRef)
		joins = append(joins, compiledJoin{
			alias:      alias,
			db:         jDB,
			table:      jTbl,
			fullTarget: fullTarget,
			sqlClause:  clause,
		})
		rewrites = append(rewrites, fmt.Sprintf("Compiled safe LEFT ANY JOIN %s AS %s", fullTarget, alias))
	}

	scope := &pipeScope{
		cctx:        cctx,
		srcDB:       dbName,
		srcTable:    tableName,
		colIndex:    colIndex,
		extendExprs: extendExprs,
		joins:       joins,
	}

	var projectStage *ProjectStage
	var summarizeStage *SummarizeStage
	var sortStage *SortStage
	var limitCount int

	isMergeTree := cctx.Physical != nil && strings.Contains(cctx.Physical.Engine, "MergeTree")

	// 1. Inject mandatory EE RBAC row-level policy predicates (qualified on _src to prevent ClickHouse SELECT alias shadowing)
	for _, mp := range cctx.Policy.MandatoryPredicates {
		predSQL := compilePolicyPredicateQualified(mp, "_src")
		if isMergeTree && isPrewhereEligibleField(mp.Field, colIndex) {
			prewhereClauses = append(prewhereClauses, predSQL)
		} else {
			whereClauses = append(whereClauses, predSQL)
		}
		rewrites = append(rewrites, fmt.Sprintf("Injected RBAC predicate: %s", compilePolicyPredicate(mp)))
	}

	// 2. Inject time window bounds if configured and not explicitly overridden in query
	tsCol := ""
	if cctx.Lens != nil && cctx.Lens.Fields.Timestamp != "" {
		tsCol = cctx.Lens.Fields.Timestamp
	}
	if tsCol != "" && !cctx.StartTime.IsZero() && !cctx.EndTime.IsZero() && !astMentionsField(ast, tsCol) {
		qTs := qualifySrc(tsCol)
		timeBound := fmt.Sprintf(
			"%s >= toDateTime64(%s, 3) AND %s <= toDateTime64(%s, 3)",
			qTs,
			quoteSQLString(cctx.StartTime.UTC().Format("2006-01-02 15:04:05.000")),
			qTs,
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
				sqlCond, canPrewhere := compileExpr(conj, scope)
				if isMergeTree && canPrewhere {
					prewhereClauses = append(prewhereClauses, sqlCond)
					promotedCount++
				} else {
					whereClauses = append(whereClauses, sqlCond)
				}
			}

		case StageSearch:
			if st.Search != nil && st.Search.Term != "" {
				searchCond := compileSearchStage(st.Search.Term, scope, redacted)
				if searchCond != "" {
					whereClauses = append(whereClauses, searchCond)
					rewrites = append(rewrites, fmt.Sprintf("Compiled case-insensitive multi-column search for %q", st.Search.Term))
				}
			}

		case StageJoin:
			// Pre-collected before stage walk.

		case StageExtend:
			for _, a := range st.Extend.Assignments {
				sqlExpr, _ := compileExpr(a.Expr, scope)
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
	selectAliases := make(map[string]bool)
	timeBucketAlias := ""

	if summarizeStage != nil {
		for _, g := range summarizeStage.By {
			gExpr, _ := compileExpr(g.Expr, scope)
			if g.BinInterval != "" {
				sec := parseDurationSeconds(g.BinInterval)
				if sec <= 0 {
					sec = 60
				}
				alias := g.Alias
				if alias == "" {
					alias = "time_bucket"
				}
				timeBucketAlias = alias
				selectAliases[strings.ToLower(alias)] = true
				selectCols = append(selectCols, fmt.Sprintf("toStartOfInterval(%s, INTERVAL %d SECOND) AS %s", gExpr, sec, quoteIdent(alias)))
				groupByCols = append(groupByCols, quoteIdent(alias))
			} else if g.Alias != "" {
				selectAliases[strings.ToLower(g.Alias)] = true
				selectCols = append(selectCols, fmt.Sprintf("%s AS %s", gExpr, quoteIdent(g.Alias)))
				groupByCols = append(groupByCols, quoteIdent(g.Alias))
			} else {
				alias := inferAlias(g.Expr)
				if alias != "" && gExpr != quoteIdent(alias) {
					selectAliases[strings.ToLower(alias)] = true
					selectCols = append(selectCols, fmt.Sprintf("%s AS %s", gExpr, quoteIdent(alias)))
					groupByCols = append(groupByCols, quoteIdent(alias))
				} else {
					if alias != "" {
						selectAliases[strings.ToLower(alias)] = true
					}
					selectCols = append(selectCols, gExpr)
					groupByCols = append(groupByCols, gExpr)
				}
			}
		}

		for _, ag := range summarizeStage.Aggs {
			aggSQL := compileAgg(ag, scope)
			selectAliases[strings.ToLower(ag.Alias)] = true
			selectCols = append(selectCols, fmt.Sprintf("%s AS %s", aggSQL, quoteIdent(ag.Alias)))
		}
	} else if projectStage != nil {
		for _, pf := range projectStage.Fields {
			if pf.Expr.Kind == ExprIdent {
				rawName := pf.Expr.Ident
				baseName := rawName
				if idx := strings.LastIndexByte(rawName, '.'); idx != -1 {
					baseName = rawName[idx+1:]
				}
				if redacted[strings.ToLower(rawName)] || redacted[strings.ToLower(baseName)] {
					alias := pf.Alias
					if alias == "" {
						alias = baseName
					}
					selectAliases[strings.ToLower(alias)] = true
					selectCols = append(selectCols, fmt.Sprintf("%s AS %s", redactedLiteral(alias), quoteIdent(alias)))
					continue
				}
			}
			fSQL, _ := compileExpr(pf.Expr, scope)
			if pf.Alias != "" {
				selectAliases[strings.ToLower(pf.Alias)] = true
				selectCols = append(selectCols, fmt.Sprintf("%s AS %s", fSQL, quoteIdent(pf.Alias)))
			} else if alias := inferAlias(pf.Expr); alias != "" && fSQL != quoteIdent(alias) {
				selectAliases[strings.ToLower(alias)] = true
				selectCols = append(selectCols, fmt.Sprintf("%s AS %s", fSQL, quoteIdent(alias)))
			} else {
				if alias := inferAlias(pf.Expr); alias != "" {
					selectAliases[strings.ToLower(alias)] = true
				}
				selectCols = append(selectCols, fSQL)
			}
		}
	} else {
		if cctx.Physical != nil && len(cctx.Physical.Columns) > 0 {
			for _, col := range cctx.Physical.Columns {
				selectAliases[strings.ToLower(col.Name)] = true
				if redacted[strings.ToLower(col.Name)] {
					selectCols = append(selectCols, fmt.Sprintf("%s AS %s", redactedLiteral(col.Name), quoteIdent(col.Name)))
				} else if col.IsJSON {
					selectCols = append(selectCols, fmt.Sprintf("toJSONString(%s) AS %s", qualifySrc(col.Name), quoteIdent(col.Name)))
				} else {
					selectCols = append(selectCols, fmt.Sprintf("%s AS %s", qualifySrc(col.Name), quoteIdent(col.Name)))
				}
			}
		} else {
			selectCols = append(selectCols, "_src.*")
		}
		for _, alias := range extendAliases {
			selectAliases[strings.ToLower(alias)] = true
			selectCols = append(selectCols, fmt.Sprintf("%s AS %s", extendExprs[alias], quoteIdent(alias)))
		}
	}

	// 5. Assemble formatted ClickHouse SQL (table aliased AS _src so SELECT aliases never shadow WHERE/PREWHERE columns!)
	var sqlBuilder strings.Builder
	sqlBuilder.WriteString("SELECT\n  ")
	sqlBuilder.WriteString(strings.Join(selectCols, ",\n  "))
	sqlBuilder.WriteString("\nFROM ")
	sqlBuilder.WriteString(fullTable)
	sqlBuilder.WriteString(" AS _src")
	for _, j := range joins {
		sqlBuilder.WriteString("\n")
		sqlBuilder.WriteString(j.sqlClause)
	}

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

	// 6. ORDER BY (including smart defaults for summarize rollups!)
	if sortStage != nil && len(sortStage.Order) > 0 {
		var orders []string
		for _, o := range sortStage.Order {
			dir := "DESC"
			if !o.Desc {
				dir = "ASC"
			}
			orders = append(orders, fmt.Sprintf("%s %s", resolveSortIdent(o.Field, scope, selectAliases), dir))
		}
		sqlBuilder.WriteString("\nORDER BY ")
		sqlBuilder.WriteString(strings.Join(orders, ", "))
	} else if summarizeStage != nil {
		if timeBucketAlias != "" {
			sqlBuilder.WriteString(fmt.Sprintf("\nORDER BY %s ASC", quoteIdent(timeBucketAlias)))
		} else if len(summarizeStage.Aggs) > 0 && summarizeStage.Aggs[0].Alias != "" && len(groupByCols) > 0 {
			sqlBuilder.WriteString(fmt.Sprintf("\nORDER BY %s DESC", quoteIdent(summarizeStage.Aggs[0].Alias)))
		}
	} else if tsCol != "" {
		if len(joins) > 0 {
			sqlBuilder.WriteString(fmt.Sprintf("\nORDER BY %s DESC", qualifySrc(tsCol)))
		} else {
			sqlBuilder.WriteString(fmt.Sprintf("\nORDER BY %s DESC", quoteIdent(tsCol)))
		}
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

	// 8. Companion histogram SQL when dataset is time-indexed and not already aggregated
	histSQL := ""
	if tsCol != "" && summarizeStage == nil {
		histSQL = buildHistogramSQL(fullTable, tsCol, cctx, joins, prewhereClauses, whereClauses)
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

func buildHistogramSQL(fullTable, tsCol string, cctx CompileContext, joins []compiledJoin, prewhereClauses, whereClauses []string) string {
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
	sb.WriteString(fmt.Sprintf("toStartOfInterval(%s, INTERVAL %d SECOND) AS bucket_ts,\n  ", qualifySrc(tsCol), stepSec))
	if groupCol != "" {
		sb.WriteString(fmt.Sprintf("toString(%s) AS series_group,\n  ", qualifySrc(groupCol)))
	} else {
		sb.WriteString("'events' AS series_group,\n  ")
	}
	sb.WriteString("count() AS count")
	sb.WriteString("\nFROM ")
	sb.WriteString(fullTable)
	sb.WriteString(" AS _src")
	for _, j := range joins {
		sb.WriteString("\n")
		sb.WriteString(j.sqlClause)
	}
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

func compileSearchStage(term string, scope *pipeScope, redacted map[string]bool) string {
	quotedTerm := quoteSQLString(term)
	seen := make(map[string]bool)
	var cols []string

	lookupPhys := func(name string) (string, bool) {
		if scope.cctx.Physical == nil || len(scope.colIndex) == 0 {
			return name, true
		}
		if c, ok := scope.colIndex[name]; ok {
			if c.IsJSON || c.IsMap {
				return "", false
			}
			return c.Name, true
		}
		for _, c := range scope.colIndex {
			if strings.EqualFold(c.Name, name) {
				if c.IsJSON || c.IsMap {
					return "", false
				}
				return c.Name, true
			}
		}
		return "", false
	}

	addCol := func(name string) {
		if name == "" || redacted[strings.ToLower(name)] {
			return
		}
		resolved, ok := lookupPhys(name)
		if !ok || resolved == "" {
			return
		}
		lower := strings.ToLower(resolved)
		if seen[lower] || redacted[lower] {
			return
		}
		seen[lower] = true
		cols = append(cols, resolved)
	}

	if scope.cctx.Lens != nil {
		addCol(scope.cctx.Lens.Fields.Body)
		addCol(scope.cctx.Lens.Fields.Service)
	}

	maxCols := 4
	if len(cols) > 0 {
		maxCols = 5
	}

	if scope.cctx.Physical != nil {
		// First prefer non-ID non-JSON String columns (e.g. payment_gateway, region, severity_text, tool_error)
		for _, c := range scope.cctx.Physical.Columns {
			if len(cols) >= maxCols {
				break
			}
			if c.IsJSON || c.IsMap || !strings.Contains(c.Type, "String") {
				continue
			}
			if strings.HasSuffix(strings.ToLower(c.Name), "_id") {
				continue
			}
			addCol(c.Name)
		}
		// Fallback to any remaining non-JSON String columns (including *_id) if still under cap
		for _, c := range scope.cctx.Physical.Columns {
			if len(cols) >= 4 && len(cols) > 0 {
				break
			}
			if c.IsJSON || c.IsMap || !strings.Contains(c.Type, "String") {
				continue
			}
			addCol(c.Name)
		}
		// Safe fallback on first non-JSON/Map column if table has no String columns at all
		if len(cols) == 0 {
			for _, c := range scope.cctx.Physical.Columns {
				if !c.IsJSON && !c.IsMap && !redacted[strings.ToLower(c.Name)] {
					addCol(c.Name)
					break
				}
			}
		}
	}

	if len(cols) == 0 {
		return fmt.Sprintf("positionCaseInsensitive(formatRowNoNewline('TabSeparated', _src.*), %s) > 0", quotedTerm)
	}

	var disjuncts []string
	for _, col := range cols {
		disjuncts = append(disjuncts, fmt.Sprintf("positionCaseInsensitive(toString(%s), %s) > 0", qualifySrc(col), quotedTerm))
	}
	if len(disjuncts) == 1 {
		return disjuncts[0]
	}
	return "(" + strings.Join(disjuncts, " OR ") + ")"
}

func resolveJoinKeyLeft(raw string, srcDB, srcTable string, priorJoins []compiledJoin) string {
	for _, pj := range priorJoins {
		for _, pref := range []string{pj.db + "." + pj.table + ".", pj.table + ".", pj.alias + "."} {
			if len(raw) > len(pref) && strings.EqualFold(raw[:len(pref)], pref) {
				return fmt.Sprintf("%s.%s", pj.alias, quoteIdent(raw[len(pref):]))
			}
		}
	}
	for _, pref := range []string{srcDB + "." + srcTable + ".", srcTable + ".", "_src."} {
		if len(raw) > len(pref) && strings.EqualFold(raw[:len(pref)], pref) {
			return qualifySrc(raw[len(pref):])
		}
	}
	return qualifySrc(raw)
}

func resolveJoinKeyRight(raw string, joinDB, joinTable, alias string) string {
	for _, pref := range []string{joinDB + "." + joinTable + ".", joinTable + ".", alias + "."} {
		if len(raw) > len(pref) && strings.EqualFold(raw[:len(pref)], pref) {
			return fmt.Sprintf("%s.%s", alias, quoteIdent(raw[len(pref):]))
		}
	}
	return fmt.Sprintf("%s.%s", alias, quoteIdent(raw))
}

func compileAgg(ag AggSpec, scope *pipeScope) string {
	var compiledArgs []string
	for idx, argExpr := range ag.Args {
		// Only coerce the first value argument of numeric aggregations (not boolean filter conditions in sumIf/avgIf!)
		fnHint := ""
		if idx == 0 {
			fnHint = strings.ToLower(ag.Func)
		}
		aSQL, _ := compileNumericOrRawExpr(argExpr, scope, fnHint)
		compiledArgs = append(compiledArgs, aSQL)
	}
	joined := strings.Join(compiledArgs, ", ")

	switch ag.Func {
	case "count":
		if joined != "" {
			return fmt.Sprintf("count(%s)", joined)
		}
		return "count()"
	case "quantile", "quantiletdigest":
		q := ag.Quantile
		if q <= 0 || q >= 1 {
			q = 0.99
		}
		return fmt.Sprintf("quantileTDigest(%g)(%s)", q, joined)
	default:
		return fmt.Sprintf("%s(%s)", ag.Func, joined)
	}
}

func compileNumericOrRawExpr(e Expr, scope *pipeScope, fn string) (string, bool) {
	needsNum := fn == "sum" || fn == "sumif" || fn == "avg" || fn == "avgif" || fn == "quantile" || fn == "quantiletdigest" || fn == "stddevpop"
	if needsNum && e.Kind == ExprIdent {
		if _, isDirect := scope.colIndex[e.Ident]; !isDirect {
			rawExpr, _ := resolveIdent(e.Ident, scope, true)
			return rawExpr, false
		}
	}
	return compileExpr(e, scope)
}

func splitConjuncts(e Expr) []Expr {
	if e.Kind == ExprBinary && e.Op == "and" && e.Left != nil && e.Right != nil {
		return append(splitConjuncts(*e.Left), splitConjuncts(*e.Right)...)
	}
	return []Expr{e}
}

func compileExpr(e Expr, scope *pipeScope) (string, bool) {
	switch e.Kind {
	case ExprIdent:
		return resolveIdent(e.Ident, scope, false)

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
		sub, subPre := compileExpr(*e.Left, scope)
		switch e.Op {
		case "is null":
			return fmt.Sprintf("(%s IS NULL OR toString(%s) = '')", sub, sub), subPre
		case "is not null":
			return fmt.Sprintf("(%s IS NOT NULL AND toString(%s) != '')", sub, sub), subPre
		case "not":
			return fmt.Sprintf("NOT (%s)", sub), subPre
		default:
			return fmt.Sprintf("%s(%s)", e.Op, sub), false
		}

	case ExprIn:
		lhs, lhsPre := compileExpr(*e.Left, scope)
		var items []string
		for _, it := range e.List {
			itSQL, _ := compileExpr(it, scope)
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
			aSQL, _ := compileExpr(a, scope)
			args = append(args, aSQL)
		}
		return fmt.Sprintf("%s(%s)", e.Func, strings.Join(args, ", ")), false

	case ExprBinary:
		wantNumericLHS := e.Right != nil && e.Right.Kind == ExprNumber
		var lhs string
		var lhsPre bool
		if e.Left != nil && e.Left.Kind == ExprIdent {
			lhs, lhsPre = resolveIdent(e.Left.Ident, scope, wantNumericLHS)
		} else {
			lhs, lhsPre = compileExpr(*e.Left, scope)
		}
		rhs, rhsPre := compileExpr(*e.Right, scope)

		switch e.Op {
		case "==":
			return fmt.Sprintf("%s = %s", lhs, rhs), lhsPre && isLiteralExpr(*e.Right)
		case "!=":
			return fmt.Sprintf("%s != %s", lhs, rhs), lhsPre && isLiteralExpr(*e.Right)
		case ">", ">=", "<", "<=":
			return fmt.Sprintf("%s %s %s", lhs, e.Op, rhs), lhsPre && (isLiteralExpr(*e.Right) || e.Right.Kind == ExprBinary || e.Right.Kind == ExprCall)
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
			return fmt.Sprintf("(%s AND %s)", lhs, rhs), lhsPre && rhsPre
		case "or":
			return fmt.Sprintf("(%s OR %s)", lhs, rhs), lhsPre && rhsPre
		default:
			return fmt.Sprintf("(%s %s %s)", lhs, e.Op, rhs), false
		}
	}
	return "1", false
}

func resolveIdent(ident string, scope *pipeScope, numericHint bool) (string, bool) {
	if ext, ok := scope.extendExprs[ident]; ok {
		return ext, false
	}

	// 1. Joined table alias / name prefix resolution (e.g. orders_wide.order_total_cents, commerce.orders_wide.order_total_cents, _j1.order_total_cents)
	if strings.Contains(ident, ".") && len(scope.joins) > 0 {
		for _, j := range scope.joins {
			for _, pref := range []string{j.db + "." + j.table + ".", j.table + ".", j.alias + "."} {
				if len(ident) > len(pref) && strings.EqualFold(ident[:len(pref)], pref) {
					rest := ident[len(pref):]
					if strings.Contains(rest, ".") {
						var segs []string
						for _, seg := range strings.Split(rest, ".") {
							segs = append(segs, quoteIdent(seg))
						}
						raw := fmt.Sprintf("%s.%s", j.alias, strings.Join(segs, "."))
						if numericHint {
							return fmt.Sprintf("toFloat64OrZero(coalesce(toString(%s), ''))", raw), false
						}
						return raw, false
					}
					return fmt.Sprintf("%s.%s", j.alias, quoteIdent(rest)), false
				}
			}
		}
	}

	// 2. Explicit source table / _src prefix resolution
	if strings.Contains(ident, ".") {
		for _, pref := range []string{scope.srcDB + "." + scope.srcTable + ".", scope.srcTable + ".", "_src."} {
			if pref != "." && pref != ".." && len(ident) > len(pref) && strings.EqualFold(ident[:len(pref)], pref) {
				return resolveIdent(ident[len(pref):], scope, numericHint)
			}
		}
	}

	if col, ok := scope.colIndex[ident]; ok {
		return qualifySrc(col.Name), isPrewhereEligibleColumn(col)
	}
	for _, col := range scope.colIndex {
		if strings.EqualFold(col.Name, ident) {
			return qualifySrc(col.Name), isPrewhereEligibleColumn(col)
		}
	}

	if strings.Contains(ident, ".") && scope.cctx.Lens != nil && len(scope.cctx.Lens.AttributeBags) > 0 {
		parts := strings.SplitN(ident, ".", 2)
		prefix := parts[0]
		subKey := parts[1]

		var matchedBag *semantic.AttributeBag
		for i := range scope.cctx.Lens.AttributeBags {
			b := &scope.cctx.Lens.AttributeBags[i]
			if strings.EqualFold(b.Column, prefix) || (b.Prefix != "" && strings.EqualFold(b.Prefix, prefix)) {
				matchedBag = b
				break
			}
		}
		if matchedBag == nil && (strings.EqualFold(prefix, "attributes") || strings.EqualFold(prefix, "attr") || strings.EqualFold(prefix, "attrs")) {
			matchedBag = &scope.cctx.Lens.AttributeBags[0]
		}

		if matchedBag != nil {
			expr := compileAttributeAccess(*matchedBag, subKey, numericHint)
			return expr, false
		}
	}

	if strings.Contains(ident, ".") {
		parts := strings.SplitN(ident, ".", 2)
		if col, ok := scope.colIndex[parts[0]]; ok {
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
	bagRef := qualifySrc(bag.Column)
	switch bag.Storage {
	case semantic.StorageNativeJSON:
		var safeSegs []string
		for _, seg := range strings.Split(keyPath, ".") {
			safeSegs = append(safeSegs, quoteIdentIfSpecial(seg))
		}
		rawAccess := fmt.Sprintf("%s.%s", bagRef, strings.Join(safeSegs, "."))
		if numericHint {
			return fmt.Sprintf("toFloat64OrZero(coalesce(toString(%s), ''))", rawAccess)
		}
		return fmt.Sprintf("coalesce(toString(%s), '')", rawAccess)

	case semantic.StorageMapString:
		access := fmt.Sprintf("%s[%s]", bagRef, quoteSQLString(keyPath))
		if numericHint {
			return fmt.Sprintf("toFloat64OrZero(%s)", access)
		}
		return access

	default:
		if numericHint {
			return fmt.Sprintf("JSONExtractFloat(%s, %s)", bagRef, quoteSQLString(keyPath))
		}
		return fmt.Sprintf("JSONExtractString(%s, %s)", bagRef, quoteSQLString(keyPath))
	}
}

func resolveSortIdent(field string, scope *pipeScope, selectAliases map[string]bool) string {
	if _, ok := scope.extendExprs[field]; ok {
		return quoteIdent(field)
	}
	if selectAliases[strings.ToLower(field)] {
		return quoteIdent(field)
	}
	if strings.Contains(field, ".") {
		expr, _ := resolveIdent(field, scope, false)
		return expr
	}
	if len(scope.joins) > 0 {
		if col, ok := scope.colIndex[field]; ok {
			return qualifySrc(col.Name)
		}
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

func expandSQLMacros(sql string, defaultTsCol string, start, end time.Time, rewrites []string) (string, []string) {
	startStr := quoteSQLString(start.UTC().Format("2006-01-02 15:04:05.000"))
	endStr := quoteSQLString(end.UTC().Format("2006-01-02 15:04:05.000"))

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
			startStr,
			col,
			endStr,
		)
		sql = sql[:idx] + replacement + rest[closeIdx+1:]
		rewrites = append(rewrites, fmt.Sprintf("Expanded $__timeFilter(%s) macro", col))
	}

	if strings.Contains(sql, "$__timeFilter") {
		replacement := "(1 = 1)"
		if defaultTsCol != "" {
			qCol := quoteIdent(defaultTsCol)
			replacement = fmt.Sprintf(
				"(%s >= toDateTime64(%s, 3) AND %s <= toDateTime64(%s, 3))",
				qCol,
				startStr,
				qCol,
				endStr,
			)
			rewrites = append(rewrites, fmt.Sprintf("Expanded bare $__timeFilter macro to %s", defaultTsCol))
		} else {
			rewrites = append(rewrites, "Expanded bare $__timeFilter macro")
		}
		bareRe := regexp.MustCompile(`\$__timeFilter\b`)
		sql = bareRe.ReplaceAllString(sql, replacement)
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

func compilePolicyPredicateQualified(p plugin.RowPredicate, tblAlias string) string {
	col := fmt.Sprintf("%s.%s", tblAlias, quoteIdent(p.Field))
	if p.Operator == "in" && len(p.Values) > 0 {
		var vals []string
		for _, v := range p.Values {
			vals = append(vals, quoteSQLString(v))
		}
		return fmt.Sprintf("%s IN (%s)", col, strings.Join(vals, ", "))
	}
	return fmt.Sprintf("%s = %s", col, quoteSQLString(p.Value))
}

func qualifySrc(colName string) string {
	return "_src." + quoteIdent(colName)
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

// redactedLiteral returns the masking literal for a policy-redacted column. Email-like columns
// get a dedicated marker so masking is consistent with the EE SQL AST rewriter.
func redactedLiteral(colName string) string {
	if strings.Contains(strings.ToLower(colName), "email") {
		return "'[REDACTED_EMAIL]'"
	}
	return "'[REDACTED]'"
}
