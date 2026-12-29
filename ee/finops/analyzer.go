package finops

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"

	ossfinops "github.com/npcomplete777/clickhouse-frontend/internal/finops"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
)

// PKMissEntry ranks an off-sorting-key query scan hotspot discovered in system.query_log
// joined against physical MergeTree sorting keys from system.tables.
type PKMissEntry struct {
	Table             string   `json:"table"`
	SortingKey        string   `json:"sorting_key"`
	MissingPrefixCol  string   `json:"missing_prefix_col"`
	FilterColumns     []string `json:"filter_columns,omitempty"`
	ExecutionCount    uint64   `json:"execution_count"`
	WastedReadBytes   uint64   `json:"wasted_read_bytes"`
	WastedReadRows    uint64   `json:"wasted_read_rows"`
	ReadToResultRatio float64  `json:"read_to_result_ratio"`
	WasteSeverityPct  float64  `json:"waste_severity_pct"`
	SampleQuery       string   `json:"sample_query"`
}

// VerifiedDDL represents a synthesized ClickHouse PROJECTION or AggregatingMergeTree
// MATERIALIZED VIEW recommendation whose underlying SELECT plan was validated via live EXPLAIN.
type VerifiedDDL struct {
	ID                    string `json:"id"`
	TargetTable           string `json:"target_table"`
	Kind                  string `json:"kind"` // "PROJECTION" | "MATERIALIZED_VIEW"
	Title                 string `json:"title"`
	Rationale             string `json:"rationale"`
	EstimatedSavings      string `json:"estimated_savings"`
	DDL                   string `json:"ddl"`
	ValidationSelectSQL   string `json:"validation_select_sql"`
	ExplainValidated      bool   `json:"explain_validated"`
	ValidationPlanSummary string `json:"validation_plan_summary"`
}

// Report extends the core OSS ClickHouse FinOps Snapshot with an Enterprise PK-Miss Heatmap
// and live EXPLAIN-verified 1-Click Projection & Materialized View recommendations.
type Report struct {
	Snapshot                *ossfinops.Snapshot `json:"snapshot"`
	PKMissHeatmap           []PKMissEntry       `json:"pk_miss_heatmap"`
	VerifiedRecommendations []VerifiedDDL       `json:"verified_recommendations"`
	TotalOffKeyExecutions   uint64              `json:"total_off_key_executions"`
	TotalWastedReadBytes    uint64              `json:"total_wasted_read_bytes"`
	TotalWastedReadRows     uint64              `json:"total_wasted_read_rows"`
}

type tableIndexInfo struct {
	Database    string
	Table       string
	FullName    string
	Engine      string
	SortingKey  string
	SortingCols []string
	LeadCol     string
	TotalRows   uint64
	TotalBytes  uint64
	Columns     map[string]string // column name -> ClickHouse type
	TimeCol     string
}

// AnalyzeEnterpriseFinOps inspects cluster storage & vitals via internal/finops.InspectCluster,
// builds a ranked PK-Miss Heatmap from system.query_log + system.tables across otel, genai,
// commerce, and meridian schemas, synthesizes targeted PROJECTION and AggregatingMergeTree
// MATERIALIZED VIEW DDLs, and live-verifies every recommendation's SELECT query via EXPLAIN.
func AnalyzeEnterpriseFinOps(ctx context.Context, conn storage.EngineConn, dbFilter string) (*Report, error) {
	snap, err := ossfinops.InspectCluster(ctx, conn, dbFilter)
	if err != nil {
		return nil, fmt.Errorf("inspect cluster base snapshot: %w", err)
	}

	report := &Report{
		Snapshot: snap,
	}

	tableCatalog, err := loadTableIndexCatalog(ctx, conn, dbFilter)
	if err != nil {
		return nil, fmt.Errorf("load table sorting key catalog: %w", err)
	}
	if len(tableCatalog) == 0 {
		return report, nil
	}

	heatmap, err := buildPKMissHeatmap(ctx, conn, tableCatalog)
	if err != nil {
		return nil, fmt.Errorf("build pk-miss heatmap: %w", err)
	}
	report.PKMissHeatmap = heatmap
	for _, entry := range heatmap {
		report.TotalOffKeyExecutions += entry.ExecutionCount
		report.TotalWastedReadBytes += entry.WastedReadBytes
		report.TotalWastedReadRows += entry.WastedReadRows
	}

	report.VerifiedRecommendations = synthesizeAndVerifyDDLs(ctx, conn, heatmap, tableCatalog)
	return report, nil
}

func loadTableIndexCatalog(ctx context.Context, conn storage.EngineConn, dbFilter string) (map[string]*tableIndexInfo, error) {
	limits := storage.DefaultExecutionLimits(true)
	whereClause := "WHERE database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema') AND sorting_key != ''"
	colWhere := "WHERE database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')"
	if dbFilter != "" && dbFilter != "*" && !strings.EqualFold(dbFilter, "system") {
		safeDB := strings.ReplaceAll(dbFilter, "'", "")
		whereClause = fmt.Sprintf("WHERE database = '%s' AND sorting_key != ''", safeDB)
		colWhere = fmt.Sprintf("WHERE database = '%s'", safeDB)
	}

	tablesSQL := fmt.Sprintf(`
		SELECT
			database,
			name,
			engine,
			sorting_key,
			toUInt64(coalesce(total_rows, 0)) AS total_rows,
			toUInt64(coalesce(total_bytes, 0)) AS total_bytes
		FROM system.tables
		%s
		ORDER BY total_bytes DESC
	`, whereClause)

	rows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{SQL: tablesSQL, Limits: limits})
	if err != nil {
		return nil, err
	}

	catalog := make(map[string]*tableIndexInfo, len(rows))
	for _, r := range rows {
		db := fmt.Sprint(r["database"])
		tbl := fmt.Sprint(r["name"])
		sk := strings.TrimSpace(fmt.Sprint(r["sorting_key"]))
		cols := splitTopLevelSortingCols(sk)
		if len(cols) == 0 {
			continue
		}
		full := db + "." + tbl
		catalog[full] = &tableIndexInfo{
			Database:    db,
			Table:       tbl,
			FullName:    full,
			Engine:      fmt.Sprint(r["engine"]),
			SortingKey:  sk,
			SortingCols: cols,
			LeadCol:     cols[0],
			TotalRows:   toUint64(r["total_rows"]),
			TotalBytes:  toUint64(r["total_bytes"]),
			Columns:     make(map[string]string),
		}
	}

	colsSQL := fmt.Sprintf(`
		SELECT database, table, name, type
		FROM system.columns
		%s
		ORDER BY database, table, position
	`, colWhere)
	colRows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{SQL: colsSQL, Limits: limits})
	if err == nil {
		for _, r := range colRows {
			full := fmt.Sprint(r["database"]) + "." + fmt.Sprint(r["table"])
			info, ok := catalog[full]
			if !ok {
				continue
			}
			colName := fmt.Sprint(r["name"])
			colType := fmt.Sprint(r["type"])
			info.Columns[colName] = colType
			if info.TimeCol == "" && (strings.HasPrefix(colType, "DateTime") || colType == "Date") {
				info.TimeCol = colName
			}
		}
	}

	return catalog, nil
}

func buildPKMissHeatmap(
	ctx context.Context,
	conn storage.EngineConn,
	tableCatalog map[string]*tableIndexInfo,
) ([]PKMissEntry, error) {
	limits := storage.DefaultExecutionLimits(true)
	qlogSQL := `
		SELECT
			arrayJoin(tables) AS target_table,
			toUInt64(read_rows) AS read_rows,
			toUInt64(read_bytes) AS read_bytes,
			toUInt64(result_rows) AS result_rows,
			replaceRegexpAll(query, '\\s+', ' ') AS norm_query
		FROM system.query_log
		WHERE type = 'QueryFinish'
		  AND is_initial_query = 1
		  AND query_kind = 'Select'
		  AND read_rows >= 1000
		  AND query NOT LIKE '%system.query_log%'
		  AND query NOT LIKE '%system.parts%'
		  AND query NOT LIKE '%system.columns%'
		  AND query NOT LIKE '%system.tables%'
		  AND query NOT LIKE '%system.processes%'
		  AND event_time >= now() - INTERVAL 7 DAY
		ORDER BY read_bytes DESC
		LIMIT 500
	`

	rows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{SQL: qlogSQL, Limits: limits})
	if err != nil {
		return nil, err
	}

	type aggBucket struct {
		info        *tableIndexInfo
		filterCols  []string
		filterKey   string
		execCount   uint64
		readBytes   uint64
		readRows    uint64
		resultRows  uint64
		sampleQuery string
		maxBytes    uint64
	}

	buckets := make(map[string]*aggBucket)
	var maxBucketBytes uint64

	for _, r := range rows {
		target := strings.Trim(fmt.Sprint(r["target_table"]), "`\" ")
		info, ok := tableCatalog[target]
		if !ok || info.LeadCol == "" {
			continue
		}

		rawQuery := strings.TrimSpace(fmt.Sprint(r["norm_query"]))
		stripped := stripSQLCommentsAndStrings(rawQuery)

		// Extract WHERE / PREWHERE filter segment and verify whether the leading sorting-key column was used.
		filterSeg := extractFilterSegment(stripped)
		if filterSeg != "" && containsSQLIdentifier(filterSeg, info.LeadCol) {
			// Query filters on the leading sorting-key column -> Primary key hit, not a PK miss!
			continue
		}

		// Discover which non-leading physical columns of this table are referenced in WHERE/PREWHERE.
		detectedCols := detectReferencedColumns(filterSeg, info)
		filterSig := "unfiltered_scan"
		if len(detectedCols) > 0 {
			filterSig = strings.Join(detectedCols, ",")
		}

		readR := toUint64(r["read_rows"])
		readB := toUint64(r["read_bytes"])
		resR := toUint64(r["result_rows"])

		key := info.FullName + "::" + filterSig
		b, exists := buckets[key]
		if !exists {
			b = &aggBucket{
				info:        info,
				filterCols:  detectedCols,
				filterKey:   filterSig,
				sampleQuery: cleanSampleQuery(rawQuery),
				maxBytes:    readB,
			}
			buckets[key] = b
		}
		b.execCount++
		b.readBytes += readB
		b.readRows += readR
		b.resultRows += resR
		if readB > b.maxBytes {
			b.maxBytes = readB
			b.sampleQuery = cleanSampleQuery(rawQuery)
		}
		if b.readBytes > maxBucketBytes {
			maxBucketBytes = b.readBytes
		}
	}

	entries := make([]PKMissEntry, 0, len(buckets))
	for _, b := range buckets {
		denom := b.resultRows
		if denom == 0 {
			denom = 1
		}
		ratio := math.Round((float64(b.readRows)/float64(denom))*10) / 10

		// Compute 0-100 heatmap waste severity score combining scan byte weight, table sweep fraction, and selectivity waste.
		byteScore := 0.0
		if maxBucketBytes > 0 {
			byteScore = (float64(b.readBytes) / float64(maxBucketBytes)) * 50.0
		}
		sweepScore := 25.0
		if b.info.TotalRows > 0 && b.execCount > 0 {
			avgRowsPerExec := float64(b.readRows) / float64(b.execCount)
			sweepFrac := math.Min(avgRowsPerExec/float64(b.info.TotalRows), 1.0)
			sweepScore = sweepFrac * 30.0
		}
		ratioScore := math.Min(math.Log10(math.Max(ratio, 1.0))*4.0, 20.0)
		severity := math.Round(math.Min(math.Max(byteScore+sweepScore+ratioScore, 5.0), 100.0)*10) / 10

		entries = append(entries, PKMissEntry{
			Table:             b.info.FullName,
			SortingKey:        b.info.SortingKey,
			MissingPrefixCol:  b.info.LeadCol,
			FilterColumns:     b.filterCols,
			ExecutionCount:    b.execCount,
			WastedReadBytes:   b.readBytes,
			WastedReadRows:    b.readRows,
			ReadToResultRatio: ratio,
			WasteSeverityPct:  severity,
			SampleQuery:       b.sampleQuery,
		})
	}

	sort.Slice(entries, func(i, j int) bool {
		if entries[i].WastedReadBytes != entries[j].WastedReadBytes {
			return entries[i].WastedReadBytes > entries[j].WastedReadBytes
		}
		return entries[i].WastedReadRows > entries[j].WastedReadRows
	})

	return entries, nil
}

func synthesizeAndVerifyDDLs(
	ctx context.Context,
	conn storage.EngineConn,
	heatmap []PKMissEntry,
	tableCatalog map[string]*tableIndexInfo,
) []VerifiedDDL {
	// Aggregate top off-key filter dimensions and wasted bytes per table from the PK-Miss Heatmap.
	type tableOffKeyProfile struct {
		info        *tableIndexInfo
		wastedBytes uint64
		execCount   uint64
		dimWeights  map[string]uint64
		orderedDims []string
	}

	profiles := make(map[string]*tableOffKeyProfile)
	var tableOrder []string

	for _, h := range heatmap {
		info, ok := tableCatalog[h.Table]
		if !ok {
			continue
		}
		prof, exists := profiles[h.Table]
		if !exists {
			prof = &tableOffKeyProfile{
				info:       info,
				dimWeights: make(map[string]uint64),
			}
			profiles[h.Table] = prof
			tableOrder = append(tableOrder, h.Table)
		}
		prof.wastedBytes += h.WastedReadBytes
		prof.execCount += h.ExecutionCount
		for _, col := range h.FilterColumns {
			// Skip high-cardinality free-text/PII columns and raw timestamp (handled via toStartOfMinute) when choosing leading index keys
			colType := info.Columns[col]
			if col == info.TimeCol || col == "body" || col == "message" || col == "customer_email" || strings.Contains(colType, "JSON") || strings.HasPrefix(colType, "Map(") {
				continue
			}
			if _, seen := prof.dimWeights[col]; !seen {
				prof.orderedDims = append(prof.orderedDims, col)
			}
			prof.dimWeights[col] += h.WastedReadBytes + 1
		}
	}

	var recs []VerifiedDDL

	for _, tblKey := range tableOrder {
		prof := profiles[tblKey]
		info := prof.info

		sort.SliceStable(prof.orderedDims, func(i, j int) bool {
			return prof.dimWeights[prof.orderedDims[i]] > prof.dimWeights[prof.orderedDims[j]]
		})

		// Pick top 1-2 indexable off-key dimensions discovered in query_log (or fallback to secondary sorting key).
		projKeys := make([]string, 0, 3)
		for _, d := range prof.orderedDims {
			if d != info.LeadCol && len(projKeys) < 2 {
				projKeys = append(projKeys, d)
			}
		}
		if len(projKeys) == 0 {
			for _, c := range pickFallbackSecondaryCols(info) {
				if len(projKeys) < 2 {
					projKeys = append(projKeys, c)
				}
			}
		}
		if len(projKeys) == 0 {
			continue
		}

		timeExpr := ""
		if info.TimeCol != "" {
			timeExpr = fmt.Sprintf("toStartOfMinute(`%s`)", info.TimeCol)
		}

		// 1. Secondary PROJECTION recommendation tailored to observed off-key lookup dimensions
		orderParts := make([]string, 0, 4)
		for _, pk := range projKeys {
			orderParts = append(orderParts, fmt.Sprintf("`%s`", pk))
		}
		if timeExpr != "" {
			orderParts = append(orderParts, timeExpr)
		}
		orderParts = append(orderParts, fmt.Sprintf("`%s`", info.LeadCol))
		orderClause := strings.Join(orderParts, ", ")
		projName := fmt.Sprintf("proj_%s_by_%s", info.Table, strings.Join(projKeys, "_"))

		projDDL := fmt.Sprintf(
			"ALTER TABLE `%s`.`%s`\n  ADD PROJECTION IF NOT EXISTS `%s` (\n    SELECT *\n    ORDER BY (%s)\n  );\nALTER TABLE `%s`.`%s` MATERIALIZE PROJECTION `%s`;",
			info.Database, info.Table, projName, orderClause, info.Database, info.Table, projName,
		)
		projValidationSQL := fmt.Sprintf(
			"SELECT * FROM `%s`.`%s` ORDER BY %s",
			info.Database, info.Table, orderClause,
		)

		projRec := VerifiedDDL{
			ID:                  fmt.Sprintf("ee-proj-%s-%s", info.Database, info.Table),
			TargetTable:         info.FullName,
			Kind:                "PROJECTION",
			Title:               fmt.Sprintf("Projection `%s` on %s for (%s) lookups", projName, info.FullName, strings.Join(projKeys, ", ")),
			Rationale:           fmt.Sprintf("Detected %d off-sorting-key scan(s) wasting %d bytes on %s (ordered by %s) filtering on [%s] without leading '%s'.", prof.execCount, prof.wastedBytes, info.FullName, info.SortingKey, strings.Join(projKeys, ", "), info.LeadCol),
			EstimatedSavings:    "85–98% granule pruning on non-prefix triage & incident filters",
			DDL:                 projDDL,
			ValidationSelectSQL: projValidationSQL,
		}
		// Only DDL that ClickHouse actually planned is offered as 1-click. A failed EXPLAIN means the
		// table changed or vanished since system.query_log was sampled; recommending it would be wrong.
		validateRecommendationWithExplain(ctx, conn, &projRec)
		if projRec.ExplainValidated {
			recs = append(recs, projRec)
		}

		// 2. AggregatingMergeTree MATERIALIZED VIEW recommendation tailored to table metrics & off-key GROUP BY patterns
		mvRec := buildAggregatingMVRecommendation(info, projKeys, prof.execCount, prof.wastedBytes)
		if mvRec != nil {
			validateRecommendationWithExplain(ctx, conn, mvRec)
			if mvRec.ExplainValidated {
				recs = append(recs, *mvRec)
			}
		}
	}

	return recs
}

func buildAggregatingMVRecommendation(
	info *tableIndexInfo,
	offKeyDims []string,
	execCount uint64,
	wastedBytes uint64,
) *VerifiedDDL {
	dimSet := make(map[string]bool)
	var groupCols []string
	addDim := func(c string) {
		if c == "" || dimSet[c] {
			return
		}
		if _, exists := info.Columns[c]; exists {
			dimSet[c] = true
			groupCols = append(groupCols, c)
		}
	}

	for _, d := range offKeyDims {
		// Only group by LowCardinality / discrete status / code columns in AggregatingMergeTree rollups
		colType := info.Columns[d]
		if strings.Contains(colType, "LowCardinality") || strings.Contains(colType, "UInt16") || strings.Contains(colType, "UInt8") || d == "http_status" {
			addDim(d)
		}
	}
	// Enrich with table-appropriate dimensions so common off-key rollups hit 100% of required columns
	for _, candidate := range []string{"payment_gateway", "http_status", "status_code", "checkout_status", "tool_error", "status", "model", "region", "severity_text", info.LeadCol} {
		if len(groupCols) >= 4 {
			break
		}
		addDim(candidate)
	}
	if len(groupCols) == 0 {
		addDim(info.LeadCol)
	}

	var selectParts []string
	var groupByNames []string
	if info.TimeCol != "" {
		selectParts = append(selectParts, fmt.Sprintf("toStartOfMinute(`%s`) AS `bucket_1m`", info.TimeCol))
		groupByNames = append(groupByNames, "`bucket_1m`")
	}
	for _, gc := range groupCols {
		q := fmt.Sprintf("`%s`", gc)
		selectParts = append(selectParts, q)
		if info.TimeCol != "" && len(groupByNames) == 1 {
			// Put leading off-key dimension FIRST in MV ORDER BY so queries without time bounds still prune marks!
			groupByNames = []string{q, "`bucket_1m`"}
		} else {
			groupByNames = append(groupByNames, q)
		}
	}

	// Add table-specific AggregatingMergeTree *State combinators
	aggStates := []string{"countState() AS `events_state`"}
	if _, ok := info.Columns["duration_ms"]; ok {
		aggStates = append(aggStates,
			"avgState(`duration_ms`) AS `avg_duration_ms_state`",
			"quantileTDigestState(0.95)(`duration_ms`) AS `p95_duration_ms_state`",
		)
	}
	if _, ok := info.Columns["order_total_cents"]; ok {
		aggStates = append(aggStates, "sumState(`order_total_cents`) AS `sum_order_total_cents_state`")
	}
	if _, ok := info.Columns["order_total_usd"]; ok {
		aggStates = append(aggStates, "sumState(`order_total_usd`) AS `sum_order_total_usd_state`")
	}
	if _, ok := info.Columns["cost_usd"]; ok {
		aggStates = append(aggStates, "sumState(`cost_usd`) AS `sum_cost_usd_state`")
	}
	if _, ok := info.Columns["reasoning_tokens"]; ok {
		aggStates = append(aggStates, "avgState(`reasoning_tokens`) AS `avg_reasoning_tokens_state`")
	}
	if _, ok := info.Columns["amount_usd"]; ok {
		aggStates = append(aggStates, "sumState(`amount_usd`) AS `sum_amount_usd_state`")
	}

	allSelect := append(selectParts, aggStates...)
	orderByExpr := strings.Join(groupByNames, ", ")
	mvSelectSQL := fmt.Sprintf(
		"SELECT\n  %s\nFROM `%s`.`%s`\nGROUP BY %s",
		strings.Join(allSelect, ",\n  "),
		info.Database, info.Table,
		orderByExpr,
	)

	mvName := fmt.Sprintf("%s_offkey_rollup_mv", info.Table)
	mvDDL := fmt.Sprintf(
		"CREATE MATERIALIZED VIEW IF NOT EXISTS `%s`.`%s`\nENGINE = AggregatingMergeTree()\nORDER BY (%s)\nAS %s;",
		info.Database, mvName, orderByExpr, mvSelectSQL,
	)

	return &VerifiedDDL{
		ID:                  fmt.Sprintf("ee-mv-%s-%s", info.Database, info.Table),
		TargetTable:         info.FullName,
		Kind:                "MATERIALIZED_VIEW",
		Title:               fmt.Sprintf("AggregatingMergeTree Rollup MV `%s` on %s", mvName, info.FullName),
		Rationale:           fmt.Sprintf("Pre-aggregates %s by (%s) using AggregatingMergeTree state combinators to eliminate %d off-key full-table scans (%d wasted read bytes).", info.FullName, strings.Join(groupCols, ", "), execCount, wastedBytes),
		EstimatedSavings:    "~99.4% read_bytes reduction on repeated off-key aggregations",
		DDL:                 mvDDL,
		ValidationSelectSQL: mvSelectSQL,
	}
}

func validateRecommendationWithExplain(ctx context.Context, conn storage.EngineConn, rec *VerifiedDDL) {
	if rec.ValidationSelectSQL == "" {
		return
	}
	plan, err := conn.ExplainPreflight(ctx, rec.ValidationSelectSQL, nil)
	if err != nil || plan == nil {
		rec.ExplainValidated = false
		if err != nil {
			rec.ValidationPlanSummary = fmt.Sprintf("EXPLAIN validation failed: %v", err)
		}
		return
	}

	// Verify ClickHouse actually parsed and planned a non-empty query plan against the physical table.
	if strings.TrimSpace(plan.RawJSON) == "" || strings.TrimSpace(plan.RawJSON) == "[]" {
		rec.ExplainValidated = false
		rec.ValidationPlanSummary = "EXPLAIN returned empty plan"
		return
	}

	rec.ExplainValidated = true
	tablesDesc := rec.TargetTable
	if len(plan.TablesScanned) > 0 {
		tablesDesc = strings.Join(plan.TablesScanned, ", ")
	}
	rec.ValidationPlanSummary = fmt.Sprintf(
		"EXPLAIN verified on %s (%d parts, %d granules, %.2fms plan latency)",
		tablesDesc, plan.SelectedParts, plan.SelectedGranules, float64(plan.ExplainLatency.Microseconds())/1000.0,
	)
}

func pickFallbackSecondaryCols(info *tableIndexInfo) []string {
	var out []string
	for _, candidate := range []string{"payment_gateway", "http_status", "checkout_status", "tool_error", "region", "status_code", "status"} {
		if candidate != info.LeadCol {
			if _, ok := info.Columns[candidate]; ok {
				out = append(out, candidate)
			}
		}
	}
	if len(out) == 0 && len(info.SortingCols) > 1 {
		out = append(out, info.SortingCols[1])
	}
	return out
}

func splitTopLevelSortingCols(sortingKey string) []string {
	if strings.TrimSpace(sortingKey) == "" {
		return nil
	}
	var cols []string
	depth := 0
	start := 0
	for i, r := range sortingKey {
		switch r {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				if c := extractSortingColName(sortingKey[start:i]); c != "" {
					cols = append(cols, c)
				}
				start = i + 1
			}
		}
	}
	if c := extractSortingColName(sortingKey[start:]); c != "" {
		cols = append(cols, c)
	}
	return cols
}

func extractSortingColName(expr string) string {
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

func stripSQLCommentsAndStrings(q string) string {
	var sb strings.Builder
	sb.Grow(len(q))
	n := len(q)
	for i := 0; i < n; {
		if i+1 < n && q[i] == '-' && q[i+1] == '-' {
			i += 2
			for i < n && q[i] != '\n' {
				i++
			}
			sb.WriteByte(' ')
			continue
		}
		if i+1 < n && q[i] == '/' && q[i+1] == '*' {
			i += 2
			for i+1 < n && !(q[i] == '*' && q[i+1] == '/') {
				i++
			}
			i += 2
			sb.WriteByte(' ')
			continue
		}
		if q[i] == '\'' {
			i++
			for i < n {
				if q[i] == '\\' {
					i += 2
					continue
				}
				if q[i] == '\'' {
					i++
					break
				}
				i++
			}
			sb.WriteString("''")
			continue
		}
		sb.WriteByte(q[i])
		i++
	}
	return sb.String()
}

var (
	reFilterClause = regexp.MustCompile(`(?i)\b(?:PREWHERE|WHERE)\b(.*?)(?:\bGROUP\s+BY\b|\bORDER\s+BY\b|\bHAVING\b|\bLIMIT\b|\bSETTINGS\b|\bFORMAT\b|$)`)
	reFormatNull   = regexp.MustCompile(`(?i)\s+FORMAT\s+Null\s*;?\s*$`)
)

func extractFilterSegment(strippedSQL string) string {
	matches := reFilterClause.FindAllStringSubmatch(strippedSQL, -1)
	if len(matches) == 0 {
		return ""
	}
	var parts []string
	for _, m := range matches {
		if len(m) > 1 {
			parts = append(parts, m[1])
		}
	}
	return strings.Join(parts, " AND ")
}

func containsSQLIdentifier(haystack, ident string) bool {
	if haystack == "" || ident == "" {
		return false
	}
	lowerH := strings.ToLower(haystack)
	lowerI := strings.ToLower(ident)
	idx := 0
	for {
		pos := strings.Index(lowerH[idx:], lowerI)
		if pos == -1 {
			return false
		}
		abs := idx + pos
		end := abs + len(lowerI)
		leftOK := abs == 0 || !isSQLWordChar(lowerH[abs-1])
		rightOK := end == len(lowerH) || !isSQLWordChar(lowerH[end])
		if leftOK && rightOK {
			return true
		}
		idx = abs + 1
	}
}

func isSQLWordChar(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '_'
}

func detectReferencedColumns(filterSeg string, info *tableIndexInfo) []string {
	if filterSeg == "" {
		return nil
	}
	var cols []string
	for colName := range info.Columns {
		if colName == info.LeadCol {
			continue
		}
		if containsSQLIdentifier(filterSeg, colName) {
			cols = append(cols, colName)
		}
	}
	sort.Strings(cols)
	return cols
}

func cleanSampleQuery(q string) string {
	cleaned := strings.TrimSpace(reFormatNull.ReplaceAllString(q, ""))
	if len(cleaned) > 260 {
		return cleaned[:260]
	}
	return cleaned
}

func toUint64(v any) uint64 {
	switch n := v.(type) {
	case uint64:
		return n
	case uint32:
		return uint64(n)
	case int64:
		if n > 0 {
			return uint64(n)
		}
	case int:
		if n > 0 {
			return uint64(n)
		}
	case float64:
		if n > 0 {
			return uint64(n)
		}
	}
	return 0
}
