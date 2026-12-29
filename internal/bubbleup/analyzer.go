package bubbleup

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/internal/ql"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

// Request specifies the anomaly cohort vs. baseline cohort comparison parameters.
type Request struct {
	DatasetID        string                `json:"dataset_id"`
	BasePipedQuery   string                `json:"base_piped_query,omitempty"`
	AnomalyPredicate string                `json:"anomaly_predicate"` // Piped filter expression, e.g. `latency_ms >= 500` or `outcome == "declined"`
	StartTime        time.Time             `json:"start_time"`
	EndTime          time.Time             `json:"end_time"`
	SpikeStart       time.Time             `json:"spike_start,omitempty"`
	SpikeEnd         time.Time             `json:"spike_end,omitempty"`
	Policy           plugin.PolicyMutation `json:"policy,omitempty"`
}

// ValueDiff compares a single attribute value's prevalence inside the anomaly cohort vs. baseline.
type ValueDiff struct {
	Value         string  `json:"value"`
	AnomalyCount  uint64  `json:"anomaly_count"`
	BaselineCount uint64  `json:"baseline_count"`
	AnomalyPct    float64 `json:"anomaly_pct"`
	BaselinePct   float64 `json:"baseline_pct"`
	DeltaPct      float64 `json:"delta_pct"`  // AnomalyPct - BaselinePct
	LiftRatio     float64 `json:"lift_ratio"` // AnomalyPct / max(BaselinePct, 0.5)
}

// DimensionDiff ranks a dimension (physical column or dynamic JSON/Map path) by root-cause signal strength.
type DimensionDiff struct {
	Field        string      `json:"field"`
	SourceType   string      `json:"source_type"` // "indexed_column" | "low_cardinality" | "json_subpath" | "map_attribute"
	MaxAbsDelta  float64     `json:"max_abs_delta"`
	TopDivergent string      `json:"top_divergent"`
	PipedFilter  string      `json:"piped_filter"`
	Values       []ValueDiff `json:"values"`
}

// Result contains the full differential correlation report executed inside ClickHouse.
type Result struct {
	AnomalyPredicate string          `json:"anomaly_predicate"`
	AnomalyRows      uint64          `json:"anomaly_rows"`
	BaselineRows     uint64          `json:"baseline_rows"`
	ElapsedMs        int64           `json:"elapsed_ms"`
	ExecutedSQL      string          `json:"executed_sql"`
	Dimensions       []DimensionDiff `json:"dimensions"`
}

type candidateDim struct {
	label      string
	sqlExpr    string
	sourceType string
	isPhysical bool
}

// Analyze executes a single-pass vectorized ClickHouse differential attribution query
// (similar to Honeycomb BubbleUp) comparing an anomaly cohort (predicate and/or brushed time spike)
// against the baseline population across categorical columns & dynamic JSON/Map paths.
func Analyze(
	ctx context.Context,
	conn storage.EngineConn,
	lens *semantic.DatasetLens,
	phys *storage.TablePhysicalMeta,
	req Request,
) (*Result, error) {
	if lens == nil || phys == nil {
		return nil, fmt.Errorf("dataset lens and physical table metadata are required")
	}

	rawPred := strings.TrimSpace(req.AnomalyPredicate)
	hasSpikeWindow := !req.SpikeStart.IsZero() && !req.SpikeEnd.IsZero()
	if rawPred == "" && !hasSpikeWindow {
		return nil, fmt.Errorf("anomaly_predicate or spike_start/spike_end time window is required")
	}
	if hasSpikeWindow && lens.Fields.Timestamp == "" && rawPred == "" {
		return nil, fmt.Errorf("dataset %s.%s has no timestamp column for time-window spike diff", lens.Database, lens.Table)
	}

	start := time.Now()

	if hasSpikeWindow {
		if req.SpikeEnd.Before(req.SpikeStart) {
			req.SpikeStart, req.SpikeEnd = req.SpikeEnd, req.SpikeStart
		}
		if req.StartTime.IsZero() || req.EndTime.IsZero() {
			req.StartTime = req.SpikeStart.Add(-2 * time.Hour)
			req.EndTime = req.SpikeEnd.Add(15 * time.Minute)
		} else {
			if req.StartTime.After(req.SpikeStart) {
				req.StartTime = req.SpikeStart.Add(-2 * time.Hour)
			}
			if req.EndTime.Before(req.SpikeEnd) {
				req.EndTime = req.SpikeEnd.Add(15 * time.Minute)
			}
		}
	}

	var predSQL string
	var predChips []ql.FilterChip
	if rawPred != "" {
		anomComp, err := ql.Compile(ql.QueryInput{
			Mode:  ql.ModePiped,
			Query: fmt.Sprintf("%s | where %s | limit 1", lens.Table, rawPred),
		}, ql.CompileContext{
			Lens:     lens,
			Physical: phys,
		})
		if err != nil {
			return nil, fmt.Errorf("invalid anomaly predicate %q: %w", rawPred, err)
		}
		predSQL = extractConditionFromCompiledSQL(anomComp.SQL)
		if predSQL == "" {
			return nil, fmt.Errorf("could not compile anomaly condition from %q", rawPred)
		}
		predChips = anomComp.Chips
	}

	var spikeTimeCond string
	if hasSpikeWindow && lens.Fields.Timestamp != "" {
		tsCol := escapeBacktick(lens.Fields.Timestamp)
		spikeTimeCond = fmt.Sprintf(
			"_src.`%s` >= toDateTime64('%s', 3) AND _src.`%s` <= toDateTime64('%s', 3)",
			tsCol,
			req.SpikeStart.UTC().Format("2006-01-02 15:04:05.000"),
			tsCol,
			req.SpikeEnd.UTC().Format("2006-01-02 15:04:05.000"),
		)
	}

	var anomCondSQL string
	displayPredicate := rawPred
	switch {
	case spikeTimeCond != "" && predSQL != "":
		anomCondSQL = "(" + spikeTimeCond + ") AND (" + predSQL + ")"
	case spikeTimeCond != "":
		anomCondSQL = spikeTimeCond
		if displayPredicate == "" {
			displayPredicate = fmt.Sprintf(
				"spike window %s..%s UTC",
				req.SpikeStart.UTC().Format("15:04:05"),
				req.SpikeEnd.UTC().Format("15:04:05"),
			)
		}
	default:
		anomCondSQL = predSQL
	}

	colLookup := make(map[string]storage.ColumnPhysicalMeta, len(phys.Columns))
	for _, c := range phys.Columns {
		colLookup[strings.ToLower(c.Name)] = c
	}
	isMergeTree := strings.Contains(phys.Engine, "MergeTree")
	canPrewhereCol := func(field string) bool {
		if !isMergeTree {
			return false
		}
		c, ok := colLookup[strings.ToLower(field)]
		if !ok || c.IsJSON || c.IsMap {
			return false
		}
		return c.IsInPrimaryKey || c.IsInSortingKey || c.IsInPartitionKey || c.IsLowCardinality ||
			strings.Contains(c.Type, "DateTime") || strings.Contains(c.Type, "Date")
	}

	var prewhereParts []string
	var whereParts []string

	// 1. Enforce mandatory RBAC row-level predicates
	for _, mp := range req.Policy.MandatoryPredicates {
		mpSQL := formatMandatoryPredicate(mp)
		if canPrewhereCol(mp.Field) {
			prewhereParts = append(prewhereParts, mpSQL)
		} else {
			whereParts = append(whereParts, mpSQL)
		}
	}

	// 2. Enforce outer baseline+spike time bounds (promoted to PREWHERE on MergeTree!)
	if lens.Fields.Timestamp != "" && !req.StartTime.IsZero() && !req.EndTime.IsZero() {
		tsCol := escapeBacktick(lens.Fields.Timestamp)
		tsCond := fmt.Sprintf(
			"_src.`%s` >= toDateTime64('%s', 3) AND _src.`%s` <= toDateTime64('%s', 3)",
			tsCol,
			req.StartTime.UTC().Format("2006-01-02 15:04:05.000"),
			tsCol,
			req.EndTime.UTC().Format("2006-01-02 15:04:05.000"),
		)
		if canPrewhereCol(lens.Fields.Timestamp) {
			prewhereParts = append(prewhereParts, tsCond)
		} else {
			whereParts = append(whereParts, tsCond)
		}
	}

	// 3. Honor optional active BasePipedQuery filters
	if baseQ := strings.TrimSpace(req.BasePipedQuery); baseQ != "" {
		if baseComp, err := ql.Compile(ql.QueryInput{
			Mode:  ql.ModePiped,
			Query: baseQ,
		}, ql.CompileContext{
			Lens:     lens,
			Physical: phys,
		}); err == nil {
			bPre, bWhere := splitCompiledFilterClauses(baseComp.SQL)
			if bPre != "" {
				prewhereParts = append(prewhereParts, bPre)
			}
			if bWhere != "" {
				whereParts = append(whereParts, bWhere)
			}
		}
	}

	filterClause := buildFilterSQL(prewhereParts, whereParts)

	// Select high-signal categorical dimensions (prioritizing LowCardinality columns & excluding redacted/predicate columns)
	candidates := discoverCandidateDimensions(ctx, conn, lens, phys, filterClause, predChips, req.Policy)
	if len(candidates) == 0 {
		return nil, fmt.Errorf("no categorical dimensions found on %s.%s for differential comparison", lens.Database, lens.Table)
	}
	if len(candidates) > 12 {
		candidates = candidates[:12]
	}

	fullTable := fmt.Sprintf("`%s`.`%s` AS _src", escapeBacktick(lens.Database), escapeBacktick(lens.Table))

	// Execute a SINGLE vectorized ClickHouse 25.12 GROUPING SETS OLAP scan computing both exact cohort totals ()
	// and per-dimension top values (d0..dN) in one pass without unpacking LowCardinality dictionaries!
	n := len(candidates)
	var dimAliases []string
	var selectDims []string
	var groupingSets []string
	groupingSets = append(groupingSets, "()")

	sourceTypeByDim := make(map[string]string, n)
	isPhysicalByDim := make(map[string]bool, n)
	allMask := (uint64(1) << uint(n)) - 1
	maskToIdx := make(map[uint64]int, n)

	for i, cand := range candidates {
		alias := fmt.Sprintf("d%d", i)
		dimAliases = append(dimAliases, alias)
		selectDims = append(selectDims, fmt.Sprintf("%s AS %s", cand.sqlExpr, alias))
		groupingSets = append(groupingSets, fmt.Sprintf("(%s)", alias))
		sourceTypeByDim[cand.label] = cand.sourceType
		isPhysicalByDim[cand.label] = cand.isPhysical
		expectedMask := allMask ^ (uint64(1) << uint(n-1-i))
		maskToIdx[expectedMask] = i
	}

	singlePassSQL := fmt.Sprintf(
		"SELECT\n  grouping(%s) AS gmask,\n  %s,\n  countIf(%s) AS anom_cnt,\n  countIf(NOT (%s)) AS base_cnt\nFROM %s\n%s\nGROUP BY GROUPING SETS (\n  %s\n)\nORDER BY (anom_cnt + base_cnt) DESC\nLIMIT 13 BY gmask",
		strings.Join(dimAliases, ", "),
		strings.Join(selectDims, ",\n  "),
		anomCondSQL,
		anomCondSQL,
		fullTable,
		filterClause,
		strings.Join(groupingSets, ", "),
	)

	valRows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
		QueryID: fmt.Sprintf("chs_bup_vec_%d", time.Now().UnixNano()),
		SQL:     singlePassSQL,
		Limits:  storage.DefaultExecutionLimits(true),
	})
	if err != nil {
		return nil, fmt.Errorf("execute vectorized bubbleup query: %w", err)
	}

	var anomTotal, baseTotal uint64
	type rawCount struct {
		val  string
		aCnt uint64
		bCnt uint64
	}
	rawByDim := make(map[string][]rawCount, n)

	for _, r := range valRows {
		gmask := toUInt64(r["gmask"])
		aCnt := toUInt64(r["anom_cnt"])
		bCnt := toUInt64(r["base_cnt"])

		if gmask == allMask {
			anomTotal = aCnt
			baseTotal = bCnt
			continue
		}
		idx, ok := maskToIdx[gmask]
		if !ok {
			continue
		}
		rawVal := r[dimAliases[idx]]
		if rawVal == nil {
			continue
		}
		dimVal := fmt.Sprint(rawVal)
		if dimVal == "" || dimVal == "<nil>" || (aCnt == 0 && bCnt == 0) {
			continue
		}
		label := candidates[idx].label
		if len(rawByDim[label]) < 12 {
			rawByDim[label] = append(rawByDim[label], rawCount{
				val:  dimVal,
				aCnt: aCnt,
				bCnt: bCnt,
			})
		}
	}

	if anomTotal == 0 {
		return &Result{
			AnomalyPredicate: displayPredicate,
			AnomalyRows:      0,
			BaselineRows:     baseTotal,
			ElapsedMs:        time.Since(start).Milliseconds(),
			ExecutedSQL:      singlePassSQL,
			Dimensions:       []DimensionDiff{},
		}, nil
	}

	type rankedDim struct {
		diff          DimensionDiff
		rawMaxAbs     float64
		topPosAnomCnt uint64
		isPhysCausal  bool
		isPhys        bool
	}

	var ranked []rankedDim
	for _, cand := range candidates {
		counts := rawByDim[cand.label]
		if len(counts) == 0 {
			continue
		}
		vals := make([]ValueDiff, 0, len(counts))
		rawMaxAbs := 0.0
		maxAbs := 0.0
		topVal := ""
		bestPosDelta := -999.0
		var topPosCnt uint64

		for _, c := range counts {
			aPct := (float64(c.aCnt) / float64(anomTotal)) * 100.0
			bPct := 0.0
			if baseTotal > 0 {
				bPct = (float64(c.bCnt) / float64(baseTotal)) * 100.0
			}
			delta := aPct - bPct
			denom := bPct
			if denom < 0.5 {
				denom = 0.5
			}
			lift := aPct / denom

			if math.Abs(delta) > rawMaxAbs {
				rawMaxAbs = math.Abs(delta)
			}
			roundedDelta := math.Round(delta*10) / 10
			if math.Abs(roundedDelta) > maxAbs {
				maxAbs = math.Abs(roundedDelta)
			}
			if delta > bestPosDelta {
				bestPosDelta = delta
				topVal = c.val
				topPosCnt = c.aCnt
			}

			vals = append(vals, ValueDiff{
				Value:         c.val,
				AnomalyCount:  c.aCnt,
				BaselineCount: c.bCnt,
				AnomalyPct:    math.Round(aPct*10) / 10,
				BaselinePct:   math.Round(bPct*10) / 10,
				DeltaPct:      roundedDelta,
				LiftRatio:     math.Round(lift*100) / 100,
			})
		}

		sort.Slice(vals, func(i, j int) bool {
			if vals[i].DeltaPct != vals[j].DeltaPct {
				return vals[i].DeltaPct > vals[j].DeltaPct
			}
			return vals[i].AnomalyCount > vals[j].AnomalyCount
		})
		if topVal == "" && len(vals) > 0 {
			topVal = vals[0].Value
		}

		isPhys := isPhysicalByDim[cand.label]
		isSeverityField := lens.Fields.Severity != "" && strings.EqualFold(cand.label, lens.Fields.Severity)

		ranked = append(ranked, rankedDim{
			diff: DimensionDiff{
				Field:        cand.label,
				SourceType:   sourceTypeByDim[cand.label],
				MaxAbsDelta:  math.Round(maxAbs*10) / 10,
				TopDivergent: topVal,
				PipedFilter:  fmt.Sprintf(`%s == %q`, cand.label, topVal),
				Values:       vals,
			},
			rawMaxAbs:     rawMaxAbs,
			topPosAnomCnt: topPosCnt,
			isPhysCausal:  isPhys && !isSeverityField,
			isPhys:        isPhys,
		})
	}

	sort.Slice(ranked, func(i, j int) bool {
		a, b := ranked[i], ranked[j]
		if math.Abs(a.diff.MaxAbsDelta-b.diff.MaxAbsDelta) > 2.0 {
			return a.diff.MaxAbsDelta > b.diff.MaxAbsDelta
		}
		// Within a 2.0 percentage-point near-tie, prefer physical causal attribution columns
		// over symptom severity columns and duplicate JSON/Map shadow keys.
		if a.isPhysCausal != b.isPhysCausal {
			return a.isPhysCausal
		}
		if a.isPhys != b.isPhys {
			return a.isPhys
		}
		if a.topPosAnomCnt != b.topPosAnomCnt {
			return a.topPosAnomCnt > b.topPosAnomCnt
		}
		if a.rawMaxAbs != b.rawMaxAbs {
			return a.rawMaxAbs > b.rawMaxAbs
		}
		return a.diff.Field < b.diff.Field
	})

	dims := make([]DimensionDiff, len(ranked))
	for i := range ranked {
		dims[i] = ranked[i].diff
	}

	return &Result{
		AnomalyPredicate: displayPredicate,
		AnomalyRows:      anomTotal,
		BaselineRows:     baseTotal,
		ElapsedMs:        time.Since(start).Milliseconds(),
		ExecutedSQL:      singlePassSQL,
		Dimensions:       dims,
	}, nil
}

func discoverCandidateDimensions(
	ctx context.Context,
	conn storage.EngineConn,
	lens *semantic.DatasetLens,
	phys *storage.TablePhysicalMeta,
	filterClause string,
	predChips []ql.FilterChip,
	policy plugin.PolicyMutation,
) []candidateDim {
	skipLower := map[string]bool{}
	addSkip := func(name string) {
		if name != "" {
			skipLower[strings.ToLower(name)] = true
		}
	}

	for _, chip := range predChips {
		addSkip(chip.Field)
	}
	for _, rc := range policy.RedactedColumns {
		addSkip(rc)
	}
	for _, mp := range policy.MandatoryPredicates {
		if mp.Operator != "in" || len(mp.Values) <= 1 {
			addSkip(mp.Field)
		}
	}

	addSkip(lens.Fields.Timestamp)
	addSkip(lens.Fields.TraceID)
	addSkip(lens.Fields.SpanID)
	addSkip(lens.Fields.ParentSpanID)
	if lens.Fields.Body != "" && (lens.Kind == semantic.SignalLogs || strings.HasSuffix(strings.ToLower(lens.Fields.Body), "_id")) {
		addSkip(lens.Fields.Body)
	}

	highSignalCols := map[string]bool{
		"payment_gateway":  true,
		"clearing_rail":    true,
		"payment_provider": true,
		"region":           true,
		"service_name":     true,
		"service":          true,
		"customer_tier":    true,
		"account_tier":     true,
		"merchant_tier":    true,
		"model":            true,
		"agent_name":       true,
		"tool_error":       true,
		"workload_account": true,
	}

	type scoredCol struct {
		col  storage.ColumnPhysicalMeta
		tier int
		pos  int
	}
	var eligible []scoredCol
	for pos, col := range phys.Columns {
		lowerName := strings.ToLower(col.Name)
		if skipLower[lowerName] || col.IsJSON || col.IsMap {
			continue
		}
		if strings.HasSuffix(lowerName, "_id") && !col.IsLowCardinality {
			continue
		}
		if !col.IsLowCardinality && !strings.Contains(col.Type, "String") && !strings.Contains(col.Type, "Enum") {
			continue
		}
		tier := 3
		switch {
		case col.IsLowCardinality && highSignalCols[lowerName]:
			tier = 0
		case col.IsLowCardinality:
			tier = 1
		case col.IsInSortingKey || highSignalCols[lowerName]:
			tier = 2
		}
		eligible = append(eligible, scoredCol{col: col, tier: tier, pos: pos})
	}

	sort.SliceStable(eligible, func(i, j int) bool {
		if eligible[i].tier != eligible[j].tier {
			return eligible[i].tier < eligible[j].tier
		}
		return eligible[i].pos < eligible[j].pos
	})

	var out []candidateDim
	seenPhysicalLower := map[string]bool{}
	for _, sc := range eligible {
		col := sc.col
		st := "column"
		if col.IsInSortingKey {
			st = "indexed_column"
		} else if col.IsLowCardinality {
			st = "low_cardinality"
		}
		colRef := fmt.Sprintf("_src.`%s`", escapeBacktick(col.Name))
		expr := colRef
		if col.Type != "String" && col.Type != "LowCardinality(String)" {
			expr = fmt.Sprintf("ifNull(toString(%s), '')", colRef)
		}
		out = append(out, candidateDim{
			label:      col.Name,
			sqlExpr:    expr,
			sourceType: st,
			isPhysical: true,
		})
		seenPhysicalLower[strings.ToLower(col.Name)] = true
		if len(out) >= 7 {
			break
		}
	}

	// Introspect top dynamic keys from all Map / Native JSON attribute bags in a single combined LIMIT 1000 sample query!
	fullTable := fmt.Sprintf("`%s`.`%s` AS _src", escapeBacktick(lens.Database), escapeBacktick(lens.Table))
	var sampleBranches []string
	bagByCol := make(map[string]semantic.AttributeBag, len(lens.AttributeBags))
	for _, bag := range lens.AttributeBags {
		if skipLower[strings.ToLower(bag.Column)] {
			continue
		}
		bagByCol[bag.Column] = bag
		colEsc := escapeBacktick(bag.Column)
		switch bag.Storage {
		case semantic.StorageMapString:
			sampleBranches = append(sampleBranches, fmt.Sprintf(
				"SELECT * FROM (SELECT '%s' AS bag_col, arrayJoin(mapKeys(`%s`)) AS k, count() AS c FROM (SELECT `%s` FROM %s %s LIMIT 1000) GROUP BY k ORDER BY c DESC LIMIT 4)",
				escapeSingleQuote(bag.Column), colEsc, colEsc, fullTable, filterClause,
			))
		case semantic.StorageNativeJSON:
			sampleBranches = append(sampleBranches, fmt.Sprintf(
				"SELECT * FROM (SELECT '%s' AS bag_col, pt.1 AS k, count() AS c FROM (SELECT arrayJoin(JSONAllPathsWithTypes(`%s`)) AS pt FROM (SELECT `%s` FROM %s %s LIMIT 1000)) WHERE position(pt.2, 'String') > 0 GROUP BY k ORDER BY c DESC LIMIT 4)",
				escapeSingleQuote(bag.Column), colEsc, colEsc, fullTable, filterClause,
			))
		}
	}

	if len(sampleBranches) > 0 && len(out) < 11 {
		sampleSQL := strings.Join(sampleBranches, "\nUNION ALL\n")
		rows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
			QueryID: fmt.Sprintf("chs_bup_paths_%d", time.Now().UnixNano()),
			SQL:     sampleSQL,
			Limits:  storage.DefaultExecutionLimits(true),
		})
		if err == nil {
			for _, r := range rows {
				if len(out) >= 11 {
					break
				}
				bagCol := fmt.Sprint(r["bag_col"])
				bag, ok := bagByCol[bagCol]
				if !ok {
					continue
				}
				k := fmt.Sprint(r["k"])
				lowerK := strings.ToLower(k)
				fullLabel := bag.Column + "." + k
				if k == "" || strings.HasSuffix(lowerK, "_id") || strings.HasSuffix(lowerK, ".id") {
					continue
				}
				if skipLower[lowerK] || skipLower[strings.ToLower(fullLabel)] || seenPhysicalLower[lowerK] {
					continue
				}
				switch bag.Storage {
				case semantic.StorageMapString:
					out = append(out, candidateDim{
						label:      fullLabel,
						sqlExpr:    fmt.Sprintf("_src.`%s`['%s']", escapeBacktick(bag.Column), escapeSingleQuote(k)),
						sourceType: "map_attribute",
					})
				case semantic.StorageNativeJSON:
					if isSafeJSONSubpath(k) {
						out = append(out, candidateDim{
							label:      fullLabel,
							sqlExpr:    fmt.Sprintf("coalesce(toString(_src.`%s`.%s), '')", escapeBacktick(bag.Column), k),
							sourceType: "json_subpath",
						})
					}
				}
			}
		}
	}

	return out
}

func isSafeJSONSubpath(p string) bool {
	for _, ch := range p {
		if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '.') {
			return false
		}
	}
	return !strings.HasPrefix(p, ".") && !strings.HasSuffix(p, ".") && !strings.Contains(p, "..")
}

func formatMandatoryPredicate(p plugin.RowPredicate) string {
	col := fmt.Sprintf("_src.`%s`", escapeBacktick(p.Field))
	if p.Operator == "in" && len(p.Values) > 0 {
		var vals []string
		for _, v := range p.Values {
			vals = append(vals, "'"+escapeSingleQuote(v)+"'")
		}
		return fmt.Sprintf("%s IN (%s)", col, strings.Join(vals, ", "))
	}
	return fmt.Sprintf("%s = '%s'", col, escapeSingleQuote(p.Value))
}

func buildFilterSQL(prewhereParts, whereParts []string) string {
	switch {
	case len(prewhereParts) > 0 && len(whereParts) > 0:
		return "PREWHERE " + strings.Join(prewhereParts, " AND ") + "\nWHERE " + strings.Join(whereParts, " AND ")
	case len(prewhereParts) > 0:
		return "PREWHERE " + strings.Join(prewhereParts, " AND ")
	case len(whereParts) > 0:
		return "WHERE " + strings.Join(whereParts, " AND ")
	default:
		return "WHERE 1 = 1"
	}
}

func splitCompiledFilterClauses(compiledSQL string) (string, string) {
	idxPre := strings.Index(compiledSQL, "\nPREWHERE ")
	idxWhere := strings.Index(compiledSQL, "\nWHERE ")
	idxGroup := strings.Index(compiledSQL, "\nGROUP BY ")
	idxOrder := strings.Index(compiledSQL, "\nORDER BY ")
	idxLimit := strings.Index(compiledSQL, "\nLIMIT ")

	endBound := len(compiledSQL)
	for _, idx := range []int{idxGroup, idxOrder, idxLimit} {
		if idx != -1 && idx < endBound {
			endBound = idx
		}
	}

	var pre, wh string
	if idxPre != -1 {
		preEnd := endBound
		if idxWhere != -1 && idxWhere < preEnd {
			preEnd = idxWhere
		}
		pre = strings.TrimSpace(compiledSQL[idxPre+len("\nPREWHERE ") : preEnd])
	}
	if idxWhere != -1 {
		wh = strings.TrimSpace(compiledSQL[idxWhere+len("\nWHERE ") : endBound])
	}
	return pre, wh
}

func extractConditionFromCompiledSQL(compiledSQL string) string {
	pre, wh := splitCompiledFilterClauses(compiledSQL)
	switch {
	case pre != "" && wh != "":
		return "(" + pre + ") AND (" + wh + ")"
	case pre != "":
		return pre
	default:
		return wh
	}
}

func escapeSingleQuote(s string) string {
	s = strings.ReplaceAll(s, "\\", "\\\\")
	return strings.ReplaceAll(s, "'", "\\'")
}

func escapeBacktick(s string) string {
	return strings.ReplaceAll(s, "`", "")
}

func toUInt64(v any) uint64 {
	switch n := v.(type) {
	case uint64:
		return n
	case int64:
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
