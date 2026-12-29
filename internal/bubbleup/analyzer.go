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
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

// Request specifies the anomaly cohort vs. baseline cohort comparison parameters.
type Request struct {
	DatasetID        string    `json:"dataset_id"`
	BasePipedQuery   string    `json:"base_piped_query,omitempty"`
	AnomalyPredicate string    `json:"anomaly_predicate"` // Piped filter expression, e.g. `latency_ms >= 500` or `outcome == "declined"`
	StartTime        time.Time `json:"start_time"`
	EndTime          time.Time `json:"end_time"`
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
}

// Analyze executes an in-database ClickHouse differential attribution query (similar to Honeycomb BubbleUp)
// comparing an anomaly cohort against the baseline population across categorical columns & dynamic JSON/Map paths.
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
	if strings.TrimSpace(req.AnomalyPredicate) == "" {
		return nil, fmt.Errorf("anomaly_predicate is required (e.g. latency_ms >= 500)")
	}

	start := time.Now()

	// Parse the anomaly predicate using our Piped QL parser (`| where <predicate>`)
	anomComp, err := ql.Compile(ql.QueryInput{
		Mode:  ql.ModePiped,
		Query: fmt.Sprintf("%s | where %s | limit 1", lens.Table, req.AnomalyPredicate),
	}, ql.CompileContext{
		Lens:     lens,
		Physical: phys,
	})
	if err != nil {
		return nil, fmt.Errorf("invalid anomaly predicate %q: %w", req.AnomalyPredicate, err)
	}
	anomCondSQL := extractConditionFromCompiledSQL(anomComp.SQL)
	if anomCondSQL == "" {
		return nil, fmt.Errorf("could not compile anomaly condition from %q", req.AnomalyPredicate)
	}

	// Build time window condition
	var baseWhere []string
	if lens.Fields.Timestamp != "" && !req.StartTime.IsZero() && !req.EndTime.IsZero() {
		baseWhere = append(baseWhere, fmt.Sprintf(
			"`%s` >= toDateTime64('%s', 3) AND `%s` <= toDateTime64('%s', 3)",
			lens.Fields.Timestamp,
			req.StartTime.UTC().Format("2006-01-02 15:04:05.000"),
			lens.Fields.Timestamp,
			req.EndTime.UTC().Format("2006-01-02 15:04:05.000"),
		))
	}
	whereSQL := "1 = 1"
	if len(baseWhere) > 0 {
		whereSQL = strings.Join(baseWhere, " AND ")
	}

	// Select up to 8 high-signal categorical dimensions (excluding fields inside the anomaly predicate itself)
	candidates := discoverCandidateDimensions(ctx, conn, lens, phys, whereSQL, anomComp.Chips)
	if len(candidates) == 0 {
		return nil, fmt.Errorf("no categorical dimensions found on %s.%s for differential comparison", lens.Database, lens.Table)
	}

	fullTable := fmt.Sprintf("`%s`.`%s` AS _src", lens.Database, lens.Table)

	// 1. Get exact cohort totals first in a single scan
	totalsSQL := fmt.Sprintf(
		"SELECT countIf(%s) AS anom_total, countIf(NOT (%s)) AS base_total FROM %s WHERE %s",
		anomCondSQL, anomCondSQL, fullTable, whereSQL,
	)
	totRows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
		QueryID: fmt.Sprintf("chs_bup_tot_%d", time.Now().UnixNano()),
		SQL:     totalsSQL,
		Limits:  storage.DefaultExecutionLimits(true),
	})
	if err != nil {
		return nil, fmt.Errorf("compute cohort totals: %w", err)
	}

	var anomTotal, baseTotal uint64
	if len(totRows) > 0 {
		anomTotal = toUInt64(totRows[0]["anom_total"])
		baseTotal = toUInt64(totRows[0]["base_total"])
	}

	if anomTotal == 0 {
		return &Result{
			AnomalyPredicate: req.AnomalyPredicate,
			AnomalyRows:      0,
			BaselineRows:     baseTotal,
			ElapsedMs:        time.Since(start).Milliseconds(),
			ExecutedSQL:      totalsSQL,
			Dimensions:       []DimensionDiff{},
		}, nil
	}

	// 2. Build a single vectorized UNION ALL OLAP query computing top values across all candidate dimensions in one pass!
	var unionBranches []string
	sourceTypeByDim := make(map[string]string)
	for _, cand := range candidates {
		sourceTypeByDim[cand.label] = cand.sourceType
		branch := fmt.Sprintf(`
			SELECT
				'%s' AS dim_name,
				toString(%s) AS dim_val,
				countIf(%s) AS anom_cnt,
				countIf(NOT (%s)) AS base_cnt
			FROM %s
			WHERE (%s) AND toString(%s) != ''
			GROUP BY dim_val
			ORDER BY (anom_cnt + base_cnt) DESC
			LIMIT 12`,
			escapeSingleQuote(cand.label),
			cand.sqlExpr,
			anomCondSQL,
			anomCondSQL,
			fullTable,
			whereSQL,
			cand.sqlExpr,
		)
		unionBranches = append(unionBranches, "SELECT * FROM ("+branch+"\n)")
	}

	unionSQL := strings.Join(unionBranches, "\nUNION ALL\n")
	valRows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
		QueryID: fmt.Sprintf("chs_bup_vec_%d", time.Now().UnixNano()),
		SQL:     unionSQL,
		Limits:  storage.DefaultExecutionLimits(true),
	})
	if err != nil {
		return nil, fmt.Errorf("execute vectorized bubbleup query: %w", err)
	}

	byDim := make(map[string][]ValueDiff)
	for _, r := range valRows {
		dimName := fmt.Sprint(r["dim_name"])
		dimVal := fmt.Sprint(r["dim_val"])
		aCnt := toUInt64(r["anom_cnt"])
		bCnt := toUInt64(r["base_cnt"])

		aPct := (float64(aCnt) / float64(anomTotal)) * 100.0
		bPct := 0.0
		if baseTotal > 0 {
			bPct = (float64(bCnt) / float64(baseTotal)) * 100.0
		}
		delta := aPct - bPct
		denom := bPct
		if denom < 0.5 {
			denom = 0.5
		}
		lift := aPct / denom

		byDim[dimName] = append(byDim[dimName], ValueDiff{
			Value:         dimVal,
			AnomalyCount:  aCnt,
			BaselineCount: bCnt,
			AnomalyPct:    math.Round(aPct*10) / 10,
			BaselinePct:   math.Round(bPct*10) / 10,
			DeltaPct:      math.Round(delta*10) / 10,
			LiftRatio:     math.Round(lift*100) / 100,
		})
	}

	var dims []DimensionDiff
	for dimName, vals := range byDim {
		sort.Slice(vals, func(i, j int) bool {
			return vals[i].DeltaPct > vals[j].DeltaPct
		})
		maxAbs := 0.0
		topVal := ""
		bestPosDelta := -999.0
		for _, v := range vals {
			if math.Abs(v.DeltaPct) > maxAbs {
				maxAbs = math.Abs(v.DeltaPct)
			}
			if v.DeltaPct > bestPosDelta {
				bestPosDelta = v.DeltaPct
				topVal = v.Value
			}
		}
		if topVal == "" && len(vals) > 0 {
			topVal = vals[0].Value
		}
		dims = append(dims, DimensionDiff{
			Field:        dimName,
			SourceType:   sourceTypeByDim[dimName],
			MaxAbsDelta:  math.Round(maxAbs*10) / 10,
			TopDivergent: topVal,
			PipedFilter:  fmt.Sprintf(`%s == %q`, dimName, topVal),
			Values:       vals,
		})
	}

	sort.Slice(dims, func(i, j int) bool {
		return dims[i].MaxAbsDelta > dims[j].MaxAbsDelta
	})

	return &Result{
		AnomalyPredicate: req.AnomalyPredicate,
		AnomalyRows:      anomTotal,
		BaselineRows:     baseTotal,
		ElapsedMs:        time.Since(start).Milliseconds(),
		ExecutedSQL:      unionSQL,
		Dimensions:       dims,
	}, nil
}

func discoverCandidateDimensions(
	ctx context.Context,
	conn storage.EngineConn,
	lens *semantic.DatasetLens,
	phys *storage.TablePhysicalMeta,
	whereSQL string,
	predChips []ql.FilterChip,
) []candidateDim {
	skip := map[string]bool{}
	for _, chip := range predChips {
		skip[chip.Field] = true
	}
	if lens.Fields.Timestamp != "" {
		skip[lens.Fields.Timestamp] = true
	}
	if lens.Fields.TraceID != "" {
		skip[lens.Fields.TraceID] = true
	}
	if lens.Fields.SpanID != "" {
		skip[lens.Fields.SpanID] = true
	}
	if lens.Fields.ParentSpanID != "" {
		skip[lens.Fields.ParentSpanID] = true
	}
	if lens.Fields.Body != "" && lens.Kind == semantic.SignalLogs {
		skip[lens.Fields.Body] = true
	}

	var out []candidateDim
	for _, col := range phys.Columns {
		if skip[col.Name] || col.IsJSON || col.IsMap {
			continue
		}
		lowerName := strings.ToLower(col.Name)
		if strings.HasSuffix(lowerName, "_id") && !col.IsLowCardinality && !col.IsInSortingKey {
			continue
		}
		if col.IsLowCardinality || strings.Contains(col.Type, "String") || strings.Contains(col.Type, "Enum") {
			st := "column"
			if col.IsInSortingKey {
				st = "indexed_column"
			} else if col.IsLowCardinality {
				st = "low_cardinality"
			}
			out = append(out, candidateDim{
				label:      col.Name,
				sqlExpr:    "`" + col.Name + "`",
				sourceType: st,
			})
		}
		if len(out) >= 5 {
			break
		}
	}

	// Introspect top dynamic keys from Map / Native JSON attribute bags on a quick 1,000-row sample!
	fullTable := fmt.Sprintf("`%s`.`%s` AS _src", lens.Database, lens.Table)
	for _, bag := range lens.AttributeBags {
		if len(out) >= 9 {
			break
		}
		switch bag.Storage {
		case semantic.StorageMapString:
			keySQL := fmt.Sprintf(
				"SELECT arrayJoin(mapKeys(`%s`)) AS k, count() AS c FROM (SELECT `%s` FROM %s WHERE %s LIMIT 1000) GROUP BY k ORDER BY c DESC LIMIT 3",
				bag.Column, bag.Column, fullTable, whereSQL,
			)
			rows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
				SQL:    keySQL,
				Limits: storage.DefaultExecutionLimits(true),
			})
			if err == nil {
				for _, r := range rows {
					k := fmt.Sprint(r["k"])
					if k == "" || strings.HasSuffix(k, "_id") {
						continue
					}
					out = append(out, candidateDim{
						label:      bag.Column + "." + k,
						sqlExpr:    fmt.Sprintf("`%s`['%s']", bag.Column, escapeSingleQuote(k)),
						sourceType: "map_attribute",
					})
				}
			}

		case semantic.StorageNativeJSON:
			// Use ClickHouse 25.12 JSONAllPaths() to discover actual dynamic JSON subpaths automatically!
			pathSQL := fmt.Sprintf(
				"SELECT arrayJoin(JSONAllPaths(`%s`)) AS p, count() AS c FROM (SELECT `%s` FROM %s WHERE %s LIMIT 1000) GROUP BY p ORDER BY c DESC LIMIT 3",
				bag.Column, bag.Column, fullTable, whereSQL,
			)
			rows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
				SQL:    pathSQL,
				Limits: storage.DefaultExecutionLimits(true),
			})
			if err == nil {
				for _, r := range rows {
					p := fmt.Sprint(r["p"])
					if p == "" || strings.HasSuffix(p, "_id") {
						continue
					}
					// Validate safe identifier segments
					safe := true
					for _, ch := range p {
						if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '.') {
							safe = false
							break
						}
					}
					if safe {
						out = append(out, candidateDim{
							label:      bag.Column + "." + p,
							sqlExpr:    fmt.Sprintf("coalesce(toString(`%s`.%s), '')", bag.Column, p),
							sourceType: "json_subpath",
						})
					}
				}
			}
		}
	}

	return out
}

func extractConditionFromCompiledSQL(compiledSQL string) string {
	// Extract predicates from PREWHERE and/or WHERE before ORDER BY / LIMIT
	idxPre := strings.Index(compiledSQL, "\nPREWHERE ")
	idxWhere := strings.Index(compiledSQL, "\nWHERE ")
	idxOrder := strings.Index(compiledSQL, "\nORDER BY ")
	idxLimit := strings.Index(compiledSQL, "\nLIMIT ")

	endBound := len(compiledSQL)
	if idxOrder != -1 && idxOrder < endBound {
		endBound = idxOrder
	}
	if idxLimit != -1 && idxLimit < endBound {
		endBound = idxLimit
	}

	var parts []string
	if idxPre != -1 {
		preEnd := endBound
		if idxWhere != -1 && idxWhere < preEnd {
			preEnd = idxWhere
		}
		parts = append(parts, strings.TrimSpace(compiledSQL[idxPre+len("\nPREWHERE "):preEnd]))
	}
	if idxWhere != -1 {
		parts = append(parts, strings.TrimSpace(compiledSQL[idxWhere+len("\nWHERE "):endBound]))
	}
	return strings.Join(parts, " AND ")
}

func escapeSingleQuote(s string) string {
	return strings.ReplaceAll(s, "'", "\\'")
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
