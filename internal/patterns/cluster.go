package patterns

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/internal/ql"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

const sparklineBuckets = 12

// PatternCluster represents a structural message or SQL signature aggregated inside ClickHouse.
type PatternCluster struct {
	Signature     string   `json:"signature"`
	Count         uint64   `json:"count"`
	SharePct      float64  `json:"share_pct"`
	TopService    string   `json:"top_service,omitempty"`
	TopSeverity   string   `json:"top_severity,omitempty"`
	SampleBody    string   `json:"sample_body"`
	SampleTraceID string   `json:"sample_trace_id,omitempty"`
	FilterAnchor  string   `json:"filter_anchor"`
	Sparkline     []uint64 `json:"sparkline"`
}

// Result holds the vectorized pattern clustering report.
type Result struct {
	Field       string           `json:"field"`
	TotalEvents uint64           `json:"total_events"`
	ElapsedMs   int64            `json:"elapsed_ms"`
	ExecutedSQL string           `json:"executed_sql"`
	Clusters    []PatternCluster `json:"clusters"`
}

// Request configures an in-database pattern clustering pass.
type Request struct {
	BaseQuery string
	Policy    plugin.PolicyMutation
	StartTime time.Time
	EndTime   time.Time
	Limit     int
}

// Cluster executes a single vectorized ClickHouse SIMD regex normalization & 12-bucket
// trend aggregation over the dataset's mapped Body / text column.
func Cluster(
	ctx context.Context,
	conn storage.EngineConn,
	lens *semantic.DatasetLens,
	phys *storage.TablePhysicalMeta,
	req Request,
) (*Result, error) {
	if lens == nil {
		return nil, fmt.Errorf("dataset lens is required")
	}

	targetField := lens.Fields.Body
	if targetField == "" && phys != nil {
		for _, c := range phys.Columns {
			if strings.Contains(c.Type, "String") && !c.IsLowCardinality {
				targetField = c.Name
				break
			}
		}
	}
	if targetField == "" {
		return nil, fmt.Errorf("dataset %s.%s has no text/body column mapped for pattern clustering", lens.Database, lens.Table)
	}

	t0 := time.Now()
	limit := req.Limit
	if limit <= 0 || limit > 60 {
		limit = 30
	}

	end := req.EndTime
	start := req.StartTime
	if end.IsZero() {
		end = time.Now().UTC()
	}
	if start.IsZero() || !end.After(start) {
		start = end.Add(-6 * time.Hour)
	}

	// Compile the user's active piped query so active WHERE/PREWHERE filters & RBAC predicates apply seamlessly!
	baseQ := strings.TrimSpace(req.BaseQuery)
	if baseQ == "" {
		baseQ = lens.Table
	}
	comp, err := ql.Compile(ql.QueryInput{
		Mode:      ql.ModePiped,
		Query:     baseQ,
		StartTime: start,
		EndTime:   end,
	}, ql.CompileContext{
		Lens:     lens,
		Physical: phys,
		Policy:   req.Policy,
	})
	if err != nil {
		// Fall back to unfiltered table window if user was mid-typing an incomplete pipe
		comp, err = ql.Compile(ql.QueryInput{
			Mode:      ql.ModePiped,
			Query:     lens.Table,
			StartTime: start,
			EndTime:   end,
		}, ql.CompileContext{
			Lens:     lens,
			Physical: phys,
			Policy:   req.Policy,
		})
		if err != nil {
			return nil, err
		}
	}

	prewhereSQL, whereSQL := extractFilterClauses(comp.SQL)

	// Vectorized ClickHouse RE2 normalization (zero backslash ambiguity: uses explicit [0-9] / [0-9a-fA-F] classes):
	// 1. Hex addresses & segments (0x0041f8 -> <hex>)
	// 2. Long hex trace/span/commit hashes (12+ hex chars -> <id>)
	// 3. IPv4(:port) endpoints -> <ip>
	// 4. Numbers, dollar amounts, latencies, percentages, and ratios -> <num>
	bodyRef := fmt.Sprintf("_src.`%s`", escapeBacktick(targetField))
	sigExpr := fmt.Sprintf(`replaceRegexpAll(
		replaceRegexpAll(
			replaceRegexpAll(
				replaceRegexpAll(
					replaceRegexpAll(
						replaceRegexpAll(
							substring(toString(%s), 1, 240),
							'0x[0-9a-fA-F]+', '<hex>'
						),
						'sha=[0-9a-fA-F]{7,40}', 'sha=<sha>'
					),
					'[0-9a-fA-F]{12,64}', '<id>'
				),
				'[0-9]{1,3}(\\.[0-9]{1,3}){3}(:[0-9]+)?', '<ip>'
			),
			'\\$?[0-9]+(\\.[0-9]+)?(ms|us|ns|s|m|h|tok|k|MB|GB|%%)?', '<num>'
		),
		'[[:space:]]+', ' '
	)`, bodyRef)

	svcExpr := "''"
	if lens.Fields.Service != "" {
		svcExpr = fmt.Sprintf("toString(any(_src.`%s`))", escapeBacktick(lens.Fields.Service))
	}
	sevExpr := "''"
	if lens.Fields.Severity != "" {
		sevExpr = fmt.Sprintf("toString(any(_src.`%s`))", escapeBacktick(lens.Fields.Severity))
	}
	traceExpr := "''"
	if lens.Fields.TraceID != "" {
		tRef := fmt.Sprintf("_src.`%s`", escapeBacktick(lens.Fields.TraceID))
		traceExpr = fmt.Sprintf("toString(anyIf(%s, toString(%s) != ''))", tRef, tRef)
	}

	// Synthesize 12-bucket sparkline expressions in the same single scan
	var bucketExprs []string
	if lens.Fields.Timestamp != "" {
		tsRef := fmt.Sprintf("toUnixTimestamp64Milli(toDateTime64(_src.`%s`, 3))", escapeBacktick(lens.Fields.Timestamp))
		startMs := start.UnixMilli()
		spanMs := end.UnixMilli() - startMs
		if spanMs < sparklineBuckets {
			spanMs = sparklineBuckets * 1000
		}
		stepMs := spanMs / sparklineBuckets
		if stepMs < 1 {
			stepMs = 1
		}
		for b := 0; b < sparklineBuckets; b++ {
			bMin := startMs + int64(b)*stepMs
			bMax := bMin + stepMs
			if b == sparklineBuckets-1 {
				bMax = end.UnixMilli() + 60000
			}
			bucketExprs = append(bucketExprs, fmt.Sprintf("toUInt64(countIf(%s >= %d AND %s < %d)) AS b%d", tsRef, bMin, tsRef, bMax, b))
		}
	} else {
		for b := 0; b < sparklineBuckets; b++ {
			bucketExprs = append(bucketExprs, fmt.Sprintf("toUInt64(0) AS b%d", b))
		}
	}

	var sb strings.Builder
	sb.WriteString("SELECT\n  ")
	sb.WriteString(sigExpr)
	sb.WriteString(" AS signature,\n  toUInt64(count()) AS events,\n  ")
	sb.WriteString(svcExpr)
	sb.WriteString(" AS top_service,\n  ")
	sb.WriteString(sevExpr)
	sb.WriteString(" AS top_severity,\n  ")
	sb.WriteString(fmt.Sprintf("substring(toString(any(%s)), 1, 280) AS sample_body,\n  ", bodyRef))
	sb.WriteString(traceExpr)
	sb.WriteString(" AS sample_trace_id,\n  ")
	sb.WriteString(strings.Join(bucketExprs, ",\n  "))
	sb.WriteString(fmt.Sprintf("\nFROM `%s`.`%s` AS _src", escapeBacktick(lens.Database), escapeBacktick(lens.Table)))
	if prewhereSQL != "" {
		sb.WriteString("\nPREWHERE ")
		sb.WriteString(prewhereSQL)
	}
	if whereSQL != "" {
		sb.WriteString("\nWHERE ")
		sb.WriteString(whereSQL)
	}
	sb.WriteString(fmt.Sprintf("\nGROUP BY signature\nORDER BY events DESC\nLIMIT %d", limit))

	execSQL := sb.String()
	rows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
		QueryID: fmt.Sprintf("grn_pat_%d", time.Now().UnixNano()),
		SQL:     execSQL,
		Limits:  storage.DefaultExecutionLimits(true),
	})
	if err != nil {
		return nil, fmt.Errorf("pattern cluster query failed: %w", err)
	}

	var total uint64
	clusters := make([]PatternCluster, 0, len(rows))
	for _, r := range rows {
		cnt := asUInt64(r["events"])
		total += cnt
		spark := make([]uint64, sparklineBuckets)
		for b := 0; b < sparklineBuckets; b++ {
			spark[b] = asUInt64(r[fmt.Sprintf("b%d", b)])
		}
		sig := fmt.Sprint(r["signature"])
		clusters = append(clusters, PatternCluster{
			Signature:     sig,
			Count:         cnt,
			TopService:    fmt.Sprint(r["top_service"]),
			TopSeverity:   fmt.Sprint(r["top_severity"]),
			SampleBody:    fmt.Sprint(r["sample_body"]),
			SampleTraceID: fmt.Sprint(r["sample_trace_id"]),
			FilterAnchor:  extractBestAnchor(sig),
			Sparkline:     spark,
		})
	}

	for i := range clusters {
		if total > 0 {
			clusters[i].SharePct = math.Round((float64(clusters[i].Count)/float64(total))*1000) / 10
		}
	}

	return &Result{
		Field:       targetField,
		TotalEvents: total,
		ElapsedMs:   time.Since(t0).Milliseconds(),
		ExecutedSQL: execSQL,
		Clusters:    clusters,
	}, nil
}

// extractBestAnchor finds the longest static substring without `<num>` / `<hex>` / `<id>` / `<ip>` placeholders
// so clicking a pattern can filter `| where <field> contains "<anchor>"` reliably.
func extractBestAnchor(sig string) string {
	replacer := strings.NewReplacer("<hex>", "\x00", "<sha>", "\x00", "<id>", "\x00", "<ip>", "\x00", "<num>", "\x00")
	segments := strings.Split(replacer.Replace(sig), "\x00")
	best := ""
	for _, seg := range segments {
		clean := strings.TrimSpace(seg)
		if len(clean) > len(best) {
			best = clean
		}
	}
	if len(best) > 48 {
		best = strings.TrimSpace(best[:48])
	}
	return best
}

func extractFilterClauses(compiledSQL string) (string, string) {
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

	pre := ""
	wh := ""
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

func escapeBacktick(s string) string {
	return strings.ReplaceAll(s, "`", "")
}

func asUInt64(v any) uint64 {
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
