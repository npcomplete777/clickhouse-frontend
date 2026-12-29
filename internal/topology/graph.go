package topology

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

// ServiceNode summarizes span health and GenAI model presence for a single service in the call graph.
type ServiceNode struct {
	Service    string  `json:"service"`
	Spans      uint64  `json:"spans"`
	Errors     uint64  `json:"errors"`
	ErrorPct   float64 `json:"error_pct"`
	P95Ms      float64 `json:"p95_ms"`
	AIModel    string  `json:"ai_model,omitempty"`
	AITokens   uint64  `json:"ai_tokens,omitempty"`
}

// ServiceEdge summarizes parent -> child RPC/tool calls inferred directly from ClickHouse spans.
type ServiceEdge struct {
	Source   string  `json:"source"`
	Target   string  `json:"target"`
	Calls    uint64  `json:"calls"`
	Errors   uint64  `json:"errors"`
	ErrorPct float64 `json:"error_pct"`
	AvgMs    float64 `json:"avg_ms"`
	P95Ms    float64 `json:"p95_ms"`
}

// Graph represents the live zero-collector service topology inferred from ClickHouse spans.
type Graph struct {
	LensID    string        `json:"lens_id"`
	ElapsedMs int64         `json:"elapsed_ms"`
	Nodes     []ServiceNode `json:"nodes"`
	Edges     []ServiceEdge `json:"edges"`
}

// Build queries parent-child span relationships directly inside ClickHouse without requiring
// an external OpenTelemetry service-graph collector processor.
func Build(
	ctx context.Context,
	conn storage.EngineConn,
	traceLens *semantic.DatasetLens,
	start, end time.Time,
) (*Graph, error) {
	if traceLens == nil {
		return nil, fmt.Errorf("trace lens is required")
	}
	t0 := time.Now()

	fullTable := fmt.Sprintf("`%s`.`%s`", cleanIdent(traceLens.Database), cleanIdent(traceLens.Table))
	tsCol := cleanIdent(traceLens.Fields.Timestamp)
	traceCol := cleanIdent(traceLens.Fields.TraceID)
	spanCol := cleanIdent(traceLens.Fields.SpanID)
	parentCol := cleanIdent(traceLens.Fields.ParentSpanID)
	svcCol := cleanIdent(traceLens.Fields.Service)
	statusCol := cleanIdent(traceLens.Fields.Severity)

	if tsCol == "" || svcCol == "" {
		return nil, fmt.Errorf("trace lens %s requires timestamp and service mappings for topology inference", traceLens.ID)
	}

	durExpr := "0.0"
	cDurExpr := "0.0"
	if traceLens.Fields.DurationMs != "" {
		dCol := cleanIdent(traceLens.Fields.DurationMs)
		durExpr = fmt.Sprintf("`%s`", dCol)
		cDurExpr = fmt.Sprintf("c.`%s`", dCol)
	} else if traceLens.Fields.DurationNs != "" {
		dCol := cleanIdent(traceLens.Fields.DurationNs)
		durExpr = fmt.Sprintf("(`%s` / 1e6)", dCol)
		cDurExpr = fmt.Sprintf("(c.`%s` / 1e6)", dCol)
	}

	nodeErrExpr := "toUInt64(0)"
	edgeErrExpr := "toUInt64(0)"
	if statusCol != "" {
		nodeErrExpr = fmt.Sprintf("toUInt64(countIf(positionCaseInsensitive(toString(`%s`), 'ERROR') > 0))", statusCol)
		edgeErrExpr = fmt.Sprintf("toUInt64(countIf(positionCaseInsensitive(toString(c.`%s`), 'ERROR') > 0))", statusCol)
	}

	aiModelExpr := "''"
	aiTokensExpr := "toUInt64(0)"
	for _, bag := range traceLens.AttributeBags {
		if bag.Column == "resource" || bag.Column == "ResourceAttributes" {
			continue
		}
		col := fmt.Sprintf("`%s`", cleanIdent(bag.Column))
		if bag.Storage == semantic.StorageMapString {
			aiModelExpr = fmt.Sprintf("anyIf(%s['gen_ai.request.model'], %s['gen_ai.request.model'] != '')", col, col)
			aiTokensExpr = fmt.Sprintf("sum(toUInt64OrZero(%s['gen_ai.usage.input_tokens']) + toUInt64OrZero(%s['gen_ai.usage.output_tokens']))", col, col)
			break
		} else if bag.Storage == semantic.StorageNativeJSON {
			mRef := fmt.Sprintf("ifNull(toString(%s.gen_ai.request.model), '')", col)
			inRef := fmt.Sprintf("toUInt64OrZero(ifNull(toString(%s.gen_ai.usage.input_tokens), '0'))", col)
			outRef := fmt.Sprintf("toUInt64OrZero(ifNull(toString(%s.gen_ai.usage.output_tokens), '0'))", col)
			aiModelExpr = fmt.Sprintf("anyIf(%s, %s != '')", mRef, mRef)
			aiTokensExpr = fmt.Sprintf("sum(%s + %s)", inRef, outRef)
			break
		}
	}

	startStr := start.UTC().Format("2006-01-02 15:04:05.000")
	endStr := end.UTC().Format("2006-01-02 15:04:05.000")
	timePred := fmt.Sprintf("`%s` >= toDateTime64('%s', 3) AND `%s` <= toDateTime64('%s', 3)", tsCol, startStr, tsCol, endStr)

	limits := storage.DefaultExecutionLimits(true)

	// 1. Node health summary
	nodesSQL := fmt.Sprintf(`
		SELECT
			`+"`%s`"+` AS svc,
			toUInt64(count()) AS spans,
			%s AS errors,
			toFloat64(round(quantileTDigest(0.95)(%s), 1)) AS p95_ms,
			%s AS ai_model,
			toUInt64(%s) AS ai_tokens
		FROM %s
		WHERE %s AND `+"`%s`"+` != ''
		GROUP BY svc
		ORDER BY spans DESC
		LIMIT 40
	`, svcCol, nodeErrExpr, durExpr, aiModelExpr, aiTokensExpr, fullTable, timePred, svcCol)

	nodeRows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
		QueryID: fmt.Sprintf("grn_topo_n_%d", time.Now().UnixNano()),
		SQL:     nodesSQL,
		Limits:  limits,
	})
	if err != nil {
		return nil, fmt.Errorf("topology nodes query: %w", err)
	}

	nodes := make([]ServiceNode, 0, len(nodeRows))
	for _, r := range nodeRows {
		spans := toU64(r["spans"])
		errs := toU64(r["errors"])
		errPct := 0.0
		if spans > 0 {
			errPct = math.Round((float64(errs)/float64(spans))*1000) / 10
		}
		nodes = append(nodes, ServiceNode{
			Service:  fmt.Sprint(r["svc"]),
			Spans:    spans,
			Errors:   errs,
			ErrorPct: errPct,
			P95Ms:    toF64(r["p95_ms"]),
			AIModel:  fmt.Sprint(r["ai_model"]),
			AITokens: toU64(r["ai_tokens"]),
		})
	}

	// 2. Directed cross-service call edges via vectorized self-join (requires trace, span, and parent_span columns)
	if traceCol == "" || spanCol == "" || parentCol == "" {
		return &Graph{
			LensID:    traceLens.ID,
			ElapsedMs: time.Since(t0).Milliseconds(),
			Nodes:     nodes,
			Edges:     []ServiceEdge{},
		}, nil
	}

	edgesSQL := fmt.Sprintf(`
		SELECT
			p.`+"`%s`"+` AS source_svc,
			c.`+"`%s`"+` AS target_svc,
			toUInt64(count()) AS calls,
			%s AS errors,
			toFloat64(round(avg(%s), 1)) AS avg_ms,
			toFloat64(round(quantileTDigest(0.95)(%s), 1)) AS p95_ms
		FROM %s AS c
		INNER JOIN (
			SELECT `+"`%s`"+`, `+"`%s`"+`, `+"`%s`"+`
			FROM %s
			WHERE %s
		) AS p ON c.`+"`%s`"+` = p.`+"`%s`"+` AND c.`+"`%s`"+` = p.`+"`%s`"+`
		WHERE c.`+"`%s`"+` >= toDateTime64('%s', 3)
		  AND c.`+"`%s`"+` <= toDateTime64('%s', 3)
		  AND p.`+"`%s`"+` != c.`+"`%s`"+`
		GROUP BY source_svc, target_svc
		ORDER BY calls DESC
		LIMIT 80
	`,
		svcCol, svcCol, edgeErrExpr, cDurExpr, cDurExpr, fullTable,
		traceCol, spanCol, svcCol, fullTable, timePred,
		traceCol, traceCol, parentCol, spanCol,
		tsCol, startStr, tsCol, endStr,
		svcCol, svcCol,
	)

	edgeRows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
		QueryID: fmt.Sprintf("grn_topo_e_%d", time.Now().UnixNano()),
		SQL:     edgesSQL,
		Limits:  limits,
	})
	if err != nil {
		return nil, fmt.Errorf("topology edges query: %w", err)
	}

	edges := make([]ServiceEdge, 0, len(edgeRows))
	for _, r := range edgeRows {
		calls := toU64(r["calls"])
		errs := toU64(r["errors"])
		errPct := 0.0
		if calls > 0 {
			errPct = math.Round((float64(errs)/float64(calls))*1000) / 10
		}
		edges = append(edges, ServiceEdge{
			Source:   fmt.Sprint(r["source_svc"]),
			Target:   fmt.Sprint(r["target_svc"]),
			Calls:    calls,
			Errors:   errs,
			ErrorPct: errPct,
			AvgMs:    toF64(r["avg_ms"]),
			P95Ms:    toF64(r["p95_ms"]),
		})
	}

	return &Graph{
		LensID:    traceLens.ID,
		ElapsedMs: time.Since(t0).Milliseconds(),
		Nodes:     nodes,
		Edges:     edges,
	}, nil
}

func cleanIdent(s string) string {
	return strings.ReplaceAll(s, "`", "")
}

func toU64(v any) uint64 {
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

func toF64(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case float32:
		return float64(n)
	case uint64:
		return float64(n)
	case int64:
		return float64(n)
	}
	return 0
}
