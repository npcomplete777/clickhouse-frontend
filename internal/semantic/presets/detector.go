package presets

import (
	"fmt"
	"strings"

	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

// DetectLens inspects any physical ClickHouse table and synthesizes a zero-copy DatasetLens,
// recognizing structured logs, OTel metrics, distributed & GenAI spans/runs, system.query_log,
// and brownfield wide-event tables.
func DetectLens(connectionID string, phys storage.TablePhysicalMeta) semantic.DatasetLens {
	colLookup := make(map[string]storage.ColumnPhysicalMeta, len(phys.Columns))
	lowerLookup := make(map[string]storage.ColumnPhysicalMeta, len(phys.Columns))
	for _, c := range phys.Columns {
		colLookup[c.Name] = c
		lowerLookup[strings.ToLower(c.Name)] = c
	}

	findCol := func(candidates ...string) string {
		for _, cand := range candidates {
			if c, ok := colLookup[cand]; ok {
				return c.Name
			}
			if c, ok := lowerLookup[strings.ToLower(cand)]; ok {
				return c.Name
			}
		}
		return ""
	}

	var bags []semantic.AttributeBag
	for _, c := range phys.Columns {
		if c.IsJSON {
			bags = append(bags, semantic.AttributeBag{
				Column:  c.Name,
				Prefix:  strings.ToLower(c.Name),
				Storage: semantic.StorageNativeJSON,
			})
		} else if c.IsMap {
			bags = append(bags, semantic.AttributeBag{
				Column:  c.Name,
				Prefix:  strings.ToLower(c.Name),
				Storage: semantic.StorageMapString,
			})
		}
	}

	idSlug := strings.ToLower(fmt.Sprintf("%s-%s-%s", connectionID, phys.Database, phys.Name))
	idSlug = strings.ReplaceAll(idSlug, "_", "-")

	displayName := phys.Name
	if phys.Database != "" && phys.Database != "default" && phys.Database != "meridian" {
		displayName = fmt.Sprintf("%s.%s", phys.Database, phys.Name)
	}

	sourceRef := phys.Name
	if phys.Database != "" {
		sourceRef = fmt.Sprintf("%s.%s", phys.Database, phys.Name)
	}

	tenantCol := findCol("tenant_id", "TenantId")

	// 1. ClickHouse system.query_log preset
	if phys.Database == "system" && phys.Name == "query_log" {
		ts := findCol("event_time_microseconds", "event_time")
		return semantic.DatasetLens{
			ID:           idSlug,
			Name:         "system.query_log",
			Description:  "ClickHouse internal query execution telemetry, byte scans, memory usage, and granule efficiency.",
			ConnectionID: connectionID,
			Database:     phys.Database,
			Table:        phys.Name,
			Kind:         semantic.SignalWideEvents,
			Preset:       "clickhouse_query_log",
			Fields: semantic.CanonicalMappings{
				Timestamp:  ts,
				Service:    findCol("current_database", "user"),
				Severity:   findCol("type"),
				Body:       findCol("query"),
				TraceID:    findCol("query_id"),
				DurationMs: findCol("query_duration_ms"),
			},
			AttributeBags: bags,
			Guardrails: semantic.DatasetGuardrails{
				RequireTimeFilter: true,
				MaxLookbackWindow: "168h",
				MaxBytesPerQuery:  2 * 1024 * 1024 * 1024,
			},
			DefaultQuery: "system.query_log\n| where type == \"QueryFinish\" and is_initial_query == 1\n| sort by read_bytes desc\n| limit 100",
		}
	}

	traceCol := findCol("trace_id", "TraceId")
	spanCol := findCol("span_id", "SpanId")
	parentSpanCol := findCol("parent_span_id", "ParentSpanId")

	// 2. OTel / Time-Series Metrics preset (metric_name + value)
	metricNameCol := findCol("metric_name", "MetricName", "__name__")
	metricValCol := findCol("value", "Value", "metric_value", "MetricValue")
	if metricNameCol != "" && metricValCol != "" {
		tsCol := findCol("timestamp", "Timestamp", "ts", "event_time", "time")
		svcCol := findCol("service_name", "ServiceName", "service", "app", "job")
		defQuery := fmt.Sprintf("%s\n| limit 200", sourceRef)
		if tsCol != "" {
			defQuery = fmt.Sprintf("%s\n| sort by %s desc\n| limit 200", sourceRef, tsCol)
		}
		return semantic.DatasetLens{
			ID:           idSlug,
			Name:         displayName,
			Description:  "Time-series gauge, counter, and histogram telemetry metrics.",
			ConnectionID: connectionID,
			Database:     phys.Database,
			Table:        phys.Name,
			Kind:         semantic.SignalMetrics,
			Preset:       "otel_metrics",
			Fields: semantic.CanonicalMappings{
				Timestamp:   tsCol,
				Service:     svcCol,
				MetricName:  metricNameCol,
				MetricValue: metricValCol,
				TenantID:    tenantCol,
			},
			AttributeBags: bags,
			Guardrails: semantic.DatasetGuardrails{
				RequireTimeFilter: tsCol != "",
				MaxLookbackWindow: "168h",
				MaxBytesPerQuery:  5 * 1024 * 1024 * 1024,
			},
			DefaultQuery: defQuery,
		}
	}

	// 3. GenAI Agent Runs preset (model + prompt_tokens / cost_usd / agent_name, without parent_span_id)
	modelCol := findCol("model", "gen_ai_model", "llm_model")
	promptTokCol := findCol("prompt_tokens", "input_tokens", "total_tokens")
	genAICostCol := findCol("cost_usd", "total_cost_usd")
	agentNameCol := findCol("agent_name", "agent")
	if modelCol != "" && (promptTokCol != "" || genAICostCol != "" || agentNameCol != "") && parentSpanCol == "" {
		tsCol := findCol("run_ts", "timestamp", "Timestamp", "start_time", "ts", "event_time")
		svcCol := findCol("agent_name", "agent", "service_name", "service", "model")
		statusCol := findCol("status", "status_code", "outcome", "severity")
		durMs := findCol("latency_ms", "duration_ms", "DurationMs")
		var joinKeys []string
		if traceCol != "" {
			joinKeys = []string{traceCol}
		}
		defQuery := fmt.Sprintf("%s\n| limit 200", sourceRef)
		if tsCol != "" {
			defQuery = fmt.Sprintf("%s\n| sort by %s desc\n| limit 200", sourceRef, tsCol)
		}
		return semantic.DatasetLens{
			ID:           idSlug,
			Name:         displayName,
			Description:  "Autonomous GenAI agent runs with token usage, reasoning latency, model cost, and trace correlation.",
			ConnectionID: connectionID,
			Database:     phys.Database,
			Table:        phys.Name,
			Kind:         semantic.SignalAITraces,
			Preset:       "genai_agent_runs",
			Fields: semantic.CanonicalMappings{
				Timestamp:  tsCol,
				Service:    svcCol,
				Severity:   statusCol,
				Body:       modelCol,
				TraceID:    traceCol,
				SpanID:     findCol("span_id", "SpanId", "run_id"),
				DurationMs: durMs,
				CostUSD:    genAICostCol,
				TenantID:   tenantCol,
				JoinKeys:   joinKeys,
			},
			AttributeBags: bags,
			Guardrails: semantic.DatasetGuardrails{
				RequireTimeFilter: tsCol != "",
				MaxLookbackWindow: "168h",
				MaxBytesPerQuery:  5 * 1024 * 1024 * 1024,
			},
			DefaultQuery: defQuery,
		}
	}

	sevCol := findCol("level", "SeverityText", "severity_text", "severity")
	bodyCol := findCol("message", "Body", "body", "msg", "log")

	// 4. Structured Logs preset (carries trace_id & span_id, but no parent_span_id)
	if sevCol != "" && bodyCol != "" && parentSpanCol == "" {
		tsCol := findCol("ts", "Timestamp", "timestamp", "event_time")
		svcCol := findCol("service", "ServiceName", "service_name", "app")
		var joinKeys []string
		if traceCol != "" {
			joinKeys = []string{traceCol}
		}
		return semantic.DatasetLens{
			ID:           idSlug,
			Name:         displayName,
			Description:  "Structured telemetry logs with native JSON / Map attributes and 1-click trace correlation.",
			ConnectionID: connectionID,
			Database:     phys.Database,
			Table:        phys.Name,
			Kind:         semantic.SignalLogs,
			Preset:       "structured_logs",
			Fields: semantic.CanonicalMappings{
				Timestamp: tsCol,
				Service:   svcCol,
				Severity:  sevCol,
				Body:      bodyCol,
				TraceID:   traceCol,
				SpanID:    spanCol,
				TenantID:  tenantCol,
				JoinKeys:  joinKeys,
			},
			AttributeBags: bags,
			Guardrails: semantic.DatasetGuardrails{
				RequireTimeFilter: tsCol != "",
				MaxLookbackWindow: "168h",
				MaxBytesPerQuery:  5 * 1024 * 1024 * 1024,
			},
			DefaultQuery: fmt.Sprintf("%s\n| sort by %s desc\n| limit 200", sourceRef, tsCol),
		}
	}

	// 5. Distributed & GenAI Spans preset
	if traceCol != "" && spanCol != "" && parentSpanCol != "" {
		kind := semantic.SignalTraces
		preset := "otel_traces"
		if strings.Contains(strings.ToLower(phys.Name), "ai") || strings.Contains(strings.ToLower(phys.Name), "agent") || strings.Contains(strings.ToLower(phys.Name), "spans") {
			kind = semantic.SignalAITraces
			preset = "ai_agent_traces"
		}
		tsCol := findCol("start_time", "Timestamp", "timestamp", "ts")
		svcCol := findCol("service", "ServiceName", "service_name")
		opCol := findCol("operation", "SpanName", "span_name", "name")
		statusCol := findCol("status", "StatusCode", "status_code")

		return semantic.DatasetLens{
			ID:           idSlug,
			Name:         displayName,
			Description:  "Distributed RPC call graphs and autonomous agent trajectories.",
			ConnectionID: connectionID,
			Database:     phys.Database,
			Table:        phys.Name,
			Kind:         kind,
			Preset:       preset,
			Fields: semantic.CanonicalMappings{
				Timestamp:    tsCol,
				Service:      svcCol,
				Severity:     statusCol,
				Body:         opCol,
				TraceID:      traceCol,
				SpanID:       spanCol,
				ParentSpanID: parentSpanCol,
				DurationNs:   findCol("duration_ns", "Duration", "DurationNs"),
				DurationMs:   findCol("duration_ms", "DurationMs"),
				TenantID:     tenantCol,
				JoinKeys:     []string{traceCol},
			},
			AttributeBags: bags,
			Guardrails: semantic.DatasetGuardrails{
				RequireTimeFilter: true,
				MaxLookbackWindow: "168h",
				MaxBytesPerQuery:  5 * 1024 * 1024 * 1024,
			},
			DefaultQuery: fmt.Sprintf("%s\n| where %s == \"\"\n| sort by %s desc\n| limit 200", sourceRef, parentSpanCol, tsCol),
		}
	}

	// 6. Adaptive Brownfield Wide-Event Heuristic Preset (e.g. commerce.orders_wide, meridian.settlement_ledger)
	tsCol := findCol("settled_at", "order_ts", "event_time", "timestamp", "ts", "created_at", "time")
	if tsCol == "" {
		for _, c := range phys.Columns {
			if strings.Contains(c.Type, "DateTime") {
				tsCol = c.Name
				break
			}
		}
	}

	svcCol := findCol("clearing_rail", "service", "service_name", "app", "payment_gateway", "payment_provider", "account_tier", "merchant_tier", "customer_tier", "tenant_id")
	if svcCol == "" {
		for _, c := range phys.Columns {
			if c.IsLowCardinality {
				svcCol = c.Name
				break
			}
		}
	}

	statusCol := findCol("settlement_status", "checkout_status", "outcome", "status", "status_code", "severity", "result", "state")
	corrTrace := findCol("trace_id", "cart_trace_id", "corr_trace_id", "TraceId", "correlation_id", "request_id")
	durMs := findCol("latency_ms", "duration_ms", "elapsed_ms", "response_time_ms")
	durNs := findCol("duration_ns", "DurationNs", "elapsed_ns")
	costCol := findCol("amount_usd", "order_total_usd", "cart_usd", "cost_usd", "price_usd", "revenue_usd")
	revCentsCol := findCol("order_total_cents", "revenue_cents", "amount_cents", "total_cents")
	summaryCol := findCol("workload_account", "order_id", "tx_id", "checkout_id", "event_type", "action", "path", "message")

	var joinKeys []string
	if corrTrace != "" {
		joinKeys = []string{corrTrace}
	}

	defQuery := fmt.Sprintf("%s\n| limit 200", sourceRef)
	if tsCol != "" {
		defQuery = fmt.Sprintf("%s\n| sort by %s desc\n| limit 200", sourceRef, tsCol)
	}

	return semantic.DatasetLens{
		ID:           idSlug,
		Name:         displayName,
		Description:  fmt.Sprintf("Zero-copy semantic lens over %s (%s).", displayName, phys.Engine),
		ConnectionID: connectionID,
		Database:     phys.Database,
		Table:        phys.Name,
		Kind:         semantic.SignalWideEvents,
		Preset:       "brownfield_wide_events",
		Fields: semantic.CanonicalMappings{
			Timestamp:    tsCol,
			Service:      svcCol,
			Severity:     statusCol,
			Body:         summaryCol,
			TraceID:      corrTrace,
			DurationMs:   durMs,
			DurationNs:   durNs,
			CostUSD:      costCol,
			RevenueCents: revCentsCol,
			TenantID:     tenantCol,
			JoinKeys:     joinKeys,
		},
		AttributeBags: bags,
		Guardrails: semantic.DatasetGuardrails{
			RequireTimeFilter: tsCol != "",
			MaxLookbackWindow: "168h",
			MaxBytesPerQuery:  5 * 1024 * 1024 * 1024,
		},
		DefaultQuery: defQuery,
	}
}
