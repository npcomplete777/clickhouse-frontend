package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/npcomplete777/clickhouse-frontend/internal/bubbleup"
	"github.com/npcomplete777/clickhouse-frontend/internal/catalog"
	"github.com/npcomplete777/clickhouse-frontend/internal/controlstore"
	"github.com/npcomplete777/clickhouse-frontend/internal/finops"
	"github.com/npcomplete777/clickhouse-frontend/internal/guardrail"
	"github.com/npcomplete777/clickhouse-frontend/internal/patterns"
	"github.com/npcomplete777/clickhouse-frontend/internal/ql"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/internal/topology"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

// ToolDescriptor documents an exposed guarded MCP tool for both stdio agents and the UI inspector.
type ToolDescriptor struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	SampleArgs  map[string]any `json:"sample_args"`
}

// Service powers Granule's deterministic, cost-bounded Model Context Protocol (MCP) tools.
// Every tool call routes through GuardrailEngine and the registered ASTPolicyMutator (RBAC + Quotas).
type Service struct {
	store     controlstore.ControlStore
	catalog   *catalog.Service
	guardrail *guardrail.Engine
	policy    plugin.ASTPolicyMutator
	getConn   func(ctx context.Context, connID string) (storage.EngineConn, *storage.ConnectionConfig, error)
}

func NewService(
	store controlstore.ControlStore,
	cat *catalog.Service,
	gr *guardrail.Engine,
	policy plugin.ASTPolicyMutator,
	getConn func(ctx context.Context, connID string) (storage.EngineConn, *storage.ConnectionConfig, error),
) *Service {
	if policy == nil {
		policy = plugin.NoopPolicyMutator{}
	}
	return &Service{
		store:     store,
		catalog:   cat,
		guardrail: gr,
		policy:    policy,
		getConn:   getConn,
	}
}

func (s *Service) Descriptors() []ToolDescriptor {
	return []ToolDescriptor{
		{
			Name:        "list_datasets",
			Description: "List configured ClickHouse Semantic Dataset Lenses along with MergeTree ORDER BY sorting keys so queries hit primary-key indexes.",
			SampleArgs:  map[string]any{},
		},
		{
			Name:        "inspect_table_keys",
			Description: "Inspect physical MergeTree sorting keys, partition keys, mark counts, and ranked [PK #1]/[LowCard]/[JSON] columns for a dataset.",
			SampleArgs: map[string]any{
				"dataset_id": "default-commerce-orders-wide",
			},
		},
		{
			Name:        "preflight_query",
			Description: "Compile a Granule piped or SQL query and run EXPLAIN indexes = 1 to inspect granule pruning, primary-key hit status, RBAC rules, and estimated bytes before execution.",
			SampleArgs: map[string]any{
				"dataset_id":     "default-otel-traces",
				"piped_query":    `otel.traces | where service_name == "payment" and status_code == "ERROR" | limit 25`,
				"lookback_hours": 6,
			},
		},
		{
			Name:        "execute_piped_query",
			Description: "Execute a cost-guarded Granule piped or SQL query against ClickHouse with automatic PREWHERE promotion, AST RBAC/PII masking, and mark/byte circuit breakers.",
			SampleArgs: map[string]any{
				"dataset_id":     "default-otel-traces",
				"piped_query":    `otel.traces | where service_name == "payment" | summarize spans = count(), p99_ms = p99(duration_ms) by payment_gateway, status_code | sort by spans desc`,
				"lookback_hours": 6,
			},
		},
		{
			Name:        "correlate_trace_and_business",
			Description: "Correlate a trace_id / cart_trace_id across OTel service spans, logs, GenAI agent runs (tokens/cost), and brownfield commerce orders (revenue) under active RBAC & PII masking.",
			SampleArgs: map[string]any{
				"trace_id": "replace_with_trace_id",
			},
		},
		{
			Name:        "analyze_anomaly_diff",
			Description: "Run vectorized in-database BubbleUp differential root-cause correlation comparing a spike window or anomaly predicate against baseline.",
			SampleArgs: map[string]any{
				"dataset_id":        "default-otel-traces",
				"anomaly_predicate": `status_code == "ERROR"`,
				"lookback_hours":    6,
			},
		},
		{
			Name:        "cluster_log_patterns",
			Description: "Cluster log messages or SQL queries into structural templates with 12-bucket trend sparklines inside ClickHouse SIMD execution.",
			SampleArgs: map[string]any{
				"dataset_id":     "default-otel-logs",
				"piped_query":    `otel.logs | where severity_text == "ERROR"`,
				"lookback_hours": 6,
			},
		},
		{
			Name:        "get_service_topology",
			Description: "Infer live service-to-service & AI-agent call topology, error rates, and p95 latencies directly from ClickHouse distributed spans.",
			SampleArgs: map[string]any{
				"lookback_hours": 6,
			},
		},
		{
			Name:        "inspect_finops_health",
			Description: "Inspect ClickHouse MergeTree active parts, compression ratios, expensive off-key queries from system.query_log, and Materialized View / Projection DDL recommendations.",
			SampleArgs:  map[string]any{},
		},
	}
}

type ListDatasetsArgs struct {
	ConnectionID string `json:"connection_id,omitempty"`
}

type InspectTableKeysArgs struct {
	DatasetID string `json:"dataset_id,omitempty"`
	Database  string `json:"database,omitempty"`
	Table     string `json:"table,omitempty"`
}

type PreflightArgs struct {
	DatasetID     string `json:"dataset_id"`
	PipedQuery    string `json:"piped_query"`
	Mode          string `json:"mode,omitempty"` // "piped" (default) or "sql"
	LookbackHours int    `json:"lookback_hours,omitempty"`
}

type ExecuteArgs struct {
	DatasetID     string `json:"dataset_id"`
	PipedQuery    string `json:"piped_query"`
	Mode          string `json:"mode,omitempty"` // "piped" (default) or "sql"
	LookbackHours int    `json:"lookback_hours,omitempty"`
}

type CorrelateTraceArgs struct {
	TraceID string `json:"trace_id"`
}

type AnomalyDiffArgs struct {
	DatasetID        string `json:"dataset_id"`
	AnomalyPredicate string `json:"anomaly_predicate,omitempty"`
	SpikeStart       string `json:"spike_start,omitempty"`
	SpikeEnd         string `json:"spike_end,omitempty"`
	LookbackHours    int    `json:"lookback_hours,omitempty"`
}

type PatternClusterArgs struct {
	DatasetID     string `json:"dataset_id"`
	PipedQuery    string `json:"piped_query,omitempty"`
	LookbackHours int    `json:"lookback_hours,omitempty"`
	Limit         int    `json:"limit,omitempty"`
}

type TopologyArgs struct {
	DatasetID     string `json:"dataset_id,omitempty"`
	LookbackHours int    `json:"lookback_hours,omitempty"`
}

type FinOpsArgs struct {
	ConnectionID string `json:"connection_id,omitempty"`
	Database     string `json:"database,omitempty"`
}

// CallToolDirect executes any registered MCP tool directly via JSON arguments, enforcing GuardrailEngine & RBAC/Quota policies.
func (s *Service) CallToolDirect(ctx context.Context, principal plugin.Principal, name string, rawArgs json.RawMessage) (any, error) {
	switch name {
	case "list_datasets":
		var args ListDatasetsArgs
		if len(rawArgs) > 0 {
			_ = json.Unmarshal(rawArgs, &args)
		}
		lenses, err := s.store.ListLenses(ctx, args.ConnectionID)
		if err != nil {
			return nil, err
		}
		type datasetSummary struct {
			ID           string   `json:"id"`
			Name         string   `json:"name"`
			Kind         string   `json:"kind"`
			Database     string   `json:"database"`
			Table        string   `json:"table"`
			SortingKey   string   `json:"sorting_key,omitempty"`
			TimestampCol string   `json:"timestamp_col,omitempty"`
			TraceIDCol   string   `json:"trace_id_col,omitempty"`
			Capabilities []string `json:"capabilities"`
			DefaultQuery string   `json:"default_query,omitempty"`
		}
		out := make([]datasetSummary, 0, len(lenses))
		for _, l := range lenses {
			if l.Database == "system" && principal.TenantID != "" && principal.TenantID != "default" {
				continue
			}
			sk := ""
			if conn, _, err := s.getConn(ctx, l.ConnectionID); err == nil {
				if phys, err := s.catalog.GetTable(ctx, l.ConnectionID, conn, l.Database, l.Table); err == nil {
					sk = phys.SortingKey
				}
			}
			out = append(out, datasetSummary{
				ID:           l.ID,
				Name:         l.Name,
				Kind:         string(l.Kind),
				Database:     l.Database,
				Table:        l.Table,
				SortingKey:   sk,
				TimestampCol: l.Fields.Timestamp,
				TraceIDCol:   l.Fields.TraceID,
				Capabilities: l.Capabilities(),
				DefaultQuery: l.DefaultQuery,
			})
		}
		return map[string]any{"datasets": out}, nil

	case "inspect_table_keys":
		var args InspectTableKeysArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		var lens *semantic.DatasetLens
		dbName := args.Database
		tblName := args.Table
		connID := ""
		if args.DatasetID != "" {
			l, err := s.store.GetLens(ctx, args.DatasetID)
			if err != nil {
				return nil, err
			}
			lens = l
			dbName = l.Database
			tblName = l.Table
			connID = l.ConnectionID
		}
		if dbName == "system" && principal.TenantID != "" && principal.TenantID != "default" {
			return nil, fmt.Errorf("RBAC policy blocks tenant access to system.%s", tblName)
		}
		conn, _, err := s.getConn(ctx, connID)
		if err != nil {
			return nil, err
		}
		phys, err := s.catalog.GetTable(ctx, connID, conn, dbName, tblName)
		if err != nil {
			return nil, err
		}
		ranked := catalog.RankFields(phys, lens)
		return map[string]any{
			"database":     phys.Database,
			"table":        phys.Name,
			"engine":       phys.Engine,
			"sorting_key":  phys.SortingKey,
			"primary_key":  phys.PrimaryKey,
			"partition_by": phys.PartitionKey,
			"total_rows":   phys.TotalRows,
			"total_marks":  phys.TotalMarks,
			"ranked_cols":  ranked,
		}, nil

	case "preflight_query":
		var args PreflightArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		_, report, _, err := s.prepareGuardedQueryWithConn(ctx, principal, args.DatasetID, args.PipedQuery, args.Mode, args.LookbackHours)
		if err != nil {
			return nil, err
		}
		return report, nil

	case "execute_piped_query":
		var args ExecuteArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		execReq, report, conn, err := s.prepareGuardedQueryWithConn(ctx, principal, args.DatasetID, args.PipedQuery, args.Mode, args.LookbackHours)
		if err != nil {
			return nil, err
		}
		if report.Risk == guardrail.RiskBlocked {
			return map[string]any{
				"blocked":   true,
				"preflight": report,
				"error":     "Query blocked by Granule guardrail / quota policy",
			}, nil
		}
		rows, cols, err := conn.QueryJSONRows(ctx, *execReq)
		if err != nil {
			return nil, err
		}
		if len(rows) > 100 {
			rows = rows[:100]
		}
		return map[string]any{
			"preflight": report,
			"columns":   cols,
			"row_count": len(rows),
			"rows":      rows,
		}, nil

	case "correlate_trace_and_business":
		var args CorrelateTraceArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		cleanTraceID := strings.ReplaceAll(strings.TrimSpace(args.TraceID), "'", "")
		if cleanTraceID == "" {
			return nil, fmt.Errorf("trace_id is required")
		}
		lenses, err := s.store.ListLenses(ctx, "")
		if err != nil {
			return nil, err
		}
		spans := make([]map[string]any, 0)
		logs := make([]map[string]any, 0)
		genaiRuns := make([]map[string]any, 0)
		business := make([]map[string]any, 0)

		for _, l := range lenses {
			if l.Fields.TraceID == "" || l.Database == "system" {
				continue
			}
			conn, cfg, cErr := s.getConn(ctx, l.ConnectionID)
			if cErr != nil {
				continue
			}
			phys, _ := s.catalog.GetTable(ctx, l.ConnectionID, conn, l.Database, l.Table)
			ro := true
			if cfg != nil {
				ro = cfg.ReadOnly
			}
			piped := fmt.Sprintf("%s.%s | where %s == %q | limit 100", l.Database, l.Table, l.Fields.TraceID, cleanTraceID)
			execReq, rep, gErr := s.guardrail.CompileAndPreflight(ctx, principal, ql.QueryInput{
				Mode:  ql.ModePiped,
				Query: piped,
				Limit: 100,
			}, &l, phys, conn, ro)
			if gErr != nil || rep.Risk == guardrail.RiskBlocked {
				continue
			}
			rows, _, qErr := conn.QueryJSONRows(ctx, *execReq)
			if qErr != nil || len(rows) == 0 {
				continue
			}
			switch {
			case l.Kind == semantic.SignalTraces || (l.Kind == semantic.SignalAITraces && l.Fields.ParentSpanID != ""):
				spans = append(spans, rows...)
			case l.Kind == semantic.SignalAITraces:
				genaiRuns = append(genaiRuns, rows...)
			case l.Kind == semantic.SignalLogs:
				logs = append(logs, rows...)
			default:
				business = append(business, rows...)
			}
		}
		return map[string]any{
			"trace_id":        cleanTraceID,
			"spans":           spans,
			"correlated_logs": logs,
			"genai_runs":      genaiRuns,
			"business_events": business,
		}, nil

	case "analyze_anomaly_diff":
		var args AnomalyDiffArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		lens, err := s.store.GetLens(ctx, args.DatasetID)
		if err != nil {
			return nil, err
		}
		conn, _, err := s.getConn(ctx, lens.ConnectionID)
		if err != nil {
			return nil, err
		}
		phys, err := s.catalog.GetTable(ctx, lens.ConnectionID, conn, lens.Database, lens.Table)
		if err != nil {
			return nil, err
		}
		pol, err := s.policy.EvaluatePolicy(ctx, principal, lens.ID, lens.Database, lens.Table)
		if err != nil {
			return nil, err
		}
		hours := args.LookbackHours
		if hours <= 0 {
			hours = 6
		}
		end := time.Now().UTC()
		start := end.Add(-time.Duration(hours) * time.Hour)
		var spikeStart, spikeEnd time.Time
		if args.SpikeStart != "" {
			spikeStart, _ = time.Parse(time.RFC3339, args.SpikeStart)
		}
		if args.SpikeEnd != "" {
			spikeEnd, _ = time.Parse(time.RFC3339, args.SpikeEnd)
		}
		return bubbleup.Analyze(ctx, conn, lens, phys, bubbleup.Request{
			DatasetID:        args.DatasetID,
			AnomalyPredicate: args.AnomalyPredicate,
			SpikeStart:       spikeStart,
			SpikeEnd:         spikeEnd,
			Policy:           pol,
			StartTime:        start,
			EndTime:          end,
		})

	case "cluster_log_patterns":
		var args PatternClusterArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		lens, err := s.store.GetLens(ctx, args.DatasetID)
		if err != nil {
			return nil, err
		}
		conn, _, err := s.getConn(ctx, lens.ConnectionID)
		if err != nil {
			return nil, err
		}
		phys, _ := s.catalog.GetTable(ctx, lens.ConnectionID, conn, lens.Database, lens.Table)
		pol, err := s.policy.EvaluatePolicy(ctx, principal, lens.ID, lens.Database, lens.Table)
		if err != nil {
			return nil, err
		}
		hours := args.LookbackHours
		if hours <= 0 {
			hours = 6
		}
		limit := args.Limit
		if limit <= 0 {
			limit = 25
		}
		end := time.Now().UTC()
		start := end.Add(-time.Duration(hours) * time.Hour)
		return patterns.Cluster(ctx, conn, lens, phys, patterns.Request{
			BaseQuery: args.PipedQuery,
			Policy:    pol,
			StartTime: start,
			EndTime:   end,
			Limit:     limit,
		})

	case "get_service_topology":
		var args TopologyArgs
		if len(rawArgs) > 0 {
			_ = json.Unmarshal(rawArgs, &args)
		}
		var traceLens *semantic.DatasetLens
		if args.DatasetID != "" {
			l, err := s.store.GetLens(ctx, args.DatasetID)
			if err != nil {
				return nil, err
			}
			traceLens = l
		} else {
			lenses, err := s.store.ListLenses(ctx, "")
			if err != nil {
				return nil, err
			}
			for i := range lenses {
				if lenses[i].Fields.ParentSpanID != "" && (lenses[i].Kind == semantic.SignalTraces || lenses[i].Kind == semantic.SignalAITraces) {
					traceLens = &lenses[i]
					break
				}
			}
			if traceLens == nil {
				for i := range lenses {
					for _, c := range lenses[i].Capabilities() {
						if c == "trace_waterfall" {
							traceLens = &lenses[i]
							break
						}
					}
					if traceLens != nil {
						break
					}
				}
			}
		}
		if traceLens == nil {
			return nil, fmt.Errorf("no trace dataset lens configured")
		}
		conn, _, err := s.getConn(ctx, traceLens.ConnectionID)
		if err != nil {
			return nil, err
		}
		hours := args.LookbackHours
		if hours <= 0 {
			hours = 6
		}
		end := time.Now().UTC()
		start := end.Add(-time.Duration(hours) * time.Hour)
		return topology.Build(ctx, conn, traceLens, start, end)

	case "inspect_finops_health":
		if principal.TenantID != "" && principal.TenantID != "default" {
			role := ""
			if len(principal.Roles) > 0 {
				role = strings.ToLower(principal.Roles[0])
			}
			if role != "admin" {
				return nil, fmt.Errorf("RBAC policy restricts cluster-wide system.query_log FinOps telemetry to admin principals")
			}
		}
		var args FinOpsArgs
		if len(rawArgs) > 0 {
			_ = json.Unmarshal(rawArgs, &args)
		}
		connID := args.ConnectionID
		if connID == "" {
			conns, _ := s.store.ListConnections(ctx)
			if len(conns) > 0 {
				connID = conns[0].ID
			}
		}
		conn, _, err := s.getConn(ctx, connID)
		if err != nil {
			return nil, err
		}
		return finops.InspectCluster(ctx, conn, args.Database)

	default:
		return nil, fmt.Errorf("unknown MCP tool %q", name)
	}
}

func (s *Service) prepareGuardedQueryWithConn(ctx context.Context, principal plugin.Principal, datasetID, queryStr, modeStr string, lookbackHours int) (*storage.QueryExecutionRequest, *guardrail.PreflightReport, storage.EngineConn, error) {
	lens, err := s.store.GetLens(ctx, datasetID)
	if err != nil {
		return nil, nil, nil, err
	}
	conn, cfg, err := s.getConn(ctx, lens.ConnectionID)
	if err != nil {
		return nil, nil, nil, err
	}
	phys, _ := s.catalog.GetTable(ctx, lens.ConnectionID, conn, lens.Database, lens.Table)
	hours := lookbackHours
	if hours <= 0 {
		hours = 6
	}
	end := time.Now().UTC()
	start := end.Add(-time.Duration(hours) * time.Hour)
	ro := true
	if cfg != nil {
		ro = cfg.ReadOnly
	}
	mode := ql.ModePiped
	if strings.EqualFold(modeStr, "sql") {
		mode = ql.ModeRawSQL
	}

	execReq, report, err := s.guardrail.CompileAndPreflight(ctx, principal, ql.QueryInput{
		Mode:      mode,
		Query:     queryStr,
		StartTime: start,
		EndTime:   end,
		Limit:     100,
	}, lens, phys, conn, ro)
	return execReq, report, conn, err
}

// BuildMCPServer constructs a standard github.com/modelcontextprotocol/go-sdk/mcp Server for stdio transport.
func (s *Service) BuildMCPServer() *mcp.Server {
	srv := mcp.NewServer(&mcp.Implementation{
		Name:    "granule-mcp",
		Version: "0.1.0",
	}, nil)

	p := plugin.DefaultLocalPrincipal()

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "list_datasets",
		Description: "List configured ClickHouse Semantic Dataset Lenses and MergeTree sorting keys.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args ListDatasetsArgs) (*mcp.CallToolResult, any, error) {
		raw, _ := json.Marshal(args)
		res, err := s.CallToolDirect(ctx, p, "list_datasets", raw)
		return toMCPResult(res, err)
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "inspect_table_keys",
		Description: "Inspect physical MergeTree sorting keys, partition keys, mark counts, and ranked [PK #1]/[LowCard]/[JSON] columns.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args InspectTableKeysArgs) (*mcp.CallToolResult, any, error) {
		raw, _ := json.Marshal(args)
		res, err := s.CallToolDirect(ctx, p, "inspect_table_keys", raw)
		return toMCPResult(res, err)
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "preflight_query",
		Description: "Run ClickHouse EXPLAIN indexes = 1 pre-flight on a piped or SQL query before execution.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args PreflightArgs) (*mcp.CallToolResult, any, error) {
		raw, _ := json.Marshal(args)
		res, err := s.CallToolDirect(ctx, p, "preflight_query", raw)
		return toMCPResult(res, err)
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "execute_piped_query",
		Description: "Execute a cost-guarded Granule piped or SQL query against ClickHouse.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args ExecuteArgs) (*mcp.CallToolResult, any, error) {
		raw, _ := json.Marshal(args)
		res, err := s.CallToolDirect(ctx, p, "execute_piped_query", raw)
		return toMCPResult(res, err)
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "correlate_trace_and_business",
		Description: "Correlate a trace_id / cart_trace_id across OTel spans, logs, GenAI agent runs, and commerce orders under RBAC & PII masking.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args CorrelateTraceArgs) (*mcp.CallToolResult, any, error) {
		raw, _ := json.Marshal(args)
		res, err := s.CallToolDirect(ctx, p, "correlate_trace_and_business", raw)
		return toMCPResult(res, err)
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "analyze_anomaly_diff",
		Description: "Run in-database BubbleUp differential root-cause correlation on a spike window or anomaly predicate.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args AnomalyDiffArgs) (*mcp.CallToolResult, any, error) {
		raw, _ := json.Marshal(args)
		res, err := s.CallToolDirect(ctx, p, "analyze_anomaly_diff", raw)
		return toMCPResult(res, err)
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "inspect_finops_health",
		Description: "Inspect ClickHouse MergeTree parts, compression, expensive queries, and MV recommendations.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args FinOpsArgs) (*mcp.CallToolResult, any, error) {
		raw, _ := json.Marshal(args)
		res, err := s.CallToolDirect(ctx, p, "inspect_finops_health", raw)
		return toMCPResult(res, err)
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "cluster_log_patterns",
		Description: "Cluster log messages or SQL queries into structural templates with trend sparklines inside ClickHouse.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args PatternClusterArgs) (*mcp.CallToolResult, any, error) {
		raw, _ := json.Marshal(args)
		res, err := s.CallToolDirect(ctx, p, "cluster_log_patterns", raw)
		return toMCPResult(res, err)
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "get_service_topology",
		Description: "Infer live service dependency topology, error rates, and p95 latencies from ClickHouse spans.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args TopologyArgs) (*mcp.CallToolResult, any, error) {
		raw, _ := json.Marshal(args)
		res, err := s.CallToolDirect(ctx, p, "get_service_topology", raw)
		return toMCPResult(res, err)
	})

	return srv
}

func toMCPResult(res any, err error) (*mcp.CallToolResult, any, error) {
	if err != nil {
		return nil, nil, err
	}
	b, _ := json.MarshalIndent(res, "", "  ")
	return &mcp.CallToolResult{
		Content: []mcp.Content{
			&mcp.TextContent{Text: string(b)},
		},
	}, nil, nil
}
