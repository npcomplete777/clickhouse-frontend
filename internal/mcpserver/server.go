package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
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
type Service struct {
	store     controlstore.ControlStore
	catalog   *catalog.Service
	guardrail *guardrail.Engine
	getConn   func(ctx context.Context, connID string) (storage.EngineConn, *storage.ConnectionConfig, error)
}

func NewService(
	store controlstore.ControlStore,
	cat *catalog.Service,
	gr *guardrail.Engine,
	getConn func(ctx context.Context, connID string) (storage.EngineConn, *storage.ConnectionConfig, error),
) *Service {
	return &Service{
		store:     store,
		catalog:   cat,
		guardrail: gr,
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
			Name:        "preflight_query",
			Description: "Compile a Granule piped query and run EXPLAIN indexes = 1 to inspect granule pruning, primary-key hit status, and estimated bytes before execution.",
			SampleArgs: map[string]any{
				"dataset_id":     "default-meridian-settlement-ledger",
				"piped_query":    `settlement_ledger | where account_tier == "principal" and settlement_status == "rail_timeout" | limit 25`,
				"lookback_hours": 6,
			},
		},
		{
			Name:        "execute_piped_query",
			Description: "Execute a cost-guarded Granule piped query against ClickHouse with automatic PREWHERE promotion, primary-key time bounds, and byte-budget caps.",
			SampleArgs: map[string]any{
				"dataset_id":     "default-meridian-settlement-ledger",
				"piped_query":    `settlement_ledger | where account_tier == "principal" | summarize txns = count(), p99_ms = p99(latency_ms), volume_usd = sum(amount_usd) by clearing_rail, settlement_status | sort by volume_usd desc`,
				"lookback_hours": 6,
			},
		},
		{
			Name:        "analyze_anomaly_diff",
			Description: "Run vectorized in-database BubbleUp differential root-cause correlation comparing an anomaly slice (e.g. settlement_status == \"rail_timeout\") against baseline.",
			SampleArgs: map[string]any{
				"dataset_id":        "default-meridian-settlement-ledger",
				"anomaly_predicate": `settlement_status == "rail_timeout"`,
				"lookback_hours":    6,
			},
		},
		{
			Name:        "cluster_log_patterns",
			Description: "Cluster log messages or SQL queries into structural templates with 12-bucket trend sparklines inside ClickHouse SIMD execution.",
			SampleArgs: map[string]any{
				"dataset_id":     "default-meridian-runtime-logs",
				"piped_query":    `runtime_logs | where level in ("ERROR", "WARN")`,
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
			Description: "Inspect ClickHouse MergeTree active parts, compression ratios, expensive queries from system.query_log, and Materialized View / Projection DDL recommendations.",
			SampleArgs: map[string]any{
				"database": "meridian",
			},
		},
	}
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

type ListDatasetsArgs struct {
	ConnectionID string `json:"connection_id,omitempty"`
}

type PreflightArgs struct {
	DatasetID     string `json:"dataset_id"`
	PipedQuery    string `json:"piped_query"`
	LookbackHours int    `json:"lookback_hours,omitempty"`
}

type ExecuteArgs struct {
	DatasetID     string `json:"dataset_id"`
	PipedQuery    string `json:"piped_query"`
	LookbackHours int    `json:"lookback_hours,omitempty"`
}

type AnomalyDiffArgs struct {
	DatasetID        string `json:"dataset_id"`
	AnomalyPredicate string `json:"anomaly_predicate"`
	LookbackHours    int    `json:"lookback_hours,omitempty"`
}

type FinOpsArgs struct {
	ConnectionID string `json:"connection_id,omitempty"`
	Database     string `json:"database,omitempty"`
}

// CallToolDirect executes any registered MCP tool directly via JSON arguments (used by both MCP SDK handlers and UI sandbox).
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
			ID            string   `json:"id"`
			Name          string   `json:"name"`
			Kind          string   `json:"kind"`
			Database      string   `json:"database"`
			Table         string   `json:"table"`
			SortingKey    string   `json:"sorting_key,omitempty"`
			TimestampCol  string   `json:"timestamp_col,omitempty"`
			TraceIDCol    string   `json:"trace_id_col,omitempty"`
			Capabilities  []string `json:"capabilities"`
			DefaultQuery  string   `json:"default_query,omitempty"`
		}
		var out []datasetSummary
		for _, l := range lenses {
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

	case "preflight_query":
		var args PreflightArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		_, report, err := s.prepareGuardedQuery(ctx, principal, args.DatasetID, args.PipedQuery, args.LookbackHours)
		if err != nil {
			return nil, err
		}
		return report, nil

	case "execute_piped_query":
		var args ExecuteArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, err
		}
		execReq, report, conn, err := s.prepareGuardedQueryWithConn(ctx, principal, args.DatasetID, args.PipedQuery, args.LookbackHours)
		if err != nil {
			return nil, err
		}
		if report.Risk == guardrail.RiskBlocked {
			return map[string]any{
				"blocked":   true,
				"preflight": report,
				"error":     "Query blocked by Granule byte-budget guardrail",
			}, nil
		}
		// Cap MCP rows returned to keep LLM context compact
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
		hours := args.LookbackHours
		if hours <= 0 {
			hours = 6
		}
		end := time.Now().UTC()
		start := end.Add(-time.Duration(hours) * time.Hour)
		return bubbleup.Analyze(ctx, conn, lens, phys, bubbleup.Request{
			DatasetID:        args.DatasetID,
			AnomalyPredicate: args.AnomalyPredicate,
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
		hours := args.LookbackHours
		if hours <= 0 {
			hours = 6
		}
		end := time.Now().UTC()
		start := end.Add(-time.Duration(hours) * time.Hour)
		limit := args.Limit
		if limit <= 0 {
			limit = 25
		}
		return patterns.Cluster(ctx, conn, lens, phys, patterns.Request{
			BaseQuery: args.PipedQuery,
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
		conn, cfg, err := s.getConn(ctx, connID)
		if err != nil {
			return nil, err
		}
		dbFilter := args.Database
		if dbFilter == "" && cfg != nil {
			dbFilter = cfg.Database
		}
		return finops.InspectCluster(ctx, conn, dbFilter)

	default:
		return nil, fmt.Errorf("unknown MCP tool %q", name)
	}
}

func (s *Service) prepareGuardedQuery(ctx context.Context, principal plugin.Principal, datasetID, pipedQuery string, lookbackHours int) (*storage.QueryExecutionRequest, *guardrail.PreflightReport, error) {
	req, rep, _, err := s.prepareGuardedQueryWithConn(ctx, principal, datasetID, pipedQuery, lookbackHours)
	return req, rep, err
}

func (s *Service) prepareGuardedQueryWithConn(ctx context.Context, principal plugin.Principal, datasetID, pipedQuery string, lookbackHours int) (*storage.QueryExecutionRequest, *guardrail.PreflightReport, storage.EngineConn, error) {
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

	execReq, report, err := s.guardrail.CompileAndPreflight(ctx, principal, ql.QueryInput{
		Mode:      ql.ModePiped,
		Query:     pipedQuery,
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
		Name:        "preflight_query",
		Description: "Run ClickHouse EXPLAIN indexes = 1 pre-flight on a piped query before execution.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args PreflightArgs) (*mcp.CallToolResult, any, error) {
		raw, _ := json.Marshal(args)
		res, err := s.CallToolDirect(ctx, p, "preflight_query", raw)
		return toMCPResult(res, err)
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "execute_piped_query",
		Description: "Execute a cost-guarded Granule piped query against ClickHouse.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, args ExecuteArgs) (*mcp.CallToolResult, any, error) {
		raw, _ := json.Marshal(args)
		res, err := s.CallToolDirect(ctx, p, "execute_piped_query", raw)
		return toMCPResult(res, err)
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "analyze_anomaly_diff",
		Description: "Run in-database BubbleUp differential root-cause correlation on an anomaly predicate.",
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
