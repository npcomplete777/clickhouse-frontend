package finops

import (
	"context"
	"fmt"
	"math"
	"strings"

	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
)

// TableStorageHealth summarizes MergeTree part fragmentation and compression efficiency from system.parts.
type TableStorageHealth struct {
	Database          string  `json:"database"`
	Table             string  `json:"table"`
	Engine            string  `json:"engine"`
	SortingKey        string  `json:"sorting_key"`
	ActiveParts       uint64  `json:"active_parts"`
	TotalRows         uint64  `json:"total_rows"`
	TotalMarks        uint64  `json:"total_marks"`
	CompressedBytes   uint64  `json:"compressed_bytes"`
	UncompressedBytes uint64  `json:"uncompressed_bytes"`
	CompressionRatio  float64 `json:"compression_ratio"`
	HealthStatus      string  `json:"health_status"` // "healthy" | "fragmented" | "high_volume"
	Advisory          string  `json:"advisory,omitempty"`
}

// ColumnFootprint identifies storage-heavy columns and compression bottlenecks from system.columns.
type ColumnFootprint struct {
	Database          string  `json:"database"`
	Table             string  `json:"table"`
	Column            string  `json:"column"`
	Type              string  `json:"type"`
	InSortingKey      bool    `json:"in_sorting_key"`
	CompressedBytes   uint64  `json:"compressed_bytes"`
	UncompressedBytes uint64  `json:"uncompressed_bytes"`
	CompressionRatio  float64 `json:"compression_ratio"`
	ShareOfTablePct   float64 `json:"share_of_table_pct"`
}

// ExpensiveQuery captures high-scan or primary-key-missing queries from system.query_log.
type ExpensiveQuery struct {
	QueryID         string  `json:"query_id"`
	EventTime       string  `json:"event_time"`
	User            string  `json:"user"`
	DurationMs      uint64  `json:"duration_ms"`
	ReadRows        uint64  `json:"read_rows"`
	ReadBytes       uint64  `json:"read_bytes"`
	ResultRows      uint64  `json:"result_rows"`
	MemoryUsage     uint64  `json:"memory_usage"`
	RowsPerResult   float64 `json:"rows_per_result"`
	EfficiencyGrade string  `json:"efficiency_grade"` // "A", "B", "C", "D"
	QueryPreview    string  `json:"query_preview"`
}

// DDLRecommendation proposes concrete ClickHouse Projections or Materialized Views to cut scan costs.
type DDLRecommendation struct {
	ID               string `json:"id"`
	TargetTable      string `json:"target_table"`
	Kind             string `json:"kind"` // "PROJECTION" | "MATERIALIZED_VIEW" | "CODEC_TUNING"
	Title            string `json:"title"`
	Rationale        string `json:"rationale"`
	EstimatedSavings string `json:"estimated_savings"`
	DDL              string `json:"ddl"`
}

// RunningProcess represents a live in-flight query from system.processes.
type RunningProcess struct {
	QueryID      string `json:"query_id"`
	User         string `json:"user"`
	ElapsedMs    uint64 `json:"elapsed_ms"`
	ReadRows     uint64 `json:"read_rows"`
	ReadBytes    uint64 `json:"read_bytes"`
	MemoryUsage  uint64 `json:"memory_usage"`
	QueryPreview string `json:"query_preview"`
}

// ClusterVitals captures real-time ClickHouse runtime telemetry from system.metrics & system.merges.
type ClusterVitals struct {
	UptimeSeconds       uint64 `json:"uptime_seconds"`
	MemoryTrackingBytes uint64 `json:"memory_tracking_bytes"`
	ActiveQueries       uint64 `json:"active_queries"`
	ActiveMerges        uint64 `json:"active_merges"`
	MarkCacheBytes      uint64 `json:"mark_cache_bytes"`
}

// Snapshot bundles cluster storage, column bloat, query attribution, live processes, and MV recommendations.
type Snapshot struct {
	Vitals                 ClusterVitals        `json:"vitals"`
	TotalCompressedBytes   uint64               `json:"total_compressed_bytes"`
	TotalUncompressedBytes uint64               `json:"total_uncompressed_bytes"`
	OverallCompression     float64              `json:"overall_compression"`
	TotalActiveParts       uint64               `json:"total_active_parts"`
	RunningProcesses       []RunningProcess     `json:"running_processes"`
	Tables                 []TableStorageHealth `json:"tables"`
	TopColumns             []ColumnFootprint    `json:"top_columns"`
	ExpensiveQueries       []ExpensiveQuery     `json:"expensive_queries"`
	Recommendations        []DDLRecommendation  `json:"recommendations"`
}

// InspectCluster builds a comprehensive ClickHouse Internals & FinOps snapshot from system.* tables.
func InspectCluster(ctx context.Context, conn storage.EngineConn, dbFilter string) (*Snapshot, error) {
	// Best-effort SYSTEM FLUSH LOGS on writable dev connections so freshly executed queries show up immediately
	if writable, ok := conn.(storage.WritableEngineConn); ok {
		_ = writable.ExecDDL(ctx, "SYSTEM FLUSH LOGS")
	}

	snap := &Snapshot{}
	limits := storage.DefaultExecutionLimits(true)

	// 0. Live Cluster Vitals & In-Flight Processes (system.metrics, system.asynchronous_metrics, system.processes)
	vitalsSQL := `
		SELECT
			toUInt64(uptime()) AS uptime_sec,
			toUInt64(coalesce((SELECT value FROM system.metrics WHERE metric = 'MemoryTracking' LIMIT 1), 0)) AS mem_tracking,
			toUInt64(coalesce((SELECT value FROM system.metrics WHERE metric = 'Query' LIMIT 1), 0)) AS active_queries,
			toUInt64(coalesce((SELECT count() FROM system.merges), 0)) AS active_merges,
			toUInt64(coalesce((SELECT value FROM system.asynchronous_metrics WHERE metric = 'MarkCacheBytes' LIMIT 1), 0)) AS mark_cache
	`
	if vRows, _, vErr := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{SQL: vitalsSQL, Limits: limits}); vErr == nil && len(vRows) > 0 {
		snap.Vitals = ClusterVitals{
			UptimeSeconds:       asU64(vRows[0]["uptime_sec"]),
			MemoryTrackingBytes: asU64(vRows[0]["mem_tracking"]),
			ActiveQueries:       asU64(vRows[0]["active_queries"]),
			ActiveMerges:        asU64(vRows[0]["active_merges"]),
			MarkCacheBytes:      asU64(vRows[0]["mark_cache"]),
		}
	}

	procSQL := `
		SELECT
			query_id,
			user,
			toUInt64(elapsed * 1000) AS elapsed_ms,
			toUInt64(read_rows) AS read_rows,
			toUInt64(read_bytes) AS read_bytes,
			toUInt64(greatest(memory_usage, 0)) AS memory_usage,
			substring(replaceRegexpAll(query, '\\s+', ' '), 1, 200) AS query_preview
		FROM system.processes
		WHERE query NOT LIKE '%system.processes%'
		ORDER BY elapsed DESC
		LIMIT 20
	`
	if pRows, _, pErr := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{SQL: procSQL, Limits: limits}); pErr == nil {
		for _, r := range pRows {
			snap.RunningProcesses = append(snap.RunningProcesses, RunningProcess{
				QueryID:      fmt.Sprint(r["query_id"]),
				User:         fmt.Sprint(r["user"]),
				ElapsedMs:    asU64(r["elapsed_ms"]),
				ReadRows:     asU64(r["read_rows"]),
				ReadBytes:    asU64(r["read_bytes"]),
				MemoryUsage:  asU64(r["memory_usage"]),
				QueryPreview: fmt.Sprint(r["query_preview"]),
			})
		}
	}

	dbPredicate := "p.database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')"
	colDbPredicate := "database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')"
	if dbFilter != "" && dbFilter != "*" && dbFilter != "system" {
		safeDB := strings.ReplaceAll(dbFilter, "'", "")
		dbPredicate = fmt.Sprintf("p.database = '%s'", safeDB)
		colDbPredicate = fmt.Sprintf("database = '%s'", safeDB)
	}

	// 1. MergeTree Part & Compression Profiler
	partsSQL := fmt.Sprintf(`
		SELECT
			p.database AS database,
			p.table AS table,
			coalesce(any(t.engine), 'MergeTree') AS engine,
			coalesce(any(t.sorting_key), '') AS sorting_key,
			toUInt64(count()) AS active_parts,
			toUInt64(sum(p.rows)) AS total_rows,
			toUInt64(sum(p.marks)) AS total_marks,
			toUInt64(sum(p.bytes_on_disk)) AS compressed_bytes,
			toUInt64(sum(p.data_uncompressed_bytes)) AS uncompressed_bytes
		FROM system.parts AS p
		LEFT JOIN system.tables AS t ON p.database = t.database AND p.table = t.name
		WHERE p.active = 1 AND %s
		GROUP BY p.database, p.table
		ORDER BY compressed_bytes DESC
		LIMIT 25
	`, dbPredicate)

	partRows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{SQL: partsSQL, Limits: limits})
	if err != nil {
		return nil, fmt.Errorf("query system.parts: %w", err)
	}

	tableBytes := make(map[string]uint64)
	for _, r := range partRows {
		comp := asU64(r["compressed_bytes"])
		uncomp := asU64(r["uncompressed_bytes"])
		parts := asU64(r["active_parts"])
		ratio := 1.0
		if comp > 0 && uncomp > 0 {
			ratio = math.Round((float64(uncomp)/float64(comp))*100) / 100
		}

		status := "healthy"
		advisory := ""
		if parts > 40 {
			status = "fragmented"
			advisory = "High active part count — avoid micro-batch INSERTs; batch >= 10,000 rows or enable async_insert."
		}

		db := fmt.Sprint(r["database"])
		tbl := fmt.Sprint(r["table"])
		tableBytes[db+"."+tbl] = comp

		snap.TotalCompressedBytes += comp
		snap.TotalUncompressedBytes += uncomp
		snap.TotalActiveParts += parts

		snap.Tables = append(snap.Tables, TableStorageHealth{
			Database:          db,
			Table:             tbl,
			Engine:            fmt.Sprint(r["engine"]),
			SortingKey:        fmt.Sprint(r["sorting_key"]),
			ActiveParts:       parts,
			TotalRows:         asU64(r["total_rows"]),
			TotalMarks:        asU64(r["total_marks"]),
			CompressedBytes:   comp,
			UncompressedBytes: uncomp,
			CompressionRatio:  ratio,
			HealthStatus:      status,
			Advisory:          advisory,
		})
	}

	if snap.TotalCompressedBytes > 0 {
		snap.OverallCompression = math.Round((float64(snap.TotalUncompressedBytes)/float64(snap.TotalCompressedBytes))*100) / 100
	}

	// 2. Column Storage Footprint & Cold-Column Detector
	colsSQL := fmt.Sprintf(`
		SELECT
			database,
			table,
			name AS column,
			type,
			is_in_sorting_key,
			toUInt64(data_compressed_bytes) AS compressed_bytes,
			toUInt64(data_uncompressed_bytes) AS uncompressed_bytes
		FROM system.columns
		WHERE %s AND data_compressed_bytes > 0
		ORDER BY data_compressed_bytes DESC
		LIMIT 20
	`, colDbPredicate)

	colRows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{SQL: colsSQL, Limits: limits})
	if err == nil {
		for _, r := range colRows {
			db := fmt.Sprint(r["database"])
			tbl := fmt.Sprint(r["table"])
			comp := asU64(r["compressed_bytes"])
			uncomp := asU64(r["uncompressed_bytes"])
			ratio := 1.0
			if comp > 0 && uncomp > 0 {
				ratio = math.Round((float64(uncomp)/float64(comp))*100) / 100
			}
			share := 0.0
			if tb := tableBytes[db+"."+tbl]; tb > 0 {
				share = math.Round((float64(comp)/float64(tb))*1000) / 10
			}
			snap.TopColumns = append(snap.TopColumns, ColumnFootprint{
				Database:          db,
				Table:             tbl,
				Column:            fmt.Sprint(r["column"]),
				Type:              fmt.Sprint(r["type"]),
				InSortingKey:      asU64(r["is_in_sorting_key"]) == 1,
				CompressedBytes:   comp,
				UncompressedBytes: uncomp,
				CompressionRatio:  ratio,
				ShareOfTablePct:   share,
			})
		}
	}

	// 3. Expensive Query Attribution from system.query_log
	qlogSQL := `
		SELECT
			query_id,
			toString(event_time) AS event_time,
			user,
			toUInt64(query_duration_ms) AS duration_ms,
			toUInt64(read_rows) AS read_rows,
			toUInt64(read_bytes) AS read_bytes,
			toUInt64(result_rows) AS result_rows,
			toUInt64(memory_usage) AS memory_usage,
			substring(replaceRegexpAll(query, '\\s+', ' '), 1, 220) AS query_preview
		FROM system.query_log
		WHERE type = 'QueryFinish'
		  AND is_initial_query = 1
		  AND query_kind = 'Select'
		  AND query NOT LIKE '%system.query_log%'
		  AND event_time >= now() - INTERVAL 24 HOUR
		ORDER BY read_bytes DESC, duration_ms DESC
		LIMIT 15
	`
	qRows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{SQL: qlogSQL, Limits: limits})
	if err == nil {
		for _, r := range qRows {
			readR := asU64(r["read_rows"])
			resR := asU64(r["result_rows"])
			denom := resR
			if denom == 0 {
				denom = 1
			}
			ratio := math.Round((float64(readR)/float64(denom))*10) / 10
			grade := "A"
			switch {
			case ratio > 500:
				grade = "D"
			case ratio > 100:
				grade = "C"
			case ratio > 20:
				grade = "B"
			}
			snap.ExpensiveQueries = append(snap.ExpensiveQueries, ExpensiveQuery{
				QueryID:         fmt.Sprint(r["query_id"]),
				EventTime:       fmt.Sprint(r["event_time"]),
				User:            fmt.Sprint(r["user"]),
				DurationMs:      asU64(r["duration_ms"]),
				ReadRows:        readR,
				ReadBytes:       asU64(r["read_bytes"]),
				ResultRows:      resR,
				MemoryUsage:     asU64(r["memory_usage"]),
				RowsPerResult:   ratio,
				EfficiencyGrade: grade,
				QueryPreview:    fmt.Sprint(r["query_preview"]),
			})
		}
	}

	// 4. Synthesize Actionable ClickHouse Projection & Materialized View Recommendations
	snap.Recommendations = buildRecommendations(snap.Tables, snap.TopColumns)
	return snap, nil
}

func buildRecommendations(tables []TableStorageHealth, cols []ColumnFootprint) []DDLRecommendation {
	var recs []DDLRecommendation

	for _, t := range tables {
		full := fmt.Sprintf("%s.%s", t.Database, t.Table)
		keys := strings.Split(t.SortingKey, ",")
		if len(keys) >= 2 {
			leadKey := strings.TrimSpace(keys[0])
			secondKey := strings.TrimSpace(keys[1])
			recs = append(recs, DDLRecommendation{
				ID:               "proj-" + t.Table,
				TargetTable:      full,
				Kind:             "PROJECTION",
				Title:            fmt.Sprintf("Add secondary Projection for non-prefix lookups on %s", t.Table),
				Rationale:        fmt.Sprintf("Table %s is ordered by (%s). Queries filtering by time or secondary dimensions without leading '%s' fall back to generic exclusion or full scans.", full, t.SortingKey, leadKey),
				EstimatedSavings: "70–95% fewer granules scanned on time-only / provider-centric triage",
				DDL: fmt.Sprintf(
					"ALTER TABLE `%s`.`%s`\n  ADD PROJECTION `proj_by_time_secondary` (\n    SELECT *\n    ORDER BY (%s, %s)\n  );\nALTER TABLE `%s`.`%s` MATERIALIZE PROJECTION `proj_by_time_secondary`;",
					t.Database, t.Table, secondKey, leadKey, t.Database, t.Table,
				),
			})
		}

		if strings.Contains(t.Table, "logs") || strings.Contains(t.Table, "ledger") || strings.Contains(t.Table, "events") || strings.Contains(t.Table, "spans") || strings.Contains(t.Table, "traces") {
			tsExpr := "toStartOfMinute(ts)"
			groupExpr := "service, level"
			if strings.Contains(t.Table, "ledger") {
				tsExpr = "toStartOfMinute(settled_at)"
				groupExpr = "account_tier, clearing_rail, settlement_status"
			} else if strings.Contains(t.Table, "spans") {
				tsExpr = "toStartOfMinute(start_time)"
				groupExpr = "service, status"
			} else if strings.Contains(t.Table, "checkout") {
				tsExpr = "toStartOfMinute(event_time)"
				groupExpr = "merchant_tier, payment_provider, outcome"
			} else if strings.Contains(t.Table, "otel_logs") {
				tsExpr = "toStartOfMinute(Timestamp)"
				groupExpr = "ServiceName, SeverityText"
			}
			recs = append(recs, DDLRecommendation{
				ID:               "mv-rollup-" + t.Table,
				TargetTable:      full,
				Kind:             "MATERIALIZED_VIEW",
				Title:            fmt.Sprintf("1-Minute Rollup Materialized View for %s", t.Table),
				Rationale:        "Overview timelines and SLO checks repeatedly scan raw granules over multi-day windows. Pre-aggregating into AggregatingMergeTree cuts read_bytes by >99%.",
				EstimatedSavings: "~99.2% scan byte reduction on 24h–30d timelines",
				DDL: fmt.Sprintf(
					"CREATE MATERIALIZED VIEW IF NOT EXISTS `%s`.`%s_1m_mv`\nENGINE = AggregatingMergeTree()\nORDER BY (bucket_1m, %s)\nAS SELECT\n  %s AS bucket_1m,\n  %s,\n  countState() AS events_state\nFROM `%s`.`%s`\nGROUP BY bucket_1m, %s;",
					t.Database, t.Table, groupExpr, tsExpr, groupExpr, t.Database, t.Table, groupExpr,
				),
			})
		}
	}

	for _, c := range cols {
		if (strings.Contains(c.Type, "String") || c.Type == "JSON") && c.CompressionRatio < 3.5 && c.ShareOfTablePct > 25 {
			recs = append(recs, DDLRecommendation{
				ID:               fmt.Sprintf("codec-%s-%s", c.Table, c.Column),
				TargetTable:      fmt.Sprintf("%s.%s", c.Database, c.Table),
				Kind:             "CODEC_TUNING",
				Title:            fmt.Sprintf("Apply ZSTD(3) compression codec to heavy column %s.%s", c.Table, c.Column),
				Rationale:        fmt.Sprintf("Column '%s' accounts for %.1f%% of table disk footprint with %.2fx compression under default LZ4.", c.Column, c.ShareOfTablePct, c.CompressionRatio),
				EstimatedSavings: "35–55% storage reduction on high-entropy payload text/JSON",
				DDL: fmt.Sprintf(
					"ALTER TABLE `%s`.`%s`\n  MODIFY COLUMN `%s` %s CODEC(ZSTD(3));",
					c.Database, c.Table, c.Column, c.Type,
				),
			})
			break
		}
	}

	return recs
}

func asU64(v any) uint64 {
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
