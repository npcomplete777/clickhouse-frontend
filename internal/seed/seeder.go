package seed

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"strings"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/internal/controlstore"
	"github.com/npcomplete777/clickhouse-frontend/internal/semantic/presets"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

// Summary reports how many rows and lenses were provisioned during workspace initialization.
type Summary struct {
	Database         string `json:"database"`
	LedgerEvents     int    `json:"ledger_events"`
	RuntimeLogs      int    `json:"runtime_logs"`
	DistributedSpans int    `json:"distributed_spans"`
	LensesCreated    int    `json:"lenses_created"`
}

// EnsureDemoWorkspace provisions the Meridian Grid production telemetry dataset:
//   1. settlement_ledger  — Brownfield financial + GPU compute clearing table (MergeTree + Native JSON + Map)
//   2. runtime_logs       — Systems-level microservice telemetry logs (Native JSON + Map)
//   3. distributed_spans  — Multi-hop RPC call graphs + autonomous SRE arbiter agent trajectories
//
// Embedded scenario ("Incident #409 — 16:40 UTC Virginia TLS Session-Ticket Exhaustion"):
// Commit 9f4c1a2 disabled TLS 1.3 session resumption on stripe-treasury-legacy in iad-us-1,
// saturating io_uring socket descriptors and triggering autonomous failover to fednow-iso20022.
func EnsureDemoWorkspace(
	ctx context.Context,
	connID string,
	conn storage.WritableEngineConn,
	store controlstore.ControlStore,
	dbName string,
	forceReseed bool,
) (*Summary, error) {
	if dbName == "" {
		dbName = "meridian"
	}

	if err := conn.ExecDDL(ctx, fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", dbName)); err != nil {
		return nil, fmt.Errorf("create database %s: %w", dbName, err)
	}

	if forceReseed {
		_ = conn.ExecDDL(ctx, fmt.Sprintf("DROP TABLE IF EXISTS `%s`.`settlement_ledger`", dbName))
		_ = conn.ExecDDL(ctx, fmt.Sprintf("DROP TABLE IF EXISTS `%s`.`runtime_logs`", dbName))
		_ = conn.ExecDDL(ctx, fmt.Sprintf("DROP TABLE IF EXISTS `%s`.`distributed_spans`", dbName))
	}

	// 1. Brownfield high-throughput settlement & GPU compute ledger
	ledgerDDL := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS `+"`%s`"+`.`+"`settlement_ledger`"+` (
			settled_at DateTime64(3),
			account_tier LowCardinality(String),
			clearing_rail LowCardinality(String),
			settlement_status LowCardinality(String),
			workload_account LowCardinality(String),
			tx_id String,
			trace_id String,
			operator_handle String,
			amount_usd Float64,
			latency_ms Float64,
			attempt UInt8,
			context JSON,
			labels Map(LowCardinality(String), String)
		) ENGINE = MergeTree
		PARTITION BY toYYYYMMDD(settled_at)
		ORDER BY (account_tier, toStartOfHour(settled_at), clearing_rail)
		SETTINGS index_granularity = 512
	`, dbName)
	if err := conn.ExecDDL(ctx, ledgerDDL); err != nil {
		return nil, fmt.Errorf("create settlement_ledger: %w", err)
	}

	// 2. Systems runtime logs (Native ClickHouse 25.12 JSON + Map resource attributes)
	logsDDL := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS `+"`%s`"+`.`+"`runtime_logs`"+` (
			ts DateTime64(3),
			service LowCardinality(String),
			level LowCardinality(String),
			message String,
			trace_id String,
			span_id String,
			resource Map(LowCardinality(String), String),
			attrs JSON
		) ENGINE = MergeTree
		PARTITION BY toYYYYMMDD(ts)
		ORDER BY (service, ts)
		SETTINGS index_granularity = 512
	`, dbName)
	if err := conn.ExecDDL(ctx, logsDDL); err != nil {
		return nil, fmt.Errorf("create runtime_logs: %w", err)
	}

	// 3. Distributed RPC & Autonomous SRE Agent Spans
	spansDDL := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS `+"`%s`"+`.`+"`distributed_spans`"+` (
			start_time DateTime64(3),
			trace_id String,
			span_id String,
			parent_span_id String,
			service LowCardinality(String),
			operation LowCardinality(String),
			duration_ns UInt64,
			duration_ms Float64,
			status LowCardinality(String),
			resource Map(LowCardinality(String), String),
			span_attrs Map(LowCardinality(String), String)
		) ENGINE = MergeTree
		PARTITION BY toYYYYMMDD(start_time)
		ORDER BY (service, start_time, trace_id)
		SETTINGS index_granularity = 512
	`, dbName)
	if err := conn.ExecDDL(ctx, spansDDL); err != nil {
		return nil, fmt.Errorf("create distributed_spans: %w", err)
	}

	existingRows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
		SQL:    fmt.Sprintf("SELECT toUInt64(count()) AS cnt, toUnixTimestamp64Milli(max(settled_at)) AS max_ms FROM `%s`.`settlement_ledger`", dbName),
		Limits: storage.DefaultExecutionLimits(false),
	})
	existingCnt := uint64(0)
	isStale := false
	if err == nil && len(existingRows) > 0 {
		if v, ok := existingRows[0]["cnt"].(uint64); ok {
			existingCnt = v
		}
		if maxMs, ok := existingRows[0]["max_ms"].(int64); ok && existingCnt > 0 {
			if time.Since(time.UnixMilli(maxMs)) > 30*time.Minute {
				isStale = true
			}
		}
	}

	sum := &Summary{Database: dbName}
	if existingCnt == 0 || isStale {
		if isStale {
			_ = conn.ExecDDL(ctx, fmt.Sprintf("TRUNCATE TABLE IF EXISTS `%s`.`settlement_ledger`", dbName))
			_ = conn.ExecDDL(ctx, fmt.Sprintf("TRUNCATE TABLE IF EXISTS `%s`.`runtime_logs`", dbName))
			_ = conn.ExecDDL(ctx, fmt.Sprintf("TRUNCATE TABLE IF EXISTS `%s`.`distributed_spans`", dbName))
		}
		if err := populateMeridianTelemetry(ctx, conn, dbName, sum); err != nil {
			return nil, err
		}
	} else {
		sum.LedgerEvents = int(existingCnt)
		if lRows, _, lErr := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
			SQL:    fmt.Sprintf("SELECT toUInt64(count()) AS cnt FROM `%s`.`runtime_logs`", dbName),
			Limits: storage.DefaultExecutionLimits(false),
		}); lErr == nil && len(lRows) > 0 {
			if v, ok := lRows[0]["cnt"].(uint64); ok {
				sum.RuntimeLogs = int(v)
			}
		}
		if sRows, _, sErr := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
			SQL:    fmt.Sprintf("SELECT toUInt64(count()) AS cnt FROM `%s`.`distributed_spans`", dbName),
			Limits: storage.DefaultExecutionLimits(false),
		}); sErr == nil && len(sRows) > 0 {
			if v, ok := sRows[0]["cnt"].(uint64); ok {
				sum.DistributedSpans = int(v)
			}
		}
	}

	tables, err := conn.IntrospectCatalog(ctx, dbName)
	if err != nil {
		return nil, fmt.Errorf("introspect seeded tables: %w", err)
	}
	sysTables, _ := conn.IntrospectCatalog(ctx, "system")
	for _, st := range sysTables {
		if st.Name == "query_log" {
			tables = append(tables, st)
			break
		}
	}

	for _, tbl := range tables {
		if tbl.Database == dbName || (tbl.Database == "system" && tbl.Name == "query_log") {
			lens := presets.DetectLens(connID, tbl)
			switch tbl.Name {
			case "settlement_ledger":
				lens.Name = "settlement_ledger"
				lens.Description = "Meridian clearing & H200 compute settlement wide-events ordered by (account_tier, toStartOfHour(settled_at), clearing_rail)."
				lens.Fields.Service = "clearing_rail"
				lens.Fields.Severity = "settlement_status"
				lens.Fields.Body = "workload_account"
				lens.Fields.TraceID = "trace_id"
				lens.Fields.DurationMs = "latency_ms"
				lens.Fields.CostUSD = "amount_usd"
				lens.DefaultQuery = "settlement_ledger\n| where account_tier == \"principal\"\n| sort by settled_at desc\n| limit 250"
			case "runtime_logs":
				lens.Name = "runtime_logs"
				lens.Description = "Systems-grade structured logs across ingress, Raft quorum, io_uring rail connectors, and arbiter agents."
				lens.Kind = semantic.SignalLogs
				lens.DefaultQuery = "runtime_logs\n| where service in (\"rail-gateway\", \"ledger-sequencer\", \"arbiter-agent\")\n| sort by ts desc\n| limit 250"
			case "distributed_spans":
				lens.Name = "distributed_spans"
				lens.Description = "End-to-end RPC call graphs paired with autonomous SRE arbiter LLM reasoning & failover tool invocations."
				lens.Kind = semantic.SignalAITraces
				lens.Fields.Body = "operation"
				lens.Fields.Severity = "status"
				lens.DefaultQuery = "distributed_spans\n| where parent_span_id == \"\"\n| sort by start_time desc\n| limit 200"
			case "query_log":
				lens.Name = "system.query_log"
				lens.Description = "ClickHouse internal query execution telemetry, read_bytes, memory footprint, and granule scan ratios."
			}
			if err := store.UpsertLens(ctx, lens); err != nil {
				return nil, fmt.Errorf("upsert lens %s: %w", lens.ID, err)
			}
			sum.LensesCreated++
		}
	}

	seedSavedViews(ctx, connID, dbName, store)
	return sum, nil
}

func populateMeridianTelemetry(ctx context.Context, conn storage.WritableEngineConn, dbName string, sum *Summary) error {
	rng := rand.New(rand.NewSource(4092026))
	now := time.Now().UTC()
	windowStart := now.Add(-6 * time.Hour)
	incidentStart := now.Add(-75 * time.Minute)
	incidentEnd := now.Add(-12 * time.Minute)

	tiers := []string{"principal", "principal", "committed", "committed", "burst", "sandbox"}
	rails := []string{"fednow-iso20022", "sepa-instant-v2", "stripe-treasury-legacy", "usdc-l2-sequencer"}
	pops := []string{"iad-us-1", "fra-de-1", "tyo-hnd-2", "pdx-us-2"}
	accounts := []string{
		"cursor-fast-apply", "anthropic-batch", "figma-crdt-sync", "linear-realtime",
		"midjourney-v7-pool", "oxide-rack-sim", "modal-coldstart", "planetscale-branch",
	}
	gpus := []string{"H200-SXM", "B200-NVL72", "H100-PCIe", "MI325X"}
	shas := []string{"a81e04c", "c39d210", "9f4c1a2"}
	services := []string{"anycast-ingress", "ledger-sequencer", "quorum-raft", "rail-gateway", "gpu-meter", "arbiter-agent"}
	models := []string{"claude-sonnet-4-5", "o3-mini", "gemini-2.5-pro"}

	const numTraces = 500
	type traceAnchor struct {
		traceID    string
		rootSpanID string
		railSpanID string
		ts         time.Time
		tier       string
		rail       string
		pop        string
		account    string
		sha        string
		gpu        string
		isFault    bool
		latencyMs  float64
		amountUSD  float64
	}

	anchors := make([]traceAnchor, 0, numTraces)
	var spanRows [][]any
	var logRows [][]any

	for i := 0; i < numTraces; i++ {
		frac := float64(i) / float64(numTraces)
		ts := windowStart.Add(time.Duration(frac * float64(6*time.Hour)))
		inIncident := ts.After(incidentStart) && ts.Before(incidentEnd)

		tier := tiers[rng.Intn(len(tiers))]
		rail := rails[rng.Intn(len(rails))]
		pop := pops[rng.Intn(len(pops))]
		account := accounts[rng.Intn(len(accounts))]
		gpu := gpus[rng.Intn(len(gpus))]
		sha := shas[rng.Intn(2)] // clean releases by default

		isFault := false
		if inIncident && rng.Float64() < 0.62 {
			isFault = true
			tier = "principal"
			rail = "stripe-treasury-legacy"
			pop = "iad-us-1"
			sha = "9f4c1a2"
		} else if rail == "stripe-treasury-legacy" && pop == "iad-us-1" && rng.Float64() < 0.22 {
			isFault = true
			sha = "9f4c1a2"
		}

		totalMs := 36.0 + rng.Float64()*68.0
		if isFault {
			totalMs = 940.0 + rng.Float64()*1420.0
		}
		amountUSD := 120.0 + rng.Float64()*950.0
		if tier == "principal" {
			amountUSD = 1800.0 + rng.Float64()*14500.0
		}

		tID := fmt.Sprintf("%016x%016x", uint64(ts.UnixNano()), uint64(0x409000+i))
		sIng := fmt.Sprintf("%016x", uint64(0xc10000+i*10+1))
		sSeq := fmt.Sprintf("%016x", uint64(0xc10000+i*10+2))
		sRaft := fmt.Sprintf("%016x", uint64(0xc10000+i*10+3))
		sGpu := fmt.Sprintf("%016x", uint64(0xc10000+i*10+4))
		sRail := fmt.Sprintf("%016x", uint64(0xc10000+i*10+5))
		sArb := fmt.Sprintf("%016x", uint64(0xc10000+i*10+6))
		sLLM := fmt.Sprintf("%016x", uint64(0xc10000+i*10+7))
		sTool := fmt.Sprintf("%016x", uint64(0xc10000+i*10+8))

		anchors = append(anchors, traceAnchor{
			traceID:    tID,
			rootSpanID: sIng,
			railSpanID: sRail,
			ts:         ts,
			tier:       tier,
			rail:       rail,
			pop:        pop,
			account:    account,
			sha:        sha,
			gpu:        gpu,
			isFault:    isFault,
			latencyMs:  totalMs,
			amountUSD:  amountUSD,
		})

		rootStatus := "OK"
		if isFault {
			rootStatus = "ERROR"
		}

		resIng := map[string]string{"service.name": "anycast-ingress", "pop": pop, "release.sha": sha}
		resSeq := map[string]string{"service.name": "ledger-sequencer", "pop": pop, "release.sha": sha}
		resRail := map[string]string{"service.name": "rail-gateway", "pop": pop, "release.sha": sha}

		// 1. Anycast Edge Ingress
		spanRows = append(spanRows, []any{
			ts, tID, sIng, "", "anycast-ingress", "POST /v2/settlement/commit",
			uint64(totalMs * 1e6), totalMs, rootStatus, resIng,
			map[string]string{"http.method": "POST", "account.id": account, "account.tier": tier, "pop": pop},
		})

		// 2. Ledger Sequencer
		seqMs := totalMs * 0.95
		spanRows = append(spanRows, []any{
			ts.Add(2 * time.Millisecond), tID, sSeq, sIng, "ledger-sequencer", "Sequencer::CommitBatch",
			uint64(seqMs * 1e6), seqMs, rootStatus, resSeq,
			map[string]string{"clearing.rail": rail, "amount.usd": fmt.Sprintf("%.2f", amountUSD), "gpu.arch": gpu},
		})

		// 3. Raft Quorum Commit
		raftMs := 4.2 + rng.Float64()*6.5
		spanRows = append(spanRows, []any{
			ts.Add(4 * time.Millisecond), tID, sRaft, sSeq, "quorum-raft", "Raft::AppendEntries (5/5 voters)",
			uint64(raftMs * 1e6), raftMs, "OK",
			map[string]string{"service.name": "quorum-raft", "pop": pop},
			map[string]string{"raft.term": "892", "quorum.ack": "5/5", "wal.fsync_ms": "1.3"},
		})

		// 4. GPU Token Usage Verification (ClickHouse local read)
		gpuMs := 6.8 + rng.Float64()*9.0
		spanRows = append(spanRows, []any{
			ts.Add(11 * time.Millisecond), tID, sGpu, sSeq, "gpu-meter", "ClickHouse::VerifyComputeSlice",
			uint64(gpuMs * 1e6), gpuMs, "OK",
			map[string]string{"service.name": "gpu-meter", "pop": pop},
			map[string]string{"db.system": "clickhouse", "gpu.arch": gpu, "Workload": account},
		})

		// 5. External Clearing Rail Wire Connector
		railStart := ts.Add(21 * time.Millisecond)
		railMs := totalMs * 0.56
		if !isFault {
			railMs = 14.0 + rng.Float64()*24.0
		}
		railStatus := "OK"
		wireCode := "200"
		tlsResumed := "true"
		if isFault {
			railStatus = "ERROR"
			wireCode = "504"
			tlsResumed = "false"
		}
		spanRows = append(spanRows, []any{
			railStart, tID, sRail, sSeq, "rail-gateway", "Wire::Settle (" + rail + ")",
			uint64(railMs * 1e6), railMs, railStatus, resRail,
			map[string]string{
				"clearing.rail": rail,
				"http.status":   wireCode,
				"tls.resumed":   tlsResumed,
				"socket.engine": "io_uring",
				"release.sha":   sha,
			},
		})

		// 6. Autonomous SRE Arbiter Agent Trajectory (wakes on rail timeout or principal audit)
		if isFault || (tier == "principal" && i%4 == 0) {
			model := models[i%len(models)]
			inTok := 1640 + rng.Intn(980)
			outTok := 190 + rng.Intn(260)
			arbStart := railStart.Add(time.Duration(railMs*0.78) * time.Millisecond)
			arbMs := totalMs * 0.35
			if !isFault {
				arbMs = 74.0 + rng.Float64()*42.0
			}
			resArb := map[string]string{"service.name": "arbiter-agent", "pop": pop, "release.sha": sha}

			spanRows = append(spanRows, []any{
				arbStart, tID, sArb, sSeq, "arbiter-agent", "Arbiter::EvaluateRailHealth",
				uint64(arbMs * 1e6), arbMs, "OK", resArb,
				map[string]string{
					"gen_ai.agent.name": "sre-rail-arbiter",
					"trigger":           map[bool]string{true: "tls_ticket_exhaustion_504", false: "quorum_drift_audit"}[isFault],
				},
			})

			llmMs := arbMs * 0.68
			spanRows = append(spanRows, []any{
				arbStart.Add(3 * time.Millisecond), tID, sLLM, sArb, "arbiter-agent", "gen_ai.chat " + model,
				uint64(llmMs * 1e6), llmMs, "OK", resArb,
				map[string]string{
					"gen_ai.request.model":       model,
					"gen_ai.usage.input_tokens":  fmt.Sprintf("%d", inTok),
					"gen_ai.usage.output_tokens": fmt.Sprintf("%d", outTok),
					"gen_ai.reasoning.summary":   map[bool]string{true: "iad-us-1 TLS resumption 0% on sha 9f4c1a2; shift traffic to fednow-iso20022", false: "rail p99 nominal within 120ms SLO"}[isFault],
				},
			})

			toolMs := arbMs * 0.24
			toolName := map[bool]string{true: "shift_clearing_weight", false: "record_slo_attestation"}[isFault]
			spanRows = append(spanRows, []any{
				arbStart.Add(time.Duration(llmMs+5) * time.Millisecond), tID, sTool, sArb, "arbiter-agent", "gen_ai.tool " + toolName,
				uint64(toolMs * 1e6), toolMs, "OK", resArb,
				map[string]string{
					"gen_ai.tool.name": toolName,
					"source.rail":      rail,
					"target.rail":      "fednow-iso20022",
				},
			})

			logRows = append(logRows, []any{
				arbStart.Add(time.Duration(llmMs) * time.Millisecond),
				"arbiter-agent",
				map[bool]string{true: "WARN", false: "INFO"}[isFault],
				fmt.Sprintf("arbiter(%s, %d/%d tok): %s=%s in %s -> tool=%s",
					model, inTok, outTok, rail, wireCode, pop, toolName),
				tID, sLLM, resArb,
				fmt.Sprintf(`{"gen_ai":{"model":%q,"input_tokens":%d,"output_tokens":%d},"pop":%q,"rail":%q}`, model, inTok, outTok, pop, rail),
			})
		}

		if isFault {
			logRows = append(logRows, []any{
				railStart.Add(time.Duration(railMs) * time.Millisecond),
				"rail-gateway", "ERROR",
				fmt.Sprintf("io_uring sqe ring saturated (inflight=4096/4096) awaiting TLS 1.3 Finished from %s:443 in %s (%.0fms, account=%s, sha=%s)",
					rail, pop, railMs, account, sha),
				tID, sRail, resRail,
				fmt.Sprintf(`{"http":{"status_code":504},"tls":{"resumed":false,"handshake_ms":%.1f},"pop":%q,"rail":%q,"sha":%q}`, railMs*0.82, pop, rail, sha),
			})
		} else {
			logRows = append(logRows, []any{
				railStart.Add(time.Duration(railMs) * time.Millisecond),
				"ledger-sequencer", "INFO",
				fmt.Sprintf("batch committed on %s (%s) for %s in %.1fms ($%.2f, raft_term=892)",
					rail, pop, account, totalMs, amountUSD),
				tID, sSeq, resSeq,
				fmt.Sprintf(`{"http":{"status_code":200},"tls":{"resumed":true},"pop":%q,"rail":%q,"sha":%q}`, pop, rail, sha),
			})
		}
	}

	// 2. Populate 24,000 rows in settlement_ledger
	const totalLedgerRows = 24000
	ledgerBatch := make([][]any, 0, 4000)
	flushLedger := func() error {
		if len(ledgerBatch) == 0 {
			return nil
		}
		err := conn.InsertRows(
			ctx,
			fmt.Sprintf("`%s`.`settlement_ledger`", dbName),
			[]string{
				"settled_at", "account_tier", "clearing_rail", "settlement_status", "workload_account",
				"tx_id", "trace_id", "operator_handle", "amount_usd", "latency_ms", "attempt", "context", "labels",
			},
			ledgerBatch,
		)
		ledgerBatch = ledgerBatch[:0]
		return err
	}

	for i := 0; i < totalLedgerRows; i++ {
		var ts time.Time
		var tier, rail, pop, account, sha, gpu, status, traceID string
		var latencyMs, amountUSD float64
		var attempt uint8
		var tlsResumed bool

		if i < len(anchors) {
			a := anchors[i]
			ts = a.ts
			tier = a.tier
			rail = a.rail
			pop = a.pop
			account = a.account
			sha = a.sha
			gpu = a.gpu
			traceID = a.traceID
			latencyMs = a.latencyMs
			amountUSD = a.amountUSD
			tlsResumed = !a.isFault
			if a.isFault {
				status = "rail_timeout"
				attempt = uint8(2 + rng.Intn(3))
			} else {
				status = "settled"
				attempt = 1
			}
		} else {
			frac := float64(i-len(anchors)) / float64(totalLedgerRows-len(anchors))
			ts = windowStart.Add(time.Duration(frac*float64(6*time.Hour)) + time.Duration(rng.Intn(3000))*time.Millisecond)
			if ts.After(now) {
				ts = now.Add(-time.Duration(rng.Intn(45)) * time.Second)
			}
			inIncident := ts.After(incidentStart) && ts.Before(incidentEnd)

			tier = tiers[rng.Intn(len(tiers))]
			rail = rails[rng.Intn(len(rails))]
			pop = pops[rng.Intn(len(pops))]
			account = accounts[rng.Intn(len(accounts))]
			gpu = gpus[rng.Intn(len(gpus))]
			sha = shas[rng.Intn(2)]

			isFault := false
			if inIncident && rng.Float64() < 0.38 {
				isFault = true
				tier = "principal"
				rail = "stripe-treasury-legacy"
				pop = "iad-us-1"
				sha = "9f4c1a2"
			} else if rng.Float64() < 0.018 {
				isFault = true
			}

			amountUSD = 95.0 + rng.Float64()*820.0
			if tier == "principal" {
				amountUSD = 1400.0 + rng.Float64()*12800.0
			}

			if isFault {
				latencyMs = 910.0 + rng.Float64()*1480.0
				tlsResumed = false
				if rng.Float64() < 0.84 {
					status = "rail_timeout"
				} else {
					status = "quorum_reject"
				}
				attempt = uint8(2 + rng.Intn(3))
			} else {
				latencyMs = 34.0 + rng.Float64()*76.0
				tlsResumed = true
				status = "settled"
				attempt = 1
			}
			traceID = anchors[i%len(anchors)].traceID
		}

		ctxMap := map[string]any{
			"pop": pop,
			"tls": map[string]any{
				"cipher":  "TLS_AES_256_GCM_SHA384",
				"resumed": tlsResumed,
			},
			"compute": map[string]any{
				"gpu":      gpu,
				"tokens_k": 32 + rng.Intn(240),
			},
			"quorum_nodes": 5,
		}
		ctxBytes, _ := json.Marshal(ctxMap)

		routePolicy := "adaptive-hedged"
		if sha == "9f4c1a2" {
			routePolicy = "pinned-legacy"
		}

		ledgerBatch = append(ledgerBatch, []any{
			ts,
			tier,
			rail,
			status,
			account,
			fmt.Sprintf("tx_01J%07d", i+100000),
			traceID,
			fmt.Sprintf("sre-%s@meridian.internal", pop[:3]),
			float64(int(amountUSD*100)) / 100,
			float64(int(latencyMs*10)) / 10,
			attempt,
			string(ctxBytes),
			map[string]string{
				"release.sha":   sha,
				"route.policy":  routePolicy,
				"socket.engine": "io_uring",
			},
		})
		sum.LedgerEvents++

		if len(ledgerBatch) >= 4000 {
			if err := flushLedger(); err != nil {
				return err
			}
		}
	}
	if err := flushLedger(); err != nil {
		return err
	}

	// 3. Populate 18,000 realistic systems runtime_logs
	normalTemplates := []string{
		"wal segment 0x0041%02x sealed & fsynced in 1.2ms (crc32c=ok, entries=16384)",
		"raft heartbeat quorum healthy on %s (term=892, peer_rtt_p99=1.8ms)",
		"credit reservation locked for workload=%s (gpu_pool=H200-SXM, slice_ms=250)",
		"iso20022 pacs.008 frame acknowledged via %s in 18ms (tls_ticket=reused)",
	}
	const targetLogs = 18000
	for len(logRows) < targetLogs {
		idx := len(logRows)
		frac := float64(idx) / float64(targetLogs)
		ts := windowStart.Add(time.Duration(frac * float64(6*time.Hour)))
		if ts.After(now) {
			ts = now.Add(-time.Duration(rng.Intn(90)) * time.Second)
		}
		inIncident := ts.After(incidentStart) && ts.Before(incidentEnd)

		svc := services[rng.Intn(len(services))]
		pop := pops[rng.Intn(len(pops))]
		rail := rails[rng.Intn(len(rails))]
		account := accounts[rng.Intn(len(accounts))]
		lvl := "INFO"
		httpCode := 200
		sha := "a81e04c"

		tmpl := normalTemplates[idx%len(normalTemplates)]
		var msg string
		switch idx % len(normalTemplates) {
		case 0:
			msg = fmt.Sprintf(tmpl, idx%255)
		case 1:
			msg = fmt.Sprintf(tmpl, pop)
		case 2:
			msg = fmt.Sprintf(tmpl, account)
		default:
			msg = fmt.Sprintf(tmpl, rail)
		}

		if inIncident && rng.Float64() < 0.32 {
			svc = "rail-gateway"
			pop = "iad-us-1"
			rail = "stripe-treasury-legacy"
			lvl = "ERROR"
			httpCode = 504
			sha = "9f4c1a2"
			msg = "io_uring sqe ring saturated (inflight=4096/4096) awaiting upstream TLS 1.3 Finished from stripe-treasury-legacy:443 [tls.resumed=false, sha=9f4c1a2]"
		} else if rng.Float64() < 0.045 {
			lvl = "WARN"
			httpCode = 429
			msg = fmt.Sprintf("adaptive backpressure engaged on %s (%s): queue_depth=780/1024", svc, pop)
		}

		anch := anchors[idx%len(anchors)]
		logRows = append(logRows, []any{
			ts,
			svc,
			lvl,
			msg,
			anch.traceID,
			anch.railSpanID,
			map[string]string{"service.name": svc, "pop": pop, "release.sha": sha},
			fmt.Sprintf(`{"http":{"status_code":%d},"pop":%q,"rail":%q,"ring_worker":%d}`, httpCode, pop, rail, idx%16),
		})
	}

	for start := 0; start < len(spanRows); start += 3000 {
		end := start + 3000
		if end > len(spanRows) {
			end = len(spanRows)
		}
		if err := conn.InsertRows(
			ctx,
			fmt.Sprintf("`%s`.`distributed_spans`", dbName),
			[]string{"start_time", "trace_id", "span_id", "parent_span_id", "service", "operation", "duration_ns", "duration_ms", "status", "resource", "span_attrs"},
			spanRows[start:end],
		); err != nil {
			return err
		}
	}
	sum.DistributedSpans = len(spanRows)

	for start := 0; start < len(logRows); start += 4000 {
		end := start + 4000
		if end > len(logRows) {
			end = len(logRows)
		}
		if err := conn.InsertRows(
			ctx,
			fmt.Sprintf("`%s`.`runtime_logs`", dbName),
			[]string{"ts", "service", "level", "message", "trace_id", "span_id", "resource", "attrs"},
			logRows[start:end],
		); err != nil {
			return err
		}
	}
	sum.RuntimeLogs = len(logRows)

	return nil
}

func seedSavedViews(ctx context.Context, connID, dbName string, store controlstore.ControlStore) {
	slugDB := strings.ReplaceAll(dbName, "_", "-")
	ledgerLensID := fmt.Sprintf("%s-%s-settlement-ledger", connID, slugDB)
	logsLensID := fmt.Sprintf("%s-%s-runtime-logs", connID, slugDB)
	spansLensID := fmt.Sprintf("%s-%s-distributed-spans", connID, slugDB)

	views := []controlstore.SavedView{
		{
			ID:          "view-incident-409-pk-optimal",
			DatasetID:   ledgerLensID,
			Name:        "Incident #409 — Virginia Rail Timeouts (PK Hit)",
			Description: "Prunes granules via leading ORDER BY key (account_tier) + native JSON context.pop.",
			QueryMode:   "piped",
			QueryText:   "settlement_ledger\n| where account_tier == \"principal\" and settlement_status == \"rail_timeout\"\n| where context.pop == \"iad-us-1\"\n| sort by amount_usd desc\n| limit 200",
			TimeRange:   "6h",
		},
		{
			ID:          "view-unindexed-granule-scan",
			DatasetID:   ledgerLensID,
			Name:        "Off-Key Tail Latency Scan (Granule Guardrail Demo)",
			Description: "Filters latency_ms >= 950 without leading account_tier key — triggers EXPLAIN guardrail fix.",
			QueryMode:   "piped",
			QueryText:   "settlement_ledger\n| where latency_ms >= 950\n| sort by latency_ms desc\n| limit 150",
			TimeRange:   "6h",
		},
		{
			ID:          "view-exposure-by-rail",
			DatasetID:   ledgerLensID,
			Name:        "Dollar Exposure & p99 Latency by Clearing Rail",
			Description: "Vectorized quantileTDigest(0.99) & USD exposure rollup across settlement rails.",
			QueryMode:   "piped",
			QueryText:   "settlement_ledger\n| where account_tier == \"principal\"\n| summarize txns = count(), p99_ms = p99(latency_ms), volume_usd = sum(amount_usd) by clearing_rail, settlement_status\n| sort by volume_usd desc",
			TimeRange:   "6h",
		},
		{
			ID:          "view-iouring-saturation-logs",
			DatasetID:   logsLensID,
			Name:        "io_uring TLS 504 Saturation Logs",
			Description: "Native JSON subcolumn filter on attrs.http.status_code >= 500.",
			QueryMode:   "piped",
			QueryText:   "runtime_logs\n| where service == \"rail-gateway\" and level == \"ERROR\"\n| where attrs.http.status_code >= 500\n| sort by ts desc\n| limit 200",
			TimeRange:   "6h",
		},
		{
			ID:          "view-arbiter-agent-trajectories",
			DatasetID:   spansLensID,
			Name:        "Autonomous SRE Arbiter LLM & Failover Spans",
			Description: "Inspects Claude/o3 arbiter reasoning & shift_clearing_weight tool calls.",
			QueryMode:   "piped",
			QueryText:   "distributed_spans\n| where service == \"arbiter-agent\"\n| sort by duration_ms desc\n| limit 200",
			TimeRange:   "6h",
		},
	}

	for _, v := range views {
		_ = store.UpsertSavedView(ctx, v)
	}
}

// MaintainSandboxFreshness runs periodically in `granule dev` mode: if the machine slept
// overnight (>30m stale), it refreshes the 6h incident window; otherwise it emits a lightweight
// live telemetry tick so 15m and 1h views stay continuously alive.
func MaintainSandboxFreshness(
	ctx context.Context,
	connID string,
	conn storage.WritableEngineConn,
	store controlstore.ControlStore,
	dbName string,
) {
	rows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
		SQL:    fmt.Sprintf("SELECT toUInt64(count()) AS cnt, toUnixTimestamp64Milli(max(settled_at)) AS max_ms FROM `%s`.`settlement_ledger`", dbName),
		Limits: storage.DefaultExecutionLimits(false),
	})
	if err != nil || len(rows) == 0 {
		return
	}
	cnt, _ := rows[0]["cnt"].(uint64)
	maxMs, _ := rows[0]["max_ms"].(int64)
	if cnt == 0 || time.Since(time.UnixMilli(maxMs)) > 30*time.Minute {
		_, _ = EnsureDemoWorkspace(ctx, connID, conn, store, dbName, false)
		return
	}

	// Emit a small live heartbeat tick (2 ledger events + 2 logs + 2 spans) at now()
	now := time.Now().UTC()
	rng := rand.New(rand.NewSource(now.UnixNano()))
	accounts := []string{"cursor-fast-apply", "anthropic-batch", "linear-realtime", "figma-crdt-sync"}
	rails := []string{"fednow-iso20022", "sepa-instant-v2", "usdc-l2-sequencer"}
	pops := []string{"iad-us-1", "fra-de-1", "tyo-hnd-2"}

	acct := accounts[rng.Intn(len(accounts))]
	rail := rails[rng.Intn(len(rails))]
	pop := pops[rng.Intn(len(pops))]
	lat := 38.0 + float64(rng.Intn(450))/10.0
	usd := 1250.0 + float64(rng.Intn(6400))
	tID := fmt.Sprintf("%016x%016x", uint64(now.UnixNano()), uint64(rng.Uint32()))
	sRoot := fmt.Sprintf("%016x", uint64(rng.Uint64()))
	sChild := fmt.Sprintf("%016x", uint64(rng.Uint64()))

	_ = conn.InsertRows(
		ctx,
		fmt.Sprintf("`%s`.`settlement_ledger`", dbName),
		[]string{"settled_at", "account_tier", "clearing_rail", "settlement_status", "workload_account", "tx_id", "trace_id", "operator_handle", "amount_usd", "latency_ms", "attempt", "context", "labels"},
		[][]any{{
			now, "principal", rail, "settled", acct,
			fmt.Sprintf("tx_hb_%x", uint32(now.Unix())), tID, "sre-auto@meridian.internal", usd, lat, uint8(1),
			fmt.Sprintf(`{"pop":%q,"tls":{"cipher":"TLS_AES_256_GCM_SHA384","resumed":true},"compute":{"gpu":"H200-SXM","tokens_k":112},"quorum_nodes":5}`, pop),
			map[string]string{"release.sha": "a81e04c", "route.policy": "adaptive-hedged", "socket.engine": "io_uring"},
		}},
	)
	_ = conn.InsertRows(
		ctx,
		fmt.Sprintf("`%s`.`distributed_spans`", dbName),
		[]string{"start_time", "trace_id", "span_id", "parent_span_id", "service", "operation", "duration_ns", "duration_ms", "status", "resource", "span_attrs"},
		[][]any{
			{
				now.Add(-time.Duration(lat) * time.Millisecond), tID, sRoot, "", "anycast-ingress", "POST /v2/settlement/commit",
				uint64(lat * 1e6), lat, "OK",
				map[string]string{"service.name": "anycast-ingress", "pop": pop},
				map[string]string{"account.id": acct, "account.tier": "principal"},
			},
			{
				now.Add(-time.Duration(lat*0.7) * time.Millisecond), tID, sChild, sRoot, "rail-gateway", "Wire::Settle (" + rail + ")",
				uint64(lat * 0.65 * 1e6), lat * 0.65, "OK",
				map[string]string{"service.name": "rail-gateway", "pop": pop},
				map[string]string{"clearing.rail": rail, "http.status": "200", "tls.resumed": "true"},
			},
		},
	)
	_ = conn.InsertRows(
		ctx,
		fmt.Sprintf("`%s`.`runtime_logs`", dbName),
		[]string{"ts", "service", "level", "message", "trace_id", "span_id", "resource", "attrs"},
		[][]any{{
			now, "ledger-sequencer", "INFO",
			fmt.Sprintf("batch committed on %s (%s) for %s in %.1fms ($%.2f, raft_term=892)", rail, pop, acct, lat, usd),
			tID, sChild,
			map[string]string{"service.name": "ledger-sequencer", "pop": pop, "release.sha": "a81e04c"},
			fmt.Sprintf(`{"http":{"status_code":200},"tls":{"resumed":true},"pop":%q,"rail":%q}`, pop, rail),
		}},
	)
}
