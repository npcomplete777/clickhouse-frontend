package server

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/npcomplete777/clickhouse-frontend/internal/livetest"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"

	"github.com/npcomplete777/clickhouse-frontend/internal/controlstore/sqlite"
	"github.com/npcomplete777/clickhouse-frontend/internal/guardrail"
	"github.com/npcomplete777/clickhouse-frontend/internal/seed"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage/byoc"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage/localchdb"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
)

func TestLiveClickHouseEndToEndPipeline(t *testing.T) {
	store, err := sqlite.Open(":memory:", "test-secret")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer store.Close()

	localProv, _ := localchdb.NewProvider(t.TempDir())
	byocProv := byoc.NewProvider()

	chAddr := os.Getenv("GRANULE_CH_NATIVE")
	if chAddr == "" {
		chAddr = "127.0.0.1:19000"
		if c, dErr := net.DialTimeout("tcp", chAddr, 300*time.Millisecond); dErr == nil {
			_ = c.Close()
		} else {
			chAddr = "127.0.0.1:9000"
		}
	}

	ctx := context.Background()
	err = store.UpsertConnection(ctx, storage.ConnectionConfig{
		ID:        "default",
		Name:      "Meridian ClickHouse 25.12",
		Mode:      storage.ModeLocalChDB,
		Protocol:  "native",
		Endpoints: []string{chAddr},
		Database:  "meridian",
		Auth:      storage.AuthCredentials{Username: "default"},
		ReadOnly:  false,
	})
	if err != nil {
		t.Fatalf("upsert conn: %v", err)
	}

	srv := New(Config{
		Edition:       "oss",
		Version:       "0.1.0",
		Store:         store,
		PolicyMutator: plugin.NoopPolicyMutator{},
		AuthProvider:  plugin.HeaderSimAuthProvider{},
		DefaultConnID: "default",
		Providers: map[storage.DeploymentMode]storage.StorageProvider{
			storage.ModeLocalChDB:   localProv,
			storage.ModeBYOCCluster: byocProv,
		},
	})
	defer srv.Close()

	conn, _, err := srv.GetEngineConn(ctx, "default")
	if err != nil {
		livetest.Unavailable(t, "ClickHouse "+chAddr, err)
	}
	wConn := conn.(storage.WritableEngineConn)
	// Clean legacy demo DB if present
	_ = wConn.ExecDDL(ctx, "DROP DATABASE IF EXISTS meridian")
	if _, err := seed.EnsureDemoWorkspace(ctx, "default", wConn, store, "meridian", false); err != nil {
		t.Fatalf("ensure demo workspace: %v", err)
	}

	ts := httptest.NewServer(srv.Router())
	defer ts.Close()

	// 1. Pre-Flight Cost Guardrail: PK Hit (Optimal) vs PK Miss (Elevated)
	pkHitBody, _ := json.Marshal(map[string]any{
		"dataset_id": "default-meridian-settlement-ledger",
		"mode":       "piped",
		"query":      `settlement_ledger | where account_tier == "principal" and settlement_status == "rail_timeout" | limit 50`,
		"lookback":   "6h",
	})
	resp, err := http.Post(ts.URL+"/api/v1/query/preflight", "application/json", bytes.NewReader(pkHitBody))
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("preflight PK hit failed: status=%v err=%v", resp.StatusCode, err)
	}
	var hitRep guardrail.PreflightReport
	_ = json.NewDecoder(resp.Body).Decode(&hitRep)
	resp.Body.Close()

	if !hitRep.PrimaryKeyHit || hitRep.Risk != guardrail.RiskOptimal {
		t.Fatalf("expected Optimal PK hit, got risk=%s pkHit=%v alg=%s granules=%d/%d warnings=%v",
			hitRep.Risk, hitRep.PrimaryKeyHit, hitRep.SearchAlgorithm, hitRep.SelectedGranules, hitRep.TotalGranules, hitRep.Warnings)
	}
	if hitRep.SelectedGranules >= hitRep.TotalGranules {
		t.Fatalf("expected granule pruning when filtering account_tier=='principal', got %d/%d", hitRep.SelectedGranules, hitRep.TotalGranules)
	}
	t.Logf("PK HIT Preflight: risk=%s granules=%d/%d (%.1f%% pruned) estBytes=%d latency=%.2fms",
		hitRep.Risk, hitRep.SelectedGranules, hitRep.TotalGranules, hitRep.PruningRatioPct, hitRep.EstimatedBytesToRead, hitRep.ExplainLatencyMs)

	pkMissBody, _ := json.Marshal(map[string]any{
		"dataset_id": "default-meridian-settlement-ledger",
		"mode":       "piped",
		"query":      `settlement_ledger | where latency_ms >= 950 | limit 50`,
		"lookback":   "6h",
	})
	respMiss, err := http.Post(ts.URL+"/api/v1/query/preflight", "application/json", bytes.NewReader(pkMissBody))
	if err != nil || respMiss.StatusCode != 200 {
		t.Fatalf("preflight PK miss failed: %v", err)
	}
	var missRep guardrail.PreflightReport
	_ = json.NewDecoder(respMiss.Body).Decode(&missRep)
	respMiss.Body.Close()
	if missRep.Risk != guardrail.RiskElevated || missRep.SuggestedPipedPatch != "account_tier" {
		t.Fatalf("expected Elevated risk with account_tier fix suggestion, got risk=%s patch=%s warnings=%v",
			missRep.Risk, missRep.SuggestedPipedPatch, missRep.Warnings)
	}

	// 2. Apache Arrow IPC Binary Stream Execution
	execResp, err := http.Post(ts.URL+"/api/v1/query/execute", "application/json", bytes.NewReader(pkHitBody))
	if err != nil || execResp.StatusCode != 200 {
		t.Fatalf("arrow execute failed: status=%v err=%v", execResp.StatusCode, err)
	}
	if ct := execResp.Header.Get("Content-Type"); !strings.Contains(ct, "application/vnd.apache.arrow.stream") {
		t.Fatalf("unexpected content-type: %s", ct)
	}
	arrowReader, err := ipc.NewReader(execResp.Body)
	if err != nil {
		t.Fatalf("decode arrow IPC stream header: %v", err)
	}
	totalRows := int64(0)
	for arrowReader.Next() {
		rec := arrowReader.Record()
		totalRows += rec.NumRows()
	}
	execResp.Body.Close()
	if totalRows == 0 {
		t.Fatalf("expected >0 rail_timeout rows in Arrow IPC stream")
	}

	// 3. BubbleUp Differential Root-Cause Correlation
	bupBody, _ := json.Marshal(map[string]any{
		"dataset_id":        "default-meridian-settlement-ledger",
		"anomaly_predicate": `settlement_status == "rail_timeout"`,
		"lookback":          "6h",
	})
	bupResp, err := http.Post(ts.URL+"/api/v1/bubbleup", "application/json", bytes.NewReader(bupBody))
	if err != nil || bupResp.StatusCode != 200 {
		t.Fatalf("bubbleup failed: status=%v err=%v", bupResp.StatusCode, err)
	}
	var bupData struct {
		AnomalyRows uint64 `json:"anomaly_rows"`
		Dimensions  []struct {
			Field        string  `json:"field"`
			TopDivergent string  `json:"top_divergent"`
			MaxAbsDelta  float64 `json:"max_abs_delta"`
		} `json:"dimensions"`
	}
	_ = json.NewDecoder(bupResp.Body).Decode(&bupData)
	bupResp.Body.Close()
	if bupData.AnomalyRows == 0 || len(bupData.Dimensions) == 0 {
		t.Fatalf("expected bubbleup dimensions, got %+v", bupData)
	}
	t.Logf("BubbleUp #1 Root Cause: %s -> %s (delta=+%.1f%%)",
		bupData.Dimensions[0].Field, bupData.Dimensions[0].TopDivergent, bupData.Dimensions[0].MaxAbsDelta)

	// 4. Live OTLP Burst + Correlated Trace Waterfall (Spans + Logs + Ledger Row!)
	burstResp, err := http.Post(ts.URL+"/api/v1/otlp/test-burst", "application/json", nil)
	if err != nil || burstResp.StatusCode != 200 {
		t.Fatalf("otlp burst failed: status=%v err=%v", burstResp.StatusCode, err)
	}
	var burst struct {
		TraceID string `json:"trace_id"`
	}
	_ = json.NewDecoder(burstResp.Body).Decode(&burst)
	burstResp.Body.Close()

	time.Sleep(50 * time.Millisecond)
	traceResp, err := http.Get(ts.URL + "/api/v1/traces/" + burst.TraceID)
	if err != nil || traceResp.StatusCode != 200 {
		t.Fatalf("trace detail failed: status=%v err=%v", traceResp.StatusCode, err)
	}
	var traceDetail struct {
		Spans    []map[string]any `json:"spans"`
		Logs     []map[string]any `json:"correlated_logs"`
		Business []map[string]any `json:"business_events"`
	}
	_ = json.NewDecoder(traceResp.Body).Decode(&traceDetail)
	traceResp.Body.Close()
	if len(traceDetail.Spans) != 3 || len(traceDetail.Logs) != 2 || len(traceDetail.Business) != 1 {
		t.Fatalf("expected 3 spans, 2 logs, and 1 correlated ledger event, got spans=%d logs=%d biz=%d",
			len(traceDetail.Spans), len(traceDetail.Logs), len(traceDetail.Business))
	}

	// 5. Regression: Raw SQL `SELECT *` on native ClickHouse 25.12 JSON column must preserve full JSON payload (never "{}")
	rawSQLBody, _ := json.Marshal(map[string]any{
		"dataset_id": "default-meridian-settlement-ledger",
		"mode":       "sql",
		"query":      "SELECT settled_at, context, labels FROM meridian.settlement_ledger LIMIT 3",
	})
	rawResp, err := http.Post(ts.URL+"/api/v1/query/execute", "application/json", bytes.NewReader(rawSQLBody))
	if err != nil || rawResp.StatusCode != 200 {
		t.Fatalf("raw SQL arrow execute failed: status=%v err=%v", rawResp.StatusCode, err)
	}
	rawArrow, err := ipc.NewReader(rawResp.Body)
	if err != nil {
		t.Fatalf("decode raw SQL arrow header: %v", err)
	}
	foundPop := false
	for rawArrow.Next() {
		rec := rawArrow.Record()
		ctxCol := rec.Column(1).(*array.String)
		for i := 0; i < ctxCol.Len(); i++ {
			val := ctxCol.Value(i)
			if strings.Contains(val, `"pop"`) && strings.Contains(val, `"tls"`) {
				foundPop = true
			}
		}
	}
	rawResp.Body.Close()
	if !foundPop {
		t.Fatalf("raw SQL Arrow stream failed to preserve ClickHouse 25.12 native JSON column payload")
	}

	// 6. Regression: Multi-arg -If combinators & time-binned summarize + AST chip mutation + Cluster Vitals
	aggBody, _ := json.Marshal(map[string]any{
		"dataset_id": "default-meridian-settlement-ledger",
		"mode":       "piped",
		"query":      `settlement_ledger | where account_tier == "principal" | summarize timeouts = countIf(settlement_status == "rail_timeout"), timeout_usd = sumIf(amount_usd, settlement_status == "rail_timeout"), p99_ms = p99(latency_ms) by bin(settled_at, 15m)`,
		"lookback":   "6h",
	})
	aggResp, err := http.Post(ts.URL+"/api/v1/query/execute", "application/json", bytes.NewReader(aggBody))
	if err != nil || aggResp.StatusCode != 200 {
		t.Fatalf("summarize -If arrow execute failed: status=%v err=%v", aggResp.StatusCode, err)
	}
	aggReader, err := ipc.NewReader(aggResp.Body)
	if err != nil {
		t.Fatalf("decode summarize arrow header: %v", err)
	}
	aggRows := int64(0)
	for aggReader.Next() {
		aggRows += aggReader.Record().NumRows()
	}
	aggResp.Body.Close()
	if aggRows == 0 {
		t.Fatalf("expected >0 time-binned summarize rows")
	}

	mutBody, _ := json.Marshal(map[string]any{
		"query":          `runtime_logs | where service in ("rail-gateway", "arbiter-agent") and level == "ERROR" | limit 50`,
		"remove_chip_id": "chip-1",
	})
	mutResp, err := http.Post(ts.URL+"/api/v1/query/mutate", "application/json", bytes.NewReader(mutBody))
	if err != nil || mutResp.StatusCode != 200 {
		t.Fatalf("mutate query failed: %v", err)
	}
	var mutOut struct {
		Query string `json:"query"`
	}
	_ = json.NewDecoder(mutResp.Body).Decode(&mutOut)
	mutResp.Body.Close()
	if strings.Contains(mutOut.Query, "service in") || !strings.Contains(mutOut.Query, `level == "ERROR"`) {
		t.Fatalf("unexpected mutated query: %s", mutOut.Query)
	}

	finResp, err := http.Get(ts.URL + "/api/v1/finops/snapshot?database=meridian")
	if err != nil || finResp.StatusCode != 200 {
		t.Fatalf("finops snapshot failed: %v", err)
	}
	var finOut struct {
		Snapshot struct {
			Vitals struct {
				UptimeSeconds uint64 `json:"uptime_seconds"`
			} `json:"vitals"`
		} `json:"snapshot"`
	}
	_ = json.NewDecoder(finResp.Body).Decode(&finOut)
	finResp.Body.Close()
	if finOut.Snapshot.Vitals.UptimeSeconds == 0 {
		t.Fatalf("expected live cluster vitals uptime_seconds > 0")
	}

	// 7. Verify Vectorized Pattern Clustering & Zero-Collector Service Topology
	patBody, _ := json.Marshal(map[string]any{
		"dataset_id": "default-meridian-runtime-logs",
		"mode":       "piped",
		"query":      `runtime_logs | where level in ("ERROR", "WARN")`,
		"lookback":   "6h",
	})
	patResp, err := http.Post(ts.URL+"/api/v1/query/patterns", "application/json", bytes.NewReader(patBody))
	if err != nil || patResp.StatusCode != 200 {
		t.Fatalf("pattern clustering failed: status=%v err=%v", patResp.StatusCode, err)
	}
	var patOut struct {
		TotalEvents uint64 `json:"total_events"`
		Clusters    []struct {
			Signature    string   `json:"signature"`
			Count        uint64   `json:"count"`
			FilterAnchor string   `json:"filter_anchor"`
			Sparkline    []uint64 `json:"sparkline"`
		} `json:"clusters"`
	}
	_ = json.NewDecoder(patResp.Body).Decode(&patOut)
	patResp.Body.Close()
	if patOut.TotalEvents == 0 || len(patOut.Clusters) == 0 || len(patOut.Clusters[0].Sparkline) != 12 {
		t.Fatalf("unexpected pattern clustering output: %+v", patOut)
	}
	t.Logf("Top clustered log signature: %q (count=%d, anchor=%q)",
		patOut.Clusters[0].Signature, patOut.Clusters[0].Count, patOut.Clusters[0].FilterAnchor)

	topoResp, err := http.Get(ts.URL + "/api/v1/topology?lookback=6h")
	if err != nil || topoResp.StatusCode != 200 {
		t.Fatalf("service topology failed: status=%v err=%v", topoResp.StatusCode, err)
	}
	var topoOut struct {
		Nodes []map[string]any `json:"nodes"`
		Edges []map[string]any `json:"edges"`
	}
	_ = json.NewDecoder(topoResp.Body).Decode(&topoOut)
	topoResp.Body.Close()
	if len(topoOut.Nodes) < 4 || len(topoOut.Edges) < 3 {
		t.Fatalf("expected multi-service topology DAG, got nodes=%d edges=%d", len(topoOut.Nodes), len(topoOut.Edges))
	}
	t.Logf("Service topology inferred %d nodes and %d directed edges", len(topoOut.Nodes), len(topoOut.Edges))
}
