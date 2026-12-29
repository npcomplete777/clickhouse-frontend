package bubbleup_test

import (
	"context"
	"encoding/json"
	"github.com/npcomplete777/clickhouse-frontend/internal/livetest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/internal/bubbleup"
	"github.com/npcomplete777/clickhouse-frontend/internal/ql"
	"github.com/npcomplete777/clickhouse-frontend/internal/semantic/presets"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage/byoc"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

type seedManifest struct {
	WindowStartISO string            `json:"window_start_iso"`
	WindowEndISO   string            `json:"window_end_iso"`
	SpikeStartISO  string            `json:"spike_start_iso"`
	SpikeEndISO    string            `json:"spike_end_iso"`
	Counts         map[string]uint64 `json:"counts"`
}

func loadSeedManifest(t *testing.T) seedManifest {
	t.Helper()
	candidates := []string{
		filepath.Join("..", "..", "harness", ".seed_manifest.json"),
		filepath.Join("harness", ".seed_manifest.json"),
	}
	var raw []byte
	var err error
	for _, p := range candidates {
		raw, err = os.ReadFile(p)
		if err == nil {
			break
		}
	}
	if err != nil {
		livetest.Unavailable(t, "harness/.seed_manifest.json", err)
	}
	var m seedManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("parse .seed_manifest.json: %v", err)
	}
	return m
}

func openLiveClickHouse(t *testing.T) storage.EngineConn {
	t.Helper()
	prov := byoc.NewProvider()
	conn, err := prov.Open(context.Background(), storage.ConnectionConfig{
		ID:              "live-harness",
		Name:            "Live ClickHouse 25.12",
		Mode:            storage.ModeBYOCCluster,
		Protocol:        "native",
		Endpoints:       []string{"127.0.0.1:19000"},
		Database:        "otel",
		Auth:            storage.AuthCredentials{Username: "default"},
		InitialWakeWait: 3 * time.Second,
		ReadOnly:        true,
	})
	if err != nil {
		livetest.Unavailable(t, "ClickHouse 127.0.0.1:19000", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func findTableMeta(t *testing.T, ctx context.Context, conn storage.EngineConn, db, table string) storage.TablePhysicalMeta {
	t.Helper()
	tables, err := conn.IntrospectCatalog(ctx, db)
	if err != nil {
		t.Fatalf("introspect %s: %v", db, err)
	}
	for _, tbl := range tables {
		if tbl.Database == db && tbl.Name == table {
			return tbl
		}
	}
	t.Fatalf("table %s.%s not found in live ClickHouse catalog", db, table)
	return storage.TablePhysicalMeta{}
}

func TestLiveBubbleUpSpikeDiffAndPresetDetection(t *testing.T) {
	manifest := loadSeedManifest(t)
	conn := openLiveClickHouse(t)
	ctx := context.Background()

	windowStart, err := time.Parse(time.RFC3339, manifest.WindowStartISO)
	if err != nil {
		t.Fatalf("parse window_start_iso: %v", err)
	}
	windowEnd, err := time.Parse(time.RFC3339, manifest.WindowEndISO)
	if err != nil {
		t.Fatalf("parse window_end_iso: %v", err)
	}
	spikeStart, err := time.Parse(time.RFC3339, manifest.SpikeStartISO)
	if err != nil {
		t.Fatalf("parse spike_start_iso: %v", err)
	}
	spikeEnd, err := time.Parse(time.RFC3339, manifest.SpikeEndISO)
	if err != nil {
		t.Fatalf("parse spike_end_iso: %v", err)
	}

	// Verify DetectLens across all seeded ClickHouse schemas
	tracesPhys := findTableMeta(t, ctx, conn, "otel", "traces")
	logsPhys := findTableMeta(t, ctx, conn, "otel", "logs")
	metricsPhys := findTableMeta(t, ctx, conn, "otel", "metrics")
	agentPhys := findTableMeta(t, ctx, conn, "genai", "agent_runs")
	ordersPhys := findTableMeta(t, ctx, conn, "commerce", "orders_wide")

	tracesLens := presets.DetectLens("live-harness", tracesPhys)
	if tracesLens.Kind != semantic.SignalTraces || tracesLens.Name != "otel.traces" ||
		tracesLens.Fields.Timestamp != "timestamp" || tracesLens.Fields.Service != "service_name" ||
		tracesLens.Fields.Severity != "status_code" || tracesLens.Fields.Body != "span_name" ||
		tracesLens.Fields.TraceID != "trace_id" || tracesLens.Fields.TenantID != "tenant_id" {
		t.Fatalf("unexpected otel.traces lens: %+v", tracesLens)
	}

	logsLens := presets.DetectLens("live-harness", logsPhys)
	if logsLens.Kind != semantic.SignalLogs || logsLens.Name != "otel.logs" ||
		logsLens.Fields.Body != "body" || logsLens.Fields.Severity != "severity_text" || logsLens.Fields.TenantID != "tenant_id" {
		t.Fatalf("unexpected otel.logs lens: %+v", logsLens)
	}

	metricsLens := presets.DetectLens("live-harness", metricsPhys)
	if metricsLens.Kind != semantic.SignalMetrics || metricsLens.Name != "otel.metrics" ||
		metricsLens.Fields.MetricName != "metric_name" || metricsLens.Fields.MetricValue != "value" {
		t.Fatalf("unexpected otel.metrics lens: %+v", metricsLens)
	}

	agentLens := presets.DetectLens("live-harness", agentPhys)
	if agentLens.Kind != semantic.SignalAITraces || agentLens.Preset != "genai_agent_runs" ||
		agentLens.Name != "genai.agent_runs" || agentLens.Fields.Timestamp != "run_ts" ||
		agentLens.Fields.Service != "agent_name" || agentLens.Fields.Body != "model" ||
		agentLens.Fields.CostUSD != "cost_usd" || agentLens.Fields.DurationMs != "latency_ms" ||
		agentLens.Fields.TenantID != "tenant_id" {
		t.Fatalf("unexpected genai.agent_runs lens: %+v", agentLens)
	}

	ordersLens := presets.DetectLens("live-harness", ordersPhys)
	if ordersLens.Kind != semantic.SignalWideEvents || ordersLens.Name != "commerce.orders_wide" ||
		ordersLens.Fields.Timestamp != "order_ts" || ordersLens.Fields.Service != "payment_gateway" ||
		ordersLens.Fields.Severity != "checkout_status" || ordersLens.Fields.Body != "order_id" ||
		ordersLens.Fields.TraceID != "cart_trace_id" || ordersLens.Fields.CostUSD != "order_total_usd" ||
		ordersLens.Fields.RevenueCents != "order_total_cents" || ordersLens.Fields.TenantID != "tenant_id" ||
		len(ordersLens.Fields.JoinKeys) != 1 || ordersLens.Fields.JoinKeys[0] != "cart_trace_id" {
		t.Fatalf("unexpected commerce.orders_wide lens: %+v", ordersLens)
	}

	// Warm connection pool once before latency measurement
	_, _, _ = conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
		SQL:    "SELECT 1",
		Limits: storage.DefaultExecutionLimits(true),
	})

	// 1A. Time-Window Brush-to-Diff on otel.traces (450,000 rows across full window) with empty AnomalyPredicate
	t0 := time.Now()
	brushRes, err := bubbleup.Analyze(ctx, conn, &tracesLens, &tracesPhys, bubbleup.Request{
		DatasetID:  tracesLens.ID,
		StartTime:  windowStart,
		EndTime:    windowEnd,
		SpikeStart: spikeStart,
		SpikeEnd:   spikeEnd,
	})
	brushElapsed := time.Since(t0)
	if err != nil {
		t.Fatalf("Time-Window Brush-to-Diff failed: %v", err)
	}
	if len(brushRes.Dimensions) == 0 {
		t.Fatalf("expected non-empty dimensions on brushed spike window")
	}
	t.Logf("BubbleUp 450k Spans Brush-to-Diff (full 6h window): elapsed=%v (reported=%dms) anom=%d base=%d top=%s==%s (delta=+%.1f%%)",
		brushElapsed, brushRes.ElapsedMs, brushRes.AnomalyRows, brushRes.BaselineRows,
		brushRes.Dimensions[0].Field, brushRes.Dimensions[0].TopDivergent, brushRes.Dimensions[0].MaxAbsDelta)

	if brushRes.Dimensions[0].Field != "payment_gateway" || brushRes.Dimensions[0].TopDivergent != "stripe-eu-fallback" {
		t.Fatalf("expected #1 root cause payment_gateway == stripe-eu-fallback, got %s == %s (all: %+v)",
			brushRes.Dimensions[0].Field, brushRes.Dimensions[0].TopDivergent, brushRes.Dimensions)
	}
	if !strings.Contains(brushRes.AnomalyPredicate, "spike window") {
		t.Fatalf("expected human-readable spike window description in Result.AnomalyPredicate, got %q", brushRes.AnomalyPredicate)
	}
	if brushElapsed >= 150*time.Millisecond {
		t.Fatalf("expected BubbleUp on 450k spans in <150ms, took %v", brushElapsed)
	}

	// 1B. Time-Window Brush-to-Diff with omitted outer StartTime/EndTime (verifies auto [SpikeStart-2h, SpikeEnd+15m] baseline!)
	t1 := time.Now()
	autoBoundsRes, err := bubbleup.Analyze(ctx, conn, &tracesLens, &tracesPhys, bubbleup.Request{
		DatasetID:  tracesLens.ID,
		SpikeStart: spikeStart,
		SpikeEnd:   spikeEnd,
	})
	autoElapsed := time.Since(t1)
	if err != nil {
		t.Fatalf("Auto-baseline Brush-to-Diff failed: %v", err)
	}
	t.Logf("BubbleUp Auto-Baseline Brush-to-Diff ([SpikeStart-2h, SpikeEnd+15m]): elapsed=%v anom=%d base=%d top=%s==%s",
		autoElapsed, autoBoundsRes.AnomalyRows, autoBoundsRes.BaselineRows,
		autoBoundsRes.Dimensions[0].Field, autoBoundsRes.Dimensions[0].TopDivergent)
	if autoBoundsRes.BaselineRows == 0 || autoBoundsRes.Dimensions[0].Field != "payment_gateway" || autoBoundsRes.Dimensions[0].TopDivergent != "stripe-eu-fallback" {
		t.Fatalf("expected payment_gateway == stripe-eu-fallback with non-zero auto baseline, got base=%d top=%+v",
			autoBoundsRes.BaselineRows, autoBoundsRes.Dimensions[0])
	}
	if autoElapsed >= 150*time.Millisecond {
		t.Fatalf("expected auto-baseline BubbleUp in <150ms, took %v", autoElapsed)
	}

	// 2A. Predicate Diff (status_code == "ERROR") on otel.traces (450,000 rows)
	t2 := time.Now()
	errPredRes, err := bubbleup.Analyze(ctx, conn, &tracesLens, &tracesPhys, bubbleup.Request{
		DatasetID:        tracesLens.ID,
		AnomalyPredicate: `status_code == "ERROR"`,
		StartTime:        windowStart,
		EndTime:          windowEnd,
	})
	errPredElapsed := time.Since(t2)
	if err != nil {
		t.Fatalf("Predicate Diff on otel.traces failed: %v", err)
	}
	t.Logf("BubbleUp 450k Spans Predicate Diff (status_code==ERROR): elapsed=%v top=%s==%s (delta=+%.1f%%)",
		errPredElapsed, errPredRes.Dimensions[0].Field, errPredRes.Dimensions[0].TopDivergent, errPredRes.Dimensions[0].MaxAbsDelta)
	if errPredRes.Dimensions[0].Field != "payment_gateway" || errPredRes.Dimensions[0].TopDivergent != "stripe-eu-fallback" {
		t.Fatalf("expected payment_gateway == stripe-eu-fallback for status_code==ERROR, got %+v", errPredRes.Dimensions[0])
	}
	if errPredElapsed >= 150*time.Millisecond {
		t.Fatalf("expected predicate diff on 450k spans in <150ms, took %v", errPredElapsed)
	}

	// 2B. Predicate Diff on commerce.orders_wide with RBAC tenant_id == "acme-corp" + redacted customer_email
	ordersRes, err := bubbleup.Analyze(ctx, conn, &ordersLens, &ordersPhys, bubbleup.Request{
		DatasetID:        ordersLens.ID,
		AnomalyPredicate: `checkout_status == "gateway_502_abandoned"`,
		StartTime:        windowStart,
		EndTime:          windowEnd,
		Policy: plugin.PolicyMutation{
			MandatoryPredicates: []plugin.RowPredicate{
				{Field: "tenant_id", Operator: "==", Value: "acme-corp"},
			},
			RedactedColumns: []string{"customer_email"},
		},
	})
	if err != nil {
		t.Fatalf("Governed Predicate Diff on commerce.orders_wide failed: %v", err)
	}
	if len(ordersRes.Dimensions) == 0 {
		t.Fatalf("expected dimensions on commerce.orders_wide")
	}
	if ordersRes.Dimensions[0].Field != "payment_gateway" || ordersRes.Dimensions[0].TopDivergent != "stripe-eu-fallback" {
		t.Fatalf("expected #1 root cause payment_gateway == stripe-eu-fallback on commerce.orders_wide, got %+v", ordersRes.Dimensions[0])
	}
	for _, d := range ordersRes.Dimensions {
		if strings.Contains(strings.ToLower(d.Field), "customer_email") {
			t.Fatalf("redacted PII column customer_email leaked into BubbleUp dimensions: %+v", d)
		}
	}
	if !strings.Contains(ordersRes.ExecutedSQL, "_src.`tenant_id` = 'acme-corp'") {
		t.Fatalf("expected mandatory tenant predicate in ExecutedSQL:\n%s", ordersRes.ExecutedSQL)
	}
	if ordersRes.AnomalyRows+ordersRes.BaselineRows >= 200000 {
		t.Fatalf("expected RBAC tenant_id filter to scope total rows below full 200k table, got %d",
			ordersRes.AnomalyRows+ordersRes.BaselineRows)
	}

	// 3. Also verify Piped QL `| search` and `| join` execute cleanly against live ClickHouse 25.12!
	joinComp, err := ql.Compile(ql.QueryInput{
		Mode:      ql.ModePiped,
		Query:     `otel.traces | where status_code == "ERROR" | join kind=left_any commerce.orders_wide on trace_id == cart_trace_id | summarize orders = count(), lost_cents = sum(order_total_cents) by payment_gateway`,
		StartTime: spikeStart,
		EndTime:   spikeEnd,
	}, ql.CompileContext{
		Lens:     &tracesLens,
		Physical: &tracesPhys,
	})
	if err != nil {
		t.Fatalf("compile live join+summarize query failed: %v", err)
	}
	joinRows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
		SQL:    joinComp.SQL,
		Limits: storage.DefaultExecutionLimits(true),
	})
	if err != nil {
		t.Fatalf("execute live compiled join+summarize SQL failed: %v\nSQL:\n%s", err, joinComp.SQL)
	}
	if len(joinRows) == 0 || joinRows[0]["payment_gateway"] != "stripe-eu-fallback" {
		t.Fatalf("expected stripe-eu-fallback at top of live joined revenue-loss rollup, got %+v", joinRows)
	}

	searchComp, err := ql.Compile(ql.QueryInput{
		Mode:      ql.ModePiped,
		Query:     `otel.logs | search "stripe-eu-fallback" | limit 15`,
		StartTime: spikeStart,
		EndTime:   spikeEnd,
	}, ql.CompileContext{
		Lens:     &logsLens,
		Physical: &logsPhys,
	})
	if err != nil {
		t.Fatalf("compile live search query failed: %v", err)
	}
	searchRows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
		SQL:    searchComp.SQL,
		Limits: storage.DefaultExecutionLimits(true),
	})
	if err != nil || len(searchRows) == 0 {
		t.Fatalf("execute live compiled search SQL failed (rows=%d, err=%v)\nSQL:\n%s", len(searchRows), err, searchComp.SQL)
	}
}
