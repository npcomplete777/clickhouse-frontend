package finops_test

import (
	"context"
	"github.com/npcomplete777/clickhouse-frontend/internal/livetest"
	"strings"
	"testing"
	"time"

	eefinops "github.com/npcomplete777/clickhouse-frontend/ee/finops"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage/byoc"
)

func openLiveFinOpsClickHouse(t *testing.T) storage.EngineConn {
	t.Helper()
	prov := byoc.NewProvider()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := prov.Open(ctx, storage.ConnectionConfig{
		ID:        "ee-finops-live",
		Name:      "Live ClickHouse 25.12",
		Mode:      storage.ModeBYOCCluster,
		Protocol:  "native",
		Endpoints: []string{"127.0.0.1:19000"},
		Database:  "default",
		Auth:      storage.AuthCredentials{Username: "default"},
		ReadOnly:  false,
	})
	if err != nil {
		livetest.Unavailable(t, "ClickHouse 127.0.0.1:19000", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestAnalyzeEnterpriseFinOps_LiveClickHouse(t *testing.T) {
	conn := openLiveFinOpsClickHouse(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	report, err := eefinops.AnalyzeEnterpriseFinOps(ctx, conn, "")
	if err != nil {
		t.Fatalf("AnalyzeEnterpriseFinOps failed: %v", err)
	}
	if report == nil || report.Snapshot == nil {
		t.Fatalf("expected non-nil enterprise FinOps Report and underlying Snapshot")
	}
	if len(report.Snapshot.Tables) < 4 {
		t.Fatalf("expected >= 4 physical MergeTree tables in base Snapshot, got %d", len(report.Snapshot.Tables))
	}

	// 1. Assert PK-Miss Heatmap captures the seeded off-sorting-key workload scans
	if len(report.PKMissHeatmap) == 0 {
		t.Fatalf("expected len(report.PKMissHeatmap) > 0 from seeded off-sorting-key workload queries")
	}

	seenTables := make(map[string]bool)
	for i, entry := range report.PKMissHeatmap {
		seenTables[entry.Table] = true
		if entry.MissingPrefixCol == "" || entry.SortingKey == "" {
			t.Fatalf("heatmap entry %d (%s) missing SortingKey/MissingPrefixCol: %+v", i, entry.Table, entry)
		}
		if entry.ExecutionCount == 0 || entry.WastedReadBytes == 0 || entry.WastedReadRows == 0 {
			t.Fatalf("heatmap entry %d (%s) has zero waste counters: %+v", i, entry.Table, entry)
		}
		if entry.WasteSeverityPct <= 0 || entry.WasteSeverityPct > 100 {
			t.Fatalf("heatmap entry %d (%s) severity out of (0,100] bounds: %.2f", i, entry.Table, entry.WasteSeverityPct)
		}
		if entry.SampleQuery == "" {
			t.Fatalf("heatmap entry %d (%s) missing SampleQuery", i, entry.Table)
		}
		if i > 0 && report.PKMissHeatmap[i-1].WastedReadBytes < entry.WastedReadBytes {
			t.Fatalf("expected PKMissHeatmap sorted by WastedReadBytes DESC at index %d", i)
		}
		t.Logf("PK-Miss #%d: table=%s missingPrefix=%s filters=%v execs=%d wastedBytes=%d ratio=%.1f severity=%.1f%% sample=%q",
			i+1, entry.Table, entry.MissingPrefixCol, entry.FilterColumns, entry.ExecutionCount,
			entry.WastedReadBytes, entry.ReadToResultRatio, entry.WasteSeverityPct, entry.SampleQuery)
	}

	for _, mustSee := range []string{"otel.traces", "commerce.orders_wide", "genai.agent_runs", "otel.logs"} {
		if !seenTables[mustSee] {
			t.Fatalf("expected seeded off-key queries on %s to appear in PKMissHeatmap (seen=%v)", mustSee, seenTables)
		}
	}

	// 2. Assert EXPLAIN-Validated 1-Click Projection & AggregatingMergeTree MV Recommendations
	if len(report.VerifiedRecommendations) == 0 {
		t.Fatalf("expected len(report.VerifiedRecommendations) > 0")
	}

	hasProjection := false
	hasAggMV := false
	for i, rec := range report.VerifiedRecommendations {
		if !rec.ExplainValidated {
			t.Fatalf("recommendation %d (%s - %s) failed live EXPLAIN validation: %s\nSelectSQL:\n%s",
				i, rec.ID, rec.Title, rec.ValidationPlanSummary, rec.ValidationSelectSQL)
		}
		if rec.ValidationPlanSummary == "" || !strings.Contains(rec.ValidationPlanSummary, "EXPLAIN verified") {
			t.Fatalf("expected non-empty EXPLAIN plan summary on %s, got %q", rec.ID, rec.ValidationPlanSummary)
		}
		switch rec.Kind {
		case "PROJECTION":
			hasProjection = true
			if !strings.Contains(rec.DDL, "ADD PROJECTION") {
				t.Fatalf("expected ADD PROJECTION in DDL: %s", rec.DDL)
			}
		case "MATERIALIZED_VIEW":
			hasAggMV = true
			if !strings.Contains(rec.DDL, "AggregatingMergeTree()") {
				t.Fatalf("expected AggregatingMergeTree() in MV DDL: %s", rec.DDL)
			}
		}
		t.Logf("Verified Rec #%d [%s] %s -> %s", i+1, rec.Kind, rec.TargetTable, rec.ValidationPlanSummary)
	}

	if !hasProjection || !hasAggMV {
		t.Fatalf("expected both PROJECTION (got %v) and AggregatingMergeTree MATERIALIZED_VIEW (got %v) recommendations", hasProjection, hasAggMV)
	}
}
