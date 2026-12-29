package quotas_test

import (
	"context"
	"github.com/npcomplete777/clickhouse-frontend/internal/livetest"
	"strings"
	"testing"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/ee/quotas"
	"github.com/npcomplete777/clickhouse-frontend/ee/rbac"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage/byoc"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
)

func openLiveQuotaClickHouse(t *testing.T) storage.EngineConn {
	t.Helper()
	prov := byoc.NewProvider()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := prov.Open(ctx, storage.ConnectionConfig{
		ID:        "ee-quotas-live",
		Name:      "Live ClickHouse 25.12",
		Mode:      storage.ModeBYOCCluster,
		Protocol:  "native",
		Endpoints: []string{"127.0.0.1:19000"},
		Database:  "default",
		Auth:      storage.AuthCredentials{Username: "default"},
		ReadOnly:  true,
	})
	if err != nil {
		livetest.Unavailable(t, "ClickHouse 127.0.0.1:19000", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestQuotaManagerAndCompositePolicy_LiveExplainPreflight(t *testing.T) {
	conn := openLiveQuotaClickHouse(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	otelTables, err := conn.IntrospectCatalog(ctx, "otel")
	if err != nil {
		t.Fatalf("introspect otel catalog: %v", err)
	}
	var tracesMeta *storage.TablePhysicalMeta
	for i := range otelTables {
		if otelTables[i].Name == "traces" {
			tracesMeta = &otelTables[i]
			break
		}
	}
	if tracesMeta == nil {
		t.Fatalf("expected otel.traces table in live ClickHouse")
	}

	qm := quotas.NewQuotaManager()
	composite := quotas.NewCompositeEnterprisePolicy(rbac.NewMutator(), qm)

	// Verify CompositeEnterprisePolicy satisfies all 3 pkg/plugin interfaces
	var (
		_ plugin.ASTPolicyMutator      = composite
		_ plugin.SQLPolicyRewriter     = composite
		_ plugin.PreflightQuotaChecker = composite
	)

	analyst := plugin.Principal{
		UserID:   "dana",
		TenantID: "acme-corp",
		Team:     "checkout-analytics",
		Roles:    []string{"tenant_analyst"},
	}

	// 1. Live EXPLAIN indexes = 1 on an off-sorting-key scan over otel.traces (450k rows, ~220 granules)
	offKeySQL := "SELECT http_status, count() FROM otel.traces WHERE http_status = 502 GROUP BY http_status"
	offPlan, err := conn.ExplainPreflight(ctx, offKeySQL, nil)
	if err != nil {
		t.Fatalf("ExplainPreflight off-key SQL: %v", err)
	}
	if offPlan.PrimaryKeyHit {
		t.Fatalf("expected PrimaryKeyHit == false for off-key http_status scan, got true")
	}
	if offPlan.SelectedGranules == 0 || offPlan.SelectedGranules < offPlan.InitialGranules {
		t.Fatalf("expected full granule scan on off-key query, got %d/%d", offPlan.SelectedGranules, offPlan.InitialGranules)
	}

	offMetrics := plugin.PreflightMetrics{
		Database:         tracesMeta.Database,
		Table:            tracesMeta.Name,
		SortingKey:       tracesMeta.SortingKey,
		SortingKeyCols:   tracesMeta.SortingKeyColumns,
		PrimaryKeyHit:    offPlan.PrimaryKeyHit,
		SelectedGranules: offPlan.SelectedGranules,
		TotalGranules:    offPlan.InitialGranules,
		EstimatedBytes:   offPlan.SelectedGranules * tracesMeta.BytesPerGranule(),
	}

	dec := composite.CheckPreflightQuota(ctx, analyst, offMetrics)
	if dec.Allowed {
		t.Fatalf("expected off-key full granule sweep (%d marks) to be blocked for tenant_analyst, got Allowed=true", offPlan.SelectedGranules)
	}
	if dec.SuggestedPipedPatch != "service_name" {
		t.Fatalf("expected SuggestedPipedPatch == 'service_name', got %q", dec.SuggestedPipedPatch)
	}
	if !strings.Contains(dec.SuggestedFix, "service_name") {
		t.Fatalf("expected SuggestedFix to name leading sorting key 'service_name', got %q", dec.SuggestedFix)
	}
	t.Logf("Off-key scan circuit-broken: marks=%d/%d reason=%q patch=%q",
		offPlan.SelectedGranules, offPlan.InitialGranules, dec.Reason, dec.SuggestedPipedPatch)

	// 2. Apply the suggested leading ORDER BY key filter (service_name = 'payment') and re-run live EXPLAIN
	onKeySQL := "SELECT service_name, http_status, count() FROM otel.traces WHERE service_name = 'payment' AND http_status = 502 GROUP BY service_name, http_status"
	onPlan, err := conn.ExplainPreflight(ctx, onKeySQL, nil)
	if err != nil {
		t.Fatalf("ExplainPreflight on-key SQL: %v", err)
	}
	if !onPlan.PrimaryKeyHit {
		t.Fatalf("expected PrimaryKeyHit == true when filtering on leading key service_name")
	}
	if onPlan.SelectedGranules >= offPlan.SelectedGranules {
		t.Fatalf("expected mark pruning on service_name='payment', got %d vs %d", onPlan.SelectedGranules, offPlan.SelectedGranules)
	}

	onMetrics := plugin.PreflightMetrics{
		Database:         tracesMeta.Database,
		Table:            tracesMeta.Name,
		SortingKey:       tracesMeta.SortingKey,
		SortingKeyCols:   tracesMeta.SortingKeyColumns,
		PrimaryKeyHit:    onPlan.PrimaryKeyHit,
		SelectedGranules: onPlan.SelectedGranules,
		TotalGranules:    onPlan.InitialGranules,
		EstimatedBytes:   onPlan.SelectedGranules * tracesMeta.BytesPerGranule(),
	}

	onDec := composite.CheckPreflightQuota(ctx, analyst, onMetrics)
	if !onDec.Allowed {
		t.Fatalf("expected pruned PK-hit query (%d/%d marks) to pass quota, got blocked: %s",
			onPlan.SelectedGranules, onPlan.InitialGranules, onDec.Reason)
	}
	t.Logf("On-key scan allowed: marks=%d/%d (pruned from %d)", onPlan.SelectedGranules, onPlan.InitialGranules, offPlan.SelectedGranules)

	// 3. Verify Principal.Attrs["max_marks"] and ["max_bytes"] header/simulation overrides
	strictMarksPrincipal := plugin.Principal{
		UserID:   "admin-sim",
		TenantID: "default",
		Team:     "platform",
		Roles:    []string{"admin"},
		Attrs: map[string]string{
			"max_marks": "5",
		},
	}
	strictMarksDec := composite.CheckPreflightQuota(ctx, strictMarksPrincipal, onMetrics)
	if strictMarksDec.Allowed || strictMarksDec.MaxMarksAllowed != 5 || strictMarksDec.SuggestedPipedPatch != "service_name" {
		t.Fatalf("expected max_marks=5 override to block %d-mark scan, got %+v", onMetrics.SelectedGranules, strictMarksDec)
	}

	strictBytesPrincipal := plugin.Principal{
		UserID:   "admin-sim",
		TenantID: "default",
		Team:     "platform",
		Roles:    []string{"admin"},
		Attrs: map[string]string{
			"max_bytes": "1024",
		},
	}
	strictBytesDec := composite.CheckPreflightQuota(ctx, strictBytesPrincipal, onMetrics)
	if strictBytesDec.Allowed || strictBytesDec.MaxBytesAllowed != 1024 {
		t.Fatalf("expected max_bytes=1024 override to block scan (%d bytes), got %+v", onMetrics.EstimatedBytes, strictBytesDec)
	}

	enforced, err := composite.EnforceLimits(ctx, strictBytesPrincipal, plugin.QueryLimits{
		MaxBytesToRead:   10 * 1024 * 1024 * 1024,
		MaxRowsToRead:    50_000_000,
		MaxExecutionTime: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("CompositeEnterprisePolicy.EnforceLimits: %v", err)
	}
	if enforced.MaxBytesToRead != 1024 {
		t.Fatalf("expected EnforceLimits to honor max_bytes=1024 override, got %d", enforced.MaxBytesToRead)
	}
}
