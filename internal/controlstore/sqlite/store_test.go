package sqlite

import (
	"context"
	"testing"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/internal/controlstore"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

func TestSQLiteControlStoreRoundTrip(t *testing.T) {
	store, err := Open(":memory:", "unit-test-master-secret")
	if err != nil {
		t.Fatalf("open sqlite store: %v", err)
	}
	defer store.Close()

	ctx := context.Background()

	connCfg := storage.ConnectionConfig{
		ID:        "prod-byoc",
		Name:      "Production ClickHouse BYOC",
		Mode:      storage.ModeBYOCCluster,
		Protocol:  "native",
		Endpoints: []string{"127.0.0.1:9000"},
		Database:  "meridian",
		Auth: storage.AuthCredentials{
			Username: "default",
			Password: "super-secret-password",
			Token:    "tok_live_123",
		},
		ReadOnly:        true,
		InitialWakeWait: 45 * time.Second,
		QueryTimeout:    30 * time.Second,
	}

	if err := store.UpsertConnection(ctx, connCfg); err != nil {
		t.Fatalf("upsert connection: %v", err)
	}

	got, err := store.GetConnection(ctx, "prod-byoc")
	if err != nil {
		t.Fatalf("get connection: %v", err)
	}
	if got.Auth.Password != "super-secret-password" || got.Auth.Token != "tok_live_123" {
		t.Fatalf("decrypted credentials mismatch: %+v", got.Auth)
	}
	if !got.ReadOnly {
		t.Fatalf("expected ReadOnly=true")
	}

	lens := semantic.DatasetLens{
		ID:           "lens-checkout",
		Name:         "Commerce Checkout Wide Events",
		ConnectionID: "prod-byoc",
		Database:     "meridian",
		Table:        "commerce_checkout_events",
		Kind:         semantic.SignalWideEvents,
		Fields: semantic.CanonicalMappings{
			Timestamp:  "event_time",
			Service:    "payment_provider",
			TraceID:    "corr_trace_id",
			DurationMs: "latency_ms",
		},
		AttributeBags: []semantic.AttributeBag{
			{Column: "metadata", Storage: semantic.StorageNativeJSON},
		},
	}
	if err := store.UpsertLens(ctx, lens); err != nil {
		t.Fatalf("upsert lens: %v", err)
	}

	lenses, err := store.ListLenses(ctx, "prod-byoc")
	if err != nil || len(lenses) != 1 {
		t.Fatalf("list lenses: err=%v len=%d", err, len(lenses))
	}
	if lenses[0].Fields.TraceID != "corr_trace_id" {
		t.Fatalf("unexpected trace_id mapping: %s", lenses[0].Fields.TraceID)
	}

	if err := store.RecordAudit(ctx, controlstore.AuditEntry{
		QueryID:        "chs_01",
		ConnectionID:   "prod-byoc",
		DatasetID:      "lens-checkout",
		PrincipalID:    "alice",
		Team:           "payments",
		QueryMode:      "piped",
		InputQuery:     `commerce_checkout_events | where merchant_tier == "enterprise"`,
		CompiledSQL:    "SELECT * FROM meridian.commerce_checkout_events PREWHERE merchant_tier = 'enterprise'",
		RiskLevel:      "optimal",
		EstimatedBytes: 184320,
		ActualBytes:    163840,
		ResultRows:     142,
		ElapsedMs:      11,
		Status:         "ok",
	}); err != nil {
		t.Fatalf("record audit: %v", err)
	}

	audits, err := store.ListAudit(ctx, 10)
	if err != nil || len(audits) != 1 {
		t.Fatalf("list audit: err=%v len=%d", err, len(audits))
	}
}
