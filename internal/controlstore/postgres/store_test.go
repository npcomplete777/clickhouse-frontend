package postgres

import (
	"context"
	"fmt"
	"github.com/npcomplete777/clickhouse-frontend/internal/livetest"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/npcomplete777/clickhouse-frontend/internal/controlstore"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

const defaultTestDSN = "postgres://granule:granule_dev_password@127.0.0.1:15432/granule_control?sslmode=disable"

func livePostgresDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("GRANULE_TEST_POSTGRES_DSN")
	if dsn == "" {
		dsn = defaultTestDSN
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("invalid postgres test dsn %q: %v", dsn, err)
	}
	host := u.Host
	if !strings.Contains(host, ":") {
		host += ":5432"
	}
	c, dialErr := net.DialTimeout("tcp", host, 2*time.Second)
	if dialErr != nil {
		livetest.Unavailable(t, "PostgreSQL "+host, dialErr)
	}
	_ = c.Close()
	return dsn
}

func TestPostgresControlStoreCRUDAndEncryption(t *testing.T) {
	baseDSN := livePostgresDSN(t)
	ctx := context.Background()

	// Ensure default public schema migration works cleanly against baseDSN.
	publicStore, err := Open(baseDSN, "public-schema-master-key")
	if err != nil {
		t.Fatalf("open public postgres controlstore: %v", err)
	}
	_ = publicStore.Close()

	// Create an isolated test schema so full CRUD & list counts are 100% deterministic.
	adminConn, err := pgx.Connect(ctx, baseDSN)
	if err != nil {
		t.Fatalf("connect admin pgx: %v", err)
	}
	t.Cleanup(func() { _ = adminConn.Close(context.Background()) })

	schemaName := fmt.Sprintf("cs_test_%d", time.Now().UnixNano())
	if _, err := adminConn.Exec(ctx, fmt.Sprintf("CREATE SCHEMA %s", schemaName)); err != nil {
		t.Fatalf("create isolated schema %s: %v", schemaName, err)
	}
	t.Cleanup(func() {
		_, _ = adminConn.Exec(context.Background(), fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schemaName))
	})

	u, err := url.Parse(baseDSN)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	q := u.Query()
	q.Set("search_path", schemaName)
	u.RawQuery = q.Encode()
	isolatedDSN := u.String()

	masterKey := "postgres-unit-test-master-key-256"
	store, err := Open(isolatedDSN, masterKey)
	if err != nil {
		t.Fatalf("open isolated postgres store: %v", err)
	}
	defer store.Close()

	// Verify all 4 required tables exist in the schema.
	for _, tbl := range []string{"connections", "lenses", "saved_views", "query_audit"} {
		var exists bool
		if err := adminConn.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM information_schema.tables
				WHERE table_schema = $1 AND table_name = $2
			)
		`, schemaName, tbl).Scan(&exists); err != nil {
			t.Fatalf("check table %s existence: %v", tbl, err)
		}
		if !exists {
			t.Fatalf("expected table %s.%s to exist", schemaName, tbl)
		}
	}

	// 1. Connections CRUD + AES-256-GCM Encrypted Credentials at Rest
	connCfg := storage.ConnectionConfig{
		ID:        "prod-byoc",
		Name:      "Production ClickHouse BYOC",
		Mode:      storage.ModeBYOCCluster,
		Protocol:  "http",
		Endpoints: []string{"127.0.0.1:18123", "127.0.0.1:18124"},
		Database:  "otel",
		Auth: storage.AuthCredentials{
			Username: "granule_reader",
			Password: "super-secret-ch-password",
			Token:    "tok_live_enterprise_999",
		},
		ReadOnly:        true,
		InitialWakeWait: 45 * time.Second,
		QueryTimeout:    25 * time.Second,
	}
	if err := store.UpsertConnection(ctx, connCfg); err != nil {
		t.Fatalf("upsert connection: %v", err)
	}

	// Inspect raw database ciphertext directly to prove encryption at rest.
	var rawPwEnc, rawTokEnc string
	if err := adminConn.QueryRow(
		ctx,
		fmt.Sprintf("SELECT password_enc, token_enc FROM %s.connections WHERE id = $1", schemaName),
		"prod-byoc",
	).Scan(&rawPwEnc, &rawTokEnc); err != nil {
		t.Fatalf("query raw encrypted columns: %v", err)
	}
	if rawPwEnc == "" || rawPwEnc == connCfg.Auth.Password || strings.Contains(rawPwEnc, "super-secret") {
		t.Fatalf("password_enc was not encrypted at rest: %q", rawPwEnc)
	}
	if rawTokEnc == "" || rawTokEnc == connCfg.Auth.Token || strings.Contains(rawTokEnc, "tok_live") {
		t.Fatalf("token_enc was not encrypted at rest: %q", rawTokEnc)
	}

	gotConn, err := store.GetConnection(ctx, "prod-byoc")
	if err != nil {
		t.Fatalf("get connection: %v", err)
	}
	if gotConn.Auth.Password != "super-secret-ch-password" || gotConn.Auth.Token != "tok_live_enterprise_999" {
		t.Fatalf("decrypted credentials mismatch: %+v", gotConn.Auth)
	}
	if !gotConn.ReadOnly || len(gotConn.Endpoints) != 2 || gotConn.InitialWakeWait != 45*time.Second {
		t.Fatalf("connection metadata mismatch: %+v", gotConn)
	}

	// Updating connection metadata with empty password/token must preserve existing encrypted secrets.
	updatedCfg := connCfg
	updatedCfg.Name = "Production ClickHouse BYOC (Updated)"
	updatedCfg.Auth.Password = ""
	updatedCfg.Auth.Token = ""
	if err := store.UpsertConnection(ctx, updatedCfg); err != nil {
		t.Fatalf("upsert connection preserving secrets: %v", err)
	}
	gotUpdated, err := store.GetConnection(ctx, "prod-byoc")
	if err != nil {
		t.Fatalf("get updated connection: %v", err)
	}
	if gotUpdated.Name != "Production ClickHouse BYOC (Updated)" {
		t.Fatalf("expected updated name, got %q", gotUpdated.Name)
	}
	if gotUpdated.Auth.Password != "super-secret-ch-password" || gotUpdated.Auth.Token != "tok_live_enterprise_999" {
		t.Fatalf("expected empty password/token update to preserve existing secrets, got %+v", gotUpdated.Auth)
	}

	// Opening with a different master key must not decrypt secrets.
	wrongKeyStore, err := Open(isolatedDSN, "wrong-master-key")
	if err != nil {
		t.Fatalf("open store with wrong key: %v", err)
	}
	wrongGot, err := wrongKeyStore.GetConnection(ctx, "prod-byoc")
	_ = wrongKeyStore.Close()
	if err != nil {
		t.Fatalf("get connection with wrong key: %v", err)
	}
	if wrongGot.Auth.Password != "" || wrongGot.Auth.Token != "" {
		t.Fatalf("expected wrong master key to fail secret decryption, got %+v", wrongGot.Auth)
	}

	conns, err := store.ListConnections(ctx)
	if err != nil || len(conns) != 1 {
		t.Fatalf("list connections: err=%v len=%d", err, len(conns))
	}

	// 2. Semantic Dataset Lenses CRUD
	lens := semantic.DatasetLens{
		ID:           "lens-otel-traces",
		Name:         "OTel Distributed Traces",
		ConnectionID: "prod-byoc",
		Database:     "otel",
		Table:        "traces",
		Kind:         semantic.SignalTraces,
		Fields: semantic.CanonicalMappings{
			Timestamp:  "timestamp",
			Service:    "service_name",
			TraceID:    "trace_id",
			SpanID:     "span_id",
			DurationMs: "duration_ms",
		},
		AttributeBags: []semantic.AttributeBag{
			{Column: "span_attributes", Storage: semantic.StorageNativeJSON},
		},
	}
	if err := store.UpsertLens(ctx, lens); err != nil {
		t.Fatalf("upsert lens: %v", err)
	}
	gotLens, err := store.GetLens(ctx, "lens-otel-traces")
	if err != nil {
		t.Fatalf("get lens: %v", err)
	}
	if gotLens.Fields.TraceID != "trace_id" || len(gotLens.AttributeBags) != 1 {
		t.Fatalf("unexpected lens roundtrip: %+v", gotLens)
	}
	lenses, err := store.ListLenses(ctx, "prod-byoc")
	if err != nil || len(lenses) != 1 {
		t.Fatalf("list lenses filtered: err=%v len=%d", err, len(lenses))
	}

	// 3. Saved Views CRUD
	view := controlstore.SavedView{
		ID:           "view-payment-p99",
		Name:         "Payment Service Tail Latency",
		Description:  "Spans over 250ms in payment service",
		DatasetID:    "lens-otel-traces",
		QueryMode:    "piped",
		QueryText:    `otel.traces | where service_name == "payment" and duration_ms > 250`,
		TimeRange:    "6h",
		VisualConfig: `{"chart":"heatmap"}`,
	}
	if err := store.UpsertSavedView(ctx, view); err != nil {
		t.Fatalf("upsert saved view: %v", err)
	}
	views, err := store.ListSavedViews(ctx, "lens-otel-traces")
	if err != nil || len(views) != 1 {
		t.Fatalf("list saved views: err=%v len=%d", err, len(views))
	}
	if views[0].QueryMode != "piped" || views[0].TimeRange != "6h" {
		t.Fatalf("unexpected saved view: %+v", views[0])
	}

	// 4. Query Governance Audit Log
	baseTime := time.Now().UTC().Add(-2 * time.Minute)
	for i := 0; i < 3; i++ {
		if err := store.RecordAudit(ctx, controlstore.AuditEntry{
			QueryID:        fmt.Sprintf("q_pg_%02d", i),
			ConnectionID:   "prod-byoc",
			DatasetID:      "lens-otel-traces",
			PrincipalID:    "sre-oncall",
			Team:           "payments",
			QueryMode:      "piped",
			InputQuery:     `otel.traces | where service_name == "payment"`,
			CompiledSQL:    "SELECT * FROM otel.traces WHERE service_name = 'payment' LIMIT 1000",
			RiskLevel:      "optimal",
			EstimatedBytes: uint64(102400 * (i + 1)),
			ActualBytes:    uint64(98304 * (i + 1)),
			ResultRows:     uint64(250 * (i + 1)),
			ElapsedMs:      int64(12 + i),
			Status:         "ok",
			CreatedAt:      baseTime.Add(time.Duration(i) * time.Second),
		}); err != nil {
			t.Fatalf("record audit %d: %v", i, err)
		}
	}
	audits, err := store.ListAudit(ctx, 2)
	if err != nil || len(audits) != 2 {
		t.Fatalf("list audit limit=2: err=%v len=%d", err, len(audits))
	}
	if audits[0].QueryID != "q_pg_02" || audits[1].QueryID != "q_pg_01" {
		t.Fatalf("expected descending audit order, got %s then %s", audits[0].QueryID, audits[1].QueryID)
	}

	// 5. Concurrent Pool Stress Test (validates race-free connection pooling)
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if err := store.RecordAudit(ctx, controlstore.AuditEntry{
				QueryID:      fmt.Sprintf("q_concurrent_%02d", idx),
				ConnectionID: "prod-byoc",
				PrincipalID:  "worker",
				QueryMode:    "sql",
				InputQuery:   "SELECT 1",
				CompiledSQL:  "SELECT 1",
				RiskLevel:    "optimal",
				Status:       "ok",
			}); err != nil {
				errCh <- err
				return
			}
			if _, err := store.GetConnection(ctx, "prod-byoc"); err != nil {
				errCh <- err
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for cErr := range errCh {
		t.Fatalf("concurrent store operation failed: %v", cErr)
	}

	// 6. Deletions & Not-Found checks
	if err := store.DeleteSavedView(ctx, "view-payment-p99"); err != nil {
		t.Fatalf("delete saved view: %v", err)
	}
	if viewsAfter, err := store.ListSavedViews(ctx, "lens-otel-traces"); err != nil || len(viewsAfter) != 0 {
		t.Fatalf("expected 0 saved views after delete, err=%v len=%d", err, len(viewsAfter))
	}

	if err := store.DeleteLens(ctx, "lens-otel-traces"); err != nil {
		t.Fatalf("delete lens: %v", err)
	}
	if _, err := store.GetLens(ctx, "lens-otel-traces"); err == nil {
		t.Fatalf("expected error fetching deleted lens")
	}

	if err := store.DeleteConnection(ctx, "prod-byoc"); err != nil {
		t.Fatalf("delete connection: %v", err)
	}
	if _, err := store.GetConnection(ctx, "prod-byoc"); err == nil {
		t.Fatalf("expected error fetching deleted connection")
	}
}
