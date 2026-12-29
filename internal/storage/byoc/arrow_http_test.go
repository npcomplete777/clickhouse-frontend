package byoc

import (
	"context"
	"encoding/json"
	"github.com/npcomplete777/clickhouse-frontend/internal/livetest"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"

	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
)

func requireLiveClickHouseEndpoint(t *testing.T, addr string) {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		livetest.Unavailable(t, "ClickHouse "+addr, err)
	}
	_ = c.Close()
}

func TestLiveArrowStreamHTTPAndNative(t *testing.T) {
	targets := []struct {
		name     string
		protocol string
		endpoint string
		rawArrow bool
	}{
		{
			name:     "HTTP_ArrowStream_FastPath",
			protocol: "http",
			endpoint: "127.0.0.1:18123",
			rawArrow: true,
		},
		{
			name:     "Native_TCP_ArrowEncoder",
			protocol: "native",
			endpoint: "127.0.0.1:19000",
			rawArrow: false,
		},
	}

	prov := NewProvider()
	defer prov.Close()

	for _, tc := range targets {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			requireLiveClickHouseEndpoint(t, tc.endpoint)
			ctx := context.Background()

			conn, err := prov.Open(ctx, storage.ConnectionConfig{
				ID:              "live-" + tc.protocol,
				Name:            "Live ClickHouse 25.12 (" + tc.protocol + ")",
				Mode:            storage.ModeBYOCCluster,
				Protocol:        tc.protocol,
				Endpoints:       []string{tc.endpoint},
				Database:        "otel",
				Auth:            storage.AuthCredentials{Username: "default"},
				ReadOnly:        true,
				InitialWakeWait: 10 * time.Second,
				QueryTimeout:    15 * time.Second,
			})
			if err != nil {
				t.Fatalf("open %s connection to %s: %v", tc.protocol, tc.endpoint, err)
			}
			defer conn.Close()

			// 1. Multi-DB IntrospectCatalog ("", "*", and "system")
			catalogAll, err := conn.IntrospectCatalog(ctx, "")
			if err != nil {
				t.Fatalf("IntrospectCatalog(''): %v", err)
			}
			seenDBs := make(map[string]bool)
			seenTables := make(map[string]bool)
			for _, tbl := range catalogAll {
				if tbl.Database == "system" {
					t.Fatalf("expected IntrospectCatalog('') to exclude system database, got %s.%s", tbl.Database, tbl.Name)
				}
				seenDBs[tbl.Database] = true
				seenTables[tbl.Database+"."+tbl.Name] = true
			}
			for _, wantTbl := range []string{"otel.traces", "otel.logs", "genai.agent_runs", "commerce.orders_wide"} {
				if !seenTables[wantTbl] {
					t.Fatalf("expected multi-DB IntrospectCatalog('') to discover %s; got tables=%v", wantTbl, seenTables)
				}
			}

			catalogWildcard, err := conn.IntrospectCatalog(ctx, "*")
			if err != nil || len(catalogWildcard) != len(catalogAll) {
				t.Fatalf("IntrospectCatalog('*') mismatch: err=%v len=%d want=%d", err, len(catalogWildcard), len(catalogAll))
			}

			catalogSystem, err := conn.IntrospectCatalog(ctx, "system")
			if err != nil || len(catalogSystem) == 0 {
				t.Fatalf("IntrospectCatalog('system') expected system tables, err=%v len=%d", err, len(catalogSystem))
			}
			for _, sysTbl := range catalogSystem {
				if sysTbl.Database != "system" {
					t.Fatalf("expected only system tables, got %s.%s", sysTbl.Database, sysTbl.Name)
				}
			}

			// 2. ExplainPreflight mark pruning check on otel.traces primary key prefix (service_name = 'payment')
			plan, err := conn.ExplainPreflight(
				ctx,
				"SELECT timestamp, service_name, span_name, trace_id, duration_ms FROM otel.traces WHERE service_name = 'payment' LIMIT 5000",
				nil,
			)
			if err != nil {
				t.Fatalf("ExplainPreflight: %v", err)
			}
			if plan.InitialGranules == 0 || plan.SelectedGranules == 0 {
				t.Fatalf("expected non-zero granules in ExplainPreflight, got initial=%d selected=%d raw=%s",
					plan.InitialGranules, plan.SelectedGranules, plan.RawJSON)
			}
			if plan.SelectedGranules >= plan.InitialGranules {
				t.Fatalf("expected PK mark pruning SelectedGranules (%d) < InitialGranules (%d)",
					plan.SelectedGranules, plan.InitialGranules)
			}
			if !plan.PrimaryKeyHit {
				t.Fatalf("expected PrimaryKeyHit=true on WHERE service_name = 'payment'")
			}

			// 3. QueryArrowStream >1,000 rows from otel.traces (non-JSON projection hits zero-transcode HTTP FORMAT ArrowStream)
			var evMu sync.Mutex
			var events []storage.ExecutionEvent
			tracesReq := storage.QueryExecutionRequest{
				QueryID: "test_traces_" + tc.protocol,
				SQL: `SELECT timestamp, service_name, span_name, trace_id, duration_ns, duration_ms, http_status
				      FROM otel.traces
				      WHERE service_name = 'payment'
				      LIMIT 4500`,
				Limits: storage.DefaultExecutionLimits(true),
			}
			rc, err := conn.QueryArrowStream(ctx, tracesReq, func(ev storage.ExecutionEvent) {
				evMu.Lock()
				events = append(events, ev)
				evMu.Unlock()
			})
			if err != nil {
				t.Fatalf("QueryArrowStream(otel.traces): %v", err)
			}

			ipcReader, err := ipc.NewReader(rc)
			if err != nil {
				_ = rc.Close()
				t.Fatalf("ipc.NewReader(otel.traces): %v", err)
			}

			if tc.rawArrow {
				// Native ClickHouse FORMAT ArrowStream preserves exact physical UInt64 type on duration_ns
				// rather than Go row-by-row Float64 transcoding.
				durIdx := ipcReader.Schema().FieldIndices("duration_ns")
				if len(durIdx) != 1 || ipcReader.Schema().Field(durIdx[0]).Type.ID() != arrow.UINT64 {
					ipcReader.Release()
					_ = rc.Close()
					t.Fatalf("expected HTTP FORMAT ArrowStream fast-path UINT64 field for duration_ns, got schema: %s", ipcReader.Schema())
				}
			}

			var totalTraceRows int64
			var traceBatches int
			for ipcReader.Next() {
				rec := ipcReader.Record()
				if rec.NumRows() > 0 {
					traceBatches++
					totalTraceRows += rec.NumRows()
				}
			}
			if rErr := ipcReader.Err(); rErr != nil {
				ipcReader.Release()
				_ = rc.Close()
				t.Fatalf("ipcReader error on otel.traces: %v", rErr)
			}
			ipcReader.Release()
			if err := rc.Close(); err != nil {
				t.Fatalf("close otel.traces reader: %v", err)
			}

			if totalTraceRows != 4500 || traceBatches == 0 {
				t.Fatalf("expected 4500 rows (>1,000) across >=1 batches from otel.traces, got rows=%d batches=%d",
					totalTraceRows, traceBatches)
			}

			evMu.Lock()
			gotCompleted := false
			for _, ev := range events {
				if ev.Stage == "completed" {
					gotCompleted = true
					if ev.BytesRead == 0 {
						t.Fatalf("expected non-zero BytesRead on completed event: %+v", ev)
					}
				}
			}
			evMu.Unlock()
			if !gotCompleted {
				t.Fatalf("expected completed ExecutionEvent on %s, got %+v", tc.protocol, events)
			}

			// 4. QueryArrowStream >1,000 JSON-bearing rows from commerce.orders_wide
			// Over HTTP, ClickHouse 25.12 returns Code: 50 (UNKNOWN_TYPE) for `metadata JSON` in ArrowStream,
			// verifying transparent fallback to StreamSQLRows without error!
			ordersReq := storage.QueryExecutionRequest{
				QueryID: "test_orders_json_" + tc.protocol,
				SQL: `SELECT order_ts, order_id, tenant_id, customer_tier, order_total_cents, metadata
				      FROM commerce.orders_wide
				      LIMIT 2500`,
				Limits: storage.DefaultExecutionLimits(true),
			}
			jsonRC, err := conn.QueryArrowStream(ctx, ordersReq, nil)
			if err != nil {
				t.Fatalf("QueryArrowStream(commerce.orders_wide JSON): %v", err)
			}

			jsonIPC, err := ipc.NewReader(jsonRC)
			if err != nil {
				_ = jsonRC.Close()
				t.Fatalf("ipc.NewReader(commerce.orders_wide): %v", err)
			}

			metaIndices := jsonIPC.Schema().FieldIndices("metadata")
			if len(metaIndices) != 1 {
				jsonIPC.Release()
				_ = jsonRC.Close()
				t.Fatalf("expected metadata field in Arrow schema: %s", jsonIPC.Schema())
			}
			metaColIdx := metaIndices[0]

			var totalOrderRows int64
			var verifiedJSONPayload bool
			for jsonIPC.Next() {
				rec := jsonIPC.Record()
				totalOrderRows += rec.NumRows()
				if !verifiedJSONPayload && rec.NumRows() > 0 {
					strCol, ok := rec.Column(metaColIdx).(*array.String)
					if !ok {
						jsonIPC.Release()
						_ = jsonRC.Close()
						t.Fatalf("expected metadata JSON column encoded as Arrow String, got %T", rec.Column(metaColIdx))
					}
					rawJSONVal := strCol.Value(0)
					var parsed map[string]any
					if err := json.Unmarshal([]byte(rawJSONVal), &parsed); err != nil || len(parsed) == 0 {
						jsonIPC.Release()
						_ = jsonRC.Close()
						t.Fatalf("expected valid non-empty JSON object in commerce.orders_wide.metadata, got %q (err=%v)", rawJSONVal, err)
					}
					verifiedJSONPayload = true
				}
			}
			if rErr := jsonIPC.Err(); rErr != nil {
				jsonIPC.Release()
				_ = jsonRC.Close()
				t.Fatalf("ipcReader error on commerce.orders_wide: %v", rErr)
			}
			jsonIPC.Release()
			if err := jsonRC.Close(); err != nil {
				t.Fatalf("close commerce.orders_wide reader: %v", err)
			}

			if totalOrderRows != 2500 || !verifiedJSONPayload {
				t.Fatalf("expected 2500 JSON-bearing rows from commerce.orders_wide, got rows=%d verifiedJSON=%v",
					totalOrderRows, verifiedJSONPayload)
			}
		})
	}
}
