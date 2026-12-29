package otlp

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"github.com/npcomplete777/clickhouse-frontend/internal/livetest"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/internal/storage/byoc"
)

func openLiveClickHouse(t *testing.T) storage.WritableEngineConn {
	t.Helper()
	prov := byoc.NewProvider()
	t.Cleanup(func() { _ = prov.Close() })

	conn, err := prov.Open(context.Background(), storage.ConnectionConfig{
		ID:              "otlp-live-test",
		Name:            "ClickHouse 25.12 Live Harness",
		Mode:            storage.ModeBYOCCluster,
		Protocol:        "native",
		Endpoints:       []string{"127.0.0.1:19000"},
		Database:        "otel",
		Auth:            storage.AuthCredentials{Username: "default"},
		ReadOnly:        false,
		InitialWakeWait: 5 * time.Second,
		QueryTimeout:    15 * time.Second,
	})
	if err != nil {
		livetest.Unavailable(t, "ClickHouse 127.0.0.1:19000", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	wConn, ok := conn.(storage.WritableEngineConn)
	if !ok {
		t.Fatalf("byoc.Conn does not implement storage.WritableEngineConn")
	}
	return wConn
}

func TestLiveOTLPListenersAndDemoTraffic(t *testing.T) {
	wConn := openLiveClickHouse(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rec := NewReceiver(func(context.Context) (storage.WritableEngineConn, string, error) {
		return wConn, "otel", nil
	})

	sg, err := rec.StartListeners(ctx, "127.0.0.1:0", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("StartListeners failed: %v", err)
	}
	defer func() {
		if err := sg.Close(context.Background()); err != nil {
			t.Errorf("ServerGroup.Close: %v", err)
		}
	}()

	if sg.GRPCAddr() == "" || sg.HTTPAddr() == "" {
		t.Fatalf("expected non-empty bound addresses, got grpc=%q http=%q", sg.GRPCAddr(), sg.HTTPAddr())
	}

	// Capture baseline counts before blasting live traffic across BOTH gRPC (:0) and HTTP Protobuf/gzip (:0)
	beforeSpans := queryUint64(t, ctx, wConn, "SELECT toUInt64(count()) AS c FROM otel.traces")
	beforeLogs := queryUint64(t, ctx, wConn, "SELECT toUInt64(count()) AS c FROM otel.logs")
	beforeMetrics := queryUint64(t, ctx, wConn, "SELECT toUInt64(count()) AS c FROM otel.metrics")

	// Default high-throughput burst (600 traces = 2,400 spans + 1,200 logs + 612 metrics across gRPC & HTTP!)
	sum, err := RunDemoTraffic(ctx, DemoTrafficOptions{
		GRPCEndpoint: sg.GRPCAddr(),
		HTTPEndpoint: "http://" + sg.HTTPAddr(),
		Concurrency:  4,
	})
	if err != nil {
		t.Fatalf("RunDemoTraffic failed: %v", err)
	}

	t.Logf("Live OTLP Ingest Summary: traces=%d spans=%d logs=%d metrics=%d elapsed=%dms throughput=%.1f events/sec sample_trace_id=%s",
		sum.TracesSent, sum.SpansSent, sum.LogsSent, sum.MetricsSent, sum.ElapsedMs, sum.EventsPerSec, sum.SampleTraceID)

	if sum.TracesSent != 600 || sum.SpansSent != 2400 || sum.LogsSent != 1200 || sum.MetricsSent <= 600 {
		t.Fatalf("unexpected sent counts: %+v", sum)
	}
	if sum.ElapsedMs >= 2500 {
		t.Fatalf("expected default RunDemoTraffic to complete in <2500ms, took %dms", sum.ElapsedMs)
	}
	if sum.EventsPerSec <= 0 || len(sum.SampleTraceID) != 32 {
		t.Fatalf("expected positive EventsPerSec and 32-char hex SampleTraceID, got %+v", sum)
	}

	afterSpans := queryUint64(t, ctx, wConn, "SELECT toUInt64(count()) AS c FROM otel.traces")
	afterLogs := queryUint64(t, ctx, wConn, "SELECT toUInt64(count()) AS c FROM otel.logs")
	afterMetrics := queryUint64(t, ctx, wConn, "SELECT toUInt64(count()) AS c FROM otel.metrics")

	if int(afterSpans-beforeSpans) != sum.SpansSent {
		t.Fatalf("otel.traces delta mismatch: got %d, want %d", afterSpans-beforeSpans, sum.SpansSent)
	}
	if int(afterLogs-beforeLogs) != sum.LogsSent {
		t.Fatalf("otel.logs delta mismatch: got %d, want %d", afterLogs-beforeLogs, sum.LogsSent)
	}
	if int(afterMetrics-beforeMetrics) != sum.MetricsSent {
		t.Fatalf("otel.metrics delta mismatch: got %d, want %d", afterMetrics-beforeMetrics, sum.MetricsSent)
	}

	// Verify 4-hop trace correlation & stripe-eu-fallback 502 anomaly for SampleTraceID (idx 0 is an anomaly!)
	spanRows, _, err := wConn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
		SQL: fmt.Sprintf(`
			SELECT service_name, span_name, span_id, parent_span_id, status_code, http_status, payment_gateway
			FROM otel.traces
			WHERE trace_id = '%s'
			ORDER BY timestamp ASC
		`, sum.SampleTraceID),
		Limits: storage.DefaultExecutionLimits(false),
	})
	if err != nil {
		t.Fatalf("query correlated sample trace spans: %v", err)
	}
	if len(spanRows) != 4 {
		t.Fatalf("expected 4 correlated spans for sample trace %s, got %d", sum.SampleTraceID, len(spanRows))
	}

	corrLogs := queryUint64(t, ctx, wConn, fmt.Sprintf(
		"SELECT toUInt64(count()) AS c FROM otel.logs WHERE trace_id = '%s'", sum.SampleTraceID,
	))
	if corrLogs != 2 {
		t.Fatalf("expected 2 correlated logs for sample trace %s, got %d", sum.SampleTraceID, corrLogs)
	}

	anomalySpans := queryUint64(t, ctx, wConn, fmt.Sprintf(
		"SELECT toUInt64(count()) AS c FROM otel.traces WHERE trace_id = '%s' AND payment_gateway = 'stripe-eu-fallback' AND http_status = 502 AND status_code = 'ERROR'",
		sum.SampleTraceID,
	))
	if anomalySpans != 4 {
		t.Fatalf("expected 4 stripe-eu-fallback HTTP 502 ERROR spans on sample anomaly trace, got %d", anomalySpans)
	}

	// Verify Duration-bounded load generation mode as well
	durSum, err := RunDemoTraffic(ctx, DemoTrafficOptions{
		GRPCEndpoint: sg.GRPCAddr(),
		Duration:     80 * time.Millisecond,
		Concurrency:  2,
	})
	if err != nil {
		t.Fatalf("RunDemoTraffic (duration mode) failed: %v", err)
	}
	if durSum.TracesSent == 0 || durSum.SpansSent != durSum.TracesSent*4 || durSum.EventsPerSec <= 0 {
		t.Fatalf("unexpected duration-mode summary: %+v", durSum)
	}
	t.Logf("Duration-mode OTLP gRPC Summary: traces=%d spans=%d logs=%d metrics=%d elapsed=%dms throughput=%.1f events/sec",
		durSum.TracesSent, durSum.SpansSent, durSum.LogsSent, durSum.MetricsSent, durSum.ElapsedMs, durSum.EventsPerSec)
}

func TestLiveOTLPHTTPJSONGzipMetricsAndLiveBurst(t *testing.T) {
	wConn := openLiveClickHouse(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	rec := NewReceiver(func(context.Context) (storage.WritableEngineConn, string, error) {
		return wConn, "otel", nil
	})

	sg, err := rec.StartListeners(ctx, "", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("StartListeners HTTP-only failed: %v", err)
	}
	defer func() { _ = sg.Close(context.Background()) }()
	baseURL := "http://" + sg.HTTPAddr()

	traceHex := randomHex(16)
	rootSpanHex := randomHex(8)
	childSpanHex := randomHex(8)
	nowNs := time.Now().UTC().UnixNano()

	// 1. Canonical OTLP/JSON traces compressed with gzip
	tracesJSON := fmt.Sprintf(`{
		"resourceSpans": [{
			"resource": {
				"attributes": [
					{"key": "service.name", "value": {"stringValue": "otlp-json-test-svc"}},
					{"key": "tenant.id", "value": {"stringValue": "globex-eu"}},
					{"key": "deployment.region", "value": {"stringValue": "eu-central-1"}}
				]
			},
			"scopeSpans": [{
				"spans": [
					{
						"traceId": "%s",
						"spanId": "%s",
						"parentSpanId": "",
						"name": "POST /v1/pay",
						"startTimeUnixNano": "%d",
						"endTimeUnixNano": "%d",
						"status": {"code": "STATUS_CODE_ERROR"},
						"attributes": [
							{"key": "payment_gateway", "value": {"stringValue": "stripe-eu-fallback"}},
							{"key": "http.response.status_code", "value": {"intValue": "502"}}
						]
					},
					{
						"traceId": "%s",
						"spanId": "%s",
						"parentSpanId": "%s",
						"name": "Gateway::Charge",
						"startTimeUnixNano": "%d",
						"endTimeUnixNano": "%d",
						"status": {"code": 2},
						"attributes": [
							{"key": "payment_gateway", "value": {"stringValue": "stripe-eu-fallback"}},
							{"key": "http.status_code", "value": {"intValue": 502}}
						]
					}
				]
			}]
		}]
	}`, traceHex, rootSpanHex, nowNs, nowNs+125_000_000, traceHex, childSpanHex, rootSpanHex, nowNs+5_000_000, nowNs+115_000_000)

	postGzipJSON(t, baseURL+"/v1/traces", tracesJSON)

	// 2. Non-canonical flexible JSON casing fallback (PascalCase + "ERROR")
	flexTraceHex := randomHex(16)
	flexSpanHex := randomHex(8)
	flexTracesJSON := fmt.Sprintf(`{
		"ResourceSpans": [{
			"Resource": {"Attributes": [{"Key": "service.name", "Value": {"StringValue": "flex-json-svc"}}]},
			"ScopeSpans": [{
				"Spans": [{
					"TraceId": "%s",
					"SpanId": "%s",
					"Name": "Flex::Op",
					"StartTimeUnixNano": %d,
					"EndTimeUnixNano": %d,
					"Status": {"Code": "ERROR"},
					"Attributes": [{"Key": "http.status_code", "Value": {"IntValue": 503}}]
				}]
			}]
		}]
	}`, flexTraceHex, flexSpanHex, nowNs, nowNs+42_000_000)
	postGzipJSON(t, baseURL+"/v1/traces", flexTracesJSON)

	// 3. Gzipped OTLP/JSON Logs correlated with traceHex & childSpanHex
	logsJSON := fmt.Sprintf(`{
		"resourceLogs": [{
			"resource": {
				"attributes": [
					{"key": "service.name", "value": {"stringValue": "otlp-json-test-svc"}},
					{"key": "tenant.id", "value": {"stringValue": "globex-eu"}}
				]
			},
			"scopeLogs": [{
				"logRecords": [{
					"timeUnixNano": "%d",
					"severityText": "ERROR",
					"body": {"stringValue": "HTTP 502 from stripe-eu-fallback during JSON gzip test"},
					"traceId": "%s",
					"spanId": "%s",
					"attributes": [
						{"key": "payment_gateway", "value": {"stringValue": "stripe-eu-fallback"}},
						{"key": "region", "value": {"stringValue": "eu-central-1"}}
					]
				}]
			}]
		}]
	}`, nowNs+50_000_000, traceHex, childSpanHex)
	postGzipJSON(t, baseURL+"/v1/logs", logsJSON)

	// 4. OTLP/JSON Metrics covering Gauge, Sum, AND Histogram (count/sum)
	metricTag := "otlp_test_metric_" + randomHex(4)
	metricsJSON := fmt.Sprintf(`{
		"resourceMetrics": [{
			"resource": {
				"attributes": [{"key": "service.name", "value": {"stringValue": "otlp-json-test-svc"}}]
			},
			"scopeMetrics": [{
				"metrics": [
					{
						"name": "%s.gauge",
						"unit": "ms",
						"gauge": {
							"dataPoints": [{"timeUnixNano": "%d", "asDouble": 88.5, "attributes": [{"key": "env", "value": {"stringValue": "test"}}]}]
						}
					},
					{
						"name": "%s.sum",
						"unit": "1",
						"sum": {
							"dataPoints": [{"timeUnixNano": "%d", "asInt": "42", "attributes": [{"key": "status", "value": {"stringValue": "502"}}]}]
						}
					},
					{
						"name": "%s.hist",
						"unit": "ms",
						"histogram": {
							"dataPoints": [{"timeUnixNano": "%d", "count": "4", "sum": 500.0, "attributes": [{"key": "route", "value": {"stringValue": "/v1/pay"}}]}]
						}
					}
				]
			}]
		}]
	}`, metricTag, nowNs, metricTag, nowNs, metricTag, nowNs)
	postGzipJSON(t, baseURL+"/v1/metrics", metricsJSON)

	// Verify JSON spans, flex spans, logs, and all 3 metric types in ClickHouse MergeTree!
	if got := queryUint64(t, ctx, wConn, fmt.Sprintf(
		"SELECT toUInt64(count()) AS c FROM otel.traces WHERE trace_id = '%s' AND tenant_id = 'globex-eu' AND http_status = 502 AND region = 'eu-central-1'",
		traceHex,
	)); got != 2 {
		t.Fatalf("expected 2 gzipped JSON spans in otel.traces for %s, got %d", traceHex, got)
	}

	if got := queryUint64(t, ctx, wConn, fmt.Sprintf(
		"SELECT toUInt64(count()) AS c FROM otel.traces WHERE trace_id = '%s' AND service_name = 'flex-json-svc' AND http_status = 503 AND status_code = 'ERROR'",
		flexTraceHex,
	)); got != 1 {
		t.Fatalf("expected 1 flexible JSON span in otel.traces for %s, got %d", flexTraceHex, got)
	}

	if got := queryUint64(t, ctx, wConn, fmt.Sprintf(
		"SELECT toUInt64(count()) AS c FROM otel.logs WHERE trace_id = '%s' AND span_id = '%s' AND severity_text = 'ERROR'",
		traceHex, childSpanHex,
	)); got != 1 {
		t.Fatalf("expected 1 correlated log in otel.logs for trace=%s span=%s, got %d", traceHex, childSpanHex, got)
	}

	mRows, _, err := wConn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
		SQL: fmt.Sprintf(
			"SELECT metric_name, value FROM otel.metrics WHERE startsWith(metric_name, '%s.') ORDER BY metric_name ASC",
			metricTag,
		),
		Limits: storage.DefaultExecutionLimits(false),
	})
	if err != nil {
		t.Fatalf("query otel.metrics: %v", err)
	}
	if len(mRows) != 3 {
		t.Fatalf("expected 3 metric rows (gauge, hist, sum), got %d: %+v", len(mRows), mRows)
	}
	// Sorted alphabetically: .gauge (88.5), .hist (500/4 = 125.0), .sum (42.0)
	wantVals := []float64{88.5, 125.0, 42.0}
	for i, want := range wantVals {
		got, _ := mRows[i]["value"].(float64)
		if got != want {
			t.Fatalf("metric[%d] (%v) value=%v, want %v", i, mRows[i]["metric_name"], got, want)
		}
	}

	// 5. Verify EmitLiveBurst writes correlated rows across otel.traces, otel.logs, genai.agent_runs, and commerce.orders_wide
	burstTraceID, spCnt, lgCnt, err := rec.EmitLiveBurst(ctx)
	if err != nil {
		t.Fatalf("EmitLiveBurst failed: %v", err)
	}
	if spCnt != 3 || lgCnt != 2 || len(burstTraceID) != 32 {
		t.Fatalf("unexpected EmitLiveBurst return: trace=%q spans=%d logs=%d", burstTraceID, spCnt, lgCnt)
	}

	if got := queryUint64(t, ctx, wConn, fmt.Sprintf("SELECT toUInt64(count()) AS c FROM otel.traces WHERE trace_id = '%s'", burstTraceID)); got != 3 {
		t.Fatalf("expected 3 burst spans in otel.traces, got %d", got)
	}
	if got := queryUint64(t, ctx, wConn, fmt.Sprintf("SELECT toUInt64(count()) AS c FROM otel.logs WHERE trace_id = '%s'", burstTraceID)); got != 2 {
		t.Fatalf("expected 2 burst logs in otel.logs, got %d", got)
	}
	if got := queryUint64(t, ctx, wConn, fmt.Sprintf("SELECT toUInt64(count()) AS c FROM genai.agent_runs WHERE trace_id = '%s'", burstTraceID)); got != 1 {
		t.Fatalf("expected 1 correlated genai.agent_runs row for burst trace %s, got %d", burstTraceID, got)
	}
	if got := queryUint64(t, ctx, wConn, fmt.Sprintf("SELECT toUInt64(count()) AS c FROM commerce.orders_wide WHERE cart_trace_id = '%s'", burstTraceID)); got != 1 {
		t.Fatalf("expected 1 correlated commerce.orders_wide row for burst trace %s, got %d", burstTraceID, got)
	}
}

type mockLegacyConn struct {
	storage.EngineConn
	mu      sync.Mutex
	inserts map[string][][]any
	ddls    []string
}

func (m *mockLegacyConn) QueryJSONRows(context.Context, storage.QueryExecutionRequest) ([]map[string]any, []storage.ColumnMetaLite, error) {
	return []map[string]any{{"database": "meridian", "name": "distributed_spans"}}, nil, nil
}

func (m *mockLegacyConn) ExecDDL(_ context.Context, sql string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ddls = append(m.ddls, sql)
	return nil
}

func (m *mockLegacyConn) InsertRows(_ context.Context, table string, _ []string, rows [][]any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.inserts == nil {
		m.inserts = make(map[string][][]any)
	}
	m.inserts[table] = append(m.inserts[table], rows...)
	return nil
}

func TestLegacyMeridianFallbackWriter(t *testing.T) {
	mock := &mockLegacyConn{}
	rec := NewReceiver(func(context.Context) (storage.WritableEngineConn, string, error) {
		return mock, "meridian", nil
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/traces", bytes.NewBufferString(`{
		"resourceSpans": [{
			"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "rail-gateway"}}]},
			"scopeSpans": [{"spans": [{"traceId": "0102030405060708090a0b0c0d0e0f10", "spanId": "0102030405060708", "name": "Wire::Settle"}]}]
		}]
	}`))
	w := httptest.NewRecorder()
	rec.HandleTracesHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("legacy HandleTracesHTTP failed: status=%d body=%s", w.Code, w.Body.String())
	}

	if got := len(mock.inserts["`meridian`.`distributed_spans`"]); got != 1 {
		t.Fatalf("expected 1 row in meridian.distributed_spans, got %d", got)
	}
}

func postGzipJSON(t *testing.T, url, payload string) {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write([]byte(payload)); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}

	req, err := http.NewRequest(http.MethodPost, url, &buf)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST %s status=%d body=%s", url, resp.StatusCode, string(body))
	}
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("POST %s invalid JSON response %q: %v", url, string(body), err)
	}
}

func queryUint64(t *testing.T, ctx context.Context, conn storage.EngineConn, sql string) uint64 {
	t.Helper()
	rows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
		SQL:    sql,
		Limits: storage.DefaultExecutionLimits(false),
	})
	if err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	if len(rows) == 0 {
		return 0
	}
	switch v := rows[0]["c"].(type) {
	case uint64:
		return v
	case int64:
		return uint64(v)
	case float64:
		return uint64(v)
	default:
		t.Fatalf("unexpected count type %T (%v) for %q", rows[0]["c"], rows[0]["c"], sql)
		return 0
	}
}
