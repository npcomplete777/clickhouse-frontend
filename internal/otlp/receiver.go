package otlp

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
)

const maxOTLPBodyBytes = 64 << 20 // 64 MiB per HTTP export batch

type targetSchemaProfile struct {
	useOTel           bool
	hasGenAI          bool
	hasCommerce       bool
	hasLegacyMeridian bool
}

// Receiver accepts OTLP/gRPC (:4317) and OTLP/HTTP (:4318 / main router) Protobuf & JSON
// payloads (/v1/traces, /v1/logs, /v1/metrics) and writes directly into ClickHouse tables.
type Receiver struct {
	resolveConn func(ctx context.Context) (storage.WritableEngineConn, string, error)

	schemaMu          sync.RWMutex
	schemaCache       map[string]targetSchemaProfile
	legacyMetricsInit map[string]bool
	initMu            sync.Mutex
}

func NewReceiver(resolver func(ctx context.Context) (storage.WritableEngineConn, string, error)) *Receiver {
	return &Receiver{
		resolveConn:       resolver,
		schemaCache:       make(map[string]targetSchemaProfile),
		legacyMetricsInit: make(map[string]bool),
	}
}

const (
	ddlCreateOTelDB = `CREATE DATABASE IF NOT EXISTS otel`

	ddlCreateOTelTraces = `
CREATE TABLE IF NOT EXISTS otel.traces (
    timestamp DateTime64(3),
    tenant_id LowCardinality(String),
    service_name LowCardinality(String),
    span_name LowCardinality(String),
    trace_id String,
    span_id String,
    parent_span_id String,
    duration_ns UInt64,
    duration_ms Float64,
    status_code LowCardinality(String),
    http_status UInt16,
    region LowCardinality(String),
    payment_gateway LowCardinality(String),
    resource_attributes Map(LowCardinality(String), String),
    span_attributes JSON
) ENGINE = MergeTree
PARTITION BY toYYYYMMDD(timestamp)
ORDER BY (service_name, toStartOfMinute(timestamp), trace_id)
SETTINGS index_granularity = 2048`

	ddlCreateOTelLogs = `
CREATE TABLE IF NOT EXISTS otel.logs (
    timestamp DateTime64(3),
    tenant_id LowCardinality(String),
    service_name LowCardinality(String),
    severity_text LowCardinality(String),
    body String,
    trace_id String,
    span_id String,
    region LowCardinality(String),
    payment_gateway LowCardinality(String),
    resource_attributes Map(LowCardinality(String), String),
    log_attributes JSON
) ENGINE = MergeTree
PARTITION BY toYYYYMMDD(timestamp)
ORDER BY (service_name, severity_text, toStartOfMinute(timestamp))
SETTINGS index_granularity = 2048`

	ddlCreateOTelMetrics = `
CREATE TABLE IF NOT EXISTS otel.metrics (
    timestamp DateTime64(3),
    service_name LowCardinality(String),
    metric_name LowCardinality(String),
    metric_unit LowCardinality(String),
    value Float64,
    attributes Map(LowCardinality(String), String)
) ENGINE = MergeTree
PARTITION BY toYYYYMMDD(timestamp)
ORDER BY (metric_name, service_name, toStartOfMinute(timestamp))
SETTINGS index_granularity = 2048`
)

func (rec *Receiver) resolveSchemaProfile(ctx context.Context, conn storage.WritableEngineConn, db string) (targetSchemaProfile, error) {
	cacheKey := fmt.Sprintf("%p|%s", conn, db)

	rec.schemaMu.RLock()
	if prof, ok := rec.schemaCache[cacheKey]; ok {
		rec.schemaMu.RUnlock()
		return prof, nil
	}
	rec.schemaMu.RUnlock()

	rec.initMu.Lock()
	defer rec.initMu.Unlock()

	rec.schemaMu.RLock()
	if prof, ok := rec.schemaCache[cacheKey]; ok {
		rec.schemaMu.RUnlock()
		return prof, nil
	}
	rec.schemaMu.RUnlock()

	safeDB := strings.ReplaceAll(db, "'", "")
	extraClause := ""
	if safeDB != "" && safeDB != "otel" {
		extraClause = fmt.Sprintf(" OR (database = '%s' AND name = 'distributed_spans')", safeDB)
	}

	checkSQL := fmt.Sprintf(`
		SELECT database, name
		FROM system.tables
		WHERE (database = 'otel' AND name IN ('traces', 'logs', 'metrics'))
		   OR (database = 'genai' AND name = 'agent_runs')
		   OR (database = 'commerce' AND name = 'orders_wide')%s
	`, extraClause)

	rows, _, err := conn.QueryJSONRows(ctx, storage.QueryExecutionRequest{
		SQL:    checkSQL,
		Limits: storage.DefaultExecutionLimits(false),
	})

	var hasOTelTraces, hasOTelLogs, hasOTelMetrics bool
	var prof targetSchemaProfile
	if err == nil {
		for _, row := range rows {
			dName, _ := row["database"].(string)
			tName, _ := row["name"].(string)
			switch {
			case dName == "otel" && tName == "traces":
				hasOTelTraces = true
			case dName == "otel" && tName == "logs":
				hasOTelLogs = true
			case dName == "otel" && tName == "metrics":
				hasOTelMetrics = true
			case dName == "genai" && tName == "agent_runs":
				prof.hasGenAI = true
			case dName == "commerce" && tName == "orders_wide":
				prof.hasCommerce = true
			case dName == db && tName == "distributed_spans":
				prof.hasLegacyMeridian = true
			}
		}
	}

	if db == "otel" || hasOTelTraces {
		prof.useOTel = true
		if !hasOTelTraces || !hasOTelLogs || !hasOTelMetrics {
			if err := conn.ExecDDL(ctx, ddlCreateOTelDB); err != nil {
				return prof, fmt.Errorf("create otel database: %w", err)
			}
			if !hasOTelTraces {
				if err := conn.ExecDDL(ctx, ddlCreateOTelTraces); err != nil {
					return prof, fmt.Errorf("create otel.traces: %w", err)
				}
			}
			if !hasOTelLogs {
				if err := conn.ExecDDL(ctx, ddlCreateOTelLogs); err != nil {
					return prof, fmt.Errorf("create otel.logs: %w", err)
				}
			}
			if !hasOTelMetrics {
				if err := conn.ExecDDL(ctx, ddlCreateOTelMetrics); err != nil {
					return prof, fmt.Errorf("create otel.metrics: %w", err)
				}
			}
		}
	}

	rec.schemaMu.Lock()
	rec.schemaCache[cacheKey] = prof
	rec.schemaMu.Unlock()
	return prof, nil
}

func (rec *Receiver) ensureLegacyMetricsTable(ctx context.Context, conn storage.WritableEngineConn, db string) error {
	if db == "" {
		db = "meridian"
	}
	cacheKey := fmt.Sprintf("%p|%s", conn, db)
	rec.schemaMu.RLock()
	ready := rec.legacyMetricsInit[cacheKey]
	rec.schemaMu.RUnlock()
	if ready {
		return nil
	}

	rec.initMu.Lock()
	defer rec.initMu.Unlock()

	rec.schemaMu.RLock()
	ready = rec.legacyMetricsInit[cacheKey]
	rec.schemaMu.RUnlock()
	if ready {
		return nil
	}

	ddl := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS `+"`%s`"+`.`+"`metrics`"+` (
			timestamp DateTime64(3),
			service_name LowCardinality(String),
			metric_name LowCardinality(String),
			metric_unit LowCardinality(String),
			value Float64,
			attributes Map(LowCardinality(String), String)
		) ENGINE = MergeTree
		PARTITION BY toYYYYMMDD(timestamp)
		ORDER BY (metric_name, service_name, toStartOfMinute(timestamp))
		SETTINGS index_granularity = 2048
	`, strings.ReplaceAll(db, "`", ""))
	if err := conn.ExecDDL(ctx, ddl); err != nil {
		return err
	}

	rec.schemaMu.Lock()
	rec.legacyMetricsInit[cacheKey] = true
	rec.schemaMu.Unlock()
	return nil
}

// HandleTracesHTTP accepts OTLP/HTTP Protobuf or JSON (optionally gzip-compressed) on /v1/traces.
func (rec *Receiver) HandleTracesHTTP(w http.ResponseWriter, r *http.Request) {
	raw, isProto, err := readOTLPHTTPBody(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	var req tracepb.TracesData
	if isProto {
		if err := proto.Unmarshal(raw, &req); err != nil {
			http.Error(w, "invalid OTLP protobuf traces payload: "+err.Error(), http.StatusBadRequest)
			return
		}
	} else {
		if err := unmarshalTracesJSON(raw, &req); err != nil {
			http.Error(w, "invalid OTLP JSON traces payload: "+err.Error(), http.StatusBadRequest)
			return
		}
	}

	accepted, statusCode, err := rec.ingestTraces(r.Context(), &req)
	if err != nil {
		http.Error(w, err.Error(), statusCode)
		return
	}

	writeOTLPHTTPResponse(w, isProto, &emptypb.Empty{}, "accepted_spans", accepted)
}

// HandleLogsHTTP accepts OTLP/HTTP Protobuf or JSON (optionally gzip-compressed) on /v1/logs.
func (rec *Receiver) HandleLogsHTTP(w http.ResponseWriter, r *http.Request) {
	raw, isProto, err := readOTLPHTTPBody(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	var req logspb.LogsData
	if isProto {
		if err := proto.Unmarshal(raw, &req); err != nil {
			http.Error(w, "invalid OTLP protobuf logs payload: "+err.Error(), http.StatusBadRequest)
			return
		}
	} else {
		if err := unmarshalLogsJSON(raw, &req); err != nil {
			http.Error(w, "invalid OTLP JSON logs payload: "+err.Error(), http.StatusBadRequest)
			return
		}
	}

	accepted, statusCode, err := rec.ingestLogs(r.Context(), &req)
	if err != nil {
		http.Error(w, err.Error(), statusCode)
		return
	}

	writeOTLPHTTPResponse(w, isProto, &emptypb.Empty{}, "accepted_logs", accepted)
}

// HandleMetricsHTTP accepts OTLP/HTTP Protobuf or JSON (optionally gzip-compressed) on /v1/metrics.
func (rec *Receiver) HandleMetricsHTTP(w http.ResponseWriter, r *http.Request) {
	raw, isProto, err := readOTLPHTTPBody(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	var req metricspb.MetricsData
	if isProto {
		if err := proto.Unmarshal(raw, &req); err != nil {
			http.Error(w, "invalid OTLP protobuf metrics payload: "+err.Error(), http.StatusBadRequest)
			return
		}
	} else {
		if err := unmarshalMetricsJSON(raw, &req); err != nil {
			http.Error(w, "invalid OTLP JSON metrics payload: "+err.Error(), http.StatusBadRequest)
			return
		}
	}

	accepted, statusCode, err := rec.ingestMetrics(r.Context(), &req)
	if err != nil {
		http.Error(w, err.Error(), statusCode)
		return
	}

	writeOTLPHTTPResponse(w, isProto, &emptypb.Empty{}, "accepted_metrics", accepted)
}

// IngestTraces writes an OTLP TracesData batch (wire-identical to ExportTraceServiceRequest) directly into ClickHouse.
func (rec *Receiver) IngestTraces(ctx context.Context, req *tracepb.TracesData) (int, error) {
	n, _, err := rec.ingestTraces(ctx, req)
	return n, err
}

// IngestLogs writes an OTLP LogsData batch (wire-identical to ExportLogsServiceRequest) directly into ClickHouse.
func (rec *Receiver) IngestLogs(ctx context.Context, req *logspb.LogsData) (int, error) {
	n, _, err := rec.ingestLogs(ctx, req)
	return n, err
}

// IngestMetrics writes an OTLP MetricsData batch (wire-identical to ExportMetricsServiceRequest) directly into ClickHouse.
func (rec *Receiver) IngestMetrics(ctx context.Context, req *metricspb.MetricsData) (int, error) {
	n, _, err := rec.ingestMetrics(ctx, req)
	return n, err
}

func (rec *Receiver) ingestTraces(ctx context.Context, req *tracepb.TracesData) (int, int, error) {
	conn, db, err := rec.resolveConn(ctx)
	if err != nil {
		return 0, http.StatusBadRequest, err
	}
	if req == nil || len(req.ResourceSpans) == 0 {
		return 0, http.StatusOK, nil
	}

	prof, err := rec.resolveSchemaProfile(ctx, conn, db)
	if err != nil {
		return 0, http.StatusInternalServerError, err
	}

	var rows [][]any
	for _, rs := range req.ResourceSpans {
		var resKVs []*commonpb.KeyValue
		if rs.GetResource() != nil {
			resKVs = rs.GetResource().GetAttributes()
		}
		resAttrs := flattenProtoAttributes(resKVs)
		svc := firstNonEmpty(resAttrs["service.name"], resAttrs["service_name"], "unknown-service")

		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				startTs := unixNanoToTime(sp.GetStartTimeUnixNano(), 0)
				durNs := uint64(0)
				if sp.GetEndTimeUnixNano() > sp.GetStartTimeUnixNano() && sp.GetStartTimeUnixNano() > 0 {
					durNs = sp.GetEndTimeUnixNano() - sp.GetStartTimeUnixNano()
				}
				durMs := float64(durNs) / 1e6

				traceID := decodeIDBytes(sp.GetTraceId(), false)
				spanID := decodeIDBytes(sp.GetSpanId(), false)
				parentSpanID := decodeIDBytes(sp.GetParentSpanId(), true)

				spanName := sp.GetName()
				if spanName == "" {
					spanName = "unnamed-span"
				}

				statusCode := "OK"
				if sp.GetStatus() != nil && sp.GetStatus().GetCode() == tracepb.Status_STATUS_CODE_ERROR {
					statusCode = "ERROR"
				}

				spanFlat := flattenProtoAttributes(sp.GetAttributes())
				spanSvc := svc
				if spanSvc == "unknown-service" && spanFlat["service.name"] != "" {
					spanSvc = spanFlat["service.name"]
				}

				if prof.useOTel {
					tenantID := firstNonEmpty(
						spanFlat["tenant.id"], spanFlat["tenant_id"],
						resAttrs["tenant.id"], resAttrs["tenant_id"],
						"acme-corp",
					)
					region := firstNonEmpty(
						spanFlat["deployment.region"], spanFlat["cloud.region"], spanFlat["region"],
						resAttrs["deployment.region"], resAttrs["cloud.region"], resAttrs["region"],
						"us-east-1",
					)
					gateway := firstNonEmpty(
						spanFlat["payment_gateway"], spanFlat["payment.gateway"],
						resAttrs["payment_gateway"], resAttrs["payment.gateway"],
						"adyen-global",
					)
					httpStatus := extractHTTPStatus(sp.GetAttributes(), resKVs, 200)
					spanJSON := marshalProtoAttributesJSON(sp.GetAttributes())

					rows = append(rows, []any{
						startTs,
						tenantID,
						spanSvc,
						spanName,
						traceID,
						spanID,
						parentSpanID,
						durNs,
						durMs,
						statusCode,
						httpStatus,
						region,
						gateway,
						resAttrs,
						spanJSON,
					})
				} else {
					rows = append(rows, []any{
						startTs,
						traceID,
						spanID,
						parentSpanID,
						spanSvc,
						spanName,
						durNs,
						durMs,
						statusCode,
						resAttrs,
						spanFlat,
					})
				}
			}
		}
	}

	if len(rows) > 0 {
		if prof.useOTel {
			err = conn.InsertRows(
				ctx,
				"`otel`.`traces`",
				[]string{
					"timestamp", "tenant_id", "service_name", "span_name", "trace_id", "span_id", "parent_span_id",
					"duration_ns", "duration_ms", "status_code", "http_status", "region", "payment_gateway",
					"resource_attributes", "span_attributes",
				},
				rows,
			)
		} else {
			err = conn.InsertRows(
				ctx,
				fmt.Sprintf("`%s`.`distributed_spans`", db),
				[]string{"start_time", "trace_id", "span_id", "parent_span_id", "service", "operation", "duration_ns", "duration_ms", "status", "resource", "span_attrs"},
				rows,
			)
		}
		if err != nil {
			return 0, http.StatusInternalServerError, fmt.Errorf("insert traces failed: %w", err)
		}
	}

	return len(rows), http.StatusOK, nil
}

func (rec *Receiver) ingestLogs(ctx context.Context, req *logspb.LogsData) (int, int, error) {
	conn, db, err := rec.resolveConn(ctx)
	if err != nil {
		return 0, http.StatusBadRequest, err
	}
	if req == nil || len(req.ResourceLogs) == 0 {
		return 0, http.StatusOK, nil
	}

	prof, err := rec.resolveSchemaProfile(ctx, conn, db)
	if err != nil {
		return 0, http.StatusInternalServerError, err
	}

	var rows [][]any
	for _, rl := range req.ResourceLogs {
		var resKVs []*commonpb.KeyValue
		if rl.GetResource() != nil {
			resKVs = rl.GetResource().GetAttributes()
		}
		resAttrs := flattenProtoAttributes(resKVs)
		svc := firstNonEmpty(resAttrs["service.name"], resAttrs["service_name"], "unknown-service")

		for _, sl := range rl.GetScopeLogs() {
			for _, lr := range sl.GetLogRecords() {
				ts := unixNanoToTime(lr.GetTimeUnixNano(), lr.GetObservedTimeUnixNano())
				sev := normalizeSeverity(lr.GetSeverityText(), lr.GetSeverityNumber())
				body := anyValueToString(lr.GetBody())

				logFlat := flattenProtoAttributes(lr.GetAttributes())
				traceID := decodeIDBytes(lr.GetTraceId(), true)
				if traceID == "" {
					traceID = firstNonEmpty(logFlat["trace_id"], logFlat["traceId"])
				}
				spanID := decodeIDBytes(lr.GetSpanId(), true)
				if spanID == "" {
					spanID = firstNonEmpty(logFlat["span_id"], logFlat["spanId"])
				}

				logSvc := svc
				if logSvc == "unknown-service" && logFlat["service.name"] != "" {
					logSvc = logFlat["service.name"]
				}

				logJSON := marshalProtoAttributesJSON(lr.GetAttributes())

				if prof.useOTel {
					tenantID := firstNonEmpty(
						logFlat["tenant.id"], logFlat["tenant_id"],
						resAttrs["tenant.id"], resAttrs["tenant_id"],
						"acme-corp",
					)
					region := firstNonEmpty(
						logFlat["deployment.region"], logFlat["cloud.region"], logFlat["region"],
						resAttrs["deployment.region"], resAttrs["cloud.region"], resAttrs["region"],
						"us-east-1",
					)
					gateway := firstNonEmpty(
						logFlat["payment_gateway"], logFlat["payment.gateway"],
						resAttrs["payment_gateway"], resAttrs["payment.gateway"],
						"adyen-global",
					)

					rows = append(rows, []any{
						ts,
						tenantID,
						logSvc,
						sev,
						body,
						traceID,
						spanID,
						region,
						gateway,
						resAttrs,
						logJSON,
					})
				} else {
					rows = append(rows, []any{
						ts,
						logSvc,
						sev,
						body,
						traceID,
						spanID,
						resAttrs,
						logJSON,
					})
				}
			}
		}
	}

	if len(rows) > 0 {
		if prof.useOTel {
			err = conn.InsertRows(
				ctx,
				"`otel`.`logs`",
				[]string{
					"timestamp", "tenant_id", "service_name", "severity_text", "body",
					"trace_id", "span_id", "region", "payment_gateway", "resource_attributes", "log_attributes",
				},
				rows,
			)
		} else {
			err = conn.InsertRows(
				ctx,
				fmt.Sprintf("`%s`.`runtime_logs`", db),
				[]string{"ts", "service", "level", "message", "trace_id", "span_id", "resource", "attrs"},
				rows,
			)
		}
		if err != nil {
			return 0, http.StatusInternalServerError, fmt.Errorf("insert logs failed: %w", err)
		}
	}

	return len(rows), http.StatusOK, nil
}

func (rec *Receiver) ingestMetrics(ctx context.Context, req *metricspb.MetricsData) (int, int, error) {
	conn, db, err := rec.resolveConn(ctx)
	if err != nil {
		return 0, http.StatusBadRequest, err
	}
	if req == nil || len(req.ResourceMetrics) == 0 {
		return 0, http.StatusOK, nil
	}

	prof, err := rec.resolveSchemaProfile(ctx, conn, db)
	if err != nil {
		return 0, http.StatusInternalServerError, err
	}

	var rows [][]any
	for _, rm := range req.ResourceMetrics {
		var resKVs []*commonpb.KeyValue
		if rm.GetResource() != nil {
			resKVs = rm.GetResource().GetAttributes()
		}
		resAttrs := flattenProtoAttributes(resKVs)
		svc := firstNonEmpty(resAttrs["service.name"], resAttrs["service_name"], "unknown-service")

		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				mName := m.GetName()
				if mName == "" {
					mName = "unnamed_metric"
				}
				mUnit := m.GetUnit()

				if g := m.GetGauge(); g != nil {
					for _, dp := range g.GetDataPoints() {
						ts := unixNanoToTime(dp.GetTimeUnixNano(), dp.GetStartTimeUnixNano())
						attrs := mergeMetricAttributes(resAttrs, dp.GetAttributes(), "gauge")
						rows = append(rows, []any{ts, svc, mName, mUnit, numberDataPointValue(dp), attrs})
					}
				}
				if s := m.GetSum(); s != nil {
					for _, dp := range s.GetDataPoints() {
						ts := unixNanoToTime(dp.GetTimeUnixNano(), dp.GetStartTimeUnixNano())
						attrs := mergeMetricAttributes(resAttrs, dp.GetAttributes(), "sum")
						rows = append(rows, []any{ts, svc, mName, mUnit, numberDataPointValue(dp), attrs})
					}
				}
				if h := m.GetHistogram(); h != nil {
					for _, dp := range h.GetDataPoints() {
						ts := unixNanoToTime(dp.GetTimeUnixNano(), dp.GetStartTimeUnixNano())
						attrs := mergeMetricAttributes(resAttrs, dp.GetAttributes(), "histogram")
						cnt := dp.GetCount()
						attrs["histogram.count"] = strconv.FormatUint(cnt, 10)
						val := float64(cnt)
						if dp.Sum != nil {
							sumVal := dp.GetSum()
							attrs["histogram.sum"] = strconv.FormatFloat(sumVal, 'f', -1, 64)
							if cnt > 0 {
								val = sumVal / float64(cnt)
							} else {
								val = sumVal
							}
						}
						rows = append(rows, []any{ts, svc, mName, mUnit, val, attrs})
					}
				}
				if eh := m.GetExponentialHistogram(); eh != nil {
					for _, dp := range eh.GetDataPoints() {
						ts := unixNanoToTime(dp.GetTimeUnixNano(), dp.GetStartTimeUnixNano())
						attrs := mergeMetricAttributes(resAttrs, dp.GetAttributes(), "exponential_histogram")
						cnt := dp.GetCount()
						attrs["histogram.count"] = strconv.FormatUint(cnt, 10)
						val := float64(cnt)
						if dp.Sum != nil {
							sumVal := dp.GetSum()
							attrs["histogram.sum"] = strconv.FormatFloat(sumVal, 'f', -1, 64)
							if cnt > 0 {
								val = sumVal / float64(cnt)
							} else {
								val = sumVal
							}
						}
						rows = append(rows, []any{ts, svc, mName, mUnit, val, attrs})
					}
				}
				if sumy := m.GetSummary(); sumy != nil {
					for _, dp := range sumy.GetDataPoints() {
						ts := unixNanoToTime(dp.GetTimeUnixNano(), dp.GetStartTimeUnixNano())
						attrs := mergeMetricAttributes(resAttrs, dp.GetAttributes(), "summary")
						cnt := dp.GetCount()
						sumVal := dp.GetSum()
						attrs["summary.count"] = strconv.FormatUint(cnt, 10)
						attrs["summary.sum"] = strconv.FormatFloat(sumVal, 'f', -1, 64)
						val := sumVal
						if cnt > 0 {
							val = sumVal / float64(cnt)
						}
						rows = append(rows, []any{ts, svc, mName, mUnit, val, attrs})
					}
				}
			}
		}
	}

	if len(rows) > 0 {
		targetTable := "`otel`.`metrics`"
		if !prof.useOTel {
			if err := rec.ensureLegacyMetricsTable(ctx, conn, db); err != nil {
				return 0, http.StatusInternalServerError, fmt.Errorf("create legacy metrics table: %w", err)
			}
			targetTable = fmt.Sprintf("`%s`.`metrics`", db)
		}
		err = conn.InsertRows(
			ctx,
			targetTable,
			[]string{"timestamp", "service_name", "metric_name", "metric_unit", "value", "attributes"},
			rows,
		)
		if err != nil {
			return 0, http.StatusInternalServerError, fmt.Errorf("insert metrics failed: %w", err)
		}
	}

	return len(rows), http.StatusOK, nil
}

// EmitLiveBurst synthesizes a live correlated OTLP trace + logs + AI/business ledger event
// across otel.* (+ genai.agent_runs & commerce.orders_wide) or legacy meridian.* tables.
func (rec *Receiver) EmitLiveBurst(ctx context.Context) (string, int, int, error) {
	conn, db, err := rec.resolveConn(ctx)
	if err != nil {
		return "", 0, 0, err
	}

	prof, err := rec.resolveSchemaProfile(ctx, conn, db)
	if err != nil {
		return "", 0, 0, err
	}

	now := time.Now().UTC()
	traceID := randomHex(16)
	rootSpanID := randomHex(8)
	midSpanID := randomHex(8)
	leafSpanID := randomHex(8)

	if prof.useOTel {
		otelSpans := [][]any{
			{
				now.Add(-380 * time.Millisecond), "acme-corp", "frontend", "POST /api/v2/checkout",
				traceID, rootSpanID, "", uint64(375_000_000), 375.0, "OK", uint16(200),
				"us-east-1", "adyen-global",
				map[string]string{"service.name": "frontend", "deployment.region": "us-east-1", "tenant.id": "acme-corp", "ingest": "otlp-live"},
				`{"payment_gateway":"adyen-global","http":{"status_code":200},"retry_count":0,"region":"us-east-1","source":"otlp_live"}`,
			},
			{
				now.Add(-350 * time.Millisecond), "acme-corp", "agent-orchestrator", "Agent::RoutePayment",
				traceID, midSpanID, rootSpanID, uint64(245_000_000), 245.0, "OK", uint16(200),
				"us-east-1", "adyen-global",
				map[string]string{"service.name": "agent-orchestrator", "deployment.region": "us-east-1", "tenant.id": "acme-corp"},
				`{"gen_ai":{"request":{"model":"claude-sonnet-4-5"},"usage":{"input_tokens":1920,"output_tokens":284},"reasoning":{"summary":"stripe-eu-fallback elevated 502 rate detected; routing checkout authorization via adyen-global"}},"payment_gateway":"adyen-global","region":"us-east-1"}`,
			},
			{
				now.Add(-90 * time.Millisecond), "acme-corp", "payment", "PaymentGateway::Authorize",
				traceID, leafSpanID, midSpanID, uint64(74_000_000), 74.0, "OK", uint16(200),
				"us-east-1", "adyen-global",
				map[string]string{"service.name": "payment", "deployment.region": "us-east-1", "tenant.id": "acme-corp"},
				`{"payment_gateway":"adyen-global","http":{"status_code":200},"retry_count":0,"region":"us-east-1"}`,
			},
		}
		if err := conn.InsertRows(
			ctx,
			"`otel`.`traces`",
			[]string{
				"timestamp", "tenant_id", "service_name", "span_name", "trace_id", "span_id", "parent_span_id",
				"duration_ns", "duration_ms", "status_code", "http_status", "region", "payment_gateway",
				"resource_attributes", "span_attributes",
			},
			otelSpans,
		); err != nil {
			return "", 0, 0, err
		}

		otelLogs := [][]any{
			{
				now.Add(-340 * time.Millisecond), "acme-corp", "agent-orchestrator", "INFO",
				"otlp/live: checkout-routing-agent selected adyen-global via claude-sonnet-4-5 (2,204 tok)",
				traceID, midSpanID, "us-east-1", "adyen-global",
				map[string]string{"service.name": "agent-orchestrator", "region": "us-east-1", "tenant.id": "acme-corp"},
				`{"payment_gateway":"adyen-global","http_status":200,"region":"us-east-1","source":"otlp_live"}`,
			},
			{
				now.Add(-55 * time.Millisecond), "acme-corp", "payment", "INFO",
				"otlp/live: checkout authorization completed via adyen-global in 74ms status=200",
				traceID, leafSpanID, "us-east-1", "adyen-global",
				map[string]string{"service.name": "payment", "region": "us-east-1", "tenant.id": "acme-corp"},
				`{"payment_gateway":"adyen-global","http_status":200,"region":"us-east-1","source":"otlp_live"}`,
			},
		}
		if err := conn.InsertRows(
			ctx,
			"`otel`.`logs`",
			[]string{
				"timestamp", "tenant_id", "service_name", "severity_text", "body",
				"trace_id", "span_id", "region", "payment_gateway", "resource_attributes", "log_attributes",
			},
			otelLogs,
		); err != nil {
			return "", 0, 0, err
		}

		if prof.hasGenAI {
			_ = conn.InsertRows(
				ctx,
				"`genai`.`agent_runs`",
				[]string{
					"run_ts", "run_id", "trace_id", "span_id", "tenant_id", "agent_name", "model",
					"prompt_tokens", "reasoning_tokens", "completion_tokens", "latency_ms", "cost_usd",
					"status", "tool_error", "payment_gateway", "attributes",
				},
				[][]any{{
					now.Add(-345 * time.Millisecond),
					"run_live_" + traceID[:12],
					traceID,
					midSpanID,
					"acme-corp",
					"checkout-routing-agent",
					"claude-sonnet-4-5",
					uint32(1920),
					uint32(340),
					uint32(284),
					245.0,
					0.01512,
					"OK",
					"",
					"adyen-global",
					`{"payment_gateway":"adyen-global","tool_name":"authorize_payment","retry_attempts":0,"region":"us-east-1","source":"otlp_live"}`,
				}},
			)
		}

		if prof.hasCommerce {
			_ = conn.InsertRows(
				ctx,
				"`commerce`.`orders_wide`",
				[]string{
					"order_ts", "order_id", "tenant_id", "customer_email", "customer_tier", "region",
					"payment_gateway", "order_total_cents", "order_total_usd", "checkout_status",
					"items_count", "cart_trace_id", "metadata",
				},
				[][]any{{
					now.Add(-50 * time.Millisecond),
					"ord_live_" + traceID[:12],
					"acme-corp",
					"elena.rostova+live@acme-corp.example",
					"enterprise",
					"us-east-1",
					"adyen-global",
					int64(148500),
					1485.00,
					"completed",
					uint16(4),
					traceID,
					`{"payment_gateway":"adyen-global","coupon_applied":false,"warehouse":"us-east-1","source":"otlp_live"}`,
				}},
			)
		}

		if !prof.hasLegacyMeridian {
			return traceID, len(otelSpans), len(otelLogs), nil
		}
	}

	// Legacy meridian.* burst (either standalone fallback or mirrored when connected with Database="meridian")
	if err := emitLegacyMeridianBurst(ctx, conn, db, now, traceID, rootSpanID, midSpanID, leafSpanID); err != nil {
		if !prof.useOTel {
			return "", 0, 0, err
		}
	}

	return traceID, 3, 2, nil
}

func emitLegacyMeridianBurst(
	ctx context.Context,
	conn storage.WritableEngineConn,
	db string,
	now time.Time,
	traceID, rootSpanID, llmSpanID, toolSpanID string,
) error {
	spanRows := [][]any{
		{
			now.Add(-380 * time.Millisecond), traceID, rootSpanID, "", "arbiter-agent",
			"Arbiter::LiveOTLPFailover", uint64(375_000_000), 375.0, "OK",
			map[string]string{"service.name": "arbiter-agent", "pop": "iad-us-1", "ingest": "otlp-http"},
			map[string]string{"gen_ai.agent.name": "sre-rail-arbiter", "workload": "cursor-fast-apply"},
		},
		{
			now.Add(-350 * time.Millisecond), traceID, llmSpanID, rootSpanID, "arbiter-agent",
			"gen_ai.chat claude-sonnet-4-5", uint64(245_000_000), 245.0, "OK",
			map[string]string{"service.name": "arbiter-agent", "pop": "iad-us-1"},
			map[string]string{
				"gen_ai.request.model":       "claude-sonnet-4-5",
				"gen_ai.usage.input_tokens":  "1920",
				"gen_ai.usage.output_tokens": "284",
				"gen_ai.reasoning.summary":   "detected TLS ticket exhaustion on stripe-treasury-legacy; shifting cursor-fast-apply to fednow-iso20022",
			},
		},
		{
			now.Add(-90 * time.Millisecond), traceID, toolSpanID, rootSpanID, "rail-gateway",
			"gen_ai.tool shift_clearing_weight", uint64(74_000_000), 74.0, "OK",
			map[string]string{"service.name": "rail-gateway", "pop": "iad-us-1"},
			map[string]string{"gen_ai.tool.name": "shift_clearing_weight", "target.rail": "fednow-iso20022", "http.status": "200"},
		},
	}
	if err := conn.InsertRows(
		ctx,
		fmt.Sprintf("`%s`.`distributed_spans`", db),
		[]string{"start_time", "trace_id", "span_id", "parent_span_id", "service", "operation", "duration_ns", "duration_ms", "status", "resource", "span_attrs"},
		spanRows,
	); err != nil {
		return err
	}

	logRows := [][]any{
		{
			now.Add(-340 * time.Millisecond), "arbiter-agent", "INFO",
			"otlp/http live: arbiter evaluated iad-us-1 socket pressure via claude-sonnet-4-5 (2,204 tok)",
			traceID, llmSpanID,
			map[string]string{"service.name": "arbiter-agent", "pop": "iad-us-1"},
			`{"gen_ai":{"model":"claude-sonnet-4-5","tokens":2204},"pop":"iad-us-1","source":"otlp_live"}`,
		},
		{
			now.Add(-55 * time.Millisecond), "rail-gateway", "INFO",
			"otlp/http live: weight shift committed -> fednow-iso20022 settled $6,480.00 in 74ms",
			traceID, toolSpanID,
			map[string]string{"service.name": "rail-gateway", "pop": "iad-us-1"},
			`{"http":{"status_code":200},"rail":"fednow-iso20022","pop":"iad-us-1","source":"otlp_live"}`,
		},
	}
	if err := conn.InsertRows(
		ctx,
		fmt.Sprintf("`%s`.`runtime_logs`", db),
		[]string{"ts", "service", "level", "message", "trace_id", "span_id", "resource", "attrs"},
		logRows,
	); err != nil {
		return err
	}

	_ = conn.InsertRows(
		ctx,
		fmt.Sprintf("`%s`.`settlement_ledger`", db),
		[]string{"settled_at", "account_tier", "clearing_rail", "settlement_status", "workload_account", "tx_id", "trace_id", "operator_handle", "amount_usd", "latency_ms", "attempt", "context", "labels"},
		[][]any{{
			now.Add(-50 * time.Millisecond), "principal", "fednow-iso20022", "settled", "cursor-fast-apply",
			"tx_live_" + traceID[:8], traceID, "arbiter-auto@meridian.internal", 6480.00, 74.0, uint8(1),
			`{"pop":"iad-us-1","tls":{"cipher":"TLS_AES_256_GCM_SHA384","resumed":true},"compute":{"gpu":"H200-SXM","tokens_k":194},"quorum_nodes":5}`,
			map[string]string{"release.sha": "a81e04c", "route.policy": "arbiter-failover", "socket.engine": "io_uring"},
		}},
	)
	return nil
}

func readOTLPHTTPBody(r *http.Request) ([]byte, bool, error) {
	if r.Body == nil {
		return nil, false, fmt.Errorf("empty request body")
	}
	defer r.Body.Close()

	var reader io.Reader = r.Body
	if strings.Contains(strings.ToLower(r.Header.Get("Content-Encoding")), "gzip") {
		gz, err := gzip.NewReader(r.Body)
		if err != nil {
			return nil, false, fmt.Errorf("invalid gzip body: %w", err)
		}
		defer gz.Close()
		reader = gz
	}

	raw, err := io.ReadAll(io.LimitReader(reader, maxOTLPBodyBytes))
	if err != nil {
		return nil, false, fmt.Errorf("read request body: %w", err)
	}

	ct := strings.ToLower(r.Header.Get("Content-Type"))
	isProto := strings.Contains(ct, "application/x-protobuf") || strings.Contains(ct, "application/protobuf")
	return raw, isProto, nil
}

func writeOTLPHTTPResponse(w http.ResponseWriter, isProto bool, pbResp proto.Message, countKey string, count int) {
	if isProto {
		out, _ := proto.Marshal(pbResp)
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(out)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		countKey:         count,
		"partialSuccess": map[string]any{},
	})
}

// decodeIDBytes converts binary OTLP TraceId/SpanId bytes into lowercase hex strings.
func decodeIDBytes(b []byte, emptyOnZero bool) string {
	if len(b) == 0 {
		return ""
	}
	if isAllZeroBytes(b) && emptyOnZero {
		return ""
	}
	return hex.EncodeToString(b)
}

// normalizeProtoJSONIDBytes fixes OTLP/JSON hex TraceId/SpanId fields decoded by protojson as unpadded base64.
// Any 4*k-char hex string without '=' padding base64-decodes to 3*k bytes (never 16 or 8 bytes), so re-encoding
// with base64 recovers the exact original hex string before converting to raw binary bytes.
func normalizeProtoJSONIDBytes(b []byte, expectedLen int) []byte {
	if len(b) == 0 || len(b) == expectedLen {
		return b
	}
	if len(b)%3 == 0 {
		orig := base64.StdEncoding.EncodeToString(b)
		if len(orig)%2 == 0 && isHexString(orig) {
			if raw, err := hex.DecodeString(orig); err == nil {
				return raw
			}
		}
	}
	return b
}

func normalizeProtoJSONTraces(req *tracepb.TracesData) {
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			for _, sp := range ss.GetSpans() {
				sp.TraceId = normalizeProtoJSONIDBytes(sp.TraceId, 16)
				sp.SpanId = normalizeProtoJSONIDBytes(sp.SpanId, 8)
				sp.ParentSpanId = normalizeProtoJSONIDBytes(sp.ParentSpanId, 8)
			}
		}
	}
}

func normalizeProtoJSONLogs(req *logspb.LogsData) {
	for _, rl := range req.GetResourceLogs() {
		for _, sl := range rl.GetScopeLogs() {
			for _, lr := range sl.GetLogRecords() {
				lr.TraceId = normalizeProtoJSONIDBytes(lr.TraceId, 16)
				lr.SpanId = normalizeProtoJSONIDBytes(lr.SpanId, 8)
			}
		}
	}
}

func isAllZeroBytes(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func isHexString(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isDigit := c >= '0' && c <= '9'
		isLower := c >= 'a' && c <= 'f'
		isUpper := c >= 'A' && c <= 'F'
		if !isDigit && !isLower && !isUpper {
			return false
		}
	}
	return true
}

func flattenProtoAttributes(kvs []*commonpb.KeyValue) map[string]string {
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		if kv == nil || kv.Key == "" || kv.Value == nil {
			continue
		}
		out[kv.Key] = anyValueToString(kv.Value)
	}
	return out
}

func marshalProtoAttributesJSON(kvs []*commonpb.KeyValue) string {
	if len(kvs) == 0 {
		return "{}"
	}
	root := make(map[string]any, len(kvs))
	for _, kv := range kvs {
		if kv == nil || kv.Key == "" || kv.Value == nil {
			continue
		}
		if v := anyValueToNative(kv.Value); v != nil {
			setNestedJSONPath(root, kv.Key, v)
		}
	}
	if len(root) == 0 {
		return "{}"
	}
	b, err := json.Marshal(root)
	if err != nil {
		return "{}"
	}
	return string(b)
}

func setNestedJSONPath(root map[string]any, rawKey string, val any) {
	rawParts := strings.Split(rawKey, ".")
	parts := make([]string, 0, len(rawParts))
	for _, p := range rawParts {
		if p != "" {
			parts = append(parts, p)
		}
	}
	if len(parts) == 0 {
		return
	}
	cur := root
	for i := 0; i < len(parts)-1; i++ {
		seg := parts[i]
		if existing, ok := cur[seg]; ok {
			if nextMap, ok := existing.(map[string]any); ok {
				cur = nextMap
				continue
			}
		}
		nextMap := make(map[string]any)
		cur[seg] = nextMap
		cur = nextMap
	}
	leaf := parts[len(parts)-1]
	if valMap, ok := val.(map[string]any); ok {
		if existingMap, ok := cur[leaf].(map[string]any); ok {
			for subK, subV := range valMap {
				setNestedJSONPath(existingMap, subK, subV)
			}
			return
		}
	}
	cur[leaf] = val
}

func anyValueToNative(av *commonpb.AnyValue) any {
	if av == nil || av.Value == nil {
		return nil
	}
	switch v := av.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		return v.StringValue
	case *commonpb.AnyValue_IntValue:
		return v.IntValue
	case *commonpb.AnyValue_DoubleValue:
		return v.DoubleValue
	case *commonpb.AnyValue_BoolValue:
		return v.BoolValue
	case *commonpb.AnyValue_BytesValue:
		return hex.EncodeToString(v.BytesValue)
	case *commonpb.AnyValue_ArrayValue:
		if v.ArrayValue == nil {
			return []any{}
		}
		arr := make([]any, 0, len(v.ArrayValue.Values))
		for _, elem := range v.ArrayValue.Values {
			arr = append(arr, anyValueToNative(elem))
		}
		return arr
	case *commonpb.AnyValue_KvlistValue:
		if v.KvlistValue == nil {
			return map[string]any{}
		}
		sub := make(map[string]any, len(v.KvlistValue.Values))
		for _, kv := range v.KvlistValue.Values {
			if kv != nil && kv.Key != "" {
				sub[kv.Key] = anyValueToNative(kv.Value)
			}
		}
		return sub
	default:
		return nil
	}
}

func anyValueToString(av *commonpb.AnyValue) string {
	if av == nil || av.Value == nil {
		return ""
	}
	switch v := av.Value.(type) {
	case *commonpb.AnyValue_StringValue:
		return v.StringValue
	case *commonpb.AnyValue_IntValue:
		return strconv.FormatInt(v.IntValue, 10)
	case *commonpb.AnyValue_DoubleValue:
		return strconv.FormatFloat(v.DoubleValue, 'f', -1, 64)
	case *commonpb.AnyValue_BoolValue:
		return strconv.FormatBool(v.BoolValue)
	case *commonpb.AnyValue_BytesValue:
		return hex.EncodeToString(v.BytesValue)
	default:
		native := anyValueToNative(av)
		if native == nil {
			return ""
		}
		b, _ := json.Marshal(native)
		return string(b)
	}
}

func extractHTTPStatus(spanKVs, resKVs []*commonpb.KeyValue, fallback uint16) uint16 {
	keys := []string{"http.response.status_code", "http.status_code", "http_status", "http.status"}
	for _, list := range [][]*commonpb.KeyValue{spanKVs, resKVs} {
		for _, target := range keys {
			for _, kv := range list {
				if kv == nil || kv.Key != target || kv.Value == nil {
					continue
				}
				switch v := kv.Value.Value.(type) {
				case *commonpb.AnyValue_IntValue:
					if v.IntValue > 0 && v.IntValue <= 65535 {
						return uint16(v.IntValue)
					}
				case *commonpb.AnyValue_DoubleValue:
					if v.DoubleValue > 0 && v.DoubleValue <= 65535 {
						return uint16(v.DoubleValue)
					}
				case *commonpb.AnyValue_StringValue:
					if n, err := strconv.Atoi(strings.TrimSpace(v.StringValue)); err == nil && n > 0 && n <= 65535 {
						return uint16(n)
					}
				}
			}
		}
	}
	return fallback
}

func mergeMetricAttributes(resAttrs map[string]string, dpKVs []*commonpb.KeyValue, metricType string) map[string]string {
	out := make(map[string]string, len(resAttrs)+len(dpKVs)+1)
	for k, v := range resAttrs {
		if k != "service.name" && k != "service_name" {
			out[k] = v
		}
	}
	for _, kv := range dpKVs {
		if kv != nil && kv.Key != "" && kv.Value != nil {
			out[kv.Key] = anyValueToString(kv.Value)
		}
	}
	if _, exists := out["metric_type"]; !exists && metricType != "" {
		out["metric_type"] = metricType
	}
	return out
}

func numberDataPointValue(dp *metricspb.NumberDataPoint) float64 {
	if dp == nil || dp.Value == nil {
		return 0
	}
	switch v := dp.Value.(type) {
	case *metricspb.NumberDataPoint_AsDouble:
		return v.AsDouble
	case *metricspb.NumberDataPoint_AsInt:
		return float64(v.AsInt)
	default:
		return 0
	}
}

func normalizeSeverity(sevText string, sevNum logspb.SeverityNumber) string {
	trimmed := strings.TrimSpace(sevText)
	if trimmed != "" {
		return strings.ToUpper(trimmed)
	}
	n := int32(sevNum)
	switch {
	case n >= 21:
		return "FATAL"
	case n >= 17:
		return "ERROR"
	case n >= 13:
		return "WARN"
	case n >= 9:
		return "INFO"
	case n >= 5:
		return "DEBUG"
	case n >= 1:
		return "TRACE"
	default:
		return "INFO"
	}
}

func unixNanoToTime(primaryNs, secondaryNs uint64) time.Time {
	if primaryNs > 0 {
		return time.Unix(0, int64(primaryNs)).UTC()
	}
	if secondaryNs > 0 {
		return time.Unix(0, int64(secondaryNs)).UTC()
	}
	return time.Now().UTC()
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// --- Flexible & Canonical OTLP/JSON Unmarshalers ---

type flexKeyValue struct {
	Key   string `json:"key"`
	Value struct {
		StringValue *string  `json:"stringValue,omitempty"`
		IntValue    any      `json:"intValue,omitempty"`
		DoubleValue *float64 `json:"doubleValue,omitempty"`
		BoolValue   *bool    `json:"boolValue,omitempty"`
	} `json:"value"`
}

func flexKVsToProto(kvs []flexKeyValue) []*commonpb.KeyValue {
	if len(kvs) == 0 {
		return nil
	}
	out := make([]*commonpb.KeyValue, 0, len(kvs))
	for _, kv := range kvs {
		if kv.Key == "" {
			continue
		}
		var av *commonpb.AnyValue
		switch {
		case kv.Value.StringValue != nil:
			av = &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: *kv.Value.StringValue}}
		case kv.Value.IntValue != nil:
			if i, ok := parseAnyInt64(kv.Value.IntValue); ok {
				av = &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: i}}
			} else {
				av = &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: fmt.Sprint(kv.Value.IntValue)}}
			}
		case kv.Value.BoolValue != nil:
			av = &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: *kv.Value.BoolValue}}
		case kv.Value.DoubleValue != nil:
			av = &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: *kv.Value.DoubleValue}}
		}
		if av != nil {
			out = append(out, &commonpb.KeyValue{Key: kv.Key, Value: av})
		}
	}
	return out
}

func parseAnyInt64(v any) (int64, bool) {
	switch val := v.(type) {
	case float64:
		return int64(val), true
	case int64:
		return val, true
	case int:
		return int64(val), true
	case json.Number:
		if i, err := val.Int64(); err == nil {
			return i, true
		}
		if f, err := val.Float64(); err == nil {
			return int64(f), true
		}
	case string:
		if i, err := strconv.ParseInt(strings.TrimSpace(val), 10, 64); err == nil {
			return i, true
		}
	}
	return 0, false
}

func parseAnyUint64(v any) uint64 {
	if v == nil {
		return 0
	}
	switch val := v.(type) {
	case string:
		if u, err := strconv.ParseUint(strings.TrimSpace(val), 10, 64); err == nil {
			return u
		}
	case json.Number:
		if u, err := strconv.ParseUint(val.String(), 10, 64); err == nil {
			return u
		}
		if f, err := val.Float64(); err == nil && f > 0 {
			return uint64(f)
		}
	case float64:
		if val > 0 {
			return uint64(val)
		}
	}
	return 0
}

func parseAnyFloat64(v any) (float64, bool) {
	if v == nil {
		return 0, false
	}
	switch val := v.(type) {
	case float64:
		return val, true
	case json.Number:
		if f, err := val.Float64(); err == nil {
			return f, true
		}
	case string:
		if f, err := strconv.ParseFloat(strings.TrimSpace(val), 64); err == nil {
			return f, true
		}
	}
	return 0, false
}

func flexIDToBytes(s string) []byte {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	if len(s)%2 == 0 && isHexString(s) {
		if b, err := hex.DecodeString(s); err == nil {
			return b
		}
	}
	if b, err := base64.StdEncoding.DecodeString(s); err == nil && (len(b) == 16 || len(b) == 8) {
		return b
	}
	// Preserve arbitrary non-hex test IDs as hex-encoded UTF-8? Wait: if decodeIDBytes hex-encodes bytes,
	// let's hash or pad non-hex IDs only if needed, or decode odd-length hex with leading 0.
	if isHexString(s) {
		if b, err := hex.DecodeString("0" + s); err == nil {
			return b
		}
	}
	return []byte(s)
}

func countProtoSpans(req *tracepb.TracesData) int {
	n := 0
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			n += len(ss.GetSpans())
		}
	}
	return n
}

func countProtoLogs(req *logspb.LogsData) int {
	n := 0
	for _, rl := range req.GetResourceLogs() {
		for _, sl := range rl.GetScopeLogs() {
			n += len(sl.GetLogRecords())
		}
	}
	return n
}

func countProtoMetrics(req *metricspb.MetricsData) int {
	n := 0
	for _, rm := range req.GetResourceMetrics() {
		for _, sm := range rm.GetScopeMetrics() {
			n += len(sm.GetMetrics())
		}
	}
	return n
}

func unmarshalTracesJSON(raw []byte, out *tracepb.TracesData) error {
	if len(bytes.TrimSpace(raw)) == 0 {
		return fmt.Errorf("empty JSON payload")
	}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(raw, out); err == nil {
		normalizeProtoJSONTraces(out)
		return nil
	}
	var flexReq tracepb.TracesData
	flexErr := decodeFlexibleTracesJSON(raw, &flexReq)

	var discReq tracepb.TracesData
	discErr := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, &discReq)
	if discErr == nil {
		normalizeProtoJSONTraces(&discReq)
	}

	if discErr == nil && countProtoSpans(&discReq) > 0 && countProtoSpans(&discReq) >= countProtoSpans(&flexReq) {
		// Verify flexible fallback isn't needed for non-canonical status or PascalCase attributes
		if flexErr != nil || !hasMoreTraceAttrs(&flexReq, &discReq) {
			proto.Reset(out)
			proto.Merge(out, &discReq)
			return nil
		}
	}
	if flexErr == nil {
		proto.Reset(out)
		proto.Merge(out, &flexReq)
		return nil
	}
	if discErr == nil {
		proto.Reset(out)
		proto.Merge(out, &discReq)
		return nil
	}
	return flexErr
}

func hasMoreTraceAttrs(a, b *tracepb.TracesData) bool {
	countAttrs := func(r *tracepb.TracesData) int {
		c := 0
		for _, rs := range r.GetResourceSpans() {
			c += len(rs.GetResource().GetAttributes())
			for _, ss := range rs.GetScopeSpans() {
				for _, sp := range ss.GetSpans() {
					c += len(sp.GetAttributes())
					if sp.GetStatus().GetCode() == tracepb.Status_STATUS_CODE_ERROR {
						c += 10
					}
				}
			}
		}
		return c
	}
	return countAttrs(a) > countAttrs(b)
}

func decodeFlexibleTracesJSON(raw []byte, out *tracepb.TracesData) error {
	var payload struct {
		ResourceSpans []struct {
			Resource struct {
				Attributes []flexKeyValue `json:"attributes"`
			} `json:"resource"`
			ScopeSpans []struct {
				Spans []struct {
					TraceID           string         `json:"traceId"`
					SpanID            string         `json:"spanId"`
					ParentSpanID      string         `json:"parentSpanId"`
					Name              string         `json:"name"`
					StartTimeUnixNano any            `json:"startTimeUnixNano"`
					EndTimeUnixNano   any            `json:"endTimeUnixNano"`
					Attributes        []flexKeyValue `json:"attributes"`
					Status            struct {
						Code any `json:"code"`
					} `json:"status"`
				} `json:"spans"`
			} `json:"scopeSpans"`
		} `json:"resourceSpans"`
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&payload); err != nil {
		return err
	}

	for _, rs := range payload.ResourceSpans {
		pbRS := &tracepb.ResourceSpans{
			Resource: &resourcepb.Resource{Attributes: flexKVsToProto(rs.Resource.Attributes)},
		}
		for _, ss := range rs.ScopeSpans {
			pbSS := &tracepb.ScopeSpans{}
			for _, sp := range ss.Spans {
				code := tracepb.Status_STATUS_CODE_OK
				codeStr := strings.ToUpper(strings.TrimSpace(fmt.Sprint(sp.Status.Code)))
				if codeStr == "2" || codeStr == "STATUS_CODE_ERROR" || codeStr == "ERROR" {
					code = tracepb.Status_STATUS_CODE_ERROR
				}
				pbSS.Spans = append(pbSS.Spans, &tracepb.Span{
					TraceId:           flexIDToBytes(sp.TraceID),
					SpanId:            flexIDToBytes(sp.SpanID),
					ParentSpanId:      flexIDToBytes(sp.ParentSpanID),
					Name:              sp.Name,
					StartTimeUnixNano: parseAnyUint64(sp.StartTimeUnixNano),
					EndTimeUnixNano:   parseAnyUint64(sp.EndTimeUnixNano),
					Attributes:        flexKVsToProto(sp.Attributes),
					Status:            &tracepb.Status{Code: code},
				})
			}
			pbRS.ScopeSpans = append(pbRS.ScopeSpans, pbSS)
		}
		out.ResourceSpans = append(out.ResourceSpans, pbRS)
	}
	return nil
}

func unmarshalLogsJSON(raw []byte, out *logspb.LogsData) error {
	if len(bytes.TrimSpace(raw)) == 0 {
		return fmt.Errorf("empty JSON payload")
	}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(raw, out); err == nil {
		normalizeProtoJSONLogs(out)
		return nil
	}
	var flexReq logspb.LogsData
	flexErr := decodeFlexibleLogsJSON(raw, &flexReq)

	var discReq logspb.LogsData
	discErr := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, &discReq)
	if discErr == nil {
		normalizeProtoJSONLogs(&discReq)
	}

	if discErr == nil && countProtoLogs(&discReq) > 0 && countProtoLogs(&discReq) >= countProtoLogs(&flexReq) {
		proto.Reset(out)
		proto.Merge(out, &discReq)
		return nil
	}
	if flexErr == nil {
		proto.Reset(out)
		proto.Merge(out, &flexReq)
		return nil
	}
	if discErr == nil {
		proto.Reset(out)
		proto.Merge(out, &discReq)
		return nil
	}
	return flexErr
}

func decodeFlexibleLogsJSON(raw []byte, out *logspb.LogsData) error {
	var payload struct {
		ResourceLogs []struct {
			Resource struct {
				Attributes []flexKeyValue `json:"attributes"`
			} `json:"resource"`
			ScopeLogs []struct {
				LogRecords []struct {
					TimeUnixNano         any    `json:"timeUnixNano"`
					ObservedTimeUnixNano any    `json:"observedTimeUnixNano"`
					SeverityText         string `json:"severityText"`
					SeverityNumber       any    `json:"severityNumber"`
					Body                 struct {
						StringValue string `json:"stringValue"`
					} `json:"body"`
					Attributes []flexKeyValue `json:"attributes"`
					TraceID    string         `json:"traceId"`
					SpanID     string         `json:"spanId"`
				} `json:"logRecords"`
			} `json:"scopeLogs"`
		} `json:"resourceLogs"`
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&payload); err != nil {
		return err
	}

	for _, rl := range payload.ResourceLogs {
		pbRL := &logspb.ResourceLogs{
			Resource: &resourcepb.Resource{Attributes: flexKVsToProto(rl.Resource.Attributes)},
		}
		for _, sl := range rl.ScopeLogs {
			pbSL := &logspb.ScopeLogs{}
			for _, lr := range sl.LogRecords {
				sevNum := logspb.SeverityNumber_SEVERITY_NUMBER_UNSPECIFIED
				if n, ok := parseAnyInt64(lr.SeverityNumber); ok && n > 0 {
					sevNum = logspb.SeverityNumber(n)
				}
				pbSL.LogRecords = append(pbSL.LogRecords, &logspb.LogRecord{
					TimeUnixNano:         parseAnyUint64(lr.TimeUnixNano),
					ObservedTimeUnixNano: parseAnyUint64(lr.ObservedTimeUnixNano),
					SeverityText:         lr.SeverityText,
					SeverityNumber:       sevNum,
					Body:                 &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: lr.Body.StringValue}},
					Attributes:           flexKVsToProto(lr.Attributes),
					TraceId:              flexIDToBytes(lr.TraceID),
					SpanId:               flexIDToBytes(lr.SpanID),
				})
			}
			pbRL.ScopeLogs = append(pbRL.ScopeLogs, pbSL)
		}
		out.ResourceLogs = append(out.ResourceLogs, pbRL)
	}
	return nil
}

func unmarshalMetricsJSON(raw []byte, out *metricspb.MetricsData) error {
	if len(bytes.TrimSpace(raw)) == 0 {
		return fmt.Errorf("empty JSON payload")
	}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: false}).Unmarshal(raw, out); err == nil {
		return nil
	}
	var flexReq metricspb.MetricsData
	flexErr := decodeFlexibleMetricsJSON(raw, &flexReq)

	var discReq metricspb.MetricsData
	discErr := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, &discReq)

	if discErr == nil && countProtoMetrics(&discReq) > 0 && countProtoMetrics(&discReq) >= countProtoMetrics(&flexReq) {
		proto.Reset(out)
		proto.Merge(out, &discReq)
		return nil
	}
	if flexErr == nil {
		proto.Reset(out)
		proto.Merge(out, &flexReq)
		return nil
	}
	if discErr == nil {
		proto.Reset(out)
		proto.Merge(out, &discReq)
		return nil
	}
	return flexErr
}

func decodeFlexibleMetricsJSON(raw []byte, out *metricspb.MetricsData) error {
	type flexNumberDP struct {
		TimeUnixNano      any            `json:"timeUnixNano"`
		StartTimeUnixNano any            `json:"startTimeUnixNano"`
		AsDouble          any            `json:"asDouble"`
		AsInt             any            `json:"asInt"`
		Attributes        []flexKeyValue `json:"attributes"`
	}
	type flexHistDP struct {
		TimeUnixNano      any            `json:"timeUnixNano"`
		StartTimeUnixNano any            `json:"startTimeUnixNano"`
		Count             any            `json:"count"`
		Sum               any            `json:"sum"`
		Attributes        []flexKeyValue `json:"attributes"`
	}

	var payload struct {
		ResourceMetrics []struct {
			Resource struct {
				Attributes []flexKeyValue `json:"attributes"`
			} `json:"resource"`
			ScopeMetrics []struct {
				Metrics []struct {
					Name  string `json:"name"`
					Unit  string `json:"unit"`
					Gauge *struct {
						DataPoints []flexNumberDP `json:"dataPoints"`
					} `json:"gauge"`
					Sum *struct {
						DataPoints []flexNumberDP `json:"dataPoints"`
					} `json:"sum"`
					Histogram *struct {
						DataPoints []flexHistDP `json:"dataPoints"`
					} `json:"histogram"`
				} `json:"metrics"`
			} `json:"scopeMetrics"`
		} `json:"resourceMetrics"`
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&payload); err != nil {
		return err
	}

	toNumberDPs := func(in []flexNumberDP) []*metricspb.NumberDataPoint {
		var list []*metricspb.NumberDataPoint
		for _, dp := range in {
			pbDP := &metricspb.NumberDataPoint{
				TimeUnixNano:      parseAnyUint64(dp.TimeUnixNano),
				StartTimeUnixNano: parseAnyUint64(dp.StartTimeUnixNano),
				Attributes:        flexKVsToProto(dp.Attributes),
			}
			if f, ok := parseAnyFloat64(dp.AsDouble); ok {
				pbDP.Value = &metricspb.NumberDataPoint_AsDouble{AsDouble: f}
			} else if i, ok := parseAnyInt64(dp.AsInt); ok {
				pbDP.Value = &metricspb.NumberDataPoint_AsInt{AsInt: i}
			}
			list = append(list, pbDP)
		}
		return list
	}

	for _, rm := range payload.ResourceMetrics {
		pbRM := &metricspb.ResourceMetrics{
			Resource: &resourcepb.Resource{Attributes: flexKVsToProto(rm.Resource.Attributes)},
		}
		for _, sm := range rm.ScopeMetrics {
			pbSM := &metricspb.ScopeMetrics{}
			for _, m := range sm.Metrics {
				pbM := &metricspb.Metric{Name: m.Name, Unit: m.Unit}
				switch {
				case m.Gauge != nil:
					pbM.Data = &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: toNumberDPs(m.Gauge.DataPoints)}}
				case m.Sum != nil:
					pbM.Data = &metricspb.Metric_Sum{Sum: &metricspb.Sum{DataPoints: toNumberDPs(m.Sum.DataPoints)}}
				case m.Histogram != nil:
					var hdps []*metricspb.HistogramDataPoint
					for _, dp := range m.Histogram.DataPoints {
						hdp := &metricspb.HistogramDataPoint{
							TimeUnixNano:      parseAnyUint64(dp.TimeUnixNano),
							StartTimeUnixNano: parseAnyUint64(dp.StartTimeUnixNano),
							Count:             parseAnyUint64(dp.Count),
							Attributes:        flexKVsToProto(dp.Attributes),
						}
						if sVal, ok := parseAnyFloat64(dp.Sum); ok {
							hdp.Sum = &sVal
						}
						hdps = append(hdps, hdp)
					}
					pbM.Data = &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{DataPoints: hdps}}
				}
				pbSM.Metrics = append(pbSM.Metrics, pbM)
			}
			pbRM.ScopeMetrics = append(pbRM.ScopeMetrics, pbSM)
		}
		out.ResourceMetrics = append(out.ResourceMetrics, pbRM)
	}
	return nil
}
