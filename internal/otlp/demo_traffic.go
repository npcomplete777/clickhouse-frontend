package otlp

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	grpcgzip "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

// DemoTrafficOptions configures the built-in multi-service OTLP load generator.
type DemoTrafficOptions struct {
	GRPCEndpoint string        `json:"grpc_endpoint,omitempty"`
	HTTPEndpoint string        `json:"http_endpoint,omitempty"`
	Traces       int           `json:"traces,omitempty"`
	Duration     time.Duration `json:"duration,omitempty"`
	Concurrency  int           `json:"concurrency,omitempty"`
}

// DemoTrafficSummary reports exact sent telemetry counts and measured ingest throughput.
type DemoTrafficSummary struct {
	TracesSent    int     `json:"traces_sent"`
	SpansSent     int     `json:"spans_sent"`
	LogsSent      int     `json:"logs_sent"`
	MetricsSent   int     `json:"metrics_sent"`
	ElapsedMs     int64   `json:"elapsed_ms"`
	EventsPerSec  float64 `json:"events_per_sec"`
	SampleTraceID string  `json:"sample_trace_id"`
}

type generatedBatch struct {
	traceReq   *tracepb.TracesData
	logsReq    *logspb.LogsData
	metricsReq *metricspb.MetricsData
	traces     int
	spans      int
	logs       int
	metrics    int
	firstTrace string
}

// RunDemoTraffic blasts realistic multi-service OTLP traces, correlated logs, and metrics
// (including periodic stripe-eu-fallback 502 anomalies) over OTLP/gRPC and/or OTLP/HTTP Protobuf+gzip.
func RunDemoTraffic(ctx context.Context, opts DemoTrafficOptions) (*DemoTrafficSummary, error) {
	grpcTarget := normalizeGRPCTarget(opts.GRPCEndpoint)
	httpBase := normalizeHTTPBase(opts.HTTPEndpoint)
	if grpcTarget == "" && httpBase == "" {
		return nil, fmt.Errorf("at least one of GRPCEndpoint or HTTPEndpoint must be set")
	}

	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = 4
	}

	targetTraces := opts.Traces
	durationOnly := false
	if targetTraces <= 0 && opts.Duration <= 0 {
		targetTraces = 600 // Default fast burst (<2.5s) yielding 2,400 spans + 1,200 logs + 1,200 metrics
	} else if targetTraces <= 0 && opts.Duration > 0 {
		durationOnly = true
	}

	var grpcConn *grpc.ClientConn
	if grpcTarget != "" {
		conn, err := grpc.NewClient(
			grpcTarget,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithNoProxy(),
			grpc.WithDefaultCallOptions(grpc.UseCompressor(grpcgzip.Name)),
		)
		if err != nil {
			return nil, fmt.Errorf("dial OTLP/gRPC %s: %w", grpcTarget, err)
		}
		defer conn.Close()
		grpcConn = conn
	}

	var httpClient *http.Client
	if httpBase != "" {
		httpClient = &http.Client{
			Timeout: 15 * time.Second,
			Transport: &http.Transport{
				Proxy:               nil,
				MaxIdleConns:        concurrency * 4,
				MaxIdleConnsPerHost: concurrency * 4,
				IdleConnTimeout:     30 * time.Second,
			},
		}
	}

	var runSeed [8]byte
	_, _ = rand.Read(runSeed[:])
	seedBase := binary.LittleEndian.Uint64(runSeed[:])

	batchSize := 50
	if !durationOnly {
		if grpcTarget != "" && httpBase != "" && targetTraces >= 2 && targetTraces < batchSize*2 {
			// Ensure at least 2 batches so BOTH OTLP/gRPC and OTLP/HTTP are exercised
			batchSize = max(1, targetTraces/2)
		} else if targetTraces < batchSize {
			batchSize = targetTraces
		}
	}

	start := time.Now()
	var deadline time.Time
	if opts.Duration > 0 {
		deadline = start.Add(opts.Duration)
	}

	var (
		nextTraceIdx  atomic.Int64
		nextBatchSeq  atomic.Int64
		tracesSent    atomic.Int64
		spansSent     atomic.Int64
		logsSent      atomic.Int64
		metricsSent   atomic.Int64
		sampleTraceID atomic.Value
		firstErrOnce  sync.Once
		firstErr      error
	)

	if !durationOnly && concurrency > (targetTraces+batchSize-1)/batchSize {
		concurrency = max(1, (targetTraces+batchSize-1)/batchSize)
	}

	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var gzBuf bytes.Buffer
			gzWriter := gzip.NewWriter(&gzBuf)

			for {
				if ctx.Err() != nil {
					return
				}
				if !deadline.IsZero() && time.Now().After(deadline) && tracesSent.Load() > 0 {
					return
				}

				var count int
				var startIdx int
				if durationOnly {
					count = batchSize
					startIdx = int(nextTraceIdx.Add(int64(count))) - count
				} else {
					endIdx := int(nextTraceIdx.Add(int64(batchSize)))
					startIdx = endIdx - batchSize
					if startIdx >= targetTraces {
						return
					}
					if endIdx > targetTraces {
						count = targetTraces - startIdx
					} else {
						count = batchSize
					}
				}

				seq := int(nextBatchSeq.Add(1) - 1)
				batch := synthesizeDemoBatch(seedBase, startIdx, count, time.Now().UTC())

				useGRPC := grpcTarget != "" && (httpBase == "" || seq%2 == 0)
				var err error
				if useGRPC {
					err = sendBatchGRPC(ctx, grpcConn, batch)
				} else {
					err = sendBatchHTTPProtoGzip(ctx, httpClient, httpBase, batch, &gzBuf, gzWriter)
				}
				if err != nil {
					firstErrOnce.Do(func() { firstErr = err })
					return
				}

				if batch.firstTrace != "" {
					sampleTraceID.CompareAndSwap(nil, batch.firstTrace)
				}
				tracesSent.Add(int64(batch.traces))
				spansSent.Add(int64(batch.spans))
				logsSent.Add(int64(batch.logs))
				metricsSent.Add(int64(batch.metrics))
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil && tracesSent.Load() == 0 {
		return nil, err
	}

	elapsed := time.Since(start)
	elapsedMs := elapsed.Milliseconds()
	if elapsedMs <= 0 {
		elapsedMs = 1
	}

	sp := int(spansSent.Load())
	lg := int(logsSent.Load())
	mt := int(metricsSent.Load())
	totalEvents := sp + lg + mt
	eps := math.Round((float64(totalEvents)/math.Max(elapsed.Seconds(), 0.0005))*10) / 10

	sample, _ := sampleTraceID.Load().(string)

	return &DemoTrafficSummary{
		TracesSent:    int(tracesSent.Load()),
		SpansSent:     sp,
		LogsSent:      lg,
		MetricsSent:   mt,
		ElapsedMs:     elapsedMs,
		EventsPerSec:  eps,
		SampleTraceID: sample,
	}, nil
}

func sendBatchGRPC(
	ctx context.Context,
	cc *grpc.ClientConn,
	b generatedBatch,
) error {
	var out emptypb.Empty
	if err := cc.Invoke(ctx, otlpTraceExportMethod, b.traceReq, &out, grpc.StaticMethod()); err != nil {
		return fmt.Errorf("OTLP/gRPC trace export: %w", err)
	}
	if err := cc.Invoke(ctx, otlpLogsExportMethod, b.logsReq, &out, grpc.StaticMethod()); err != nil {
		return fmt.Errorf("OTLP/gRPC logs export: %w", err)
	}
	if err := cc.Invoke(ctx, otlpMetricsExportMethod, b.metricsReq, &out, grpc.StaticMethod()); err != nil {
		return fmt.Errorf("OTLP/gRPC metrics export: %w", err)
	}
	return nil
}

func sendBatchHTTPProtoGzip(
	ctx context.Context,
	client *http.Client,
	baseURL string,
	b generatedBatch,
	gzBuf *bytes.Buffer,
	gzWriter *gzip.Writer,
) error {
	postSignal := func(path string, msg proto.Message) error {
		raw, err := proto.Marshal(msg)
		if err != nil {
			return err
		}
		gzBuf.Reset()
		gzWriter.Reset(gzBuf)
		if _, err := gzWriter.Write(raw); err != nil {
			return err
		}
		if err := gzWriter.Close(); err != nil {
			return err
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+path, bytes.NewReader(gzBuf.Bytes()))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/x-protobuf")
		req.Header.Set("Content-Encoding", "gzip")

		resp, err := client.Do(req)
		if err != nil {
			return fmt.Errorf("POST %s: %w", path, err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("POST %s status %d: %s", path, resp.StatusCode, strings.TrimSpace(string(body)))
		}
		return nil
	}

	if err := postSignal("/v1/traces", b.traceReq); err != nil {
		return err
	}
	if err := postSignal("/v1/logs", b.logsReq); err != nil {
		return err
	}
	if err := postSignal("/v1/metrics", b.metricsReq); err != nil {
		return err
	}
	return nil
}

func synthesizeDemoBatch(seedBase uint64, startIdx, count int, now time.Time) generatedBatch {
	tenants := []string{"acme-corp", "globex-eu", "initech-ai", "umbrella-retail"}
	normalGateways := []string{"adyen-global", "stripe-us-primary", "braintree-ach"}
	normalRegions := []string{"us-east-1", "eu-central-1", "ap-northeast-1"}
	models := []string{"claude-sonnet-4-5", "gpt-4.1", "gemini-2.5-pro", "o3-mini"}

	services := []string{"frontend", "checkout", "agent-orchestrator", "payment"}
	spansBySvc := make(map[string][]*tracepb.Span, 4)
	logsBySvc := make(map[string][]*logspb.LogRecord, 4)
	durPointsBySvc := make(map[string][]*metricspb.NumberDataPoint, 4)

	var firstTraceHex string
	var histCount uint64
	var histSum float64

	for i := 0; i < count; i++ {
		idx := uint64(startIdx + i)
		isAnomaly := idx%5 == 0 // 20% periodic stripe-eu-fallback HTTP 502 spike!

		tenant := tenants[idx%uint64(len(tenants))]
		gateway := normalGateways[idx%uint64(len(normalGateways))]
		region := normalRegions[idx%uint64(len(normalRegions))]
		httpStatus := int64(200)
		statusCode := tracepb.Status_STATUS_CODE_OK
		rootDurMs := 32.0 + float64((idx*17)%84)

		if isAnomaly {
			gateway = "stripe-eu-fallback"
			if idx%2 == 0 {
				region = "eu-central-1"
			} else {
				region = "eu-west-1"
			}
			httpStatus = 502
			statusCode = tracepb.Status_STATUS_CODE_ERROR
			rootDurMs = 2180.0 + float64((idx*131)%1850)
		}

		var traceID [16]byte
		binary.BigEndian.PutUint64(traceID[0:8], seedBase^0x9e3779b97f4a7c15^(idx+1))
		binary.BigEndian.PutUint64(traceID[8:16], (seedBase+0x517cc1b727220a95)+(idx*0x10001+1))
		if i == 0 {
			firstTraceHex = hex.EncodeToString(traceID[:])
		}

		mkSpanID := func(hop uint64) []byte {
			var sid [8]byte
			binary.BigEndian.PutUint64(sid[:], (seedBase^0xc2b2ae3d27d4eb4f)+idx*16+hop+1)
			return sid[:]
		}

		sFront := mkSpanID(0)
		sCheck := mkSpanID(1)
		sAgent := mkSpanID(2)
		sPay := mkSpanID(3)

		baseTime := now.Add(-time.Duration(count-i) * time.Millisecond)
		baseNs := uint64(baseTime.UnixNano())
		rootDurNs := uint64(rootDurMs * 1e6)
		checkDurNs := uint64(rootDurMs * 0.88 * 1e6)
		agentDurNs := uint64(rootDurMs * 0.24 * 1e6)
		payDurNs := uint64(rootDurMs * 0.62 * 1e6)

		commonAttrs := func(extra ...*commonpb.KeyValue) []*commonpb.KeyValue {
			kvs := make([]*commonpb.KeyValue, 0, 4+len(extra))
			kvs = append(kvs,
				kvStr("tenant.id", tenant),
				kvStr("deployment.region", region),
				kvStr("payment_gateway", gateway),
				kvInt("http.response.status_code", httpStatus),
			)
			kvs = append(kvs, extra...)
			return kvs
		}

		// 1. frontend -> POST /api/v2/checkout
		spansBySvc["frontend"] = append(spansBySvc["frontend"], &tracepb.Span{
			TraceId:           append([]byte(nil), traceID[:]...),
			SpanId:            sFront,
			Name:              "POST /api/v2/checkout",
			Kind:              tracepb.Span_SPAN_KIND_SERVER,
			StartTimeUnixNano: baseNs,
			EndTimeUnixNano:   baseNs + rootDurNs,
			Status:            &tracepb.Status{Code: statusCode},
			Attributes:        commonAttrs(kvStr("http.request.method", "POST"), kvStr("url.path", "/api/v2/checkout")),
		})

		// 2. checkout -> Checkout::Orchestrate
		spansBySvc["checkout"] = append(spansBySvc["checkout"], &tracepb.Span{
			TraceId:           append([]byte(nil), traceID[:]...),
			SpanId:            sCheck,
			ParentSpanId:      sFront,
			Name:              "Checkout::Orchestrate",
			Kind:              tracepb.Span_SPAN_KIND_INTERNAL,
			StartTimeUnixNano: baseNs + 2_000_000,
			EndTimeUnixNano:   baseNs + 2_000_000 + checkDurNs,
			Status:            &tracepb.Status{Code: statusCode},
			Attributes:        commonAttrs(kvInt("retry_count", map[bool]int64{true: 3, false: 0}[isAnomaly])),
		})

		// 3. agent-orchestrator -> Agent::RoutePayment
		model := models[idx%uint64(len(models))]
		spansBySvc["agent-orchestrator"] = append(spansBySvc["agent-orchestrator"], &tracepb.Span{
			TraceId:           append([]byte(nil), traceID[:]...),
			SpanId:            sAgent,
			ParentSpanId:      sCheck,
			Name:              "Agent::RoutePayment",
			Kind:              tracepb.Span_SPAN_KIND_INTERNAL,
			StartTimeUnixNano: baseNs + 4_000_000,
			EndTimeUnixNano:   baseNs + 4_000_000 + agentDurNs,
			Status:            &tracepb.Status{Code: statusCode},
			Attributes: commonAttrs(
				kvStr("gen_ai.request.model", model),
				kvInt("gen_ai.usage.input_tokens", int64(840+(idx%600))),
				kvInt("gen_ai.usage.output_tokens", int64(190+(idx%140))),
			),
		})

		// 4. payment -> PaymentGateway::Authorize
		spansBySvc["payment"] = append(spansBySvc["payment"], &tracepb.Span{
			TraceId:           append([]byte(nil), traceID[:]...),
			SpanId:            sPay,
			ParentSpanId:      sAgent,
			Name:              "PaymentGateway::Authorize",
			Kind:              tracepb.Span_SPAN_KIND_CLIENT,
			StartTimeUnixNano: baseNs + 6_000_000 + agentDurNs,
			EndTimeUnixNano:   baseNs + 6_000_000 + agentDurNs + payDurNs,
			Status:            &tracepb.Status{Code: statusCode},
			Attributes:        commonAttrs(kvInt("retry_count", map[bool]int64{true: 3, false: 0}[isAnomaly])),
		})

		// Correlated logs (2 per trace)
		logsBySvc["agent-orchestrator"] = append(logsBySvc["agent-orchestrator"], &logspb.LogRecord{
			TimeUnixNano: baseNs + 4_000_000 + agentDurNs,
			SeverityText: map[bool]string{true: "WARN", false: "INFO"}[isAnomaly],
			Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{
				StringValue: fmt.Sprintf("agent routed checkout tenant=%s gateway=%s region=%s via %s", tenant, gateway, region, model),
			}},
			TraceId:    append([]byte(nil), traceID[:]...),
			SpanId:     sAgent,
			Attributes: commonAttrs(kvStr("gen_ai.request.model", model)),
		})

		payLogBody := fmt.Sprintf("checkout authorization completed via %s in %.0fms status=200", gateway, rootDurMs)
		payLogSev := "INFO"
		if isAnomaly {
			payLogSev = "ERROR"
			payLogBody = fmt.Sprintf("upstream HTTP 502 Bad Gateway from %s in %s after %.0fms (tls_handshake_timeout=true, attempt=3)", gateway, region, rootDurMs)
		}
		logsBySvc["payment"] = append(logsBySvc["payment"], &logspb.LogRecord{
			TimeUnixNano: baseNs + 6_000_000 + agentDurNs + payDurNs,
			SeverityText: payLogSev,
			Body:         &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: payLogBody}},
			TraceId:      append([]byte(nil), traceID[:]...),
			SpanId:       sPay,
			Attributes:   commonAttrs(),
		})

		// Metrics: Gauge point on frontend & payment for http.server.duration_ms
		durPointsBySvc["frontend"] = append(durPointsBySvc["frontend"], &metricspb.NumberDataPoint{
			TimeUnixNano: baseNs + rootDurNs,
			Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: rootDurMs},
			Attributes: []*commonpb.KeyValue{
				kvStr("payment_gateway", gateway),
				kvStr("region", region),
				kvStr("http.status_code", fmt.Sprintf("%d", httpStatus)),
			},
		})

		histCount++
		histSum += rootDurMs * 0.62
	}

	traceReq := &tracepb.TracesData{}
	logsReq := &logspb.LogsData{}
	metricsReq := &metricspb.MetricsData{}

	totalSpans := 0
	totalLogs := 0
	totalMetrics := 0

	for _, svc := range services {
		res := &resourcepb.Resource{
			Attributes: []*commonpb.KeyValue{
				kvStr("service.name", svc),
				kvStr("service.namespace", "granule-demo"),
			},
		}
		if sp := spansBySvc[svc]; len(sp) > 0 {
			totalSpans += len(sp)
			traceReq.ResourceSpans = append(traceReq.ResourceSpans, &tracepb.ResourceSpans{
				Resource:   res,
				ScopeSpans: []*tracepb.ScopeSpans{{Spans: sp}},
			})
		}
		if lg := logsBySvc[svc]; len(lg) > 0 {
			totalLogs += len(lg)
			logsReq.ResourceLogs = append(logsReq.ResourceLogs, &logspb.ResourceLogs{
				Resource:  res,
				ScopeLogs: []*logspb.ScopeLogs{{LogRecords: lg}},
			})
		}
		if dps := durPointsBySvc[svc]; len(dps) > 0 {
			totalMetrics += len(dps)
			metricsReq.ResourceMetrics = append(metricsReq.ResourceMetrics, &metricspb.ResourceMetrics{
				Resource: res,
				ScopeMetrics: []*metricspb.ScopeMetrics{{
					Metrics: []*metricspb.Metric{{
						Name: "http.server.duration_ms",
						Unit: "ms",
						Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: dps}},
					}},
				}},
			})
		}
	}

	// Include an aggregated Histogram data point on payment service per batch
	if histCount > 0 {
		sumCopy := histSum
		totalMetrics++
		metricsReq.ResourceMetrics = append(metricsReq.ResourceMetrics, &metricspb.ResourceMetrics{
			Resource: &resourcepb.Resource{
				Attributes: []*commonpb.KeyValue{kvStr("service.name", "payment")},
			},
			ScopeMetrics: []*metricspb.ScopeMetrics{{
				Metrics: []*metricspb.Metric{{
					Name: "http.server.duration_ms",
					Unit: "ms",
					Data: &metricspb.Metric_Histogram{
						Histogram: &metricspb.Histogram{
							DataPoints: []*metricspb.HistogramDataPoint{{
								TimeUnixNano: uint64(now.UnixNano()),
								Count:        histCount,
								Sum:          &sumCopy,
								Attributes:   []*commonpb.KeyValue{kvStr("env", "demo")},
							}},
						},
					},
				}},
			}},
		})
	}

	return generatedBatch{
		traceReq:   traceReq,
		logsReq:    logsReq,
		metricsReq: metricsReq,
		traces:     count,
		spans:      totalSpans,
		logs:       totalLogs,
		metrics:    totalMetrics,
		firstTrace: firstTraceHex,
	}
}

func kvStr(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key:   k,
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}},
	}
}

func kvInt(k string, v int64) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key:   k,
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: v}},
	}
}

func normalizeGRPCTarget(ep string) string {
	ep = strings.TrimSpace(ep)
	if ep == "" {
		return ""
	}
	for _, prefix := range []string{"grpc://", "http://", "https://"} {
		ep = strings.TrimPrefix(ep, prefix)
	}
	return strings.TrimRight(ep, "/")
}

func normalizeHTTPBase(ep string) string {
	ep = strings.TrimSpace(ep)
	if ep == "" {
		return ""
	}
	if !strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://") {
		ep = "http://" + ep
	}
	return strings.TrimRight(ep, "/")
}
