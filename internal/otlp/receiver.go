package otlp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
)

// Receiver accepts OTLP/HTTP JSON payloads (/v1/logs, /v1/traces) and writes directly
// into local ClickHouse tables for zero-collector developer workflows.
type Receiver struct {
	resolveConn func(ctx context.Context) (storage.WritableEngineConn, string, error)
}

func NewReceiver(resolver func(ctx context.Context) (storage.WritableEngineConn, string, error)) *Receiver {
	return &Receiver{resolveConn: resolver}
}

type otlpKeyValue struct {
	Key   string `json:"key"`
	Value struct {
		StringValue string  `json:"stringValue,omitempty"`
		IntValue    any     `json:"intValue,omitempty"`
		DoubleValue float64 `json:"doubleValue,omitempty"`
		BoolValue   *bool   `json:"boolValue,omitempty"`
	} `json:"value"`
}

func flattenAttributes(kvs []otlpKeyValue) map[string]string {
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		if kv.Key == "" {
			continue
		}
		switch {
		case kv.Value.StringValue != "":
			out[kv.Key] = kv.Value.StringValue
		case kv.Value.IntValue != nil:
			out[kv.Key] = fmt.Sprint(kv.Value.IntValue)
		case kv.Value.BoolValue != nil:
			out[kv.Key] = strconv.FormatBool(*kv.Value.BoolValue)
		case kv.Value.DoubleValue != 0:
			out[kv.Key] = strconv.FormatFloat(kv.Value.DoubleValue, 'f', -1, 64)
		}
	}
	return out
}

type exportLogsRequest struct {
	ResourceLogs []struct {
		Resource struct {
			Attributes []otlpKeyValue `json:"attributes"`
		} `json:"resource"`
		ScopeLogs []struct {
			LogRecords []struct {
				TimeUnixNano string `json:"timeUnixNano"`
				SeverityText string `json:"severityText"`
				Body         struct {
					StringValue string `json:"stringValue"`
				} `json:"body"`
				Attributes []otlpKeyValue `json:"attributes"`
				TraceID    string         `json:"traceId"`
				SpanID     string         `json:"spanId"`
			} `json:"logRecords"`
		} `json:"scopeLogs"`
	} `json:"resourceLogs"`
}

type exportTracesRequest struct {
	ResourceSpans []struct {
		Resource struct {
			Attributes []otlpKeyValue `json:"attributes"`
		} `json:"resource"`
		ScopeSpans []struct {
			Spans []struct {
				TraceID           string         `json:"traceId"`
				SpanID            string         `json:"spanId"`
				ParentSpanID      string         `json:"parentSpanId"`
				Name              string         `json:"name"`
				StartTimeUnixNano string         `json:"startTimeUnixNano"`
				EndTimeUnixNano   string         `json:"endTimeUnixNano"`
				Attributes        []otlpKeyValue `json:"attributes"`
				Status            struct {
					Code any `json:"code"`
				} `json:"status"`
			} `json:"spans"`
		} `json:"scopeSpans"`
	} `json:"resourceSpans"`
}

func (rec *Receiver) HandleLogsHTTP(w http.ResponseWriter, r *http.Request) {
	conn, db, err := rec.resolveConn(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	var payload exportLogsRequest
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, "invalid OTLP JSON logs payload: "+err.Error(), http.StatusBadRequest)
		return
	}

	var rows [][]any
	for _, rl := range payload.ResourceLogs {
		resAttrs := flattenAttributes(rl.Resource.Attributes)
		svc := resAttrs["service.name"]
		if svc == "" {
			svc = "unknown-service"
		}
		for _, sl := range rl.ScopeLogs {
			for _, lr := range sl.LogRecords {
				ts := parseUnixNano(lr.TimeUnixNano)
				sev := lr.SeverityText
				if sev == "" {
					sev = "INFO"
				}
				logAttrs := flattenAttributes(lr.Attributes)
				attrJSON, _ := json.Marshal(logAttrs)
				rows = append(rows, []any{
					ts, svc, sev, lr.Body.StringValue, lr.TraceID, lr.SpanID, resAttrs, string(attrJSON),
				})
			}
		}
	}

	if len(rows) > 0 {
		err = conn.InsertRows(
			r.Context(),
			fmt.Sprintf("`%s`.`runtime_logs`", db),
			[]string{"ts", "service", "level", "message", "trace_id", "span_id", "resource", "attrs"},
			rows,
		)
		if err != nil {
			http.Error(w, "insert runtime_logs failed: "+err.Error(), http.StatusInternalServerError)
			return
		}
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"accepted_logs": len(rows)})
}

func (rec *Receiver) HandleTracesHTTP(w http.ResponseWriter, r *http.Request) {
	conn, db, err := rec.resolveConn(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	var payload exportTracesRequest
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		http.Error(w, "invalid OTLP JSON traces payload: "+err.Error(), http.StatusBadRequest)
		return
	}

	var rows [][]any
	for _, rs := range payload.ResourceSpans {
		resAttrs := flattenAttributes(rs.Resource.Attributes)
		svc := resAttrs["service.name"]
		if svc == "" {
			svc = "unknown-service"
		}
		for _, ss := range rs.ScopeSpans {
			for _, sp := range ss.Spans {
				startTs := parseUnixNano(sp.StartTimeUnixNano)
				endTs := parseUnixNano(sp.EndTimeUnixNano)
				durNs := uint64(0)
				if endTs.After(startTs) {
					durNs = uint64(endTs.Sub(startTs).Nanoseconds())
				}
				status := "OK"
				codeStr := fmt.Sprint(sp.Status.Code)
				if codeStr == "2" || codeStr == "STATUS_CODE_ERROR" || codeStr == "ERROR" {
					status = "ERROR"
				}
				spanAttrs := flattenAttributes(sp.Attributes)
				rows = append(rows, []any{
					startTs, sp.TraceID, sp.SpanID, sp.ParentSpanID, svc, sp.Name, durNs, float64(durNs) / 1e6, status, resAttrs, spanAttrs,
				})
			}
		}
	}

	if len(rows) > 0 {
		err = conn.InsertRows(
			r.Context(),
			fmt.Sprintf("`%s`.`distributed_spans`", db),
			[]string{"start_time", "trace_id", "span_id", "parent_span_id", "service", "operation", "duration_ns", "duration_ms", "status", "resource", "span_attrs"},
			rows,
		)
		if err != nil {
			http.Error(w, "insert distributed_spans failed: "+err.Error(), http.StatusInternalServerError)
			return
		}
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"accepted_spans": len(rows)})
}

// EmitLiveBurst synthesizes a live OTLP trace + log + settlement ledger event across Meridian services.
func (rec *Receiver) EmitLiveBurst(ctx context.Context) (string, int, int, error) {
	conn, db, err := rec.resolveConn(ctx)
	if err != nil {
		return "", 0, 0, err
	}

	now := time.Now().UTC()
	traceID := randomHex(16)
	rootSpanID := randomHex(8)
	llmSpanID := randomHex(8)
	toolSpanID := randomHex(8)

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
		return "", 0, 0, err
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
		return "", 0, 0, err
	}

	// Also insert a correlated settlement_ledger row so the live trace shows cross-domain financial correlation!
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

	return traceID, len(spanRows), len(logRows), nil
}

func parseUnixNano(s string) time.Time {
	if s == "" {
		return time.Now().UTC()
	}
	ns, err := strconv.ParseInt(s, 10, 64)
	if err != nil || ns <= 0 {
		return time.Now().UTC()
	}
	return time.Unix(0, ns).UTC()
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
