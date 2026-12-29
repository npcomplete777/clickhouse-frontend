package ql

import (
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/npcomplete777/clickhouse-frontend/internal/storage"
	"github.com/npcomplete777/clickhouse-frontend/pkg/plugin"
	"github.com/npcomplete777/clickhouse-frontend/pkg/semantic"
)

func TestPipedParserAndCompilerOptimizations(t *testing.T) {
	phys := &storage.TablePhysicalMeta{
		Database:          "meridian",
		Name:              "commerce_checkout_events",
		Engine:            "MergeTree",
		SortingKey:        "merchant_tier, toStartOfHour(event_time), payment_provider",
		SortingKeyColumns: []string{"merchant_tier", "event_time", "payment_provider"},
		Columns: []storage.ColumnPhysicalMeta{
			{Name: "event_time", Type: "DateTime64(3)", IsInSortingKey: true, IsInPrimaryKey: true, SortingKeyIndex: 1},
			{Name: "merchant_tier", Type: "LowCardinality(String)", IsInSortingKey: true, IsInPrimaryKey: true, SortingKeyIndex: 0, IsLowCardinality: true},
			{Name: "payment_provider", Type: "LowCardinality(String)", IsInSortingKey: true, IsInPrimaryKey: true, SortingKeyIndex: 2, IsLowCardinality: true},
			{Name: "outcome", Type: "LowCardinality(String)", IsLowCardinality: true, SortingKeyIndex: -1},
			{Name: "latency_ms", Type: "Float64", SortingKeyIndex: -1},
			{Name: "cart_usd", Type: "Float64", SortingKeyIndex: -1},
			{Name: "metadata", Type: "JSON", IsJSON: true, SortingKeyIndex: -1},
			{Name: "tags", Type: "Map(LowCardinality(String), String)", IsMap: true, SortingKeyIndex: -1},
		},
	}

	lens := &semantic.DatasetLens{
		ID:       "checkout",
		Database: "meridian",
		Table:    "commerce_checkout_events",
		Kind:     semantic.SignalWideEvents,
		Fields: semantic.CanonicalMappings{
			Timestamp:  "event_time",
			Service:    "payment_provider",
			Severity:   "outcome",
			DurationMs: "latency_ms",
		},
		AttributeBags: []semantic.AttributeBag{
			{Column: "metadata", Prefix: "metadata", Storage: semantic.StorageNativeJSON},
			{Column: "tags", Prefix: "tags", Storage: semantic.StorageMapString},
		},
	}

	dsl := `commerce_checkout_events
| where merchant_tier == "enterprise" and outcome == "declined"
| where latency_ms >= 500
| where metadata.gateway.region == "us-east-1" and tags.sdk.version == "v4.2"
| summarize err_count = count(), p99_ms = p99(latency_ms), lost_usd = sumIf(cart_usd, outcome == "declined") by payment_provider
| sort by err_count desc
| limit 25`

	start := time.Date(2026, 12, 28, 22, 0, 0, 0, time.UTC)
	end := time.Date(2026, 12, 28, 23, 0, 0, 0, time.UTC)

	res, err := Compile(QueryInput{
		Mode:  ModePiped,
		Query: dsl,
	}, CompileContext{
		Lens:      lens,
		Physical:  phys,
		StartTime: start,
		EndTime:   end,
	})
	if err != nil {
		t.Fatalf("compile failed: %v", err)
	}

	if !strings.Contains(res.SQL, "PREWHERE ") || !strings.Contains(res.SQL, "_src.merchant_tier = 'enterprise'") {
		t.Fatalf("expected PREWHERE promotion of _src.merchant_tier in SQL:\n%s", res.SQL)
	}
	if !strings.Contains(res.SQL, "coalesce(toString(_src.metadata.gateway.region), '') = 'us-east-1'") {
		t.Fatalf("expected native JSON subcolumn path extraction in SQL:\n%s", res.SQL)
	}
	if !strings.Contains(res.SQL, "_src.tags['sdk.version'] = 'v4.2'") {
		t.Fatalf("expected Map key bracket extraction in SQL:\n%s", res.SQL)
	}
	if !strings.Contains(res.SQL, "sumIf(_src.cart_usd, _src.outcome = 'declined') AS lost_usd") {
		t.Fatalf("expected multi-arg sumIf compilation in SQL:\n%s", res.SQL)
	}
	if len(res.Chips) != 5 {
		t.Fatalf("expected 5 visual filter chips extracted, got %d: %+v", len(res.Chips), res.Chips)
	}

	// Test lossless AST chip removal on `in (...)` and compound `and`
	inQuery := `runtime_logs
| where service in ("rail-gateway", "ledger-sequencer") and level == "ERROR"
| limit 50`
	afterRemoveIn, err := RemoveChipFromQuery(inQuery, "chip-1")
	if err != nil {
		t.Fatalf("RemoveChipFromQuery failed: %v", err)
	}
	if strings.Contains(afterRemoveIn, "service in") || !strings.Contains(afterRemoveIn, `level == "ERROR"`) {
		t.Fatalf("unexpected AST after removing chip-1:\n%s", afterRemoveIn)
	}

	// Test smart default ORDER BY on time-bucketed summarize
	binRes, err := Compile(QueryInput{
		Mode:  ModePiped,
		Query: `commerce_checkout_events | where merchant_tier in ("enterprise", "growth") | summarize p99_ms = p99(latency_ms), errs = countIf(outcome == "declined") by bin(event_time, 5m)`,
	}, CompileContext{
		Lens:     lens,
		Physical: phys,
	})
	if err != nil {
		t.Fatalf("compile bin summarize failed: %v", err)
	}
	if !strings.Contains(binRes.SQL, "ORDER BY time_bucket ASC") {
		t.Fatalf("expected default ORDER BY time_bucket ASC on time-binned summarize, got:\n%s", binRes.SQL)
	}

	// Verify Enterprise RBAC policy injection
	resEE, err := Compile(QueryInput{
		Mode:  ModePiped,
		Query: "commerce_checkout_events | limit 10",
	}, CompileContext{
		Lens:     lens,
		Physical: phys,
		Policy: plugin.PolicyMutation{
			MandatoryPredicates: []plugin.RowPredicate{
				{Field: "merchant_tier", Operator: "==", Value: "smb"},
			},
			RedactedColumns: []string{"cart_usd"},
		},
	})
	if err != nil {
		t.Fatalf("compile EE failed: %v", err)
	}
	if !strings.Contains(resEE.SQL, "_src.merchant_tier = 'smb'") || !strings.Contains(resEE.SQL, "'[REDACTED]' AS cart_usd") {
		t.Fatalf("expected EE row-level predicate and column redaction in SQL:\n%s", resEE.SQL)
	}

	// Verify EE Raw SQL GROUP BY governance rewrite + bare $__timeFilter macro expansion + QueryInput.StartTime sync
	rawEE, err := Compile(QueryInput{
		Mode:      ModeRawSQL,
		Query:     "SELECT payment_provider, count() AS c, sum(cart_usd) AS s FROM meridian.commerce_checkout_events WHERE $__timeFilter GROUP BY payment_provider",
		StartTime: start,
		EndTime:   end,
	}, CompileContext{
		Lens:     lens,
		Physical: phys,
		Policy: plugin.PolicyMutation{
			MandatoryPredicates: []plugin.RowPredicate{
				{Field: "merchant_tier", Operator: "==", Value: "enterprise"},
			},
			RedactedColumns: []string{"cart_usd"},
		},
	})
	if err != nil {
		t.Fatalf("compile raw EE GROUP BY failed: %v", err)
	}
	if !strings.Contains(rawEE.SQL, "PREWHERE merchant_tier = 'enterprise'") ||
		!strings.Contains(rawEE.SQL, "0.0 AS cart_usd") ||
		!strings.Contains(rawEE.SQL, "event_time >= toDateTime64('2026-12-28 22:00:00.000', 3)") {
		t.Fatalf("expected governed inline table view with PREWHERE, numeric 0.0 masking, and bare $__timeFilter expansion in Raw SQL:\n%s", rawEE.SQL)
	}
}

func TestSearchAndJoinCompilationAndChipPreservation(t *testing.T) {
	tracesPhys := &storage.TablePhysicalMeta{
		Database:          "otel",
		Name:              "traces",
		Engine:            "MergeTree",
		SortingKey:        "service_name, toStartOfMinute(timestamp), trace_id",
		SortingKeyColumns: []string{"service_name", "timestamp", "trace_id"},
		Columns: []storage.ColumnPhysicalMeta{
			{Name: "timestamp", Type: "DateTime64(3)", IsInSortingKey: true, IsInPrimaryKey: true, SortingKeyIndex: 1},
			{Name: "tenant_id", Type: "LowCardinality(String)", IsLowCardinality: true, SortingKeyIndex: -1},
			{Name: "service_name", Type: "LowCardinality(String)", IsInSortingKey: true, IsInPrimaryKey: true, IsLowCardinality: true, SortingKeyIndex: 0},
			{Name: "span_name", Type: "LowCardinality(String)", IsLowCardinality: true, SortingKeyIndex: -1},
			{Name: "trace_id", Type: "String", IsInSortingKey: true, IsInPrimaryKey: true, SortingKeyIndex: 2},
			{Name: "span_id", Type: "String", SortingKeyIndex: -1},
			{Name: "parent_span_id", Type: "String", SortingKeyIndex: -1},
			{Name: "duration_ns", Type: "UInt64", SortingKeyIndex: -1},
			{Name: "duration_ms", Type: "Float64", SortingKeyIndex: -1},
			{Name: "status_code", Type: "LowCardinality(String)", IsLowCardinality: true, SortingKeyIndex: -1},
			{Name: "http_status", Type: "UInt16", SortingKeyIndex: -1},
			{Name: "region", Type: "LowCardinality(String)", IsLowCardinality: true, SortingKeyIndex: -1},
			{Name: "payment_gateway", Type: "LowCardinality(String)", IsLowCardinality: true, SortingKeyIndex: -1},
			{Name: "resource_attributes", Type: "Map(LowCardinality(String), String)", IsMap: true, SortingKeyIndex: -1},
			{Name: "span_attributes", Type: "JSON", IsJSON: true, SortingKeyIndex: -1},
		},
	}

	tracesLens := &semantic.DatasetLens{
		ID:       "default-otel-traces",
		Database: "otel",
		Table:    "traces",
		Kind:     semantic.SignalTraces,
		Fields: semantic.CanonicalMappings{
			Timestamp:    "timestamp",
			Service:      "service_name",
			Severity:     "status_code",
			Body:         "span_name",
			TraceID:      "trace_id",
			SpanID:       "span_id",
			ParentSpanID: "parent_span_id",
			DurationNs:   "duration_ns",
			DurationMs:   "duration_ms",
			TenantID:     "tenant_id",
		},
		AttributeBags: []semantic.AttributeBag{
			{Column: "resource_attributes", Prefix: "resource_attributes", Storage: semantic.StorageMapString},
			{Column: "span_attributes", Prefix: "span_attributes", Storage: semantic.StorageNativeJSON},
		},
	}

	// 1. Cross-DB LEFT ANY JOIN + summarize on joined order_total_cents
	joinSumQuery := `otel.traces | where status_code == "ERROR" | join kind=left_any commerce.orders_wide on trace_id == cart_trace_id | summarize orders = count(), lost_cents = sum(order_total_cents) by payment_gateway`
	res1, err := Compile(QueryInput{Mode: ModePiped, Query: joinSumQuery}, CompileContext{
		Lens:     tracesLens,
		Physical: tracesPhys,
	})
	if err != nil {
		t.Fatalf("compile join+summarize failed: %v", err)
	}
	if !strings.Contains(res1.SQL, "LEFT ANY JOIN commerce.orders_wide AS _j1 ON _src.trace_id = _j1.cart_trace_id") {
		t.Fatalf("expected LEFT ANY JOIN commerce.orders_wide AS _j1 in SQL:\n%s", res1.SQL)
	}
	if strings.Contains(res1.SQL, "_src.order_total_cents") || !strings.Contains(res1.SQL, "sum(order_total_cents) AS lost_cents") {
		t.Fatalf("expected joined column order_total_cents emitted unqualified (not _src.order_total_cents) in SQL:\n%s", res1.SQL)
	}

	// 2. Implicit kind=left_any join + projection + redaction on joined customer_email
	joinProjQuery := `otel.traces | join commerce.orders_wide on trace_id == cart_trace_id | project trace_id, service_name, customer_tier, orders_wide.order_total_cents, customer_email | limit 25`
	res2, err := Compile(QueryInput{Mode: ModePiped, Query: joinProjQuery}, CompileContext{
		Lens:     tracesLens,
		Physical: tracesPhys,
		Policy: plugin.PolicyMutation{
			RedactedColumns: []string{"customer_email"},
		},
	})
	if err != nil {
		t.Fatalf("compile join+project failed: %v", err)
	}
	if !strings.Contains(res2.SQL, "LEFT ANY JOIN commerce.orders_wide AS _j1 ON _src.trace_id = _j1.cart_trace_id") {
		t.Fatalf("expected LEFT ANY JOIN in SQL:\n%s", res2.SQL)
	}
	if !strings.Contains(res2.SQL, "_j1.order_total_cents") {
		t.Fatalf("expected orders_wide.order_total_cents rewritten to _j1.order_total_cents in SQL:\n%s", res2.SQL)
	}
	if !strings.Contains(res2.SQL, "'[REDACTED_EMAIL]' AS customer_email") {
		t.Fatalf("expected redacted customer_email in SQL:\n%s", res2.SQL)
	}

	// 3. Multi-join (_j1, _j2) + default database resolution when <db>. omitted
	multiJoinQuery := `otel.traces | join logs on trace_id == trace_id | join kind=left_any genai.agent_runs on trace_id == trace_id | where agent_runs.tool_error != "" | project trace_id, logs.body, _j2.model | limit 10`
	res3, err := Compile(QueryInput{Mode: ModePiped, Query: multiJoinQuery}, CompileContext{
		Lens:     tracesLens,
		Physical: tracesPhys,
	})
	if err != nil {
		t.Fatalf("compile multi-join failed: %v", err)
	}
	if !strings.Contains(res3.SQL, "LEFT ANY JOIN otel.logs AS _j1 ON _src.trace_id = _j1.trace_id") ||
		!strings.Contains(res3.SQL, "LEFT ANY JOIN genai.agent_runs AS _j2 ON _src.trace_id = _j2.trace_id") {
		t.Fatalf("expected _j1 (otel.logs) and _j2 (genai.agent_runs) joins in SQL:\n%s", res3.SQL)
	}
	if !strings.Contains(res3.SQL, "_j2.tool_error != ''") || !strings.Contains(res3.SQL, "_j1.body") || !strings.Contains(res3.SQL, "_j2.model") {
		t.Fatalf("expected table-prefixed joined columns rewritten to _j1/_j2 in SQL:\n%s", res3.SQL)
	}

	// 4. StageSearch compilation + RemoveChipFromQuery preservation
	searchQuery := `otel.traces | where service_name == "checkout" and status_code == "ERROR" | search "stripe-eu-fallback" | join commerce.orders_wide on trace_id == cart_trace_id | limit 20`
	resSearch, err := Compile(QueryInput{Mode: ModePiped, Query: searchQuery}, CompileContext{
		Lens:     tracesLens,
		Physical: tracesPhys,
	})
	if err != nil {
		t.Fatalf("compile search failed: %v", err)
	}
	if !strings.Contains(resSearch.SQL, "positionCaseInsensitive(toString(_src.span_name), 'stripe-eu-fallback') > 0") ||
		!strings.Contains(resSearch.SQL, "positionCaseInsensitive(toString(_src.service_name), 'stripe-eu-fallback') > 0") {
		t.Fatalf("expected case-insensitive search across Body and Service columns in SQL:\n%s", resSearch.SQL)
	}

	mutated, err := RemoveChipFromQuery(searchQuery, "chip-1")
	if err != nil {
		t.Fatalf("RemoveChipFromQuery with search & join failed: %v", err)
	}
	if !strings.Contains(mutated, `| search "stripe-eu-fallback"`) ||
		!strings.Contains(mutated, `| join kind=left_any commerce.orders_wide on trace_id == cart_trace_id`) ||
		strings.Contains(mutated, `service_name == "checkout"`) {
		t.Fatalf("expected RemoveChipFromQuery to preserve search and join stages, got:\n%s", mutated)
	}

	// 5. StageSearch fallback on up to 4 non-JSON String columns when Lens is nil
	resNoLens, err := Compile(QueryInput{
		Mode:  ModePiped,
		Query: `otel.traces | search "timeout" | limit 10`,
	}, CompileContext{
		Physical: tracesPhys,
	})
	if err != nil {
		t.Fatalf("compile search without lens failed: %v", err)
	}
	if strings.Count(resNoLens.SQL, "positionCaseInsensitive(") != 4 {
		t.Fatalf("expected search fallback on 4 non-JSON String columns when Lens is nil, got SQL:\n%s", resNoLens.SQL)
	}
}

func TestParameterizedAndRandomizedPipelineRoundtrips(t *testing.T) {
	phys := &storage.TablePhysicalMeta{
		Database:          "otel",
		Name:              "traces",
		Engine:            "MergeTree",
		SortingKey:        "service_name, toStartOfMinute(timestamp), trace_id",
		SortingKeyColumns: []string{"service_name", "timestamp", "trace_id"},
		Columns: []storage.ColumnPhysicalMeta{
			{Name: "timestamp", Type: "DateTime64(3)", IsInSortingKey: true, IsInPrimaryKey: true, SortingKeyIndex: 1},
			{Name: "tenant_id", Type: "LowCardinality(String)", IsLowCardinality: true, SortingKeyIndex: -1},
			{Name: "service_name", Type: "LowCardinality(String)", IsInSortingKey: true, IsInPrimaryKey: true, IsLowCardinality: true, SortingKeyIndex: 0},
			{Name: "span_name", Type: "LowCardinality(String)", IsLowCardinality: true, SortingKeyIndex: -1},
			{Name: "trace_id", Type: "String", IsInSortingKey: true, IsInPrimaryKey: true, SortingKeyIndex: 2},
			{Name: "duration_ms", Type: "Float64", SortingKeyIndex: -1},
			{Name: "http_status", Type: "UInt16", SortingKeyIndex: -1},
			{Name: "status_code", Type: "LowCardinality(String)", IsLowCardinality: true, SortingKeyIndex: -1},
			{Name: "region", Type: "LowCardinality(String)", IsLowCardinality: true, SortingKeyIndex: -1},
			{Name: "payment_gateway", Type: "LowCardinality(String)", IsLowCardinality: true, SortingKeyIndex: -1},
			{Name: "resource_attributes", Type: "Map(LowCardinality(String), String)", IsMap: true, SortingKeyIndex: -1},
			{Name: "span_attributes", Type: "JSON", IsJSON: true, SortingKeyIndex: -1},
		},
	}
	lens := &semantic.DatasetLens{
		ID:       "default-otel-traces",
		Database: "otel",
		Table:    "traces",
		Kind:     semantic.SignalTraces,
		Fields: semantic.CanonicalMappings{
			Timestamp:  "timestamp",
			Service:    "service_name",
			Severity:   "status_code",
			Body:       "span_name",
			TraceID:    "trace_id",
			DurationMs: "duration_ms",
			TenantID:   "tenant_id",
		},
		AttributeBags: []semantic.AttributeBag{
			{Column: "resource_attributes", Prefix: "resource_attributes", Storage: semantic.StorageMapString},
			{Column: "span_attributes", Prefix: "span_attributes", Storage: semantic.StorageNativeJSON},
		},
	}
	start := time.Date(2026, 12, 29, 20, 0, 0, 0, time.UTC)
	end := time.Date(2026, 12, 29, 22, 0, 0, 0, time.UTC)
	cctx := CompileContext{Lens: lens, Physical: phys, StartTime: start, EndTime: end}

	tableCases := []struct {
		name      string
		mode      QueryMode
		query     string
		expectSub []string
	}{
		{
			name:      "search_simple",
			mode:      ModePiped,
			query:     `otel.traces | search "502 Bad Gateway" | limit 50`,
			expectSub: []string{"positionCaseInsensitive(", "'502 Bad Gateway'", "LIMIT 50"},
		},
		{
			name:      "join_explicit_left_any_summarize",
			mode:      ModePiped,
			query:     `otel.traces | where status_code == "ERROR" | join kind=left_any commerce.orders_wide on trace_id == cart_trace_id | summarize orders = count(), lost_cents = sum(order_total_cents), p99_lat = quantile(0.99)(duration_ms) by payment_gateway | sort by lost_cents desc | limit 15`,
			expectSub: []string{"LEFT ANY JOIN commerce.orders_wide AS _j1 ON _src.trace_id = _j1.cart_trace_id", "sum(order_total_cents) AS lost_cents", "quantileTDigest(0.99)(_src.duration_ms) AS p99_lat"},
		},
		{
			name:      "join_implicit_project",
			mode:      ModePiped,
			query:     `otel.traces | join commerce.orders_wide on trace_id == cart_trace_id | project trace_id, service_name, customer_tier, order_total_cents, customer_email | limit 25`,
			expectSub: []string{"LEFT ANY JOIN commerce.orders_wide AS _j1 ON _src.trace_id = _j1.cart_trace_id", "customer_tier", "order_total_cents", "ORDER BY _src.timestamp DESC"},
		},
		{
			name:      "extend_and_bin_summarize",
			mode:      ModePiped,
			query:     `otel.traces | where region in ("eu-west-1", "eu-central-1") | extend dur_sec = duration_ms / 1000 | summarize errs = countIf(status_code == "ERROR"), err_dur = sumIf(dur_sec, status_code == "ERROR"), p95_ms = p95(duration_ms) by bin(timestamp, 1m), service_name`,
			expectSub: []string{"toStartOfInterval(_src.timestamp, INTERVAL 60 SECOND) AS time_bucket", "countIf(_src.status_code = 'ERROR') AS errs", "quantileTDigest(0.95)(_src.duration_ms) AS p95_ms"},
		},
		{
			name:      "string_and_regex_operators",
			mode:      ModePiped,
			query:     `otel.traces | where span_name startsWith "Payment" and span_name !contains "Health" and service_name =~ "^(checkout|payment)$" and region is not null | limit 30`,
			expectSub: []string{"startsWith(toString(_src.span_name), 'Payment')", "positionCaseInsensitive(toString(_src.span_name), 'Health') = 0", "match(toString(_src.service_name), '^(checkout|payment)$')"},
		},
		{
			name:      "raw_sql_timefilter_macro_with_arg",
			mode:      ModeRawSQL,
			query:     `SELECT service_name, count() FROM otel.traces WHERE $__timeFilter(timestamp) GROUP BY service_name`,
			expectSub: []string{"(timestamp >= toDateTime64('2026-12-29 20:00:00.000', 3) AND timestamp <= toDateTime64('2026-12-29 22:00:00.000', 3))"},
		},
		{
			name:      "raw_sql_bare_timefilter_macro",
			mode:      ModeRawSQL,
			query:     `SELECT payment_gateway, quantileTDigest(0.99)(duration_ms) FROM otel.traces WHERE $__timeFilter GROUP BY payment_gateway`,
			expectSub: []string{"(timestamp >= toDateTime64('2026-12-29 20:00:00.000', 3) AND timestamp <= toDateTime64('2026-12-29 22:00:00.000', 3))"},
		},
	}

	for _, tc := range tableCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.mode == ModePiped {
				ast1, err := ParsePipeline(tc.query)
				if err != nil {
					t.Fatalf("ParsePipeline failed: %v", err)
				}
				formatted1 := FormatPipeline(ast1)
				ast2, err := ParsePipeline(formatted1)
				if err != nil {
					t.Fatalf("re-parse formatted query failed: %v\nformatted:\n%s", err, formatted1)
				}
				formatted2 := FormatPipeline(ast2)
				if formatted1 != formatted2 || !reflect.DeepEqual(ast1, ast2) {
					t.Fatalf("non-idempotent AST roundtrip:\nfmt1:\n%s\nfmt2:\n%s", formatted1, formatted2)
				}
			}
			comp, err := Compile(QueryInput{Mode: tc.mode, Query: tc.query}, cctx)
			if err != nil {
				t.Fatalf("Compile failed: %v", err)
			}
			for _, sub := range tc.expectSub {
				if !strings.Contains(comp.SQL, sub) {
					t.Fatalf("expected %q in compiled SQL:\n%s", sub, comp.SQL)
				}
			}
		})
	}

	// 120 randomized/parameterized ParsePipeline -> FormatPipeline -> ParsePipeline -> Compile roundtrips!
	rng := rand.New(rand.NewSource(20261229))
	sources := []string{"otel.traces", "traces", "otel.logs", "genai.agent_runs", "commerce.orders_wide"}
	services := []string{"frontend", "checkout", "payment", "inventory", "agent-orchestrator"}
	gateways := []string{"stripe-eu-fallback", "stripe-us-primary", "adyen-global", "braintree-ach"}
	regions := []string{"eu-west-1", "eu-central-1", "us-east-1", "ap-northeast-1"}
	searchTerms := []string{"stripe-eu-fallback", "502", "timeout", "PaymentGateway::Authorize", "acme-corp", "gateway_502"}
	joinTargets := []struct {
		tbl   string
		left  string
		right string
		proj  string
	}{
		{"commerce.orders_wide", "trace_id", "cart_trace_id", "order_total_cents"},
		{"otel.logs", "trace_id", "trace_id", "logs.body"},
		{"genai.agent_runs", "trace_id", "trace_id", "agent_runs.cost_usd"},
	}
	binIntervals := []string{"10s", "1m", "5m", "15m", "1h"}
	quantiles := []string{"p50(duration_ms)", "p90(duration_ms)", "p95(duration_ms)", "p99(duration_ms)", "quantile(0.99)(duration_ms)", "quantile(0.95, duration_ms)"}

	for i := 0; i < 120; i++ {
		var stages []string
		stages = append(stages, sources[rng.Intn(len(sources))])

		// Stage 1: parameterized where
		svc := services[rng.Intn(len(services))]
		gw := gateways[rng.Intn(len(gateways))]
		reg := regions[rng.Intn(len(regions))]
		minDur := 50 + rng.Intn(1500)
		switch i % 4 {
		case 0:
			stages = append(stages, fmt.Sprintf(`| where service_name == %q and duration_ms >= %d`, svc, minDur))
		case 1:
			stages = append(stages, fmt.Sprintf(`| where payment_gateway in (%q, "adyen-global") and (region == %q or status_code == "ERROR")`, gw, reg))
		case 2:
			stages = append(stages, fmt.Sprintf(`| where span_attributes.retry_count >= 1 and resource_attributes.deployment.region == %q`, reg))
		case 3:
			stages = append(stages, fmt.Sprintf(`| where not (status_code == "OK") and span_name contains %q`, "Payment"))
		}

		// Stage 2: optional search (60% of queries)
		if rng.Intn(10) < 6 {
			term := searchTerms[rng.Intn(len(searchTerms))]
			stages = append(stages, fmt.Sprintf(`| search %q`, term))
		}

		// Stage 3: optional join (50% of queries)
		hasJoin := rng.Intn(2) == 0
		jt := joinTargets[rng.Intn(len(joinTargets))]
		if hasJoin {
			if i%2 == 0 {
				stages = append(stages, fmt.Sprintf(`| join kind=left_any %s on %s == %s`, jt.tbl, jt.left, jt.right))
			} else {
				stages = append(stages, fmt.Sprintf(`| join %s on %s == %s`, jt.tbl, jt.left, jt.right))
			}
		}

		// Stage 4: optional extend (50% of queries)
		hasExtend := rng.Intn(2) == 0
		if hasExtend {
			stages = append(stages, fmt.Sprintf(`| extend dur_s = duration_ms / 1000, sla_excess = duration_ms - %d`, minDur))
		}

		// Stage 5: summarize OR project OR full row
		switch i % 3 {
		case 0:
			qCall := quantiles[rng.Intn(len(quantiles))]
			binInt := binIntervals[rng.Intn(len(binIntervals))]
			if hasJoin && jt.tbl == "commerce.orders_wide" {
				stages = append(stages, fmt.Sprintf(`| summarize total = count(), errs = countIf(status_code == "ERROR"), lost = sumIf(order_total_cents, status_code == "ERROR"), q_lat = %s by bin(timestamp, %s), payment_gateway`, qCall, binInt))
			} else {
				stages = append(stages, fmt.Sprintf(`| summarize total = count(), errs = countIf(status_code == "ERROR"), sum_ms = sumIf(duration_ms, status_code == "ERROR"), q_lat = %s by bin(timestamp, %s), service_name`, qCall, binInt))
			}
			stages = append(stages, `| sort by total desc`)
		case 1:
			proj := "trace_id, service_name, payment_gateway, duration_ms"
			if hasExtend {
				proj += ", dur_s"
			}
			if hasJoin {
				proj += ", " + jt.proj
			}
			stages = append(stages, "| project "+proj)
			stages = append(stages, "| sort by duration_ms desc")
		case 2:
			stages = append(stages, "| sort by duration_ms desc, service_name asc")
		}

		limitN := 10 + rng.Intn(250)
		stages = append(stages, fmt.Sprintf("| limit %d", limitN))

		rawQuery := strings.Join(stages, "\n")

		ast1, err := ParsePipeline(rawQuery)
		if err != nil {
			t.Fatalf("roundtrip #%d initial ParsePipeline failed: %v\nquery:\n%s", i, err, rawQuery)
		}
		norm1 := FormatPipeline(ast1)
		ast2, err := ParsePipeline(norm1)
		if err != nil {
			t.Fatalf("roundtrip #%d second ParsePipeline failed: %v\nnorm1:\n%s", i, err, norm1)
		}
		norm2 := FormatPipeline(ast2)
		if norm1 != norm2 {
			t.Fatalf("roundtrip #%d FormatPipeline mismatch:\nnorm1:\n%s\nnorm2:\n%s", i, norm1, norm2)
		}
		if !reflect.DeepEqual(ast1, ast2) {
			t.Fatalf("roundtrip #%d AST mismatch after FormatPipeline", i)
		}

		comp1, err := Compile(QueryInput{Mode: ModePiped, Query: rawQuery}, cctx)
		if err != nil {
			t.Fatalf("roundtrip #%d Compile(raw) failed: %v\nquery:\n%s", i, err, rawQuery)
		}
		comp2, err := Compile(QueryInput{Mode: ModePiped, Query: norm1}, cctx)
		if err != nil {
			t.Fatalf("roundtrip #%d Compile(norm) failed: %v\nnorm1:\n%s", i, err, norm1)
		}
		if comp1.SQL != comp2.SQL {
			t.Fatalf("roundtrip #%d compiled SQL diverged after formatting:\nsql1:\n%s\nsql2:\n%s", i, comp1.SQL, comp2.SQL)
		}
		if !strings.Contains(comp1.SQL, fmt.Sprintf("LIMIT %d", limitN)) {
			t.Fatalf("roundtrip #%d missing LIMIT %d in SQL:\n%s", i, limitN, comp1.SQL)
		}
	}
}
