package ql

import (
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
