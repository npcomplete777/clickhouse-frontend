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
| summarize err_count = count(), p99_ms = p99(latency_ms), lost_usd = sum(cart_usd) by payment_provider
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

	// Verify PREWHERE promotion of merchant_tier & outcome while latency_ms & JSON/Map go to WHERE
	if !strings.Contains(res.SQL, "PREWHERE ") || !strings.Contains(res.SQL, "merchant_tier = 'enterprise'") {
		t.Fatalf("expected PREWHERE promotion of merchant_tier in SQL:\n%s", res.SQL)
	}
	if !strings.Contains(res.SQL, "coalesce(toString(metadata.gateway.region), '') = 'us-east-1'") {
		t.Fatalf("expected native JSON subcolumn path extraction in SQL:\n%s", res.SQL)
	}
	if !strings.Contains(res.SQL, "tags['sdk.version'] = 'v4.2'") {
		t.Fatalf("expected Map key bracket extraction in SQL:\n%s", res.SQL)
	}
	if !strings.Contains(res.SQL, "quantileTDigest(0.99)(latency_ms) AS p99_ms") {
		t.Fatalf("expected p99 -> quantileTDigest(0.99) compilation in SQL:\n%s", res.SQL)
	}
	if len(res.Chips) != 5 {
		t.Fatalf("expected 5 visual filter chips extracted, got %d: %+v", len(res.Chips), res.Chips)
	}
	if res.HistogramSQL == "" {
		t.Fatalf("expected companion histogram SQL to be synthesized")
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
	if !strings.Contains(resEE.SQL, "merchant_tier = 'smb'") || !strings.Contains(resEE.SQL, "'[REDACTED]' AS cart_usd") {
		t.Fatalf("expected EE row-level predicate and column redaction in SQL:\n%s", resEE.SQL)
	}
}
