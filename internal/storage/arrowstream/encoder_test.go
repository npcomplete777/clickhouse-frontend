package arrowstream

import (
	"net"
	"strings"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/shopspring/decimal"
)

func TestNativeClickHouseJSONAndDecimalSerialization(t *testing.T) {
	chJSON := chcol.NewJSON()
	chJSON.SetValueAtPath("pop", "iad-us-1")
	chJSON.SetValueAtPath("tls.resumed", false)

	// Simulate clickhouse-go scanning into *any where value is *chcol.JSON or **chcol.JSON
	ptrToJSON := &chJSON
	norm := NormalizeValue(ptrToJSON)
	m, ok := norm.(map[string]any)
	if !ok {
		t.Fatalf("expected NormalizeValue(*chcol.JSON) to decode nested map, got %T: %+v", norm, norm)
	}
	if m["pop"] != "iad-us-1" {
		t.Fatalf("expected pop=iad-us-1, got %+v", m)
	}

	// Verify Arrow StringBuilder preserves full JSON text from *chcol.JSON (not "{}")
	alloc := memory.NewGoAllocator()
	sb := array.NewStringBuilder(alloc)
	defer sb.Release()

	appendValue(sb, kindJSONText, ptrToJSON)
	arr := sb.NewStringArray()
	defer arr.Release()

	gotJSON := arr.Value(0)
	if !strings.Contains(gotJSON, `"pop":"iad-us-1"`) || !strings.Contains(gotJSON, `"resumed":false`) {
		t.Fatalf("expected serialized JSON text from *chcol.JSON, got %s", gotJSON)
	}

	// Verify Decimal & IP conversion
	dec := decimal.NewFromFloat(1842.75)
	decPtr := &dec
	fb := array.NewFloat64Builder(alloc)
	defer fb.Release()
	appendValue(fb, kindFloat64, decPtr)
	fArr := fb.NewFloat64Array()
	defer fArr.Release()
	if fArr.Value(0) != 1842.75 {
		t.Fatalf("expected 1842.75 from *decimal.Decimal, got %v", fArr.Value(0))
	}

	ip := net.ParseIP("10.42.0.9")
	ipBuilder := array.NewStringBuilder(alloc)
	defer ipBuilder.Release()
	appendValue(ipBuilder, kindString, &ip)
	ipArr := ipBuilder.NewStringArray()
	defer ipArr.Release()
	if ipArr.Value(0) != "10.42.0.9" {
		t.Fatalf("expected IP string 10.42.0.9, got %s", ipArr.Value(0))
	}

	// Verify type classification metadata
	field, kind := ClassifyClickHouseType("context", "JSON")
	if kind != kindJSONText || field.Type != arrow.BinaryTypes.String {
		t.Fatalf("unexpected JSON classification: %+v kind=%v", field, kind)
	}
}
