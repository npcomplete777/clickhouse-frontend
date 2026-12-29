package arrowstream

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

const defaultBatchSize = 2048

type colKind int

const (
	kindString colKind = iota
	kindFloat64
	kindBool
	kindTimestampMs
	kindJSONText
)

type colSpec struct {
	name   string
	chType string
	kind   colKind
	field  arrow.Field
}

// ClassifyClickHouseType maps any ClickHouse physical column type (including modern JSON,
// LowCardinality, DateTime64, Map, Array, Decimal, UUID, IPv4/IPv6) to an Arrow field
// optimized for zero-friction WebWorker & uPlot consumption in the browser.
func ClassifyClickHouseType(name, chType string) (arrow.Field, colKind) {
	clean := unwrapType(chType)
	meta := arrow.NewMetadata([]string{"ch_type"}, []string{chType})

	switch {
	case clean == "Bool" || clean == "Boolean":
		return arrow.Field{Name: name, Type: arrow.FixedWidthTypes.Boolean, Nullable: true, Metadata: meta}, kindBool

	case strings.HasPrefix(clean, "DateTime") || clean == "Date" || clean == "Date32":
		return arrow.Field{Name: name, Type: arrow.FixedWidthTypes.Timestamp_ms, Nullable: true, Metadata: meta}, kindTimestampMs

	case isNumericCHType(clean):
		return arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Float64, Nullable: true, Metadata: meta}, kindFloat64

	case clean == "JSON" || strings.HasPrefix(clean, "JSON(") ||
		strings.HasPrefix(clean, "Map(") || strings.HasPrefix(clean, "Array(") ||
		strings.HasPrefix(clean, "Tuple(") || clean == "Dynamic" || strings.HasPrefix(clean, "Variant("):
		return arrow.Field{Name: name, Type: arrow.BinaryTypes.String, Nullable: true, Metadata: meta}, kindJSONText

	default:
		return arrow.Field{Name: name, Type: arrow.BinaryTypes.String, Nullable: true, Metadata: meta}, kindString
	}
}

func unwrapType(t string) string {
	t = strings.TrimSpace(t)
	for {
		if strings.HasPrefix(t, "Nullable(") && strings.HasSuffix(t, ")") {
			t = strings.TrimSuffix(strings.TrimPrefix(t, "Nullable("), ")")
			continue
		}
		if strings.HasPrefix(t, "LowCardinality(") && strings.HasSuffix(t, ")") {
			t = strings.TrimSuffix(strings.TrimPrefix(t, "LowCardinality("), ")")
			continue
		}
		break
	}
	return t
}

func isNumericCHType(clean string) bool {
	switch clean {
	case "Int8", "Int16", "Int32", "Int64",
		"UInt8", "UInt16", "UInt32", "UInt64",
		"Float32", "Float64":
		return true
	}
	return strings.HasPrefix(clean, "Decimal")
}

// StreamSQLRows reads sql.Rows in bounded batches and writes an Apache Arrow IPC stream
// (application/vnd.apache.arrow.stream) without materializing the full result set in memory.
func StreamSQLRows(rows *sql.Rows, w io.Writer, onBatch func(totalRows uint64)) error {
	defer rows.Close()

	colTypes, err := rows.ColumnTypes()
	if err != nil {
		return fmt.Errorf("inspect column types: %w", err)
	}

	specs := make([]colSpec, len(colTypes))
	fields := make([]arrow.Field, len(colTypes))
	for i, ct := range colTypes {
		chType := ct.DatabaseTypeName()
		f, kind := ClassifyClickHouseType(ct.Name(), chType)
		specs[i] = colSpec{
			name:   ct.Name(),
			chType: chType,
			kind:   kind,
			field:  f,
		}
		fields[i] = f
	}

	schema := arrow.NewSchema(fields, nil)
	alloc := memory.NewGoAllocator()

	ipcWriter := ipc.NewWriter(w, ipc.WithSchema(schema), ipc.WithAllocator(alloc))
	defer ipcWriter.Close()

	builder := array.NewRecordBuilder(alloc, schema)
	defer builder.Release()

	scanVals := make([]any, len(specs))
	scanPtrs := make([]any, len(specs))
	for i := range scanVals {
		scanPtrs[i] = &scanVals[i]
	}

	var totalRows uint64
	inBatch := 0

	flushBatch := func() error {
		if inBatch == 0 {
			return nil
		}
		rec := builder.NewRecord()
		err := ipcWriter.Write(rec)
		rec.Release()
		inBatch = 0
		if err != nil {
			return fmt.Errorf("write arrow record batch: %w", err)
		}
		if onBatch != nil {
			onBatch(totalRows)
		}
		return nil
	}

	for rows.Next() {
		if err := rows.Scan(scanPtrs...); err != nil {
			return fmt.Errorf("scan row %d: %w", totalRows, err)
		}

		for i, spec := range specs {
			appendValue(builder.Field(i), spec.kind, scanVals[i])
			scanVals[i] = nil
		}

		totalRows++
		inBatch++
		if inBatch >= defaultBatchSize {
			if err := flushBatch(); err != nil {
				return err
			}
		}
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate rows: %w", err)
	}

	// Even if 0 rows matched, ensure schema header is flushed cleanly by writing an empty batch or closing ipcWriter.
	if totalRows == 0 {
		rec := builder.NewRecord()
		err := ipcWriter.Write(rec)
		rec.Release()
		if err != nil {
			return fmt.Errorf("write empty arrow batch: %w", err)
		}
	} else if inBatch > 0 {
		if err := flushBatch(); err != nil {
			return err
		}
	}

	return nil
}

// NormalizeValue converts driver-returned Go values into clean JSON-serializable values.
func NormalizeValue(v any) any {
	if v == nil {
		return nil
	}
	// Dereference pointers returned by clickhouse-go scan
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Ptr {
		if rv.IsNil() {
			return nil
		}
		rv = rv.Elem()
		v = rv.Interface()
	}

	switch val := v.(type) {
	case time.Time:
		return val.UTC().Format(time.RFC3339Nano)
	case []byte:
		return string(val)
	case net.IP:
		return val.String()
	case fmt.Stringer:
		// Wait: time.Time handled above; check if struct implements json.Marshaler first
		if jm, ok := v.(json.Marshaler); ok {
			if b, err := jm.MarshalJSON(); err == nil {
				var parsed any
				if json.Unmarshal(b, &parsed) == nil {
					return parsed
				}
				return string(b)
			}
		}
		return val.String()
	default:
		return v
	}
}

func appendValue(fb array.Builder, kind colKind, raw any) {
	if raw == nil {
		fb.AppendNull()
		return
	}
	rv := reflect.ValueOf(raw)
	for rv.Kind() == reflect.Ptr {
		if rv.IsNil() {
			fb.AppendNull()
			return
		}
		rv = rv.Elem()
		raw = rv.Interface()
	}

	switch kind {
	case kindBool:
		b := fb.(*array.BooleanBuilder)
		switch val := raw.(type) {
		case bool:
			b.Append(val)
		case uint8:
			b.Append(val != 0)
		case int64:
			b.Append(val != 0)
		default:
			b.Append(fmt.Sprint(raw) == "true" || fmt.Sprint(raw) == "1")
		}

	case kindTimestampMs:
		tb := fb.(*array.TimestampBuilder)
		switch val := raw.(type) {
		case time.Time:
			tb.Append(arrow.Timestamp(val.UnixMilli()))
		case int64:
			tb.Append(arrow.Timestamp(val))
		case uint64:
			tb.Append(arrow.Timestamp(int64(val)))
		case string:
			if t, err := time.Parse(time.RFC3339Nano, val); err == nil {
				tb.Append(arrow.Timestamp(t.UnixMilli()))
			} else if t, err := time.Parse("2006-01-02 15:04:05.999999999", val); err == nil {
				tb.Append(arrow.Timestamp(t.UTC().UnixMilli()))
			} else if t, err := time.Parse("2006-01-02 15:04:05", val); err == nil {
				tb.Append(arrow.Timestamp(t.UTC().UnixMilli()))
			} else {
				tb.AppendNull()
			}
		default:
			tb.AppendNull()
		}

	case kindFloat64:
		nb := fb.(*array.Float64Builder)
		if f, ok := toFloat64(raw); ok && !math.IsNaN(f) && !math.IsInf(f, 0) {
			nb.Append(f)
		} else if math.IsNaN(f) || math.IsInf(f, 0) {
			nb.AppendNull()
		} else {
			nb.AppendNull()
		}

	case kindJSONText:
		sb := fb.(*array.StringBuilder)
		switch val := raw.(type) {
		case string:
			sb.Append(val)
		case []byte:
			sb.Append(string(val))
		default:
			if b, err := json.Marshal(val); err == nil {
				sb.Append(string(b))
			} else {
				sb.Append(fmt.Sprint(val))
			}
		}

	default:
		sb := fb.(*array.StringBuilder)
		switch val := raw.(type) {
		case string:
			sb.Append(val)
		case []byte:
			sb.Append(string(val))
		case net.IP:
			sb.Append(val.String())
		case fmt.Stringer:
			sb.Append(val.String())
		default:
			sb.Append(fmt.Sprint(val))
		}
	}
}

func toFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint8:
		return float64(n), true
	case uint16:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	case string:
		f, err := strconv.ParseFloat(n, 64)
		return f, err == nil
	case fmt.Stringer:
		f, err := strconv.ParseFloat(n.String(), 64)
		return f, err == nil
	default:
		return 0, false
	}
}
