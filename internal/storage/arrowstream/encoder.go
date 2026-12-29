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
// Dynamic, Variant, LowCardinality, DateTime64, Map, Array, Tuple, Decimal, UUID, IPv4/IPv6)
// to an Arrow field with preserved physical type metadata (`ch_type`).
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

// unwrapPointersPreserveInterfaces unwraps nil and multi-level pointers (like **time.Time or **chcol.JSON)
// down to a single pointer if that pointer implements json.Marshaler or fmt.Stringer (such as *chcol.JSON),
// preventing loss of pointer-receiver methods.
func unwrapPointersPreserveInterfaces(v any) (any, bool) {
	if v == nil {
		return nil, true
	}
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Ptr {
		if rv.IsNil() {
			return nil, true
		}
		// Stop at *T if *T implements json.Marshaler or fmt.Stringer (and isn't **T)
		if rv.Elem().Kind() != reflect.Ptr {
			iface := rv.Interface()
			if _, ok := iface.(time.Time); !ok {
				if _, isJM := iface.(json.Marshaler); isJM {
					return iface, false
				}
				if _, isStr := iface.(fmt.Stringer); isStr {
					return iface, false
				}
			}
		}
		rv = rv.Elem()
		v = rv.Interface()
	}
	return v, false
}

// NormalizeValue converts driver-returned Go values into clean JSON-serializable values.
func NormalizeValue(v any) any {
	unwrapped, isNil := unwrapPointersPreserveInterfaces(v)
	if isNil {
		return nil
	}

	switch val := unwrapped.(type) {
	case time.Time:
		return val.UTC().Format(time.RFC3339Nano)
	case *time.Time:
		if val == nil {
			return nil
		}
		return val.UTC().Format(time.RFC3339Nano)
	case []byte:
		return string(val)
	case net.IP:
		return val.String()
	}

	if jm, ok := unwrapped.(json.Marshaler); ok {
		if b, err := jm.MarshalJSON(); err == nil {
			var parsed any
			if json.Unmarshal(b, &parsed) == nil {
				return parsed
			}
			return string(b)
		}
	}
	if str, ok := unwrapped.(fmt.Stringer); ok {
		return str.String()
	}
	return unwrapped
}

func appendValue(fb array.Builder, kind colKind, raw any) {
	unwrapped, isNil := unwrapPointersPreserveInterfaces(raw)
	if isNil {
		fb.AppendNull()
		return
	}

	switch kind {
	case kindBool:
		b := fb.(*array.BooleanBuilder)
		switch val := unwrapped.(type) {
		case bool:
			b.Append(val)
		case uint8:
			b.Append(val != 0)
		case int64:
			b.Append(val != 0)
		default:
			s := fmt.Sprint(unwrapped)
			b.Append(s == "true" || s == "1")
		}

	case kindTimestampMs:
		tb := fb.(*array.TimestampBuilder)
		switch val := unwrapped.(type) {
		case time.Time:
			tb.Append(arrow.Timestamp(val.UnixMilli()))
		case *time.Time:
			if val == nil {
				tb.AppendNull()
			} else {
				tb.Append(arrow.Timestamp(val.UnixMilli()))
			}
		case int64:
			tb.Append(arrow.Timestamp(val))
		case uint64:
			tb.Append(arrow.Timestamp(int64(val)))
		case string:
			appendParsedTime(tb, val)
		default:
			if str, ok := unwrapped.(fmt.Stringer); ok {
				appendParsedTime(tb, str.String())
			} else {
				tb.AppendNull()
			}
		}

	case kindFloat64:
		nb := fb.(*array.Float64Builder)
		if f, ok := toFloat64(unwrapped); ok && !math.IsNaN(f) && !math.IsInf(f, 0) {
			nb.Append(f)
		} else {
			nb.AppendNull()
		}

	case kindJSONText:
		sb := fb.(*array.StringBuilder)
		switch val := unwrapped.(type) {
		case string:
			sb.Append(val)
		case []byte:
			sb.Append(string(val))
		default:
			if jm, ok := unwrapped.(json.Marshaler); ok {
				if b, err := jm.MarshalJSON(); err == nil {
					sb.Append(string(b))
					return
				}
			}
			if b, err := json.Marshal(unwrapped); err == nil {
				sb.Append(string(b))
			} else {
				sb.Append(fmt.Sprint(unwrapped))
			}
		}

	default:
		sb := fb.(*array.StringBuilder)
		switch val := unwrapped.(type) {
		case string:
			sb.Append(val)
		case []byte:
			sb.Append(string(val))
		case net.IP:
			sb.Append(val.String())
		case fmt.Stringer:
			sb.Append(val.String())
		default:
			if jm, ok := unwrapped.(json.Marshaler); ok {
				if b, err := jm.MarshalJSON(); err == nil {
					sb.Append(strings.Trim(string(b), `"`))
					return
				}
			}
			sb.Append(fmt.Sprint(unwrapped))
		}
	}
}

func appendParsedTime(tb *array.TimestampBuilder, val string) {
	for _, layout := range []string{
		time.RFC3339Nano,
		"2006-01-02 15:04:05.999999999 -0700 MST",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
	} {
		if t, err := time.Parse(layout, val); err == nil {
			tb.Append(arrow.Timestamp(t.UTC().UnixMilli()))
			return
		}
	}
	tb.AppendNull()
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
		if jm, ok := v.(json.Marshaler); ok {
			if b, err := jm.MarshalJSON(); err == nil {
				f, err := strconv.ParseFloat(strings.Trim(string(b), `"`), 64)
				return f, err == nil
			}
		}
		return 0, false
	}
}
