package querykinds

import (
	"fmt"
	"reflect"
	"strings"
	"time"
	"unicode"
)

var timeType = reflect.TypeFor[time.Time]()

// encodeValue turns a ledger value into a JSON-encodable one. Structs become
// objects whose keys are the snake_case field names, with no field dropped and
// the fields of embedded structs in the same object; times are RFC 3339 text in
// UTC; enumerations and identifiers are text; a nil pointer, a nil interface
// and the zero time are nil; a nil slice is an empty list and a nil map an
// empty object.
func encodeValue(v any) any {
	return encodeReflect(reflect.ValueOf(v))
}

func encodeReflect(v reflect.Value) any {
	if !v.IsValid() {
		return nil
	}
	if v.Type() == timeType {
		t, _ := v.Interface().(time.Time)
		if t.IsZero() {
			return nil
		}
		return timeText(t)
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return nil
		}
		return encodeReflect(v.Elem())
	case reflect.String:
		return v.String()
	case reflect.Bool:
		return v.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return v.Uint()
	case reflect.Float32, reflect.Float64:
		return v.Float()
	case reflect.Slice, reflect.Array:
		out := make([]any, v.Len())
		for i := range out {
			out[i] = encodeReflect(v.Index(i))
		}
		return out
	case reflect.Map:
		out := make(map[string]any, v.Len())
		for it := v.MapRange(); it.Next(); {
			out[fmt.Sprint(it.Key().Interface())] = encodeReflect(it.Value())
		}
		return out
	case reflect.Struct:
		out := map[string]any{}
		encodeFields(out, v)
		return out
	default:
		return nil
	}
}

func encodeFields(out map[string]any, v reflect.Value) {
	for i := range v.NumField() {
		f := v.Type().Field(i)
		if f.Anonymous {
			inner := v.Field(i)
			if inner.Kind() == reflect.Pointer {
				if inner.IsNil() {
					continue
				}
				inner = inner.Elem()
			}
			if inner.Kind() == reflect.Struct && inner.Type() != timeType {
				encodeFields(out, inner)
				continue
			}
		}
		if f.IsExported() {
			out[snakeCase(f.Name)] = encodeReflect(v.Field(i))
		}
	}
}

// snakeCase writes a Go field name in snake_case: SubmissionID is
// submission_id and HTTPServer is http_server.
func snakeCase(s string) string {
	runes := []rune(s)
	var b strings.Builder
	for i, r := range runes {
		if unicode.IsUpper(r) && i > 0 {
			prev := runes[i-1]
			nextLower := i+1 < len(runes) && unicode.IsLower(runes[i+1])
			if !unicode.IsUpper(prev) || nextLower {
				b.WriteByte('_')
			}
		}
		b.WriteRune(unicode.ToLower(r))
	}
	return b.String()
}

// textOrNull returns the text of v, or nil for the empty text.
func textOrNull[T ~string](v T) any {
	if v == "" {
		return nil
	}
	return string(v)
}

// timeText writes t as RFC 3339 text in UTC.
func timeText(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}
