package modelcheck

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"slices"
	"time"
)

var timeType = reflect.TypeFor[time.Time]()

// AppendKey appends to buf the canonical key of w. It covers every field a
// later transition reads, the ledger's own key last: maps are written in the
// order of their keys' encodings and the pending inputs in the order of
// their encodings, since any of them may be processed next; nil and empty
// are alike. The records beside the snapshot are left out, except which
// requirements are withdrawn, the keys of the open stall records in order
// and when each delivery was first written.
func (w *World) AppendKey(buf []byte) []byte {
	v := reflect.ValueOf(w).Elem()
	for i := range v.NumField() {
		switch v.Type().Field(i).Name {
		case "Ledger", "Records":
		case "Pending":
			buf = appendSorted(buf, v.Field(i).Len(), func(j int) []byte { return appendValue(nil, v.Field(i).Index(j)) })
		default:
			buf = appendValue(buf, v.Field(i))
		}
	}
	var withdrawn []string
	for id, r := range w.Records.Requirements {
		if r.Withdrawn {
			withdrawn = append(withdrawn, string(id))
		}
	}
	slices.Sort(withdrawn)
	buf = appendValue(buf, reflect.ValueOf(withdrawn))
	buf = appendValue(buf, reflect.ValueOf(w.Records.StallKeys))
	buf = appendValue(buf, reflect.ValueOf(w.Records.DeliveriesSince))
	if w.Ledger != nil {
		buf = w.Ledger.AppendKey(buf)
	}
	return buf
}

// appendValue appends the encoding of v. Each encoding is self-delimiting,
// so a sequence of them is one too.
func appendValue(buf []byte, v reflect.Value) []byte {
	if v.Type() == timeType {
		t, ok := v.Interface().(time.Time)
		if !ok {
			panic("modelcheck: a time that is not a time.Time")
		}
		return appendString(append(buf, 't'), t.UTC().Format(time.RFC3339Nano))
	}
	switch v.Kind() {
	case reflect.Bool:
		if v.Bool() {
			return append(buf, 'T')
		}
		return append(buf, 'F')
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return binary.AppendVarint(append(buf, 'i'), v.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return binary.AppendUvarint(append(buf, 'u'), v.Uint())
	case reflect.Float32, reflect.Float64:
		return binary.BigEndian.AppendUint64(append(buf, 'f'), math.Float64bits(v.Float()))
	case reflect.String:
		return appendString(append(buf, 's'), v.String())
	case reflect.Slice:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			return appendString(append(buf, 'b'), string(v.Bytes()))
		}
		fallthrough
	case reflect.Array:
		buf = binary.AppendVarint(append(buf, 'l'), int64(v.Len()))
		for i := range v.Len() {
			buf = appendValue(buf, v.Index(i))
		}
		return buf
	case reflect.Map:
		keys := v.MapKeys()
		return appendSorted(buf, len(keys), func(i int) []byte {
			return appendValue(appendValue(nil, keys[i]), v.MapIndex(keys[i]))
		})
	case reflect.Pointer:
		if v.IsNil() {
			return append(buf, 'n')
		}
		return appendValue(append(buf, 'p'), v.Elem())
	case reflect.Interface:
		if v.IsNil() {
			return append(buf, 'n')
		}
		return appendValue(appendString(append(buf, 'I'), v.Elem().Type().String()), v.Elem())
	case reflect.Struct:
		for i := range v.NumField() {
			buf = appendValue(buf, v.Field(i))
		}
		return buf
	}
	panic(fmt.Sprintf("modelcheck: no key for a value of kind %s", v.Kind()))
}

// appendSorted appends the n encodings enc gives in ascending order.
func appendSorted(buf []byte, n int, enc func(int) []byte) []byte {
	parts := make([][]byte, n)
	for i := range n {
		parts[i] = enc(i)
	}
	slices.SortFunc(parts, bytes.Compare)
	buf = binary.AppendVarint(append(buf, 'S'), int64(n))
	for _, p := range parts {
		buf = append(buf, p...)
	}
	return buf
}

func appendString(buf []byte, s string) []byte {
	return append(binary.AppendVarint(buf, int64(len(s))), s...)
}
