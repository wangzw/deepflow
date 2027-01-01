package ledgermodel

import (
	"maps"
	"reflect"
	"slices"
	"strconv"
	"time"
)

var timeType = reflect.TypeFor[time.Time]()

// AppendKey appends to buf the canonical key of l: the encoding of every
// record in an order that does not depend on how the maps were filled.
func (l *Ledger) AppendKey(buf []byte) []byte {
	buf = encode(buf, reflect.ValueOf(l.seq))
	buf = encode(buf, reflect.ValueOf(l.changes))
	for _, id := range slices.Sorted(maps.Keys(l.items)) {
		buf = encode(buf, reflect.ValueOf(l.items[id]))
		buf = encode(buf, reflect.ValueOf(l.events[id]))
		buf = encode(buf, reflect.ValueOf(l.versions[id]))
	}
	for _, id := range slices.Sorted(maps.Keys(l.submissions)) {
		buf = encode(buf, reflect.ValueOf(l.submissions[id]))
	}
	buf = encode(buf, reflect.ValueOf(l.constraints))
	buf = encode(buf, reflect.ValueOf(l.holds))
	buf = encode(buf, reflect.ValueOf(l.decisions))
	return encode(buf, reflect.ValueOf(l.pendings))
}

// encode appends an unambiguous encoding of v: each value starts with a tag
// and every string and list carries its length. Map entries are ordered by
// their encoded keys.
func encode(buf []byte, v reflect.Value) []byte {
	switch v.Kind() {
	case reflect.Invalid:
		return append(buf, 'n')
	case reflect.Bool:
		return strconv.AppendBool(append(buf, 'b'), v.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return append(strconv.AppendInt(append(buf, 'i'), v.Int(), 10), ';')
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return append(strconv.AppendUint(append(buf, 'u'), v.Uint(), 10), ';')
	case reflect.String:
		return append(append(strconv.AppendInt(append(buf, 's'), int64(v.Len()), 10), ':'), v.String()...)
	case reflect.Pointer:
		if v.IsNil() {
			return append(buf, 'n')
		}
		return encode(append(buf, 'p'), v.Elem())
	case reflect.Interface:
		if v.IsNil() {
			return append(buf, 'n')
		}
		return encode(encode(append(buf, 'I'), reflect.ValueOf(v.Elem().Type().String())), v.Elem())
	case reflect.Struct:
		if v.Type() == timeType {
			t, ok := v.Interface().(time.Time)
			if !ok {
				panic("ledgermodel: a time field is not readable")
			}
			return encode(append(buf, 't'), reflect.ValueOf(t.UTC().Format(time.RFC3339Nano)))
		}
		buf = append(buf, '{')
		for i := range v.NumField() {
			buf = encode(buf, v.Field(i))
		}
		return append(buf, '}')
	case reflect.Slice, reflect.Array:
		buf = append(strconv.AppendInt(append(buf, '['), int64(v.Len()), 10), ':')
		for i := range v.Len() {
			buf = encode(buf, v.Index(i))
		}
		return append(buf, ']')
	case reflect.Map:
		entries := make([][]byte, 0, v.Len())
		for it := v.MapRange(); it.Next(); {
			entries = append(entries, encode(encode(nil, it.Key()), it.Value()))
		}
		slices.SortFunc(entries, func(a, b []byte) int { return slices.Compare(a, b) })
		buf = append(strconv.AppendInt(append(buf, 'm'), int64(len(entries)), 10), ':')
		for _, e := range entries {
			buf = append(buf, e...)
		}
		return append(buf, ']')
	}
	panic("ledgermodel: cannot encode a " + v.Kind().String())
}
