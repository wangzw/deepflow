package modelcheck

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"slices"
	"sync"
	"time"
)

var timeType = reflect.TypeFor[time.Time]()

// AppendKey appends to buf the canonical key of w. It covers every field a
// later transition reads, the ledger's own key last: maps are written in the
// order of their keys' encodings and the pending inputs in the order of
// their encodings, since any of them may be processed next; nil and empty
// are alike. The records beside the snapshot are left out, except which
// requirements are withdrawn, the keys of the open stall records in order
// and when each delivery was first written; so is the sessions' record of
// the runs begun (RunSessions).
func (w *World) AppendKey(buf []byte) []byte {
	v := reflect.ValueOf(w).Elem()
	for _, f := range worldKeyFields() {
		if f.sorted {
			l, elem := v.Field(f.index), f.enc.elem
			buf = appendSorted(buf, l.Len(), func(buf []byte, j int) []byte { return elem.append(buf, l.Index(j)) })
		} else {
			buf = f.enc.append(buf, v.Field(f.index))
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

// keyField is a field of the world the key covers, with its encoder; the
// elements of a sorted one are written in the order of their encodings.
type keyField struct {
	index  int
	sorted bool
	enc    *encoder
}

// worldKeyFields are the fields of the world the key covers, in order: all
// but the ledger and the records, the pending inputs sorted.
var worldKeyFields = sync.OnceValue(func() []keyField {
	t := reflect.TypeFor[World]()
	var fs []keyField
	for i := range t.NumField() {
		switch f := t.Field(i); f.Name {
		case "Ledger", "Records", "Began":
		default:
			fs = append(fs, keyField{index: i, sorted: f.Name == "Pending", enc: encoderOf(f.Type)})
		}
	}
	return fs
})

// appendValue appends the encoding of v. Each encoding is self-delimiting,
// so a sequence of them is one too.
func appendValue(buf []byte, v reflect.Value) []byte {
	return encoderOf(v.Type()).append(buf, v)
}

// encoder appends the encodings of the values of one type.
type encoder struct {
	append func(buf []byte, v reflect.Value) []byte
	// elem is the encoder of the elements of a slice or array.
	elem *encoder
	// name is the type's name, which an interface holding the type writes.
	name string
}

// encoders caches the encoder of each type encoded so far.
var encoders sync.Map

func cachedEncoder(t reflect.Type) *encoder {
	v, _ := encoders.Load(t)
	e, _ := v.(*encoder)
	return e
}

// encoderOf returns the encoder of t.
func encoderOf(t reflect.Type) *encoder {
	if e := cachedEncoder(t); e != nil {
		return e
	}
	b := encodeBuilder{}
	e := b.build(t)
	b.publish()
	return e
}

// encodeBuilder builds the encoders of a type and of the types it holds; a
// recursive type reaches its own encoder before the encoder is complete.
type encodeBuilder map[reflect.Type]*encoder

func (b encodeBuilder) publish() {
	for t, e := range b {
		encoders.LoadOrStore(t, e)
	}
}

func (b encodeBuilder) build(t reflect.Type) *encoder {
	if e := cachedEncoder(t); e != nil {
		return e
	}
	if e, ok := b[t]; ok {
		return e
	}
	e := &encoder{name: t.String()}
	b[t] = e
	if t == timeType {
		e.append = appendTime
		return e
	}
	switch t.Kind() {
	case reflect.Bool:
		e.append = appendBool
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		e.append = func(buf []byte, v reflect.Value) []byte { return binary.AppendVarint(append(buf, 'i'), v.Int()) }
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		e.append = func(buf []byte, v reflect.Value) []byte { return binary.AppendUvarint(append(buf, 'u'), v.Uint()) }
	case reflect.Float32, reflect.Float64:
		e.append = func(buf []byte, v reflect.Value) []byte {
			return binary.BigEndian.AppendUint64(append(buf, 'f'), math.Float64bits(v.Float()))
		}
	case reflect.String:
		e.append = func(buf []byte, v reflect.Value) []byte { return appendString(append(buf, 's'), v.String()) }
	case reflect.Slice, reflect.Array:
		if t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8 {
			e.append = func(buf []byte, v reflect.Value) []byte { return appendBytes(append(buf, 'b'), v.Bytes()) }
			break
		}
		e.elem = b.build(t.Elem())
		elem := b.appender(t.Elem())
		e.append = func(buf []byte, v reflect.Value) []byte {
			buf = binary.AppendVarint(append(buf, 'l'), int64(v.Len()))
			for i := range v.Len() {
				buf = elem(buf, v.Index(i))
			}
			return buf
		}
	case reflect.Map:
		e.append = b.mapping(t)
	case reflect.Pointer:
		elem := b.appender(t.Elem())
		e.append = func(buf []byte, v reflect.Value) []byte {
			if v.IsNil() {
				return append(buf, 'n')
			}
			return elem(append(buf, 'p'), v.Elem())
		}
	case reflect.Interface:
		e.append = appendInterface
	case reflect.Struct:
		fields := make([]func([]byte, reflect.Value) []byte, t.NumField())
		for i := range fields {
			fields[i] = b.appender(t.Field(i).Type)
		}
		e.append = func(buf []byte, v reflect.Value) []byte {
			for i, f := range fields {
				buf = f(buf, v.Field(i))
			}
			return buf
		}
	default:
		e.append = func([]byte, reflect.Value) []byte {
			panic(fmt.Sprintf("modelcheck: no key for a value of kind %s", t.Kind()))
		}
	}
	return e
}

// appender returns the append of t's encoder; an encoder still being built
// is called through.
func (b encodeBuilder) appender(t reflect.Type) func([]byte, reflect.Value) []byte {
	e := b.build(t)
	if e.append != nil {
		return e.append
	}
	return func(buf []byte, v reflect.Value) []byte { return e.append(buf, v) }
}

// mapping writes the entries of a map, each its key and then its value,
// through one key and one value that are reused.
func (b encodeBuilder) mapping(t reflect.Type) func([]byte, reflect.Value) []byte {
	kt, et := t.Key(), t.Elem()
	key, elem := b.appender(kt), b.appender(et)
	return func(buf []byte, v reflect.Value) []byte {
		n := v.Len()
		if n == 0 {
			return appendSorted(buf, 0, nil)
		}
		k, e := reflect.New(kt).Elem(), reflect.New(et).Elem()
		var it reflect.MapIter
		it.Reset(v)
		return appendSorted(buf, n, func(buf []byte, _ int) []byte {
			it.Next()
			k.SetIterKey(&it)
			e.SetIterValue(&it)
			return elem(key(buf, k), e)
		})
	}
}

func appendBool(buf []byte, v reflect.Value) []byte {
	if v.Bool() {
		return append(buf, 'T')
	}
	return append(buf, 'F')
}

// appendTime writes a time as its instant in RFC 3339, nanoseconds included.
func appendTime(buf []byte, v reflect.Value) []byte {
	var t time.Time
	var ok bool
	if v.CanAddr() {
		var p *time.Time
		if p, ok = v.Addr().Interface().(*time.Time); ok {
			t = *p
		}
	} else {
		t, ok = v.Interface().(time.Time)
	}
	if !ok {
		panic("modelcheck: a time that is not a time.Time")
	}
	var s [len(time.RFC3339Nano) + 8]byte
	return appendBytes(append(buf, 't'), t.UTC().AppendFormat(s[:0], time.RFC3339Nano))
}

func appendInterface(buf []byte, v reflect.Value) []byte {
	if v.IsNil() {
		return append(buf, 'n')
	}
	e := encoderOf(v.Elem().Type())
	return e.append(appendString(append(buf, 'I'), e.name), v.Elem())
}

// appendSorted appends the n encodings enc appends, the j-th for j from 0
// to n-1, in ascending order. It writes them in the order enc gives them,
// then the sorted ones after them, and moves those back.
func appendSorted(buf []byte, n int, enc func(buf []byte, j int) []byte) []byte {
	buf = binary.AppendVarint(append(buf, 'S'), int64(n))
	if n < 2 {
		for j := range n {
			buf = enc(buf, j)
		}
		return buf
	}
	var small [16][2]int
	parts := small[:0]
	start := len(buf)
	for j := range n {
		from := len(buf)
		buf = enc(buf, j)
		parts = append(parts, [2]int{from, len(buf)})
	}
	b := buf
	slices.SortFunc(parts, func(x, y [2]int) int { return bytes.Compare(b[x[0]:x[1]], b[y[0]:y[1]]) })
	end := len(buf)
	for _, p := range parts {
		buf = append(buf, buf[p[0]:p[1]]...)
	}
	copy(buf[start:], buf[end:])
	return buf[:end]
}

func appendString(buf []byte, s string) []byte {
	return append(binary.AppendVarint(buf, int64(len(s))), s...)
}

func appendBytes(buf, s []byte) []byte {
	return append(binary.AppendVarint(buf, int64(len(s))), s...)
}
