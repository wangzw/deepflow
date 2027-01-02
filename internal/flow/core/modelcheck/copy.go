package modelcheck

import (
	"fmt"
	"reflect"
	"slices"
	"sync"
)

// copier completes the copy of a value of one type made by assignment, so
// that it shares no pointer, slice or map with the original. Building one
// panics on what it cannot copy: a reference in an unexported field, which
// reflection cannot set, and a func, chan or unsafe pointer. A time.Time's
// location is shared, as times are immutable.
type copier struct {
	// flat says that assignment copies the type: nothing in it is a
	// reference. fix is nil then.
	flat bool
	// fix replaces each pointer, slice, map and interface in v, which is
	// settable, with a copy of what it refers to.
	fix func(v reflect.Value)
}

// copiers caches the copier of each type copied so far.
var copiers sync.Map

func cachedCopier(t reflect.Type) *copier {
	v, _ := copiers.Load(t)
	c, _ := v.(*copier)
	return c
}

// copierOf returns the copier of t.
func copierOf(t reflect.Type) *copier {
	if c := cachedCopier(t); c != nil {
		return c
	}
	b := copyBuilder{}
	c := b.build(t)
	b.publish()
	return c
}

// fixWorld completes the copy of a world but its ledger, which copies
// itself.
var fixWorld = sync.OnceValue(func() func(reflect.Value) {
	b := copyBuilder{}
	f := b.fields(reflect.TypeFor[World](), "Ledger", "Began")
	b.publish()
	return f
})

// copyBuilder builds the copiers of a type and of the types it holds; a
// recursive type reaches its own copier before the copier is complete.
type copyBuilder map[reflect.Type]*copier

func (b copyBuilder) publish() {
	for t, c := range b {
		copiers.LoadOrStore(t, c)
	}
}

func (b copyBuilder) build(t reflect.Type) *copier {
	if c := cachedCopier(t); c != nil {
		return c
	}
	if c, ok := b[t]; ok {
		return c
	}
	c := &copier{flat: flat(t)}
	b[t] = c
	switch {
	case c.flat:
	case shared(t):
		panic(fmt.Sprintf("modelcheck: cannot copy a value of type %v", t))
	case t.Kind() == reflect.Pointer:
		c.fix = b.pointer(t)
	case t.Kind() == reflect.Interface:
		c.fix = fixInterface
	case t.Kind() == reflect.Slice:
		c.fix = b.slice(t)
	case t.Kind() == reflect.Map:
		c.fix = b.mapping(t)
	case t.Kind() == reflect.Array:
		fix := b.fixer(t.Elem())
		c.fix = func(v reflect.Value) {
			for i := range v.Len() {
				fix(v.Index(i))
			}
		}
	default:
		c.fix = b.fields(t)
	}
	return c
}

// fixer returns the fix of t's copier, nil for a flat type; a copier still
// being built is called through.
func (b copyBuilder) fixer(t reflect.Type) func(reflect.Value) {
	switch c := b.build(t); {
	case c.flat:
		return nil
	case c.fix != nil:
		return c.fix
	default:
		return func(v reflect.Value) { c.fix(v) }
	}
}

func (b copyBuilder) pointer(t reflect.Type) func(reflect.Value) {
	et := t.Elem()
	fix := b.fixer(et)
	return func(v reflect.Value) {
		if v.IsNil() {
			return
		}
		p := reflect.New(et)
		e := p.Elem()
		e.Set(v.Elem())
		if fix != nil {
			fix(e)
		}
		v.Set(p)
	}
}

func (b copyBuilder) slice(t reflect.Type) func(reflect.Value) {
	fix := b.fixer(t.Elem())
	return func(v reflect.Value) {
		if v.IsNil() {
			return
		}
		s := reflect.MakeSlice(t, v.Len(), v.Len())
		reflect.Copy(s, v)
		if fix != nil {
			for i := range s.Len() {
				fix(s.Index(i))
			}
		}
		v.Set(s)
	}
}

// mapping copies a map entry by entry, through one key and one value that
// are reused: the map keeps a copy of each.
func (b copyBuilder) mapping(t reflect.Type) func(reflect.Value) {
	kt, et := t.Key(), t.Elem()
	kfix, efix := b.fixer(kt), b.fixer(et)
	return func(v reflect.Value) {
		if v.IsNil() {
			return
		}
		n := v.Len()
		m := reflect.MakeMapWithSize(t, n)
		if n == 0 {
			v.Set(m)
			return
		}
		k, e := reflect.New(kt).Elem(), reflect.New(et).Elem()
		var it reflect.MapIter
		for it.Reset(v); it.Next(); {
			k.SetIterKey(&it)
			e.SetIterValue(&it)
			if kfix != nil {
				kfix(k)
			}
			if efix != nil {
				efix(e)
			}
			m.SetMapIndex(k, e)
		}
		v.Set(m)
	}
}

// fields completes the copy of a struct of type t field by field: the
// fields that are not flat, except those named in skip. It panics on an
// unexported one and on a func, chan or unsafe pointer.
func (b copyBuilder) fields(t reflect.Type, skip ...string) func(reflect.Value) {
	type field struct {
		index int
		fix   func(reflect.Value)
	}
	var fs []field
	for i := range t.NumField() {
		switch f := t.Field(i); {
		case slices.Contains(skip, f.Name) || flat(f.Type):
		case !f.IsExported() || shared(f.Type):
			panic(fmt.Sprintf("modelcheck: cannot copy field %s (%v) of %v", f.Name, f.Type, t))
		default:
			fs = append(fs, field{i, b.fixer(f.Type)})
		}
	}
	return func(v reflect.Value) {
		for _, f := range fs {
			f.fix(v.Field(f.index))
		}
	}
}

// fixInterface copies the value an interface holds; a flat value is shared,
// as nothing can change it inside the interface.
func fixInterface(v reflect.Value) {
	if v.IsNil() {
		return
	}
	e := v.Elem()
	c := copierOf(e.Type())
	if c.flat {
		return
	}
	n := reflect.New(e.Type()).Elem()
	n.Set(e)
	c.fix(n)
	v.Set(n)
}

// flat reports whether assignment copies a value of t: nothing in it is a
// pointer, interface, slice, map, func, chan or unsafe pointer, but a
// time.Time's location.
func flat(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Slice, reflect.Map:
		return false
	case reflect.Array:
		return flat(t.Elem())
	case reflect.Struct:
		if t == timeType {
			return true
		}
		for i := range t.NumField() {
			if !flat(t.Field(i).Type) {
				return false
			}
		}
	}
	return !shared(t)
}

// shared reports whether t is a func, chan or unsafe pointer, which a copy
// could only share.
func shared(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Func, reflect.Chan, reflect.UnsafePointer:
		return true
	}
	return false
}
