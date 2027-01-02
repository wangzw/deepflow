package modelcheck

import (
	"reflect"
	"slices"
	"sync"
)

// copier completes the copy of a value of one type made by assignment, so
// that it shares no pointer, slice or map with the original. Unexported
// fields are shared: the world's types hold none but time.Time's, which are
// immutable.
type copier struct {
	// flat says that assignment copies the type: no exported field or
	// element of it is a pointer, interface, slice or map. fix is nil then.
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
	f := b.fields(reflect.TypeFor[World](), "Ledger")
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
// exported fields that are not flat, except those named in skip.
func (b copyBuilder) fields(t reflect.Type, skip ...string) func(reflect.Value) {
	type field struct {
		index int
		fix   func(reflect.Value)
	}
	var fs []field
	for i := range t.NumField() {
		f := t.Field(i)
		if f.IsExported() && !flat(f.Type) && !slices.Contains(skip, f.Name) {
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

// flat reports whether assignment copies a value of t: no exported field or
// element of it is a pointer, interface, slice or map.
func flat(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Slice, reflect.Map:
		return false
	case reflect.Array:
		return flat(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if f := t.Field(i); f.IsExported() && !flat(f.Type) {
				return false
			}
		}
	}
	return true
}
