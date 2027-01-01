package core

import (
	"fmt"
	"reflect"
	"testing"
	"time"
)

var timeType = reflect.TypeFor[time.Time]()

const maxFillDepth = 16

// fill sets every field reachable from v to a non-zero value: one element in each slice, one entry in each map,
// a target for each pointer. It fails on a kind it cannot fill and on an unexported field.
func fill(t *testing.T, v reflect.Value, path string, depth int) {
	t.Helper()
	if depth > maxFillDepth {
		t.Fatalf("%s: nesting deeper than %d", path, maxFillDepth)
	}
	if v.Type() == timeType {
		v.Set(reflect.ValueOf(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)))
		return
	}
	switch v.Kind() {
	case reflect.String:
		v.SetString("s")
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(1)
	case reflect.Struct:
		for i := range v.NumField() {
			f := v.Type().Field(i)
			if !f.IsExported() {
				t.Fatalf("%s.%s is unexported", path, f.Name)
			}
			fill(t, v.Field(i), path+"."+f.Name, depth+1)
		}
	case reflect.Slice:
		s := reflect.MakeSlice(v.Type(), 1, 1)
		fill(t, s.Index(0), path+"[0]", depth+1)
		v.Set(s)
	case reflect.Map:
		m := reflect.MakeMap(v.Type())
		k := reflect.New(v.Type().Key()).Elem()
		fill(t, k, path+"{key}", depth+1)
		e := reflect.New(v.Type().Elem()).Elem()
		fill(t, e, path+"{value}", depth+1)
		m.SetMapIndex(k, e)
		v.Set(m)
	case reflect.Pointer:
		p := reflect.New(v.Type().Elem())
		fill(t, p.Elem(), "(*"+path+")", depth+1)
		v.Set(p)
	default:
		t.Fatalf("%s: kind %s is not handled", path, v.Kind())
	}
}

func mutate(v reflect.Value) {
	if v.Type() == timeType {
		v.Set(reflect.ValueOf(v.Interface().(time.Time).Add(time.Hour)))
		return
	}
	switch v.Kind() {
	case reflect.String:
		v.SetString(v.String() + "'")
	case reflect.Bool:
		v.SetBool(!v.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(v.Int() + 1)
	case reflect.Struct:
		for i := range v.NumField() {
			mutate(v.Field(i))
		}
	case reflect.Slice:
		for i := range v.Len() {
			mutate(v.Index(i))
		}
	case reflect.Map:
		for _, k := range v.MapKeys() {
			e := reflect.New(v.Type().Elem()).Elem()
			e.Set(v.MapIndex(k))
			mutate(e)
			v.SetMapIndex(k, e)
		}
	case reflect.Pointer:
		if !v.IsNil() {
			mutate(v.Elem())
		}
	}
}

func firstDiff(a, b reflect.Value, path string) string {
	switch {
	case a.Type() == timeType:
	case a.Kind() == reflect.Struct:
		for i := range a.NumField() {
			if p := firstDiff(a.Field(i), b.Field(i), path+"."+a.Type().Field(i).Name); p != "" {
				return p
			}
		}
		return ""
	case a.Kind() == reflect.Slice:
		if a.Len() != b.Len() {
			return path
		}
		for i := range a.Len() {
			if p := firstDiff(a.Index(i), b.Index(i), fmt.Sprintf("%s[%d]", path, i)); p != "" {
				return p
			}
		}
		return ""
	case a.Kind() == reflect.Map:
		if a.Len() != b.Len() {
			return path
		}
		for _, k := range a.MapKeys() {
			bv := b.MapIndex(k)
			if !bv.IsValid() {
				return fmt.Sprintf("%s[%v]", path, k)
			}
			if p := firstDiff(a.MapIndex(k), bv, fmt.Sprintf("%s[%v]", path, k)); p != "" {
				return p
			}
		}
		return ""
	case a.Kind() == reflect.Pointer:
		if a.IsNil() != b.IsNil() {
			return path
		}
		if a.IsNil() {
			return ""
		}
		return firstDiff(a.Elem(), b.Elem(), "(*"+path+")")
	}
	if !reflect.DeepEqual(a.Interface(), b.Interface()) {
		return path
	}
	return ""
}

// TestStateCloneIsDeep checks that changing anything a clone reaches through a slice, map or pointer leaves the
// original State unchanged, for every field State has.
func TestStateCloneIsDeep(t *testing.T) {
	var orig, want State
	fill(t, reflect.ValueOf(&orig).Elem(), "State", 0)
	fill(t, reflect.ValueOf(&want).Elem(), "State", 0)

	clone := orig.Clone()
	if p := firstDiff(reflect.ValueOf(clone), reflect.ValueOf(orig), "State"); p != "" {
		t.Fatalf("clone differs from the original at %s", p)
	}

	mutate(reflect.ValueOf(&clone).Elem())
	if p := firstDiff(reflect.ValueOf(clone), reflect.ValueOf(want), "State"); p == "" {
		t.Fatal("mutating the clone changed nothing")
	}
	if p := firstDiff(reflect.ValueOf(orig), reflect.ValueOf(want), "State"); p != "" {
		t.Errorf("changing the clone changed the original at %s", p)
	}
}
