package modelcheck

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

// inner is embedded under its unexported name in a case of
// TestCopyPlanRefusesSharedFields.
type inner struct{ M map[string]int }

// TestCopyPlanRefusesSharedFields checks that building the copy plan of a
// type refuses it with a panic of its own that names what it cannot copy,
// when the type holds what a copy would share with its source: a pointer,
// slice, map or interface in an unexported field, an embedded struct of an
// unexported type included, or a func, chan or unsafe pointer anywhere.
func TestCopyPlanRefusesSharedFields(t *testing.T) {
	type row struct{ table map[string]int }
	raw := reflect.StructOf([]reflect.StructField{{Name: "Raw", Type: reflect.TypeOf(reflect.Value.UnsafePointer).Out(0)}})
	for _, c := range []struct {
		name  string
		value any
		names string
	}{
		{"unexported pointer", struct{ ptr *int }{ptr: new(int)}, "ptr"},
		{"unexported slice", struct{ list []int }{list: []int{1}}, "list"},
		{"unexported map", struct{ table map[string]int }{table: map[string]int{}}, "table"},
		{"unexported interface", struct{ held any }{held: 1}, "held"},
		{"unexported struct holding a map", struct{ nested inner }{nested: inner{M: map[string]int{}}}, "nested"},
		{"unexported embedded struct", struct{ inner }{inner{M: map[string]int{}}}, "inner"},
		{"unexported map under an exported slice", struct{ Rows []row }{Rows: []row{{table: map[string]int{}}}}, "table"},
		{"func", struct{ Hook func() }{Hook: func() {}}, "Hook"},
		{"chan", struct{ Feed chan int }{Feed: make(chan int)}, "Feed"},
		{"unsafe pointer", reflect.Zero(raw).Interface(), "Raw"},
		{"func in a slice", struct{ Hooks []func() }{Hooks: []func(){func() {}}}, "func()"},
	} {
		t.Run(c.name, func(t *testing.T) {
			defer func() {
				switch r := recover(); {
				case r == nil:
					t.Errorf("built the copy plan of %T, want a panic", c.value)
				case !strings.HasPrefix(fmt.Sprint(r), "modelcheck: cannot copy ") || !strings.Contains(fmt.Sprint(r), c.names):
					t.Errorf("panic %q, want the plan's refusal naming %s", r, c.names)
				}
			}()
			copierOf(reflect.TypeOf(c.value))
		})
	}
}

// TestCopyPlanSharesTimesAndSkippedFields checks that building a copy plan
// accepts unexported fields that hold no reference, times, whose location is
// shared, and unexported references in the fields a plan skips; the world's
// plan builds.
func TestCopyPlanSharesTimesAndSkippedFields(t *testing.T) {
	type times struct {
		At    time.Time
		at    time.Time
		count int
		name  string
		pair  [2]struct{ n int }
		Table map[string]time.Time
	}
	v := times{At: time.Unix(1, 0), at: time.Unix(2, 0), count: 1, name: "n", pair: [2]struct{ n int }{{n: 1}}}
	if c := copierOf(reflect.TypeOf(v)); c.flat {
		t.Errorf("the copy plan of %T is flat, want a fix of Table", v)
	}
	skipped := struct {
		table map[string]int
		Hook  func()
		Table map[string]int
	}{table: map[string]int{}, Hook: func() {}}
	b := copyBuilder{}
	b.fields(reflect.TypeOf(skipped), "table", "Hook")
	fixWorld()
}
