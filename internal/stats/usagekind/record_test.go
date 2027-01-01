package usagekind

import (
	"bytes"
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/stats"
)

type filler struct{ n int64 }

// fill sets every numeric leaf to a distinct value, every string to a distinct
// text, and gives every slice two elements and every pointer a target.
func (f *filler) fill(v reflect.Value) {
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		f.n++
		v.SetInt(f.n)
	case reflect.Float32, reflect.Float64:
		f.n++
		v.SetFloat(float64(f.n) + 0.5)
	case reflect.String:
		f.n++
		v.SetString("s" + strconv.FormatInt(f.n, 10))
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		f.fill(v.Elem())
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 2, 2))
		for i := range 2 {
			f.fill(v.Index(i))
		}
	case reflect.Struct:
		if v.Type() == reflect.TypeOf(stats.Date{}) {
			f.n++
			v.Set(reflect.ValueOf(stats.Date{Year: 2026, Month: time.Month(1 + f.n%12), Day: int(1 + f.n%28)}))
			return
		}
		for i := range v.NumField() {
			f.fill(v.Field(i))
		}
	}
}

// numbers collects every numeric leaf below v, leaving out dates.
func numbers(v reflect.Value, out *[]float64) {
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		*out = append(*out, float64(v.Int()))
	case reflect.Float32, reflect.Float64:
		*out = append(*out, v.Float())
	case reflect.Pointer:
		if !v.IsNil() {
			numbers(v.Elem(), out)
		}
	case reflect.Slice:
		for i := range v.Len() {
			numbers(v.Index(i), out)
		}
	case reflect.Struct:
		if v.Type() == reflect.TypeOf(stats.Date{}) {
			return
		}
		for i := range v.NumField() {
			numbers(v.Field(i), out)
		}
	}
}

func recordNumbers(t *testing.T, node any, out map[float64]bool) {
	t.Helper()
	switch x := node.(type) {
	case json.Number:
		f, err := x.Float64()
		if err != nil {
			t.Fatal(err)
		}
		out[f] = true
	case map[string]any:
		for _, v := range x {
			recordNumbers(t, v, out)
		}
	case []any:
		for _, v := range x {
			recordNumbers(t, v, out)
		}
	}
}

func decode(t *testing.T, rec any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var out map[string]any
	if err := dec.Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

// fullResult returns a result of the kind with every field set. The summary of
// a task or unit detail equals the top-level one, as tally builds it.
func fullResult(kind stats.ScopeKind) stats.Result {
	f := &filler{}
	res := stats.Result{Scope: stats.Scope{Kind: kind}}
	f.fill(reflect.ValueOf(&res.Summary).Elem())
	res.Dates = &stats.DateRange{From: stats.Date{Year: 2026, Month: 3, Day: 1}, To: stats.Date{Year: 2026, Month: 3, Day: 31}}
	switch kind {
	case stats.ScopeService:
		f.fill(reflect.ValueOf(&res.Service).Elem())
	case stats.ScopeProject:
		f.fill(reflect.ValueOf(&res.Project).Elem())
	case stats.ScopeTask:
		f.fill(reflect.ValueOf(&res.Task).Elem())
		res.Task.Summary = res.Summary
	case stats.ScopeUnit:
		f.fill(reflect.ValueOf(&res.Unit).Elem())
		res.Unit.Summary = res.Summary
	}
	return res
}

var allKinds = []stats.ScopeKind{stats.ScopeService, stats.ScopeProject, stats.ScopeTask, stats.ScopeUnit}

func declared() []string {
	var names []string
	for _, f := range (&kind{}).Descriptor().Fields {
		names = append(names, f.Name)
	}
	slices.Sort(names)
	return names
}

func TestRecordFields(t *testing.T) {
	want := declared()
	for _, k := range allKinds {
		full := fullResult(k)
		bare := stats.Result{Scope: stats.Scope{Kind: k}}
		switch k {
		case stats.ScopeService:
			bare.Service = &stats.ServiceDetail{}
		case stats.ScopeProject:
			bare.Project = &stats.ProjectDetail{}
		case stats.ScopeTask:
			bare.Task = &stats.TaskDetail{}
		case stats.ScopeUnit:
			bare.Unit = &stats.UnitDetail{}
		}
		for name, res := range map[string]stats.Result{"full": full, "bare": bare} {
			rec := record("x", res)
			got := slices.Sorted(maps.Keys(rec))
			if !slices.Equal(got, want) {
				t.Errorf("%s %s: keys %v, declared %v", k, name, got, want)
			}
		}
	}
}

func TestRecordCarriesEveryNumber(t *testing.T) {
	for _, k := range allKinds {
		res := fullResult(k)
		rec := record("x", res)
		if res.Project != nil {
			for i := range res.Project.Tasks {
				res.Project.Tasks[i].Summary.Days = nil
			}
		}
		var want []float64
		numbers(reflect.ValueOf(res), &want)
		if len(want) < 20 {
			t.Fatalf("%s: only %d numbers in the result", k, len(want))
		}
		got := map[float64]bool{}
		recordNumbers(t, decode(t, rec), got)
		for _, n := range want {
			if !got[n] {
				t.Errorf("%s: number %v is not in the record", k, n)
			}
		}
	}

	t.Run("project task rows have no days", func(t *testing.T) {
		res := fullResult(stats.ScopeProject)
		rec := decode(t, record("x", res))
		tasks := rec["detail"].(map[string]any)["tasks"].([]any)
		if len(tasks) != 2 {
			t.Fatalf("tasks = %d", len(tasks))
		}
		for _, row := range tasks {
			summary := row.(map[string]any)["summary"].(map[string]any)
			if _, ok := summary["days"]; ok {
				t.Errorf("task row has days")
			}
			for _, key := range []string{"total", "categories", "excluded"} {
				if _, ok := summary[key]; !ok {
					t.Errorf("task row summary lacks %s", key)
				}
			}
		}
		if days := rec["days"].([]any); len(days) != 2 {
			t.Errorf("top-level days = %d", len(days))
		}
	})

	t.Run("task scope gives the days", func(t *testing.T) {
		rec := decode(t, record("x", fullResult(stats.ScopeTask)))
		if days := rec["days"].([]any); len(days) != 2 {
			t.Errorf("days = %d", len(days))
		}
	})

	t.Run("absent parts are null", func(t *testing.T) {
		rec := record("x", stats.Result{Scope: stats.ServiceScope(), Service: &stats.ServiceDetail{}})
		if rec["from"] != nil || rec["to"] != nil || rec["excluded"].(obj)["in_progress"] != nil {
			t.Errorf("record %v", rec)
		}
	})
}

func TestRecordJSON(t *testing.T) {
	res := fullResult(stats.ScopeUnit)
	big := int64(9007199254740993)
	res.Summary.Total.Cost = 9007199254740993
	res.Summary.Total.Tokens.Input = big
	res.Summary.Total.Duration = time.Duration(big)
	rec := decode(t, record("unit:x", res))

	total := rec["total"].(map[string]any)
	for key, want := range map[string]string{
		"input":          "9007199254740993",
		"cost_micro_usd": "9007199254740993",
		"duration_ns":    "9007199254740993",
	} {
		got := total[key].(json.Number).String()
		if got != want {
			t.Errorf("total.%s = %s, want %s", key, got, want)
		}
	}
	for key, v := range total {
		if s := v.(json.Number).String(); strings.ContainsAny(s, ".eE") {
			t.Errorf("total.%s = %s is not an integer", key, s)
		}
	}
	excl := rec["excluded"].(map[string]any)
	for _, key := range []string{"without_usage", "back_filled", "no_cost"} {
		if s := excl[key].(json.Number).String(); strings.ContainsAny(s, ".eE") {
			t.Errorf("excluded.%s = %s is not an integer", key, s)
		}
	}
	if rec["scope"] != "unit" || rec["id"] != "unit:x" {
		t.Errorf("scope %v id %v", rec["scope"], rec["id"])
	}
}
