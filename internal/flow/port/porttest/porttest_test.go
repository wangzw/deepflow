package porttest

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

type double struct {
	name  string
	build func() any
	iface reflect.Type
}

var doubles = []double{
	{"Ledger", func() any { return &Ledger{} }, reflect.TypeFor[port.Ledger]()},
	{"Agent", func() any { return &Agent{} }, reflect.TypeFor[port.Agent]()},
	{"Telemetry", func() any { return &Telemetry{} }, reflect.TypeFor[port.Telemetry]()},
	{"Train", func() any { return &Train{} }, reflect.TypeFor[port.Train]()},
	{"Exec", func() any { return &Exec{} }, reflect.TypeFor[port.Exec]()},
	{"External", func() any { return &External{} }, reflect.TypeFor[port.External]()},
}

// anyTenant lists the methods called without a tenant check.
var anyTenant = map[string]bool{
	"Ledger.ChangeSeq":         true,
	"Agent.ChangeSeq":          true,
	"Train.ChangeSeq":          true,
	"Ledger.WaitChange":        true,
	"Agent.WaitChange":         true,
	"Train.WaitChange":         true,
	"Train.ValidateParams":     true,
	"Exec.CheckCredentialName": true,
	"External.ChangesAppended": true,
}

type recorded interface{ Calls() []Call }

var (
	ctxType = reflect.TypeFor[context.Context]()
	txType  = reflect.TypeFor[*gorm.DB]()
	errType = reflect.TypeFor[error]()
)

type fixedWaiter struct{ seq uint64 }

func (w fixedWaiter) ChangeSeq() uint64 { return w.seq }

func (w fixedWaiter) WaitChange(context.Context, uint64) (uint64, error) { return w.seq, nil }

var interfaceSamples = map[reflect.Type]any{
	reflect.TypeFor[changeseq.Waiter](): fixedWaiter{seq: 3},
	reflect.TypeFor[port.LedgerWrite](): port.CancelWait{},
}

type method struct {
	name   string
	typ    reflect.Type
	hasCtx bool
	hasTx  bool
	field  reflect.Value
	call   reflect.Value
}

// methodsOf returns the port methods of v, failing the test unless each has a
// field of its signature and the double has no other field.
func methodsOf(t *testing.T, d double, v any) []method {
	t.Helper()
	rv := reflect.ValueOf(v)
	ms := make([]method, 0, d.iface.NumMethod())
	for i := range d.iface.NumMethod() {
		m := d.iface.Method(i)
		field := rv.Elem().FieldByName(m.Name + "Func")
		if !field.IsValid() || field.Type() != m.Type {
			t.Fatalf("%s has no field %sFunc of type %v", d.name, m.Name, m.Type)
		}
		hasCtx := m.Type.NumIn() > 0 && m.Type.In(0) == ctxType
		ms = append(ms, method{
			name:   m.Name,
			typ:    m.Type,
			hasCtx: hasCtx,
			hasTx:  hasCtx && m.Type.NumIn() > 1 && m.Type.In(1) == txType,
			field:  field,
			call:   rv.MethodByName(m.Name),
		})
	}
	exported := 0
	for _, f := range reflect.VisibleFields(rv.Elem().Type()) {
		if f.IsExported() {
			exported++
		}
	}
	if exported != len(ms) {
		t.Fatalf("%s has %d exported fields for %d methods", d.name, exported, len(ms))
	}
	return ms
}

// args returns ctx, tx where the method takes one, and a sample of every
// other parameter.
func (m method) args(ctx context.Context, tx *gorm.DB) []reflect.Value {
	in := make([]reflect.Value, 0, m.typ.NumIn())
	for i := range m.typ.NumIn() {
		switch {
		case i == 0 && m.hasCtx:
			in = append(in, reflect.ValueOf(ctx))
		case i == 1 && m.hasTx:
			in = append(in, reflect.ValueOf(tx))
		default:
			in = append(in, sample(m.typ.In(i), i, 0))
		}
	}
	return in
}

// recorded returns the Call a call with arguments in records.
func (m method) recorded(in []reflect.Value, tx *gorm.DB) Call {
	c := Call{Method: m.name}
	skip := 0
	if m.hasCtx {
		skip++
	}
	if m.hasTx {
		skip++
		c.Tx = tx
	}
	c.Args = values(in[skip:])
	return c
}

func (m method) script(f func(args []reflect.Value) []reflect.Value) {
	m.field.Set(reflect.MakeFunc(m.typ, f))
}

func zeros(typ reflect.Type) []reflect.Value {
	out := make([]reflect.Value, typ.NumOut())
	for i := range out {
		out[i] = reflect.Zero(typ.Out(i))
	}
	return out
}

// sample returns a value of t that differs from the zero value wherever t can
// hold one, so that a value passed through can be told from a zero value;
// samples of different seeds differ, so that swapped arguments show.
func sample(t reflect.Type, seed, depth int) reflect.Value {
	v := reflect.New(t).Elem()
	if s, ok := interfaceSamples[t]; ok {
		v.Set(reflect.ValueOf(s))
		return v
	}
	if depth > 3 {
		return v
	}
	switch t.Kind() {
	case reflect.String:
		v.SetString(fmt.Sprintf("s%d", seed))
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(int64(seed) + 3)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(uint64(seed) + 3)
	case reflect.Slice:
		v = reflect.MakeSlice(t, 1, 1)
		v.Index(0).Set(sample(t.Elem(), seed, depth+1))
	case reflect.Map:
		v = reflect.MakeMap(t)
		v.SetMapIndex(sample(t.Key(), seed, depth+1), sample(t.Elem(), seed, depth+1))
	case reflect.Pointer:
		v = reflect.New(t.Elem())
		v.Elem().Set(sample(t.Elem(), seed, depth+1))
	case reflect.Struct:
		for i := range t.NumField() {
			if t.Field(i).IsExported() {
				v.Field(i).Set(sample(t.Field(i).Type, seed, depth+1))
			}
		}
	}
	return v
}

func values(vs []reflect.Value) []any {
	var out []any
	for _, v := range vs {
		out = append(out, v.Interface())
	}
	return out
}

func tenantCtx(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), "tenant-a")
}

// TestDoublesScripted checks that every method of every double passes its
// arguments to its field and returns what the field returns.
func TestDoublesScripted(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	tx := &gorm.DB{}
	for _, d := range doubles {
		t.Run(d.name, func(t *testing.T) {
			t.Parallel()
			for _, m := range methodsOf(t, d, d.build()) {
				out := make([]reflect.Value, m.typ.NumOut())
				for i := range out {
					out[i] = sample(m.typ.Out(i), i, 0)
					if m.typ.Out(i) == errType {
						out[i].Set(reflect.ValueOf(fmt.Errorf("scripted %s", m.name)))
					}
				}
				var got []reflect.Value
				m.script(func(args []reflect.Value) []reflect.Value {
					got = args
					return out
				})
				in := m.args(ctx, tx)
				res := m.call.Call(in)
				if !reflect.DeepEqual(values(got), values(in)) {
					t.Errorf("%s: field got %v, want %v", m.name, values(got), values(in))
				}
				if !reflect.DeepEqual(values(res), values(out)) {
					t.Errorf("%s returned %v, want %v", m.name, values(res), values(out))
				}
			}
		})
	}
}

// TestDoublesUnscripted checks what each method returns while its field is
// unset: zero values and ErrNotScripted naming the method, 0 from ChangeSeq,
// ctx.Err() from WaitChange once ctx ends, and from ChangesAppended a waiter
// that behaves like those two.
func TestDoublesUnscripted(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	for _, d := range doubles {
		t.Run(d.name, func(t *testing.T) {
			t.Parallel()
			for _, m := range methodsOf(t, d, d.build()) {
				waitCtx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
				res := m.call.Call(m.args(waitCtx, nil))
				switch m.name {
				case "ChangeSeq":
					if seq := res[0].Uint(); seq != 0 {
						t.Errorf("ChangeSeq = %d, want 0", seq)
					}
				case "WaitChange":
					if err, _ := res[1].Interface().(error); res[0].Uint() != 0 || !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("WaitChange = %v, %v; want 0 and the deadline error", res[0], err)
					}
				case "ChangesAppended":
					w, _ := res[0].Interface().(changeseq.Waiter)
					if w == nil {
						t.Fatal("ChangesAppended returned nil")
					}
					if seq, err := w.WaitChange(waitCtx, 0); w.ChangeSeq() != 0 || seq != 0 || !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("ChangesAppended waiter: ChangeSeq %d, WaitChange %d, %v", w.ChangeSeq(), seq, err)
					}
				default:
					last := len(res) - 1
					err, _ := res[last].Interface().(error)
					if !errors.Is(err, ErrNotScripted) || !strings.HasSuffix(err.Error(), ": "+m.name) {
						t.Errorf("%s error = %v, want ErrNotScripted naming it", m.name, err)
					}
					for _, r := range res[:last] {
						if !r.IsZero() {
							t.Errorf("%s returned %v, want zero", m.name, r)
						}
					}
				}
				cancel()
			}
		})
	}
}

// TestDoublesRecordCalls checks that calls are recorded in order with their
// method, transaction and arguments after ctx and tx, failed and refused calls
// included.
func TestDoublesRecordCalls(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	ended, cancel := context.WithCancel(ctx)
	cancel()
	tx := &gorm.DB{}
	for _, d := range doubles {
		t.Run(d.name, func(t *testing.T) {
			t.Parallel()
			v := d.build()
			ms := methodsOf(t, d, v)
			var want []Call
			for _, pass := range []string{"unscripted", "scripted", "no tenant"} {
				for _, m := range ms {
					callCtx := ended
					switch pass {
					case "scripted":
						m.script(func([]reflect.Value) []reflect.Value { return zeros(m.typ) })
					case "no tenant":
						callCtx = context.Background()
					}
					in := m.args(callCtx, tx)
					m.call.Call(in)
					want = append(want, m.recorded(in, tx))
				}
			}
			got := v.(recorded).Calls()
			if len(got) != len(want) {
				t.Fatalf("recorded %d calls, want %d", len(got), len(want))
			}
			for i, c := range got {
				w := want[i]
				if c.Method != w.Method || c.Tx != w.Tx || !reflect.DeepEqual(c.Args, w.Args) {
					t.Errorf("call %d = %+v, want %+v", i, c, w)
				}
			}
		})
	}
}

// TestDoublesRequireTenant checks that a call whose ctx carries no tenant is
// refused with tenant.ErrNoTenantInContext before its field runs and is still
// recorded, and that the exempt methods call their field.
func TestDoublesRequireTenant(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, d := range doubles {
		t.Run(d.name, func(t *testing.T) {
			t.Parallel()
			v := d.build()
			for _, m := range methodsOf(t, d, v) {
				called := false
				m.script(func([]reflect.Value) []reflect.Value {
					called = true
					return zeros(m.typ)
				})
				res := m.call.Call(m.args(ctx, nil))
				if calls := v.(recorded).Calls(); len(calls) == 0 || calls[len(calls)-1].Method != m.name {
					t.Errorf("%s was not recorded", m.name)
				}
				var err error
				if last := len(res) - 1; last >= 0 && m.typ.Out(last) == errType {
					err, _ = res[last].Interface().(error)
				}
				if anyTenant[d.name+"."+m.name] {
					if !called || err != nil {
						t.Errorf("%s without a tenant: called %v, error %v; want called, no error", m.name, called, err)
					}
					continue
				}
				if called || !errors.Is(err, tenant.ErrNoTenantInContext) {
					t.Errorf("%s without a tenant: called %v, error %v; want refused", m.name, called, err)
				}
			}
		})
	}
}

// TestWaitChangeWithoutTenant checks that WaitChange of Ledger, Agent and Train
// runs with a ctx that carries no tenant: an unset field blocks until ctx ends
// and returns ctx.Err(), a set field is called and its result returned, and
// both calls are recorded.
func TestWaitChangeWithoutTenant(t *testing.T) {
	t.Parallel()
	type waiter interface {
		recorded
		WaitChange(context.Context, uint64) (uint64, error)
	}
	cases := []struct {
		name  string
		build func(f func(context.Context, uint64) (uint64, error)) waiter
	}{
		{"Ledger", func(f func(context.Context, uint64) (uint64, error)) waiter { return &Ledger{WaitChangeFunc: f} }},
		{"Agent", func(f func(context.Context, uint64) (uint64, error)) waiter { return &Agent{WaitChangeFunc: f} }},
		{"Train", func(f func(context.Context, uint64) (uint64, error)) waiter { return &Train{WaitChangeFunc: f} }},
	}
	for _, c := range cases {
		t.Run(c.name+"/unset", func(t *testing.T) {
			t.Parallel()
			w := c.build(nil)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
			defer cancel()
			seq, err := w.WaitChange(ctx, 5)
			if seq != 0 || !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("WaitChange = %d, %v; want 0 and the deadline error", seq, err)
			}
			got := w.Calls()
			if len(got) != 1 || got[0].Method != "WaitChange" || got[0].Tx != nil || len(got[0].Args) != 1 || got[0].Args[0] != uint64(5) {
				t.Errorf("calls = %+v, want one WaitChange with argument 5", got)
			}
		})
		t.Run(c.name+"/set", func(t *testing.T) {
			t.Parallel()
			var gotSeen uint64
			w := c.build(func(_ context.Context, seen uint64) (uint64, error) {
				gotSeen = seen
				return 9, nil
			})
			seq, err := w.WaitChange(context.Background(), 5)
			if seq != 9 || err != nil || gotSeen != 5 {
				t.Errorf("WaitChange = %d, %v (field saw %d); want 9, nil (saw 5)", seq, err, gotSeen)
			}
			if got := w.Calls(); len(got) != 1 || got[0].Method != "WaitChange" {
				t.Errorf("calls = %+v, want one WaitChange", got)
			}
		})
	}
}

// TestDoublesConcurrentUse checks that parallel calls of one double, with
// Calls read meanwhile, are all recorded; make test runs it with the race
// detector.
func TestDoublesConcurrentUse(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	const workers = 8
	for _, d := range doubles {
		t.Run(d.name, func(t *testing.T) {
			t.Parallel()
			v := d.build()
			ms := methodsOf(t, d, v)
			for _, m := range ms {
				m.script(func([]reflect.Value) []reflect.Value { return zeros(m.typ) })
			}
			var wg sync.WaitGroup
			for range workers {
				wg.Go(func() {
					for _, m := range ms {
						m.call.Call(m.args(ctx, nil))
						_ = v.(recorded).Calls()
					}
				})
			}
			wg.Wait()
			if n := len(v.(recorded).Calls()); n != workers*len(ms) {
				t.Errorf("recorded %d calls, want %d", n, workers*len(ms))
			}
		})
	}
}

func TestLedgerDecisions(t *testing.T) {
	a, b := ids.ItemID("0190a0b2-0000-7000-8000-000000000f01"), ids.ItemID("0190a0b2-0000-7000-8000-000000000f02")
	all := []port.DecisionValue{
		{ID: "d1", Item: a, Choice: "one"},
		{ID: "d2", Item: b, Choice: "two"},
		{ID: "d3", Item: a, Choice: "three"},
		{ID: "d4", Choice: "no item"},
	}
	led := &Ledger{DecisionsFunc: DecisionsOf(all)}
	ctx := tenantCtx(t)
	got, err := led.Decisions(ctx, nil, []ids.ItemID{a})
	if err != nil {
		t.Fatalf("Decisions: %v", err)
	}
	if want := []port.DecisionValue{all[0], all[2]}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Decisions(a) = %v, want %v", got, want)
	}
	got, err = led.Decisions(ctx, nil, []ids.ItemID{b, a})
	if err != nil {
		t.Fatalf("Decisions: %v", err)
	}
	if want := []port.DecisionValue{all[0], all[1], all[2]}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Decisions(b, a) = %v, want the order of all %v", got, want)
	}
	if got, _ := led.Decisions(ctx, nil, nil); len(got) != 0 {
		t.Fatalf("Decisions(nil) = %v, want none", got)
	}
	if calls := led.Calls(); len(calls) != 3 || calls[0].Method != "Decisions" {
		t.Fatalf("Calls = %v", calls)
	}
}
