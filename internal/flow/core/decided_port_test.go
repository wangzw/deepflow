package core_test

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

const (
	portWriter     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000b1")
	portWaiter     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000b2")
	portOther      = ids.ItemID("0190a0b2-0000-7000-8000-0000000000b3")
	portTaskWaiter = ids.ItemID("0190a0b2-0000-7000-8000-0000000000b4")
	portTask       = ids.ItemID("0190a0b2-0000-7000-8000-0000000000b5")
	portSibling    = ids.ItemID("0190a0b2-0000-7000-8000-0000000000b6")
)

// portCall is one read a caller makes for a Need, in the order the caller
// makes it.
type portCall struct {
	method string
	keys   []ids.ItemID
}

// portLedger scripts the double over the ledger values of a state: what the
// ledger holds after registration, as RelationsOf derives it. Write answers
// with changed.
func portLedger(state *core.Snapshot, changed []ids.ItemID) *porttest.Ledger {
	held := core.RelationsOf(state)
	lists := func(from map[ids.ItemID][]ids.ItemID, items []ids.ItemID) map[ids.ItemID][]ids.ItemID {
		out := map[ids.ItemID][]ids.ItemID{}
		for _, item := range items {
			if l := from[item]; len(l) > 0 {
				out[item] = slices.Clone(l)
			}
		}
		return out
	}
	return &porttest.Ledger{
		WriteFunc: func(context.Context, *gorm.DB, port.LedgerWrite) (port.WriteResult, error) {
			return port.WriteResult{Changed: changed, Applied: true}, nil
		},
		ItemsFunc: func(_ context.Context, _ *gorm.DB, items []ids.ItemID) ([]port.ItemInfo, error) {
			var out []port.ItemInfo
			for _, item := range items {
				if info, ok := held.Info[item]; ok {
					out = append(out, info)
				}
			}
			return out, nil
		},
		WaitersFunc: func(_ context.Context, _ *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
			return lists(held.Waiters, items), nil
		},
		HoldsNamingFunc: func(_ context.Context, _ *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
			return lists(held.HoldsNaming, items), nil
		},
		OpenItemsFunc: func(_ context.Context, _ *gorm.DB, project ids.ProjectID) ([]port.ItemInfo, error) {
			var out []port.ItemInfo
			for _, info := range held.Open {
				if info.Project == project {
					out = append(out, info)
				}
			}
			return out, nil
		},
	}
}

// decideOverPort calls DecidedSet the way the processing line will: it reads
// what Need lists through the ledger on tx, adds the answers to the
// relations and calls again, in at most three rounds. It returns the set and
// the reads it made.
func decideOverPort(t *testing.T, ctx context.Context, led *porttest.Ledger, tx *gorm.DB, s *core.Snapshot, in core.Input, objects []core.ObjectRef, reg core.Registered) (core.Decided, []portCall) {
	t.Helper()
	var rel core.Relations
	var calls []portCall
	for round := 0; ; round++ {
		d := core.DecidedSet(s, in, objects, reg, rel)
		if d.Need.Empty() {
			return d, calls
		}
		if round == 3 {
			t.Fatalf("Need = %+v after three rounds", d.Need)
		}
		fail := func(method string, err error) {
			t.Helper()
			if err != nil {
				t.Fatalf("%s: %v", method, err)
			}
		}
		if keys := d.Need.Info; len(keys) > 0 {
			got, err := led.Items(ctx, tx, keys)
			fail("Items", err)
			rel.AddInfo(keys, got)
			calls = append(calls, portCall{"Items", keys})
		}
		if keys := d.Need.Waiters; len(keys) > 0 {
			got, err := led.Waiters(ctx, tx, keys)
			fail("Waiters", err)
			rel.AddWaiters(keys, got)
			calls = append(calls, portCall{"Waiters", keys})
		}
		if keys := d.Need.HoldsNaming; len(keys) > 0 {
			got, err := led.HoldsNaming(ctx, tx, keys)
			fail("HoldsNaming", err)
			rel.AddHoldsNaming(keys, got)
			calls = append(calls, portCall{"HoldsNaming", keys})
		}
		if d.Need.Open {
			got, err := led.OpenItems(ctx, tx, s.Project)
			fail("OpenItems", err)
			rel.AddOpen(got)
			calls = append(calls, portCall{"OpenItems", nil})
		}
	}
}

// portWriteState is a project where the unit portWriter of task portTask
// starts a wait on portOther: pre is the state before the write and post the
// ledger after it. portWaiter waits on the writer, portTaskWaiter on the task.
func portWriteState() (pre, post *core.Snapshot) {
	base := []coretest.Option{
		coretest.WithTask(portTask, flow.TaskAwaitingUnits),
		coretest.WithUnit(portWaiter, flow.UnitImplementing, coretest.WaitsOn(portWriter)),
		coretest.WithUnit(portTaskWaiter, flow.UnitImplementing, coretest.WaitsOn(portTask)),
		coretest.WithUnit(portOther, flow.UnitImplementing),
		coretest.WithUnit(portSibling, flow.UnitImplementing, coretest.OfTask(portTask)),
	}
	pre = coretest.NewSnapshot(testProject, stateNow, append(slices.Clone(base),
		coretest.WithUnit(portWriter, flow.UnitImplementing, coretest.OfTask(portTask)))...)
	post = coretest.NewSnapshot(testProject, stateNow, append(slices.Clone(base),
		coretest.WithUnit(portWriter, flow.UnitImplementing, coretest.OfTask(portTask), coretest.WaitsOn(portOther)))...)
	return pre, post
}

func portWrite(ctx context.Context, t *testing.T, led *porttest.Ledger, tx *gorm.DB) core.Registered {
	t.Helper()
	res, err := led.Write(ctx, tx, port.StartWait{Unit: portWriter, On: portOther})
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	return core.Registered{Changed: res.Changed}
}

// TestDecidedSetOverLedgerDouble drives DecidedSet the way the processing
// line will, with the ledger port's own types: the write returns Changed, the
// relations come from Items, Waiters, HoldsNaming and OpenItems, and the
// result equals the one over the complete relations. No port addition is
// needed.
func TestDecidedSetOverLedgerDouble(t *testing.T) {
	ctx := tenanttest.Enter(t, context.Background(), "tenant-a")
	tx := &gorm.DB{}
	in := wideInput(core.InputLedgerEvent)

	t.Run("write changes", func(t *testing.T) {
		pre, post := portWriteState()
		led := portLedger(post, []ids.ItemID{portWriter})
		reg := portWrite(ctx, t, led, tx)
		got, _ := decideOverPort(t, ctx, led, tx, pre, in, nil, reg)
		checkItems(t, got, portWriter, portWaiter, portTask, portTaskWaiter)
		if want := core.DecidedSet(pre, in, nil, reg, core.RelationsOf(post)); !reflect.DeepEqual(got, want) {
			t.Errorf("over the double %+v, over RelationsOf %+v", got, want)
		}
	})

	t.Run("write without Changed", func(t *testing.T) {
		pre, post := portWriteState()
		led := portLedger(post, nil)
		reg := portWrite(ctx, t, led, tx)
		got, _ := decideOverPort(t, ctx, led, tx, pre, in, nil, reg)
		checkItems(t, got)
	})

	t.Run("run ended, quota by status", func(t *testing.T) {
		s := wideBase(coretest.WithUnit(wideRun, flow.UnitImplementing, coretest.WithRun(flow.RunRunning)))
		led := portLedger(s, nil)
		objects := []core.ObjectRef{unitRef(wideRun)}
		got, calls := decideOverPort(t, ctx, led, tx, s, wideInput(core.InputRunOutcome), objects, core.Registered{})
		checkItems(t, got, plus(wideRegistered, wideRun)...)
		want := core.DecidedSet(s, wideInput(core.InputRunOutcome), objects, core.Registered{}, core.RelationsOf(s))
		if !reflect.DeepEqual(got, want) {
			t.Errorf("over the double %+v, over RelationsOf %+v", got, want)
		}
		if !slices.ContainsFunc(calls, func(c portCall) bool { return c.method == "OpenItems" }) {
			t.Errorf("reads = %+v, want OpenItems among them", calls)
		}
	})
}

// TestDecidedSetLedgerReadsAreScoped checks that every read the caller makes
// carries the caller's transaction and names exactly the keys of a Need, and
// that nothing else is called.
func TestDecidedSetLedgerReadsAreScoped(t *testing.T) {
	ctx := tenanttest.Enter(t, context.Background(), "tenant-a")
	tx := &gorm.DB{}
	pre, post := portWriteState()
	led := portLedger(post, []ids.ItemID{portWriter})
	reg := portWrite(ctx, t, led, tx)
	_, reads := decideOverPort(t, ctx, led, tx, pre, wideInput(core.InputLedgerEvent), nil, reg)
	if len(reads) == 0 {
		t.Fatal("no reads")
	}

	var got []portCall
	for _, c := range led.Calls() {
		if c.Method == "Write" {
			continue
		}
		if c.Tx != tx {
			t.Errorf("%s ran on tx %p, want the caller's %p", c.Method, c.Tx, tx)
		}
		pc := portCall{method: c.Method}
		if keys, ok := c.Args[0].([]ids.ItemID); ok {
			pc.keys = keys
		}
		got = append(got, pc)
	}
	if !reflect.DeepEqual(got, reads) {
		t.Errorf("calls = %+v, want exactly the reads of Need %+v", got, reads)
	}
	for _, r := range reads {
		if !slices.IsSorted(r.keys) || len(slices.Compact(slices.Clone(r.keys))) != len(r.keys) {
			t.Errorf("%s keys %v are not sorted and distinct", r.method, r.keys)
		}
	}
	if methods := slices.Sorted(maps.Keys(methodSet(got))); !slices.Equal(methods, []string{"HoldsNaming", "Items", "Waiters"}) {
		t.Errorf("methods used = %v", methods)
	}
}

func methodSet(calls []portCall) map[string]struct{} {
	out := map[string]struct{}{}
	for _, c := range calls {
		out[c.method] = struct{}{}
	}
	return out
}
