package line_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/internal/line"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

const (
	decW  = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d1")
	decWK = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d2")
	decT  = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d3")
	decA  = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d4")
	decB  = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d5")
	decH  = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d6")
	decS  = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d7")
	decU  = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d8")
	decX  = ids.ItemID("0190a0b2-0000-7000-8000-0000000000d9")
	decR  = ids.ReportID("0190a0b2-0000-7000-8000-0000000000da")
)

var decWRef = core.ObjectRef{Kind: core.ObjectUnit, ID: string(decW)}

// decideRig returns a tenant context, the line's transaction, the snapshot
// read before registration (branch main in fault with the urgent unit decU)
// and a ledger double answering from a project where decA waits on the unit
// decW of task decT, decB on decT, decH holds a hold naming decW's work item
// decWK, decS is decT's other unit and decX is unrelated.
func decideRig(t *testing.T) (context.Context, *gorm.DB, *core.Snapshot, *porttest.Ledger) {
	held := core.RelationsOf(coretest.NewSnapshot(project, at(0),
		coretest.WithTask(decT, flow.TaskAwaitingUnits),
		coretest.WithUnit(decW, flow.UnitImplementing, coretest.OfTask(decT),
			func(u *core.UnitView) { u.Ledger.OpenWorkItems = []ids.ItemID{decWK} }),
		coretest.WithUnit(decA, flow.UnitImplementing, coretest.WaitsOn(decW)),
		coretest.WithUnit(decB, flow.UnitImplementing, coretest.WaitsOn(decT)),
		coretest.WithUnit(decH, flow.UnitImplementing, coretest.HoldNaming(decWK, false)),
		coretest.WithUnit(decS, flow.UnitImplementing, coretest.OfTask(decT)),
		coretest.WithUnit(decU, flow.UnitImplementing),
		coretest.WithUnit(decX, flow.UnitImplementing)))
	pick := func(from map[ids.ItemID][]ids.ItemID, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
		out := map[ids.ItemID][]ids.ItemID{}
		for _, id := range items {
			if l := from[id]; l != nil {
				out[id] = l
			}
		}
		return out, nil
	}
	led := &porttest.Ledger{
		ItemsFunc: func(_ context.Context, _ *gorm.DB, items []ids.ItemID) (out []port.ItemInfo, _ error) {
			for _, id := range items {
				if info, ok := held.Info[id]; ok {
					out = append(out, info)
				}
			}
			return out, nil
		},
		WaitersFunc: func(_ context.Context, _ *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
			return pick(held.Waiters, items)
		},
		HoldsNamingFunc: func(_ context.Context, _ *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
			return pick(held.HoldsNaming, items)
		},
		OpenItemsFunc: func(context.Context, *gorm.DB, ids.ProjectID) ([]port.ItemInfo, error) { return held.Open, nil },
	}
	pre := coretest.NewSnapshot(project, at(0), coretest.WithFault("main", core.FaultInvestigating), coretest.WithUrgent("main", decU))
	return tenanttest.Enter(t, context.Background(), "tenant-one"), &gorm.DB{}, pre, led
}

// decideReg is the registration of an input of kind with a trigger route to
// each object.
func decideReg(kind core.InputKind, objects ...core.ObjectRef) core.Registration {
	reg := core.Registration{Input: core.Input{Kind: kind, Project: project}}
	for _, o := range objects {
		reg.Routes = append(reg.Routes, core.Route{Table: core.TableTrigger, Object: o})
	}
	return reg
}

// decideFull routes to decW and decT, changes decWK, writes the report decR
// and records an action about the project.
func decideFull() core.Registration {
	reg := decideReg(core.InputLedgerEvent, decWRef, core.ObjectRef{Kind: core.ObjectTask, ID: string(decT)})
	reg.Changed = []ids.ItemID{decWK}
	reg.Flow = []core.FlowWrite{core.ReportWrite{Record: core.ReportView{ID: decR}}}
	reg.Actions = []core.ActionRef{{Kind: core.ActionStartDispatcher, Object: projectRef}}
	return reg
}

// read is a ledger read of method with arg as reads writes it.
func read(method string, arg any) string { return fmt.Sprint(method, []any{arg}) }

// reads returns the ledger's calls, failing t for one outside tx.
func reads(t *testing.T, led *porttest.Ledger, tx *gorm.DB) []string {
	t.Helper()
	var out []string
	for _, c := range led.Calls() {
		if c.Tx != tx {
			t.Errorf("%s ran outside the line's transaction", c.Method)
		}
		out = append(out, fmt.Sprint(c.Method, c.Args))
	}
	return out
}

// TestDecideNeedLoop checks that Decide reads what core.DecidedSet lacks
// through the ledger in the caller's transaction, each relation once, and
// returns a failed read's error.
func TestDecideNeedLoop(t *testing.T) {
	ctx, tx, pre, led := decideRig(t)
	if _, err := line.Decide(led)(ctx, tx, pre, decideFull()); err != nil {
		t.Fatalf("Decide: %v", err)
	}
	want := []string{
		read("Items", []ids.ItemID{decW, decWK, decT}),
		read("Waiters", []ids.ItemID{decW, decT}),
		read("HoldsNaming", []ids.ItemID{decW, decWK, decT}),
		read("OpenItems", project),
		read("Items", []ids.ItemID{decA, decB, decH}),
	}
	if got := reads(t, led, tx); !slices.Equal(got, want) {
		t.Errorf("reads = %v, want %v", got, want)
	}

	boom := errors.New("ledger unreachable")
	led.HoldsNamingFunc = func(context.Context, *gorm.DB, []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) { return nil, boom }
	if _, err := line.Decide(led)(ctx, tx, pre, decideFull()); !errors.Is(err, boom) {
		t.Errorf("err = %v, want the read's error", err)
	}
}

// TestDecideWholeAfterThreeReads checks that a decided set still lacking
// relations after the third read gives the whole project without a fourth
// read. The ledger's third answer makes the routed unit decW a work item of
// decX, whose relations were not read.
func TestDecideWholeAfterThreeReads(t *testing.T) {
	ctx, tx, pre, led := decideRig(t)
	items := led.ItemsFunc
	led.ItemsFunc = func(ctx context.Context, tx *gorm.DB, asked []ids.ItemID) ([]port.ItemInfo, error) {
		got, err := items(ctx, tx, asked)
		if slices.Contains(asked, decA) {
			got = append(got, port.ItemInfo{ID: decW, Kind: port.ItemKindWorkItem, Project: project, Parent: decX, Unit: decX})
		}
		return got, err
	}
	got, err := line.Decide(led)(ctx, tx, pre, decideReg(core.InputLedgerEvent, decWRef))
	if err != nil || !reflect.DeepEqual(got, core.Scope{Whole: true}) {
		t.Errorf("Decide = %+v, %v; want the whole project", got, err)
	}
	want := []string{
		read("Items", []ids.ItemID{decW}),
		read("Waiters", []ids.ItemID{decW, decT}),
		read("HoldsNaming", []ids.ItemID{decW}),
		read("Items", []ids.ItemID{decA, decB}),
	}
	if got := reads(t, led, tx); !slices.Equal(got, want) {
		t.Errorf("reads = %v, want the three rounds %v", got, want)
	}
}

// TestDecideWholeProjectInputs checks that an input or a write that
// re-decides the whole project gives the whole project without reading the
// ledger, and that an input naming nothing gives an empty scope.
func TestDecideWholeProjectInputs(t *testing.T) {
	ctx, tx, _, led := decideRig(t)
	paused := decideReg(core.InputLedgerEvent, decWRef)
	paused.Flow = []core.FlowWrite{core.PauseWrite{At: at(1)}}
	for name, c := range map[string]struct {
		reg  core.Registration
		want core.Scope
	}{
		"pause input":   {decideReg(core.InputControlPauseProject, projectRef), core.Scope{Whole: true}},
		"pause write":   {paused, core.Scope{Whole: true}},
		"nothing named": {decideReg(core.InputLedgerEvent), core.Scope{}},
	} {
		got, err := line.Decide(led)(ctx, tx, coretest.NewSnapshot(project, at(0)), c.reg)
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: Decide = %+v, %v; want %+v", name, got, err, c.want)
		}
	}
	if calls := led.Calls(); len(calls) > 0 {
		t.Errorf("ledger reads = %+v, want none", calls)
	}
}

// TestDecideScope checks the conversion of the decided set to a scope: its
// items split into units and tasks by the ledger's answers, the answers the
// relations lack read in the caller's transaction, and its reports and
// dispatcher queue kept.
func TestDecideScope(t *testing.T) {
	ctx, tx, pre, led := decideRig(t)
	got, err := line.Decide(led)(ctx, tx, pre, decideFull())
	want := core.Scope{
		Units: []ids.ItemID{decW, decA, decB, decH, decS, decU}, Tasks: []ids.ItemID{decT},
		Reports: []ids.ReportID{decR}, Dispatcher: true,
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Decide = %+v, %v; want %+v", got, err, want)
	}

	ctx, tx, pre, led = decideRig(t)
	got, err = line.Decide(led)(ctx, tx, pre, decideReg(core.InputLedgerEvent, decWRef))
	want = core.Scope{Units: []ids.ItemID{decW, decA, decB, decU}, Tasks: []ids.ItemID{decT}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("unit only: Decide = %+v, %v; want %+v", got, err, want)
	}
	if got, kinds := reads(t, led, tx), read("Items", []ids.ItemID{decT, decU}); !slices.Contains(got, kinds) {
		t.Errorf("reads = %v, want %v among them", got, kinds)
	}
}

// TestDecideSessionResultOwner checks that processing the result of ending a
// session decides its owner again, as the sessions of the snapshot read
// before registration show it: a unit's reviewer session its unit, whose
// kind is read from the ledger in the caller's transaction, and the
// dispatcher session the dispatcher queue.
func TestDecideSessionResultOwner(t *testing.T) {
	const reviewer, dispatcher = ids.SessionID("session-reviewer"), ids.SessionID("session-dispatcher")
	pre := coretest.NewSnapshot(project, at(0),
		coretest.WithSession(reviewer, port.SessionKindReviewer, decWRef),
		coretest.WithSession(dispatcher, port.SessionKindDispatcher, projectRef))
	for _, c := range []struct {
		session ids.SessionID
		want    core.Scope
		reads   []string
	}{
		{reviewer, core.Scope{Units: []ids.ItemID{decW}}, []string{read("Items", []ids.ItemID{decW})}},
		{dispatcher, core.Scope{Dispatcher: true}, nil},
	} {
		t.Run(string(c.session), func(t *testing.T) {
			ctx, tx, _, led := decideRig(t)
			a := core.EndSessionAction(project, c.session)
			ref := core.ActionRef{Kind: a.Kind, Key: a.Key, Object: a.Object}
			in := coretest.ActionResult(project, at(1), ref, core.ActionOutcome{Status: core.StatusDone})
			routes, err := core.RouteInput(in, nil)
			if err != nil {
				t.Fatalf("RouteInput: %v", err)
			}
			reg := core.Registration{Input: in, Routes: routes, Plans: make([]core.Plan, len(routes)), Actions: []core.ActionRef{ref}}
			got, err := line.Decide(led)(ctx, tx, pre, reg)
			if err != nil || !reflect.DeepEqual(got, c.want) {
				t.Errorf("Decide = %+v, %v; want %+v", got, err, c.want)
			}
			if got := reads(t, led, tx); !slices.Equal(got, c.reads) {
				t.Errorf("reads = %v, want %v", got, c.reads)
			}
		})
	}
}
