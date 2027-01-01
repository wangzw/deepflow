package core_test

import (
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	relA    = ids.ItemID("0190a0b2-0000-7000-8000-0000000000b1")
	relB    = ids.ItemID("0190a0b2-0000-7000-8000-0000000000b2")
	relC    = ids.ItemID("0190a0b2-0000-7000-8000-0000000000b3")
	relWork = ids.ItemID("0190a0b2-0000-7000-8000-0000000000b4")
	relTask = ids.ItemID("0190a0b2-0000-7000-8000-0000000000b5")
	relFar  = ids.ItemID("0190a0b2-0000-7000-8000-0000000000b6")
)

func TestRelationsTrackReads(t *testing.T) {
	var r core.Relations
	if got := r.MissingInfo([]ids.ItemID{relB, relA, relB}); !slices.Equal(got, []ids.ItemID{relA, relB}) {
		t.Fatalf("unread keys = %v, want sorted and unique [A B]", got)
	}
	if r.HasOpen() {
		t.Fatal("Open reported read before AddOpen")
	}

	r.AddInfo([]ids.ItemID{relA, relB}, []port.ItemInfo{{ID: relA, Kind: port.ItemKindUnit}})
	r.AddWaiters([]ids.ItemID{relA, relB}, map[ids.ItemID][]ids.ItemID{relA: {relC, relB, relC}})
	r.AddHoldsNaming([]ids.ItemID{relA}, nil)
	r.AddOpen([]port.ItemInfo{{ID: relB}, {ID: relA}, {ID: relB}})

	if got := r.MissingInfo([]ids.ItemID{relA, relB, relC}); !slices.Equal(got, []ids.ItemID{relC}) {
		t.Errorf("MissingInfo = %v, want only C (B was asked and is unknown to the ledger)", got)
	}
	if got := r.MissingWaiters([]ids.ItemID{relA, relB}); len(got) != 0 {
		t.Errorf("MissingWaiters = %v, want none: an empty answer counts as read", got)
	}
	if got := r.MissingHoldsNaming([]ids.ItemID{relA, relB}); !slices.Equal(got, []ids.ItemID{relB}) {
		t.Errorf("MissingHoldsNaming = %v, want [B]", got)
	}
	if !slices.Equal(r.Waiters[relA], []ids.ItemID{relB, relC}) {
		t.Errorf("Waiters[A] = %v, want sorted and unique [B C]", r.Waiters[relA])
	}
	if _, ok := r.Waiters[relB]; ok {
		t.Error("an empty answer stored a key")
	}
	if !r.HasOpen() || len(r.Open) != 2 || r.Open[0].ID != relA {
		t.Errorf("Open = %v, want A and B sorted", r.Open)
	}

	again := r.Clone()
	again.AddWaiters([]ids.ItemID{relA, relB}, map[ids.ItemID][]ids.ItemID{relA: {relC, relB}})
	again.AddOpen(r.Open)
	if !slices.Equal(again.Waiters[relA], r.Waiters[relA]) || len(again.Open) != 2 {
		t.Error("adding the same answer again changed the relations")
	}

	cp := r.Clone()
	cp.AddWaiters([]ids.ItemID{relA}, map[ids.ItemID][]ids.ItemID{relA: {relC}})
	cp.Info[relC] = port.ItemInfo{ID: relC}
	cp.Open[0].Status = port.StatusLanded
	if len(r.Waiters[relA]) != 2 || len(r.Info) != 1 || r.Open[0].Status != "" {
		t.Error("changing a clone changed the original")
	}
}

func TestRelationsOfSnapshot(t *testing.T) {
	far := ids.ProjectID("0190a0b2-0000-7000-8000-0000000000c1")
	s := coretest.NewSnapshot(testProject, stateNow,
		coretest.WithUnit(relA, flow.UnitImplementing, coretest.OfTask(relTask),
			func(u *core.UnitView) { u.Ledger.OpenWorkItems = []ids.ItemID{relWork} }),
		coretest.WithUnit(relB, flow.UnitImplementing, coretest.DependsOn(relA), coretest.HoldNaming(relC, false)),
		coretest.WithUnit(relC, flow.UnitAwaitingStart, coretest.WaitsOn(relWork), coretest.HoldNaming(relA, true)),
		coretest.WithUnit(relFar, flow.UnitImplementing, coretest.OfProject(far)),
		coretest.WithUnit(coretest.OtherUnit, flow.UnitEnded),
		coretest.WithTask(relTask, flow.TaskDecomposing),
		coretest.WithTask(coretest.OtherTask, flow.TaskEnded),
	)
	r := core.RelationsOf(s)

	if got := r.MissingInfo([]ids.ItemID{relA, ids.ItemID("unknown")}); len(got) != 0 {
		t.Errorf("a derived set must count every key as read, missing %v", got)
	}
	if !r.HasOpen() {
		t.Error("derived Open not marked read")
	}
	if !slices.Contains(r.Waiters[relA], relB) {
		t.Errorf("Waiters[A] = %v, want the dependent B", r.Waiters[relA])
	}
	for _, key := range []ids.ItemID{relWork, relA} {
		if !slices.Contains(r.Waiters[key], relC) {
			t.Errorf("Waiters[%s] = %v, want the waiter C (a wait on a work item maps to it and to its unit)", key, r.Waiters[key])
		}
	}
	if !slices.Equal(r.HoldsNaming[relC], []ids.ItemID{relB}) {
		t.Errorf("HoldsNaming[C] = %v, want [B]", r.HoldsNaming[relC])
	}
	if len(r.HoldsNaming[relA]) != 0 {
		t.Errorf("HoldsNaming[A] = %v, a released hold must not be listed", r.HoldsNaming[relA])
	}
	if info := r.Info[relFar]; info.Project != far || info.Kind != port.ItemKindUnit {
		t.Errorf("Info of the other project's unit = %+v", info)
	}
	if info := r.Info[relWork]; info.Kind != port.ItemKindWorkItem || info.Unit != relA || info.Task != relTask {
		t.Errorf("Info of the work item = %+v", info)
	}
	var open []ids.ItemID
	for _, info := range r.Open {
		open = append(open, info.ID)
	}
	want := []ids.ItemID{relA, relB, relC, relTask, relFar}
	if !slices.Equal(open, want) {
		t.Errorf("Open = %v, want %v (ended items and work items left out)", open, want)
	}
}

func TestRelationsAddAfterDerivedOrFilled(t *testing.T) {
	add := func(r *core.Relations) {
		r.AddInfo([]ids.ItemID{relB}, []port.ItemInfo{{ID: relB, Kind: port.ItemKindUnit}})
		r.AddWaiters([]ids.ItemID{relB}, map[ids.ItemID][]ids.ItemID{relB: {relC}})
		r.AddHoldsNaming([]ids.ItemID{relB}, map[ids.ItemID][]ids.ItemID{relB: {relC}})
	}

	t.Run("derived", func(t *testing.T) {
		r := core.RelationsOf(coretest.NewSnapshot(testProject, stateNow,
			coretest.WithUnit(relA, flow.UnitImplementing)))
		add(&r)
		if r.Info[relB].ID != relB || !slices.Equal(r.Waiters[relB], []ids.ItemID{relC}) || !slices.Equal(r.HoldsNaming[relB], []ids.ItemID{relC}) {
			t.Errorf("answers not recorded: %+v %v %v", r.Info[relB], r.Waiters[relB], r.HoldsNaming[relB])
		}
		if _, ok := r.Info[relA]; !ok {
			t.Error("derived Info lost")
		}
		if got := r.MissingInfo([]ids.ItemID{relA, relB, relC}); len(got) != 0 {
			t.Errorf("a derived set must stay complete after adding, missing %v", got)
		}
	})

	t.Run("filled zero value", func(t *testing.T) {
		r := core.Relations{
			Info:        map[ids.ItemID]port.ItemInfo{relA: {ID: relA}},
			Waiters:     map[ids.ItemID][]ids.ItemID{relA: {relC}},
			HoldsNaming: map[ids.ItemID][]ids.ItemID{relA: {relC}},
		}
		add(&r)
		if r.Info[relB].ID != relB || !slices.Equal(r.Waiters[relB], []ids.ItemID{relC}) || !slices.Equal(r.HoldsNaming[relB], []ids.ItemID{relC}) {
			t.Errorf("answers not recorded: %+v %v %v", r.Info[relB], r.Waiters[relB], r.HoldsNaming[relB])
		}
		if _, ok := r.Info[relA]; !ok || len(r.Waiters[relA]) != 1 || len(r.HoldsNaming[relA]) != 1 {
			t.Error("caller-filled entries lost")
		}
		if got := r.MissingInfo([]ids.ItemID{relB}); len(got) != 0 {
			t.Errorf("MissingInfo = %v, want none for the key just added", got)
		}
		if got := r.MissingWaiters([]ids.ItemID{relA, relB}); !slices.Equal(got, []ids.ItemID{relA}) {
			t.Errorf("MissingWaiters = %v, want [A]: the caller's own entries are not records of reads", got)
		}
	})
}
