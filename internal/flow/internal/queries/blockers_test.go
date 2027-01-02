package queries_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/internal/queries"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storefake"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	unitB ids.ItemID = "00000000-0000-0000-0000-0000000000c2"
	unitC ids.ItemID = "00000000-0000-0000-0000-0000000000c3"
	unitD ids.ItemID = "00000000-0000-0000-0000-0000000000c4"
	unitE ids.ItemID = "00000000-0000-0000-0000-0000000000c5"
)

// registerProjects stores a policy for each project, which registers it.
func (r rig) registerProjects(projects ...ids.ProjectID) {
	r.t.Helper()
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		for _, p := range projects {
			if err := r.store.PutPolicy(ctx, tx, store.Policy{Project: p, Document: []byte(`{}`)}); err != nil {
				return err
			}
		}
		return nil
	})
}

// scriptUnits makes the ledger's open items and units those given, by
// project.
func (r rig) scriptUnits(byProject map[ids.ProjectID][]port.UnitValues) {
	r.t.Helper()
	all := map[ids.ItemID]port.UnitValues{}
	r.ledger.OpenItemsFunc = func(_ context.Context, _ *gorm.DB, p ids.ProjectID) ([]port.ItemInfo, error) {
		var out []port.ItemInfo
		for _, u := range byProject[p] {
			all[u.ID] = u
			out = append(out, port.ItemInfo{ID: u.ID, Kind: port.ItemKindUnit, Project: p, Status: port.StatusStarted})
		}
		// A task is open as well, and is not a unit.
		return append(out, port.ItemInfo{ID: ids.ItemID(uid(90)), Kind: port.ItemKindTask, Project: p}), nil
	}
	r.ledger.UnitsFunc = func(_ context.Context, _ *gorm.DB, units []ids.ItemID) ([]port.UnitValues, error) {
		out := make([]port.UnitValues, len(units))
		for i, id := range units {
			out[i] = all[id]
		}
		return out, nil
	}
}

func hold(id, reason string, placed int, counterpart ids.ItemID) port.Hold {
	return port.Hold{ID: port.HoldID(id), Reason: reason, PlacedAt: at(placed), Counterpart: counterpart}
}

func released(h port.Hold) port.Hold {
	t := at(50)
	h.ReleasedAt = &t
	return h
}

func unit(id ids.ItemID, project ids.ProjectID, onTrain bool, holds ...port.Hold) port.UnitValues {
	return port.UnitValues{ID: id, Project: project, OnTrain: onTrain, Holds: holds}
}

// TestTrainBlockers checks that a unit on the train with an unreleased hold
// that holds the train is listed with those holds and their marks, and that
// released holds, holds that do not stop the train, units off the train and
// other projects' units are not.
func TestTrainBlockers(t *testing.T) {
	r := open(t)
	r.registerProjects(projectA, projectB)
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		for _, m := range []store.HoldMark{
			{Project: projectA, Unit: unitA, Hold: "h-report", Report: 7},
			{Project: projectA, Unit: unitA, Hold: "h-rereview", ReReview: true},
			{Project: projectA, Unit: unitA, Hold: "h-iteration", Report: 0, Loop: "engineer-questions"},
			{Project: projectA, Unit: unitD, Hold: "h-late", Report: 9},
		} {
			if err := r.store.PutHoldMark(ctx, tx, m); err != nil {
				return err
			}
		}
		return nil
	})
	r.scriptUnits(map[ids.ProjectID][]port.UnitValues{
		projectA: {
			unit(unitB, projectA, true, hold("h-pause", "user-pause", 3, "")),
			unit(unitA, projectA, true,
				hold("h-pause-a", "user-pause", 5, ""),
				hold("h-iteration", "iteration-limit", 2, ""),
				hold("h-report", "awaiting-architect", 1, unitC),
				hold("h-rereview", "awaiting-architect", 4, ""),
				released(hold("h-released", "halted", 1, ""))),
			unit(unitC, projectA, false, hold("h-off", "user-pause", 1, "")),
			unit(unitD, projectA, true, hold("h-late", "awaiting-architect", 1, ""), hold("h-invalid", "not-a-reason", 2, "")),
			unit(unitE, projectA, true, released(hold("h-done", "user-pause", 1, ""))),
		},
		projectB: {unit(ids.ItemID(uid(20)), projectB, true, hold("h-b", "halted", 1, ""))},
	})

	got, err := r.q.TrainBlockers(r.ctx, nil, projectA)
	if err != nil {
		t.Fatalf("TrainBlockers: %v", err)
	}
	want := []flow.TrainBlocker{
		{Unit: unitA, Project: projectA, Holds: []flow.HoldView{
			{Reason: flow.HoldIterationLimit, At: at(2)},
			{Reason: flow.HoldAwaitingArchitect, At: at(4), FromReReview: true},
			{Reason: flow.HoldUserPause, At: at(5)},
		}},
		{Unit: unitB, Project: projectA, Holds: []flow.HoldView{{Reason: flow.HoldUserPause, At: at(3)}}},
	}
	if !equalBlockers(got, want) {
		t.Errorf("TrainBlockers(projectA) = %+v, want %+v", got, want)
	}
	all, err := r.q.TrainBlockers(r.ctx, nil, "")
	if err != nil {
		t.Fatalf("TrainBlockers of every project: %v", err)
	}
	if len(all) != 3 || all[2].Project != projectB || all[2].Unit != ids.ItemID(uid(20)) {
		t.Errorf("TrainBlockers of every project = %+v, want projectA's two units and then projectB's", all)
	}
	if none, err := r.q.TrainBlockers(r.ctx, nil, projectC); err != nil || len(none) != 0 {
		t.Errorf("TrainBlockers of a project not registered = %+v, %v, want none", none, err)
	}
	if _, err := r.q.TrainBlockers(r.ctx, nil, "not-an-id"); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("TrainBlockers of a malformed project: %v, want flow.ErrInvalidRequest", err)
	}
}

func equalBlockers(a, b []flow.TrainBlocker) bool {
	return slices.EqualFunc(a, b, func(x, y flow.TrainBlocker) bool {
		return x.Unit == y.Unit && x.Project == y.Project && slices.EqualFunc(x.Holds, y.Holds, equalHold)
	})
}

func equalHold(x, y flow.HoldView) bool {
	sameCounterpart := x.Counterpart == y.Counterpart || (x.Counterpart != nil && y.Counterpart != nil && *x.Counterpart == *y.Counterpart)
	return x.Reason == y.Reason && x.At.Equal(y.At) && x.ForReport == y.ForReport && x.FromReReview == y.FromReReview && sameCounterpart
}

// TestTrainBlockersMarks checks the counterpart of a blocking hold and that a
// mark shows only on the reasons the engine marks.
func TestTrainBlockersMarks(t *testing.T) {
	r := open(t)
	r.registerProjects(projectA)
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		for _, m := range []store.HoldMark{
			{Project: projectA, Unit: unitA, Hold: "h-pending", ReReview: true},
			{Project: projectA, Unit: unitA, Hold: "h-unmarked", ReReview: true},
		} {
			if err := r.store.PutHoldMark(ctx, tx, m); err != nil {
				return err
			}
		}
		return nil
	})
	r.scriptUnits(map[ids.ProjectID][]port.UnitValues{
		projectA: {unit(unitA, projectA, true,
			hold("h-pending", "awaiting-pending", 1, unitB), hold("h-unmarked", "awaiting-re-review", 2, ""))},
	})
	got, err := r.q.TrainBlockers(r.ctx, nil, projectA)
	if err != nil {
		t.Fatalf("TrainBlockers: %v", err)
	}
	counterpart := unitB
	want := []flow.TrainBlocker{{Unit: unitA, Project: projectA, Holds: []flow.HoldView{
		{Reason: flow.HoldAwaitingPending, At: at(1), FromReReview: true, Counterpart: &counterpart},
		{Reason: flow.HoldAwaitingReReview, At: at(2)},
	}}}
	if !equalBlockers(got, want) {
		t.Errorf("TrainBlockers = %+v, want %+v", got, want)
	}
}

// TestTrainBlockersFailure checks that store and ledger failures return their
// class only, and that a call without a tenant fails.
func TestTrainBlockersFailure(t *testing.T) {
	r := open(t)
	r.registerProjects(projectA)
	r.scriptUnits(map[ids.ProjectID][]port.UnitValues{projectA: {unit(unitA, projectA, true, hold("h", "halted", 1, ""))}})
	const marker = "driver: secret-host-marker unreachable"
	boom := errors.New(marker)
	for _, method := range []string{"Policies", "HoldMarks"} {
		failing := storefake.NewFailing(r.store)
		failing.Fail(method, boom, 0)
		c := r.config()
		c.Store = failing
		q, err := queries.New(c)
		if err != nil {
			t.Fatalf("queries.New: %v", err)
		}
		_, err = q.TrainBlockers(r.ctx, nil, "")
		if !errors.Is(err, boom) || containsText(err, marker) {
			t.Errorf("TrainBlockers with %s failing: %v, want the cause wrapped and its text not in the message", method, err)
		}
	}
	r.ledger.UnitsFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]port.UnitValues, error) { return nil, boom }
	if _, err := r.q.TrainBlockers(r.ctx, nil, ""); !errors.Is(err, boom) || containsText(err, marker) {
		t.Errorf("TrainBlockers with the ledger failing: %v, want the cause wrapped and its text not in the message", err)
	}
	if _, err := r.q.TrainBlockers(t.Context(), nil, ""); err == nil {
		t.Error("TrainBlockers without a tenant succeeded")
	}
}

func containsText(err error, text string) bool {
	return err != nil && len(text) > 0 && strings.Contains(err.Error(), text)
}
