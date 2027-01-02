package assembly

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/reconciletest"
)

// positionedService answers RecordsSince from a list of changes by position,
// as reconcile does, and counts the calls.
type positionedService struct {
	*reconciletest.FakeService
	changes []reconcile.RecordChange
	since   []reconcile.Position
}

func (s *positionedService) RecordsSince(_ context.Context, _ *gorm.DB, after reconcile.Position, limit int) (reconcile.RecordChanges, error) {
	s.since = append(s.since, after)
	out := reconcile.RecordChanges{Last: after}
	for _, c := range s.changes {
		if c.Pos > after && len(out.Changes) < limit {
			out.Changes = append(out.Changes, c)
			out.Last = c.Pos
		}
	}
	return out, nil
}

func reconcileTime(n int) time.Time { return time.Date(2026, 3, 1, 0, n, 0, 0, time.UTC) }

func TestReconcileCurrentAnomalies(t *testing.T) {
	svc := &reconciletest.FakeService{}
	checked := reconcileTime(9)
	svc.CurrentResult = reconcile.CurrentAnomalies{
		CheckedAt: checked,
		Anomalies: []reconcile.Anomaly{
			{
				Key: "usage-limit", Source: reconcile.SourceStallRecord, StopsDispatch: true, Since: reconcileTime(1),
				Known: &reconcile.Known{Reason: "seen", At: reconcileTime(2)},
				Affected: []reconcile.Affected{
					{
						Object: reconcile.Object{Project: "pr-1", Kind: reconcile.ObjectSandbox, ID: "sb-secret"},
						Since:  reconcileTime(3), LastError: "boom",
						Waiting: []reconcile.WaitFact{{
							Target: reconcile.WaitTarget{Kind: reconcile.WaitTimedResume, Until: reconcileTime(7)},
							Since:  reconcileTime(4), Detail: "free text",
						}, {
							Target: reconcile.WaitTarget{Kind: reconcile.WaitRun, Object: reconcile.Object{Project: "pr-1", Kind: reconcile.ObjectRun, ID: "run-1"}},
						}},
					},
					{Object: reconcile.Object{Kind: reconcile.ObjectService}},
				},
			},
			{Key: "wait-cycle:abc", Source: reconcile.SourceReconcile, Since: reconcileTime(5)},
			{Key: "stalled-run:run-2", Source: reconcile.SourceStalledRun, Since: reconcileTime(6)},
		},
	}
	tx := &gorm.DB{}
	got, err := newAnomalies(svc).CurrentAnomalies(context.Background(), tx)
	if err != nil {
		t.Fatalf("CurrentAnomalies: %v", err)
	}
	until := reconcileTime(7)
	since4 := reconcileTime(4)
	since3 := reconcileTime(3)
	want := dashboard.AnomalyFacts{
		CheckedAt: checked,
		Anomalies: []dashboard.AnomalyFact{
			{
				Key: "usage-limit", Source: dashboard.AnomalyFromEngine, StopsDispatch: true, Since: reconcileTime(1),
				Known: &dashboard.KnownMark{Reason: "seen", At: reconcileTime(2)},
				Affected: []dashboard.AffectedFact{
					{
						Object: dashboard.ObjectRef{Kind: dashboard.ObjectSandbox, Project: "pr-1"},
						Since:  &since3, LastError: "boom",
						Waiting: []dashboard.WaitFact{
							{Kind: dashboard.WaitScheduledResume, Since: &since4, Until: &until},
							{Kind: dashboard.WaitRun, Object: &dashboard.ObjectRef{Kind: dashboard.ObjectRun, ID: "run-1", Project: "pr-1"}},
						},
					},
					{Object: dashboard.ObjectRef{Kind: "service"}},
				},
			},
			{Key: "wait-cycle:abc", Source: dashboard.AnomalyFromReconcile, Since: reconcileTime(5), Affected: []dashboard.AffectedFact{}},
			{Key: "stalled-run:run-2", Source: dashboard.AnomalyFromStalledRun, Since: reconcileTime(6), Affected: []dashboard.AffectedFact{}},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("CurrentAnomalies = %+v, want %+v", got, want)
	}
	if calls := svc.Calls(); len(calls) != 1 || calls[0].Method != "Current" || calls[0].TxNil {
		t.Errorf("calls = %+v, want one Current in the caller's transaction", calls)
	}
}

func TestReconcileRecentEvents(t *testing.T) {
	item := func(project ids.ProjectID) []reconcile.Affected {
		return []reconcile.Affected{{Object: reconcile.Object{Project: project, Kind: reconcile.ObjectItem, ID: "unit-" + string(project)}}}
	}
	cleared := reconcileTime(30)
	svc := &positionedService{FakeService: &reconciletest.FakeService{}}
	svc.LastPositionResult = 6
	// Record "old" appeared long ago (position 1) and was cleared recently (position 6).
	old := reconcile.Record{Key: "old", Affected: item("pr-1"), AppearedAt: reconcileTime(1), ClearedAt: &cleared}
	svc.changes = []reconcile.RecordChange{
		{Pos: 1, Kind: reconcile.RecordAppeared, Record: old},
		{Pos: 2, Kind: reconcile.RecordAppeared, Record: reconcile.Record{Key: "a", Affected: item("pr-2"), AppearedAt: reconcileTime(2)}},
		{Pos: 3, Kind: reconcile.RecordAppeared, Record: reconcile.Record{Key: "b", Affected: item("pr-1"), AppearedAt: reconcileTime(3)}},
		{Pos: 4, Kind: reconcile.RecordAppeared, Record: reconcile.Record{Key: "svc", AppearedAt: reconcileTime(4)}},
		{Pos: 5, Kind: reconcile.RecordAppeared, Record: reconcile.Record{Key: "c", Affected: item("pr-2"), AppearedAt: reconcileTime(5)}},
		{Pos: 6, Kind: reconcile.RecordCleared, Record: old},
	}
	port := newRecentAnomalies(svc)

	got, err := port.RecentAnomalies(context.Background(), nil, "", 2)
	if err != nil {
		t.Fatalf("RecentAnomalies: %v", err)
	}
	wantFirst := &dashboard.ObjectRef{Kind: dashboard.ObjectItem, ID: "unit-pr-1", Project: "pr-1"}
	want := []dashboard.AnomalyEventFact{
		{ID: "6", Kind: dashboard.RecentAnomalyCleared, At: cleared, Project: "pr-1", Key: "old", First: wantFirst},
		{
			ID: "5", Kind: dashboard.RecentAnomalyAppeared, At: reconcileTime(5), Project: "pr-2", Key: "c",
			First: &dashboard.ObjectRef{Kind: dashboard.ObjectItem, ID: "unit-pr-2", Project: "pr-2"},
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("all projects = %+v, want %+v", got, want)
	}
	if !reflect.DeepEqual(svc.since, []reconcile.Position{4}) {
		t.Errorf("RecordsSince positions = %v, want [4]: only the newest two changes are read", svc.since)
	}

	svc.since = nil
	got, err = port.RecentAnomalies(context.Background(), nil, "pr-1", 3)
	if err != nil {
		t.Fatalf("RecentAnomalies pr-1: %v", err)
	}
	var keys []string
	for _, e := range got {
		keys = append(keys, e.ID+":"+e.Key+":"+string(e.Project))
	}
	wantKeys := []string{"6:old:pr-1", "4:svc:", "3:b:pr-1"}
	if !reflect.DeepEqual(keys, wantKeys) {
		t.Errorf("project pr-1 = %v, want %v (an anomaly without a project counts for every project)", keys, wantKeys)
	}
	if !reflect.DeepEqual(svc.since, []reconcile.Position{3, 0}) {
		t.Errorf("RecordsSince positions = %v, want the window to widen from 3 to 0", svc.since)
	}

	got, err = port.RecentAnomalies(context.Background(), nil, "pr-1", 10)
	if err != nil || len(got) != 4 {
		t.Errorf("limit above the count: %d events, err %v; want 4 (old appeared, cleared, b, svc)", len(got), err)
	}
	if got, err = port.RecentAnomalies(context.Background(), nil, "", 0); err != nil || got != nil {
		t.Errorf("limit 0 = %v, %v; want nothing", got, err)
	}

	empty := &positionedService{FakeService: &reconciletest.FakeService{}}
	if got, err = newRecentAnomalies(empty).RecentAnomalies(context.Background(), nil, "", 5); err != nil || len(got) != 0 {
		t.Errorf("no records = %v, %v; want nothing", got, err)
	}
}

func TestReconcileWaitingUnits(t *testing.T) {
	svc := &reconciletest.FakeService{}
	until := reconcileTime(8)
	svc.WaitingUnitsResult = reconcile.WaitingUnits{Units: []reconcile.WaitingUnit{
		{
			Unit: reconcile.Object{Project: "pr-1", Kind: reconcile.ObjectItem, ID: "unit-1"},
			Direct: []reconcile.WaitFact{{
				Target: reconcile.WaitTarget{Kind: reconcile.WaitDependency, Object: reconcile.Object{Project: "pr-1", Kind: reconcile.ObjectItem, ID: "unit-2"}},
				Since:  reconcileTime(1),
			}},
			Ends: []reconcile.End{
				{Class: reconcile.Indefinite, Kind: reconcile.EndUserAnswer, Pending: "pend-1", Since: reconcileTime(2)},
				{Class: reconcile.Indefinite, Kind: reconcile.EndTimedResume, Until: until},
				{Class: reconcile.Progressing, Kind: reconcile.EndRun, Object: reconcile.Object{Project: "pr-1", Kind: reconcile.ObjectSession, ID: "s-1"}},
			},
			Via: []ids.ItemID{"unit-2"},
		},
		{Unit: reconcile.Object{Project: "pr-2", Kind: reconcile.ObjectItem, ID: "unit-3"}},
		{Unit: reconcile.Object{Project: "pr-1", Kind: reconcile.ObjectProject, ID: "pr-1"}},
	}}
	port := newUnitsReconcile(svc)

	got, err := port.Waiting(context.Background(), nil, "pr-1")
	if err != nil {
		t.Fatalf("Waiting: %v", err)
	}
	s1, s2 := reconcileTime(1), reconcileTime(2)
	want := []dashboard.UnitWaitFacts{{
		Unit: "unit-1",
		Direct: []dashboard.WorkWaitFact{{
			Kind: dashboard.WaitItem, Since: &s1,
			Object: &dashboard.WorkObjectRef{ObjectRef: dashboard.ObjectRef{Kind: dashboard.ObjectItem, ID: "unit-2", Project: "pr-1"}},
		}},
		Ends: []dashboard.WorkWaitFact{
			{Kind: dashboard.WaitPending, Since: &s2, Object: &dashboard.WorkObjectRef{ObjectRef: dashboard.ObjectRef{Kind: dashboard.ObjectPending, ID: "pend-1"}}},
			{Kind: dashboard.WaitScheduledResume, Until: &until},
			{Kind: dashboard.WaitRun, Object: &dashboard.WorkObjectRef{
				ObjectRef: dashboard.ObjectRef{Kind: dashboard.ObjectSession, ID: "s-1", Project: "pr-1"},
				Session:   &dashboard.WorkSessionRef{ID: "s-1"},
			}},
		},
		Via: []ids.ItemID{"unit-2"},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Waiting(pr-1) = %+v, want %+v", got, want)
	}
	all, err := port.Waiting(context.Background(), nil, "")
	if err != nil || len(all) != 2 || all[1].Unit != "unit-3" {
		t.Errorf("Waiting(all) = %+v, %v; want units 1 and 3 (the project object is not a unit)", all, err)
	}
}

func TestReconcileEnumsMapped(t *testing.T) {
	for _, src := range []reconcile.Source{reconcile.SourceReconcile, reconcile.SourceStallRecord, reconcile.SourceStalledRun} {
		svc := &reconciletest.FakeService{CurrentResult: reconcile.CurrentAnomalies{Anomalies: []reconcile.Anomaly{{Key: "k", Source: src}}}}
		got, err := newAnomalies(svc).CurrentAnomalies(context.Background(), nil)
		if err != nil || len(got.Anomalies) != 1 || got.Anomalies[0].Source == "" {
			t.Errorf("source %v = %+v, %v", src, got, err)
		}
	}
	for k := reconcile.ObjectKindUnknown + 1; k.Valid(); k++ {
		ref, err := reconcileObject(reconcile.Object{Kind: k, ID: "x"})
		if err != nil || ref.Kind == "" {
			t.Errorf("object kind %v = %+v, %v", k, ref, err)
		}
	}
	for k := reconcile.WaitTargetUnknown + 1; k.Valid(); k++ {
		w, err := waitParts(reconcile.WaitFact{Target: reconcile.WaitTarget{Kind: k}})
		if err != nil || w.kind == "" || w.kind == dashboard.WaitOther {
			t.Errorf("wait kind %v = %+v, %v", k, w, err)
		}
	}
	for k := reconcile.EndKindUnknown + 1; k.Valid(); k++ {
		w, err := endParts(reconcile.End{Class: k.Class(), Kind: k})
		if err != nil || w.kind == "" {
			t.Errorf("end kind %v = %+v, %v", k, w, err)
		}
	}

	w, err := waitParts(reconcile.WaitFact{Target: reconcile.WaitTarget{Kind: 99, Object: reconcile.Object{Kind: reconcile.ObjectItem, ID: "secret-id"}}, Detail: "secret text"})
	if err != nil || w.kind != dashboard.WaitOther || w.detail != "wait kind unknown" || w.object != nil {
		t.Errorf("unmapped wait kind = %+v, %v; want WaitOther naming the kind only", w, err)
	}

	bad := []struct {
		name string
		run  func() error
	}{
		{"source", func() error {
			_, err := newAnomalies(&reconciletest.FakeService{CurrentResult: reconcile.CurrentAnomalies{Anomalies: []reconcile.Anomaly{{Key: "k", Source: 77}}}}).CurrentAnomalies(context.Background(), nil)
			return err
		}},
		{"object kind", func() error {
			_, err := reconcileObject(reconcile.Object{Kind: 99, ID: "secret-id"})
			return err
		}},
		{"end kind", func() error { _, err := endParts(reconcile.End{Class: reconcile.Indefinite, Kind: 99}); return err }},
		{"end class", func() error {
			_, err := endParts(reconcile.End{Class: reconcile.Progressing, Kind: reconcile.EndUserPause})
			return err
		}},
		{"change kind", func() error {
			_, err := anomalyEvents([]reconcile.RecordChange{{Pos: 1, Kind: 9}}, "")
			return err
		}},
		{"cleared time", func() error {
			_, err := anomalyEvents([]reconcile.RecordChange{{Pos: 1, Kind: reconcile.RecordCleared}}, "")
			return err
		}},
	}
	for _, c := range bad {
		err := c.run()
		if !errors.Is(err, errUnknownValue) || !strings.Contains(err.Error(), c.name) || strings.Contains(err.Error(), "secret") {
			t.Errorf("%s: error %v, want a fixed text naming the field that unwraps to errUnknownValue", c.name, err)
		}
	}
}

func TestReconcileLastErrorStaysInFact(t *testing.T) {
	ctx := context.Background()
	affected := []reconcile.Affected{{Object: reconcile.Object{Kind: reconcile.ObjectItem, ID: "unit-1"}, LastError: "secret stall text"}}
	svc := &reconciletest.FakeService{CurrentResult: reconcile.CurrentAnomalies{Anomalies: []reconcile.Anomaly{{Key: "k", Source: reconcile.SourceStallRecord, Affected: affected}}}}
	got, err := newAnomalies(svc).CurrentAnomalies(ctx, nil)
	if err != nil || len(got.Anomalies) != 1 || got.Anomalies[0].Affected[0].LastError != "secret stall text" {
		t.Fatalf("CurrentAnomalies = %+v, %v; want the last error in the fact", got, err)
	}

	cause := errors.New("secret stall text from the database")
	svc.CurrentErr = cause
	_, err = newAnomalies(svc).CurrentAnomalies(ctx, nil)
	if !errors.Is(err, cause) || strings.Contains(err.Error(), "secret") || err.Error() != "dashboard: reconcile: read current anomalies" {
		t.Errorf("Current failure = %v, want the fixed text with the cause reachable", err)
	}

	svc = &reconciletest.FakeService{WaitingUnitsErr: cause, LastPositionErr: cause, RecordsSinceErr: cause}
	_, err = newUnitsReconcile(svc).Waiting(ctx, nil, "")
	if !errors.Is(err, cause) || err.Error() != "dashboard: reconcile: read waiting units" {
		t.Errorf("WaitingUnits failure = %v", err)
	}
	_, err = newRecentAnomalies(svc).RecentAnomalies(ctx, nil, "", 3)
	if !errors.Is(err, cause) || err.Error() != "dashboard: reconcile: read last position" {
		t.Errorf("LastPosition failure = %v", err)
	}
	svc.LastPositionErr = nil
	svc.LastPositionResult = 5
	_, err = newRecentAnomalies(svc).RecentAnomalies(ctx, nil, "", 3)
	if !errors.Is(err, cause) || err.Error() != "dashboard: reconcile: read records" {
		t.Errorf("RecordsSince failure = %v", err)
	}
}
