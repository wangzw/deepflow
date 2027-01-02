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
	sources := map[reconcile.Source]dashboard.AnomalySource{
		reconcile.SourceReconcile:   dashboard.AnomalyFromReconcile,
		reconcile.SourceStallRecord: dashboard.AnomalyFromEngine,
		reconcile.SourceStalledRun:  dashboard.AnomalyFromStalledRun,
	}
	n := 0
	for src := reconcile.SourceUnknown + 1; src.Valid(); src++ {
		n++
		svc := &reconciletest.FakeService{CurrentResult: reconcile.CurrentAnomalies{Anomalies: []reconcile.Anomaly{{Key: "k", Source: src}}}}
		got, err := newAnomalies(svc).CurrentAnomalies(context.Background(), nil)
		if err != nil || len(got.Anomalies) != 1 || got.Anomalies[0].Source != sources[src] {
			t.Errorf("source %v = %+v, %v; want %q", src, got, err, sources[src])
		}
	}
	if n != len(sources) {
		t.Errorf("reconcile has %d sources, the test expects %d", n, len(sources))
	}

	objects := map[reconcile.ObjectKind]dashboard.ObjectKind{
		reconcile.ObjectItem:         dashboard.ObjectItem,
		reconcile.ObjectRun:          dashboard.ObjectRun,
		reconcile.ObjectSession:      dashboard.ObjectSession,
		reconcile.ObjectAction:       dashboard.ObjectAction,
		reconcile.ObjectTrainEntry:   dashboard.ObjectTrainEntry,
		reconcile.ObjectMergeSegment: dashboard.ObjectSegment,
		reconcile.ObjectSandbox:      dashboard.ObjectSandbox,
		reconcile.ObjectProject:      dashboard.ObjectProject,
		reconcile.ObjectQueueEntry:   dashboard.ObjectArchitectQueue,
		reconcile.ObjectReport:       "report",
		reconcile.ObjectRequirement:  "requirement",
		reconcile.ObjectTargetBranch: "target-branch",
		reconcile.ObjectService:      "service",
	}
	n = 0
	for k := reconcile.ObjectKindUnknown + 1; k.Valid(); k++ {
		n++
		ref, err := reconcileObject(reconcile.Object{Kind: k, ID: "x"})
		if err != nil || ref.Kind != objects[k] {
			t.Errorf("object kind %v = %+v, %v; want %q", k, ref, err, objects[k])
		}
	}
	if n != len(objects) {
		t.Errorf("reconcile has %d object kinds, the test expects %d", n, len(objects))
	}

	waits := map[reconcile.WaitTargetKind]dashboard.WaitKind{
		reconcile.WaitDependency:        dashboard.WaitItem,
		reconcile.WaitHoldCounterpart:   dashboard.WaitHold,
		reconcile.WaitTrainOrder:        dashboard.WaitItem,
		reconcile.WaitSessionQueue:      dashboard.WaitSession,
		reconcile.WaitUserAnswer:        dashboard.WaitPending,
		reconcile.WaitHoldOpen:          dashboard.WaitHold,
		reconcile.WaitUserPause:         dashboard.WaitUserPause,
		reconcile.WaitDispatchStopped:   dashboard.WaitDispatchStop,
		reconcile.WaitTimedResume:       dashboard.WaitScheduledResume,
		reconcile.WaitEngineerQuota:     dashboard.WaitEngineerQuota,
		reconcile.WaitTargetBranchFault: dashboard.WaitTargetBroken,
		reconcile.WaitRun:               dashboard.WaitRun,
		reconcile.WaitAction:            dashboard.WaitAction,
		reconcile.WaitMergeSegment:      dashboard.WaitSegment,
		reconcile.WaitChildItem:         dashboard.WaitItem,
		reconcile.WaitOwnEntry:          dashboard.WaitTrainEntry,
		reconcile.WaitOwnerUnit:         dashboard.WaitItem,
		reconcile.WaitTrainSegment:      dashboard.WaitSegment,
		reconcile.WaitSegmentBuild:      dashboard.WaitTrainEntry,
		reconcile.WaitCheckCapacity:     dashboard.WaitCheckCapacity,
		reconcile.WaitStallRecord:       dashboard.WaitStallRecord,
	}
	n = 0
	for k := reconcile.WaitTargetUnknown + 1; k.Valid(); k++ {
		n++
		w, err := waitParts(reconcile.WaitFact{Target: reconcile.WaitTarget{Kind: k}})
		if err != nil || w.kind != waits[k] {
			t.Errorf("wait kind %v = %+v, %v; want %q", k, w, err, waits[k])
		}
	}
	if n != len(waits) {
		t.Errorf("reconcile has %d wait kinds, the test expects %d", n, len(waits))
	}

	ends := map[reconcile.EndKind]dashboard.WaitKind{
		reconcile.EndUserAnswer:        dashboard.WaitPending,
		reconcile.EndHoldOpen:          dashboard.WaitHold,
		reconcile.EndUserPause:         dashboard.WaitUserPause,
		reconcile.EndDispatchStopped:   dashboard.WaitDispatchStop,
		reconcile.EndTimedResume:       dashboard.WaitScheduledResume,
		reconcile.EndEngineerQuota:     dashboard.WaitEngineerQuota,
		reconcile.EndTargetBranchFault: dashboard.WaitTargetBroken,
		reconcile.EndRun:               dashboard.WaitRun,
		reconcile.EndAction:            dashboard.WaitAction,
		reconcile.EndSegmentBuild:      dashboard.WaitTrainEntry,
		reconcile.EndSegmentCheck:      dashboard.WaitSegment,
		reconcile.EndCheckCapacity:     dashboard.WaitCheckCapacity,
		reconcile.EndStallRecord:       dashboard.WaitStallRecord,
	}
	n = 0
	for k := reconcile.EndKindUnknown + 1; k.Valid(); k++ {
		n++
		w, err := endParts(reconcile.End{Class: k.Class(), Kind: k})
		if err != nil || w.kind != ends[k] {
			t.Errorf("end kind %v = %+v, %v; want %q", k, w, err, ends[k])
		}
	}
	if n != len(ends) {
		t.Errorf("reconcile has %d end kinds, the test expects %d", n, len(ends))
	}

	w, err := waitParts(reconcile.WaitFact{Target: reconcile.WaitTarget{Kind: 99, Object: reconcile.Object{Kind: reconcile.ObjectItem, ID: "secret-id"}}, Detail: "secret text"})
	if err != nil || w.kind != dashboard.WaitOther || w.detail != "wait kind unknown" || w.object != nil {
		t.Errorf("unmapped wait kind = %+v, %v; want WaitOther naming the kind only", w, err)
	}
	secret := reconcile.Object{Project: "pr-1", Kind: reconcile.ObjectItem, ID: "secret-id"}
	for _, c := range []struct {
		name   string
		end    reconcile.End
		detail string
	}{
		{"unknown kind", reconcile.End{Class: reconcile.Indefinite, Kind: 99, Object: secret, Since: reconcileTime(1)}, "end kind unknown"},
		{"class of another kind", reconcile.End{Class: reconcile.Progressing, Kind: reconcile.EndUserPause, Object: secret, Since: reconcileTime(1)}, "end class progressing"},
	} {
		w, err := endParts(c.end)
		if err != nil || w.kind != dashboard.WaitOther || w.detail != c.detail || w.object != nil || w.since == nil || !w.since.Equal(reconcileTime(1)) {
			t.Errorf("end of %s = %+v, %v; want WaitOther with since and the detail %q only", c.name, w, err, c.detail)
		}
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

func TestReconcileSandboxKeyDigested(t *testing.T) {
	ctx := context.Background()
	key := func(sandbox ids.SandboxID) reconcile.CauseKey {
		k, err := reconcile.SandboxUnrecordedKey(sandbox)
		if err != nil {
			t.Fatalf("SandboxUnrecordedKey: %v", err)
		}
		return k
	}
	sandbox := func(id string) []reconcile.Affected {
		return []reconcile.Affected{{Object: reconcile.Object{Kind: reconcile.ObjectSandbox, ID: id}}}
	}
	svc := &reconciletest.FakeService{CurrentResult: reconcile.CurrentAnomalies{Anomalies: []reconcile.Anomaly{
		{Key: key("sb-secret-1"), Source: reconcile.SourceReconcile, Affected: sandbox("sb-secret-1")},
		{Key: key("sb-secret-2"), Source: reconcile.SourceReconcile, Affected: sandbox("sb-secret-2")},
		{Key: "stall-lost:sb-secret-3", Source: reconcile.SourceStallRecord, Affected: sandbox("sb-secret-3")},
		{Key: "run-silent:run-1", Source: reconcile.SourceReconcile},
	}}}
	got, err := newAnomalies(svc).CurrentAnomalies(ctx, nil)
	if err != nil || len(got.Anomalies) != 4 {
		t.Fatalf("CurrentAnomalies = %+v, %v", got, err)
	}
	k1, k2, k3 := got.Anomalies[0].Key, got.Anomalies[1].Key, got.Anomalies[2].Key
	for i, k := range []string{k1, k2, k3} {
		if strings.Contains(k, "sb-secret") {
			t.Errorf("key %d carries the sandbox identifier", i+1)
		}
	}
	if !strings.HasPrefix(k1, "sandbox-unrecorded:") || !strings.HasPrefix(k3, "stall-lost:") {
		t.Errorf("keys 1 and 3 lost their names")
	}
	if k1 == k2 || k1 == k3 || k2 == k3 {
		t.Errorf("different sandboxes share a key")
	}
	if k := got.Anomalies[3].Key; k != "run-silent:run-1" {
		t.Errorf("a key without a sandbox = %q, want it unchanged", k)
	}
	again, err := newAnomalies(svc).CurrentAnomalies(ctx, nil)
	if err != nil || again.Anomalies[0].Key != k1 {
		t.Errorf("the same sandbox gives another key on the next read (err %v)", err)
	}

	recent := &positionedService{FakeService: &reconciletest.FakeService{}}
	recent.LastPositionResult = 2
	recent.changes = []reconcile.RecordChange{
		{Pos: 1, Kind: reconcile.RecordAppeared, Record: reconcile.Record{Key: key("sb-secret-1"), AppearedAt: reconcileTime(1)}},
		{Pos: 2, Kind: reconcile.RecordAppeared, Record: reconcile.Record{Key: key("sb-secret-2"), Affected: sandbox("sb-secret-2"), AppearedAt: reconcileTime(2)}},
	}
	events, err := newRecentAnomalies(recent).RecentAnomalies(ctx, nil, "", 5)
	if err != nil || len(events) != 2 {
		t.Fatalf("RecentAnomalies: %d events, %v", len(events), err)
	}
	if events[1].Key != k1 || events[0].Key != k2 {
		t.Errorf("the events of a sandbox's record do not carry the current anomalies' keys")
	}
}

func TestReconcileObjectsOnThePage(t *testing.T) {
	ctx := context.Background()
	ref, err := reconcileObject(reconcile.Object{Project: "pr-1", Kind: reconcile.ObjectProject})
	if want := (dashboard.ObjectRef{Kind: dashboard.ObjectProject, ID: "pr-1", Project: "pr-1"}); err != nil || ref != want {
		t.Errorf("project object = %+v, %v; want %+v", ref, err, want)
	}

	sandbox := reconcile.Object{Project: "pr-1", Kind: reconcile.ObjectSandbox, ID: "sb-secret"}
	blank := dashboard.ObjectRef{Kind: dashboard.ObjectSandbox, Project: "pr-1"}
	svc := &reconciletest.FakeService{CurrentResult: reconcile.CurrentAnomalies{Anomalies: []reconcile.Anomaly{{
		Key: "k", Source: reconcile.SourceReconcile,
		Affected: []reconcile.Affected{{
			Object:  reconcile.Object{Project: "pr-1", Kind: reconcile.ObjectItem, ID: "unit-1"},
			Waiting: []reconcile.WaitFact{{Target: reconcile.WaitTarget{Kind: reconcile.WaitAction, Object: sandbox}}},
		}},
	}}}}
	got, err := newAnomalies(svc).CurrentAnomalies(ctx, nil)
	if err != nil || len(got.Anomalies) != 1 || len(got.Anomalies[0].Affected[0].Waiting) != 1 {
		t.Fatalf("CurrentAnomalies: %v", err)
	}
	if o := got.Anomalies[0].Affected[0].Waiting[0].Object; o == nil || *o != blank {
		t.Errorf("a sandbox in a wait is not the sandbox of pr-1 without identifier")
	}

	svc.WaitingUnitsResult = reconcile.WaitingUnits{Units: []reconcile.WaitingUnit{{
		Unit:   reconcile.Object{Project: "pr-1", Kind: reconcile.ObjectItem, ID: "unit-1"},
		Direct: []reconcile.WaitFact{{Target: reconcile.WaitTarget{Kind: reconcile.WaitAction, Object: sandbox}}},
		Ends:   []reconcile.End{{Class: reconcile.Progressing, Kind: reconcile.EndAction, Object: sandbox}},
	}}}
	units, err := newUnitsReconcile(svc).Waiting(ctx, nil, "pr-1")
	if err != nil || len(units) != 1 || len(units[0].Direct) != 1 || len(units[0].Ends) != 1 {
		t.Fatalf("Waiting: %d units, %v", len(units), err)
	}
	for i, w := range []dashboard.WorkWaitFact{units[0].Direct[0], units[0].Ends[0]} {
		if w.Object == nil || w.Object.ObjectRef != blank {
			t.Errorf("wait %d of the unit: a sandbox is not the sandbox of pr-1 without identifier", i)
		}
	}

	recent := &positionedService{FakeService: &reconciletest.FakeService{}}
	recent.LastPositionResult = 1
	recent.changes = []reconcile.RecordChange{{Pos: 1, Kind: reconcile.RecordAppeared, Record: reconcile.Record{
		Key: "k", AppearedAt: reconcileTime(1), Affected: []reconcile.Affected{{Object: sandbox}},
	}}}
	events, err := newRecentAnomalies(recent).RecentAnomalies(ctx, nil, "", 5)
	if err != nil || len(events) != 1 || events[0].First == nil || *events[0].First != blank {
		t.Errorf("a sandbox as First is not the sandbox of pr-1 without identifier (err %v)", err)
	}
}

func TestReconcileRecentFirstOfProject(t *testing.T) {
	svc := &positionedService{FakeService: &reconciletest.FakeService{}}
	svc.LastPositionResult = 1
	svc.changes = []reconcile.RecordChange{{Pos: 1, Kind: reconcile.RecordAppeared, Record: reconcile.Record{
		Key: "k", AppearedAt: reconcileTime(1),
		Affected: []reconcile.Affected{
			{Object: reconcile.Object{Kind: reconcile.ObjectService}},
			{Object: reconcile.Object{Project: "pr-2", Kind: reconcile.ObjectItem, ID: "unit-2"}},
			{Object: reconcile.Object{Project: "pr-1", Kind: reconcile.ObjectItem, ID: "unit-1"}},
		},
	}}}
	port := newRecentAnomalies(svc)
	for _, c := range []struct {
		project ids.ProjectID
		first   dashboard.ObjectRef
	}{
		{"pr-1", dashboard.ObjectRef{Kind: dashboard.ObjectItem, ID: "unit-1", Project: "pr-1"}},
		{"", dashboard.ObjectRef{Kind: dashboard.ObjectItem, ID: "unit-2", Project: "pr-2"}},
	} {
		got, err := port.RecentAnomalies(context.Background(), nil, c.project, 5)
		if err != nil || len(got) != 1 || got[0].First == nil || *got[0].First != c.first || got[0].Project != c.first.Project {
			t.Errorf("RecentAnomalies(%q) = %+v, %v; want First %+v under its project", c.project, got, err, c.first)
		}
	}
}

func TestReconcileRecentWindowCapped(t *testing.T) {
	svc := &positionedService{FakeService: &reconciletest.FakeService{}}
	svc.LastPositionResult = 5000
	got, err := newRecentAnomalies(svc).RecentAnomalies(context.Background(), nil, "pr-1", 3)
	if err != nil || len(got) != 0 {
		t.Fatalf("RecentAnomalies = %+v, %v; want nothing", got, err)
	}
	if len(svc.since) == 0 || svc.since[len(svc.since)-1] != 4000 {
		t.Errorf("RecordsSince positions = %v, want the window to stop at the newest 1,000 changes (after 4000)", svc.since)
	}
	for _, after := range svc.since {
		if after < 4000 {
			t.Errorf("RecordsSince after %d reads more than 1,000 changes", after)
		}
	}
}
