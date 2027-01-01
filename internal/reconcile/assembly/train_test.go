package assembly

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/traintest"
)

const (
	ent1 = train.EntryID("entry-1")
	ent2 = train.EntryID("entry-2")
	ent3 = train.EntryID("entry-3")
	seg1 = train.SegmentID("segment-1")
	seg2 = train.SegmentID("segment-2")
	seg3 = train.SegmentID("segment-3")
)

// trainCall is one query the train source made.
type trainCall struct {
	method string
	tx     *gorm.DB
	tenant tenant.ID
}

// trainRig is a train source over a traintest.Fake that answers from the
// rig's per-project records, called with a tenant's ctx and a non-nil tx.
type trainRig struct {
	*externalRig
	fake    *traintest.Fake
	entries map[ids.ProjectID][]train.EntryView
	views   map[ids.ProjectID]train.TrainView
	blocked map[ids.ProjectID][]train.BlockedAction
	periods map[ids.ProjectID][]train.UnavailablePeriod
	builds  map[ids.ProjectID][]train.BuildDuration
	checks  map[ids.ProjectID][]train.CheckDuration
	events  map[ids.ProjectID][]train.Event
	calls   []trainCall
	source  *trainSource
}

func newTrainRig(t *testing.T) *trainRig {
	t.Helper()
	r := &trainRig{
		externalRig: newExternalRig(t),
		entries:     map[ids.ProjectID][]train.EntryView{}, views: map[ids.ProjectID]train.TrainView{},
		blocked: map[ids.ProjectID][]train.BlockedAction{}, periods: map[ids.ProjectID][]train.UnavailablePeriod{},
		builds: map[ids.ProjectID][]train.BuildDuration{}, checks: map[ids.ProjectID][]train.CheckDuration{},
		events: map[ids.ProjectID][]train.Event{},
	}
	note := func(ctx context.Context, method string, tx *gorm.DB) {
		id, _ := tenant.FromContext(ctx)
		r.calls = append(r.calls, trainCall{method, tx, id})
	}
	r.fake = &traintest.Fake{
		RecentEntriesFunc: func(ctx context.Context, tx *gorm.DB, p ids.ProjectID, _ time.Time) ([]train.EntryView, error) {
			note(ctx, "RecentEntries", tx)
			return r.entries[p], nil
		},
		TrainViewFunc: func(ctx context.Context, tx *gorm.DB, p ids.ProjectID) (train.TrainView, error) {
			note(ctx, "TrainView", tx)
			return r.views[p], nil
		},
		BlockedActionsFunc: func(ctx context.Context, tx *gorm.DB, p ids.ProjectID) ([]train.BlockedAction, error) {
			note(ctx, "BlockedActions", tx)
			return r.blocked[p], nil
		},
		UnavailablePeriodsFunc: func(ctx context.Context, tx *gorm.DB, f train.Filter) ([]train.UnavailablePeriod, error) {
			note(ctx, "UnavailablePeriods", tx)
			return r.periods[f.Project], nil
		},
		BuildDurationsFunc: func(ctx context.Context, tx *gorm.DB, f train.Filter) ([]train.BuildDuration, error) {
			note(ctx, "BuildDurations", tx)
			return r.builds[f.Project], nil
		},
		CheckDurationsFunc: func(ctx context.Context, tx *gorm.DB, f train.Filter) ([]train.CheckDuration, error) {
			note(ctx, "CheckDurations", tx)
			return r.checks[f.Project], nil
		},
		ReadEventsFunc: func(ctx context.Context, tx *gorm.DB, p ids.ProjectID, after int64, limit int) ([]train.Event, error) {
			note(ctx, "ReadEvents", tx)
			var out []train.Event
			for _, e := range r.events[p] {
				if e.Seq > after && len(out) < limit {
					out = append(out, e)
				}
			}
			return out, nil
		},
	}
	r.source = newTrainSource(r.lister, r.fake)
	return r
}

// facts returns the facts of the source and fails the test on an error.
func (r *trainRig) facts() reconcile.TrainFacts {
	r.t.Helper()
	f, err := r.source.Facts(r.ctx, r.tx)
	if err != nil {
		r.t.Fatalf("Facts: %v", err)
	}
	return f
}

// refused checks that Facts fails with an error naming each of names.
func (r *trainRig) refused(names ...string) {
	r.t.Helper()
	_, err := r.source.Facts(r.ctx, r.tx)
	if err == nil {
		r.t.Fatalf("Facts succeeded, want an error naming %q", names)
	}
	for _, n := range names {
		if !strings.Contains(err.Error(), n) {
			r.t.Errorf("error %q does not name %q", err, n)
		}
	}
}

func entryView(id train.EntryID, unit ids.ItemID, s train.EntryState, since time.Time) train.EntryView {
	return train.EntryView{ID: id, Unit: unit, Target: "main", State: s, StateSince: since}
}

func segmentView(id train.SegmentID, e train.EntryID, s train.SegmentState) train.SegmentView {
	return train.SegmentView{ID: id, Entry: e, Unit: unit1, Target: "main", State: s}
}

func trainObj(kind reconcile.ObjectKind, p ids.ProjectID, id string) reconcile.Object {
	return obj(kind, p, id)
}

// TestTrainEntries checks the entries of every confirmed project: the state,
// the time it began, the unit and target, the queue order, the hold, the
// waits of each kind including the blocked action of a held or paused
// entry, the last ended entry of a unit, that waits with nothing in
// reconcile to point to (an unknown wait included) are left out, and that an
// unknown state fails the read.
func TestTrainEntries(t *testing.T) {
	r := newTrainRig(t)
	r.confirm(projA, "alpha")
	r.confirm(projB, "beta")

	queued := entryView(ent1, unit1, train.EntryQueued, at(1))
	queued.Urgent = true
	queued.Waiting = &train.Waiting{Kind: train.WaitingHead, Behind: unit2, Since: at(1)}
	queued.Waits = []train.Wait{
		{On: train.WaitOnUnitAhead, Unit: unit2, Since: at(1)},
		{On: train.WaitOnDependency, Unit: unit3, Until: train.StepLanded, Since: at(2)},
		{On: train.WaitOnHeldInBase, Unit: unit3, Since: at(3)},
		{On: train.WaitOnTargetMissing},
		{On: train.WaitOnProjectSandbox},
	}
	building := entryView(ent2, unit2, train.EntryBuilding, at(4))
	building.Held, building.HeldSince = true, at(5)
	building.Waits = []train.Wait{
		{On: train.WaitOnOwnUnit, Unit: unit2, Since: at(5)},
		{On: train.WaitOnBuild, Since: at(4)},
		{On: train.WaitOnAction, Action: "act-1", ActionKind: train.ActionFetch, Since: at(6)},
		{On: train.WaitOnPaused, Since: at(7)},
	}
	onTrain := entryView(ent3, unit3, train.EntryOnTrain, at(8))
	onTrain.Waits = []train.Wait{
		{On: train.WaitOnSegment, Segment: seg1, Since: at(8)},
		{On: train.WaitOnTargetBroken, Since: at(9)},
		{On: train.WaitOnCheckCapacity},
	}
	landed := entryView("entry-9", unit1, train.EntryLanded, at(10))
	r.entries[projA] = []train.EntryView{queued, building, onTrain, landed}
	r.entries[projB] = []train.EntryView{entryView("entry-b", unitB, train.EntryAwaitingAnswer, at(11)), entryView("entry-c", unitB, train.EntryAlighted, at(12))}

	item := func(p ids.ProjectID, id ids.ItemID) reconcile.Object { return itemObject(p, id) }
	want := []reconcile.TrainEntryFact{
		{
			Object: trainObj(reconcile.ObjectTrainEntry, projA, "entry-1"), Unit: unit1, Branch: "main", State: reconcile.EntryQueued,
			Since: at(1), Urgent: true, Behind: unit2,
			Waits: []reconcile.WaitFact{
				{Target: reconcile.WaitTarget{Kind: reconcile.WaitTrainOrder, Object: item(projA, unit2)}, Since: at(1)},
				{Target: reconcile.WaitTarget{Kind: reconcile.WaitDependency, Object: item(projA, unit3)}, Since: at(2), Detail: "until landed"},
				{Target: reconcile.WaitTarget{Kind: reconcile.WaitTrainOrder, Object: item(projA, unit3)}, Since: at(3), Detail: "held in the base"},
			},
		},
		{
			Object: trainObj(reconcile.ObjectTrainEntry, projA, "entry-2"), Unit: unit2, Branch: "main", State: reconcile.EntryBuilding,
			Since: at(4), Held: true, HeldAt: ptr(at(5)),
			Waits: []reconcile.WaitFact{
				{Target: reconcile.WaitTarget{Kind: reconcile.WaitOwnerUnit, Object: item(projA, unit2)}, Since: at(5)},
				{Target: reconcile.WaitTarget{Kind: reconcile.WaitSegmentBuild, Object: trainObj(reconcile.ObjectTrainEntry, projA, "entry-2")}, Since: at(4)},
				{Target: reconcile.WaitTarget{Kind: reconcile.WaitAction, Object: trainObj(reconcile.ObjectAction, projA, "act-1")}, Since: at(6)},
				{Target: reconcile.WaitTarget{Kind: reconcile.WaitUserPause}, Since: at(7)},
			},
		},
		{
			Object: trainObj(reconcile.ObjectTrainEntry, projA, "entry-3"), Unit: unit3, Branch: "main", State: reconcile.EntryOnTrain, Since: at(8),
			Waits: []reconcile.WaitFact{
				{Target: reconcile.WaitTarget{Kind: reconcile.WaitTrainSegment, Object: trainObj(reconcile.ObjectMergeSegment, projA, "segment-1")}, Since: at(8)},
				{Target: reconcile.WaitTarget{Kind: reconcile.WaitTargetBranchFault}, Since: at(9)},
				{Target: reconcile.WaitTarget{Kind: reconcile.WaitCheckCapacity}},
			},
		},
		{Object: trainObj(reconcile.ObjectTrainEntry, projA, "entry-9"), Unit: unit1, Branch: "main", State: reconcile.EntryLanded, Since: at(10)},
		{Object: trainObj(reconcile.ObjectTrainEntry, projB, "entry-b"), Unit: unitB, Branch: "main", State: reconcile.EntryAwaitingAnswer, Since: at(11)},
		{Object: trainObj(reconcile.ObjectTrainEntry, projB, "entry-c"), Unit: unitB, Branch: "main", State: reconcile.EntryAlighted, Since: at(12)},
	}
	if got := r.facts().Entries; !reflect.DeepEqual(got, want) {
		t.Errorf("Entries =\n%+v\nwant\n%+v", got, want)
	}
	for _, c := range r.fake.Calls() {
		if c.Method == "RecentEntries" && !c.Args[1].(time.Time).IsZero() {
			t.Errorf("RecentEntries read from %v, want every unit's last ended entry", c.Args[1])
		}
	}

	t.Run("unknown state", func(t *testing.T) {
		r := newTrainRig(t)
		r.confirm(projA, "alpha")
		r.entries[projA] = []train.EntryView{entryView(ent1, unit1, "parked", at(1))}
		r.refused("entry-1", "parked")
	})
	t.Run("unknown wait", func(t *testing.T) {
		r := newTrainRig(t)
		r.confirm(projA, "alpha")
		e := entryView(ent1, unit1, train.EntryQueued, at(1))
		e.Waits = []train.Wait{{On: "teleport"}, {On: train.WaitOnCheckCapacity}}
		r.entries[projA] = []train.EntryView{e}
		got := r.facts().Entries
		if len(got) != 1 {
			t.Fatalf("Entries = %+v, want the one entry read", got)
		}
		want := []reconcile.WaitFact{{Target: reconcile.WaitTarget{Kind: reconcile.WaitCheckCapacity}}}
		if !reflect.DeepEqual(got[0].Waits, want) {
			t.Errorf("Waits = %+v, want only the known wait %+v", got[0].Waits, want)
		}
	})
	t.Run("unknown wait alone", func(t *testing.T) {
		r := newTrainRig(t)
		r.confirm(projA, "alpha")
		e := entryView(ent1, unit1, train.EntryQueued, at(1))
		e.Waits = []train.Wait{{On: "teleport"}}
		r.entries[projA] = []train.EntryView{e}
		got := r.facts().Entries
		if len(got) != 1 || len(got[0].Waits) != 0 {
			t.Errorf("Entries = %+v, want the entry with no wait, left for entry-unexplained", got)
		}
	})
}

// TestTrainSegments checks the unfinished segments of every project: the
// entry, state and waits, the start of the check from the time the segment
// entered checking, and that the build and check history of a project with
// a checking segment is read once into History and not read for a project
// without a segment.
func TestTrainSegments(t *testing.T) {
	r := newTrainRig(t)
	r.confirm(projA, "alpha")
	r.confirm(projB, "beta")

	checking := segmentView(seg1, ent1, train.SegmentChecking)
	checking.States = []train.StateTime{{State: train.SegmentAwaitingCheck, At: at(1)}, {State: train.SegmentChecking, At: at(3)}}
	checking.Waits = []train.Wait{{On: train.WaitOnCheck, Since: at(3)}}
	passed := segmentView(seg2, ent2, train.SegmentPassed)
	passed.States = []train.StateTime{{State: train.SegmentChecking, At: at(2)}, {State: train.SegmentFailed, At: at(4)}, {State: train.SegmentChecking, At: at(5)}, {State: train.SegmentPassed, At: at(6)}}
	passed.Waits = []train.Wait{{On: train.WaitOnSegment, Segment: seg1, Since: at(6)}, {On: train.WaitOnOwnUnit, Unit: unit2}}
	waiting := segmentView(seg3, ent3, train.SegmentAwaitingCheck)
	waiting.Waits = []train.Wait{{On: train.WaitOnCheckCapacity, Since: at(7)}}
	r.views[projA] = train.TrainView{Project: projA, Branches: []train.BranchView{
		{Target: "main", Train: []train.SegmentView{checking, passed}},
		{Target: "release", Train: []train.SegmentView{waiting}},
	}}
	r.builds[projA] = []train.BuildDuration{{Start: at(0), End: at(10)}, {Start: at(10), End: at(25)}}
	r.checks[projA] = []train.CheckDuration{{Start: at(0), End: at(4)}}

	want := []reconcile.SegmentFact{
		{
			Object: trainObj(reconcile.ObjectMergeSegment, projA, "segment-1"), Entry: trainObj(reconcile.ObjectTrainEntry, projA, "entry-1"),
			State: reconcile.SegmentChecking, CheckStartedAt: ptr(at(3)),
			Waits: []reconcile.WaitFact{{Target: reconcile.WaitTarget{Kind: reconcile.WaitMergeSegment, Object: trainObj(reconcile.ObjectMergeSegment, projA, "segment-1")}, Since: at(3)}},
		},
		{
			Object: trainObj(reconcile.ObjectMergeSegment, projA, "segment-2"), Entry: trainObj(reconcile.ObjectTrainEntry, projA, "entry-2"),
			State: reconcile.SegmentPassed, CheckStartedAt: ptr(at(5)),
			Waits: []reconcile.WaitFact{
				{Target: reconcile.WaitTarget{Kind: reconcile.WaitTrainSegment, Object: trainObj(reconcile.ObjectMergeSegment, projA, "segment-1")}, Since: at(6)},
				{Target: reconcile.WaitTarget{Kind: reconcile.WaitOwnerUnit, Object: itemObject(projA, unit2)}},
			},
		},
		{
			Object: trainObj(reconcile.ObjectMergeSegment, projA, "segment-3"), Entry: trainObj(reconcile.ObjectTrainEntry, projA, "entry-3"),
			State: reconcile.SegmentAwaitingCheck,
			Waits: []reconcile.WaitFact{{Target: reconcile.WaitTarget{Kind: reconcile.WaitCheckCapacity}, Since: at(7)}},
		},
	}
	facts := r.facts()
	if !reflect.DeepEqual(facts.Segments, want) {
		t.Errorf("Segments =\n%+v\nwant\n%+v", facts.Segments, want)
	}
	wantHistory := []reconcile.ProjectHistory{{Project: projA, Build: []time.Duration{10 * time.Minute, 15 * time.Minute}, Check: []time.Duration{4 * time.Minute}}}
	if !reflect.DeepEqual(facts.History, wantHistory) {
		t.Errorf("History = %+v, want %+v", facts.History, wantHistory)
	}
	for _, c := range r.calls {
		if (c.method == "BuildDurations" || c.method == "CheckDurations") && c.tenant != "tenant-a" {
			t.Errorf("%s ran in tenant %q", c.method, c.tenant)
		}
	}
	var durationReads int
	for _, c := range r.fake.Calls() {
		if c.Method == "BuildDurations" || c.Method == "CheckDurations" {
			durationReads++
			if f := c.Args[0].(train.Filter); f.Project != projA || f.Target != "" || !f.Since.IsZero() || !f.Until.IsZero() {
				t.Errorf("%s read %+v, want the whole history of project %s", c.Method, f, projA)
			}
		}
	}
	if durationReads != 2 {
		t.Errorf("%d duration reads, want 2 (project %s has no segment)", durationReads, projB)
	}

	t.Run("unknown state", func(t *testing.T) {
		r := newTrainRig(t)
		r.confirm(projA, "alpha")
		r.views[projA] = train.TrainView{Branches: []train.BranchView{{Train: []train.SegmentView{segmentView(seg1, ent1, "sunk")}}}}
		r.refused("segment-1", "sunk")
	})
	t.Run("zero duration instant", func(t *testing.T) {
		r := newTrainRig(t)
		r.confirm(projA, "alpha")
		r.views[projA] = train.TrainView{Branches: []train.BranchView{{Train: []train.SegmentView{segmentView(seg1, ent1, train.SegmentChecking)}}}}
		r.builds[projA] = []train.BuildDuration{{Segment: seg2, End: at(3)}}
		r.refused("segment-2")
	})
}

// TestTrainHistoryOfEmptyTrain checks that the history of a project with a
// building entry and no segment is read, so that five past builds make its
// build limit the usual multiple and not the floor, and that none is read for
// a project with neither a building entry nor a checking segment.
func TestTrainHistoryOfEmptyTrain(t *testing.T) {
	r := newTrainRig(t)
	r.confirm(projA, "alpha")
	r.confirm(projB, "beta")
	r.entries[projA] = []train.EntryView{entryView(ent1, unit1, train.EntryBuilding, at(100))}
	for i := range 5 {
		r.builds[projA] = append(r.builds[projA], train.BuildDuration{Segment: seg1, Start: at(20 * i), End: at(20*i + 20)})
	}
	r.entries[projB] = []train.EntryView{entryView(ent2, unit2, train.EntryOnTrain, at(1))}
	r.views[projB] = train.TrainView{Branches: []train.BranchView{{Target: "main", Train: []train.SegmentView{segmentView(seg2, ent2, train.SegmentPassed)}}}}

	def := reconcile.Limits{SegmentBuild: reconcile.LimitSpec{Multiple: 3, Floor: 10 * time.Minute}}
	s := reconcile.Snapshot{Limits: reconcile.LimitSet{Default: def}, Train: r.facts()}
	if got := reconcile.ResolveLimits(s).For(projA).Resolved.SegmentBuild; got != time.Hour {
		t.Errorf("build limit of %s = %v, want 1h: three times the usual 20m", projA, got)
	}
	for _, c := range r.fake.Calls() {
		if f, ok := c.Args[0].(train.Filter); ok && (c.Method == "BuildDurations" || c.Method == "CheckDurations") && f.Project != projA {
			t.Errorf("%s read %+v, want no read for a project without a building entry or checking segment", c.Method, f)
		}
	}
}

// TestTrainBlockedActions checks the blocked actions of every project: the
// entry, or the segment or project when none, whether the action needs the
// platform or a sandbox and its step from the kind, the first failure, the
// classified last error, and the shared marker from the class; that a
// credential class names the first credential in name order; and that an
// unknown class, a credential class without a name and an action without an
// identifier fail the read.
func TestTrainBlockedActions(t *testing.T) {
	r := newTrainRig(t)
	r.confirm(projA, "alpha")
	r.confirm(projB, "beta")
	blocked := func(id string, kind train.ActionKind, class train.BlockedClass) train.BlockedAction {
		return train.BlockedAction{ID: id, Kind: kind, Entry: ent1, FirstFailedAt: at(1), Class: class, LastError: "failed: " + string(class)}
	}
	token := blocked("a-token", train.ActionPush, train.BlockedPlatformToken)
	limit := blocked("a-limit", train.ActionFetch, train.BlockedPlatformRateLimit)
	unreadable := blocked("a-unreadable", train.ActionStartCheck, train.BlockedPlatformUnreadable)
	backend := blocked("a-backend", train.ActionReplay, train.BlockedSandboxBackend)
	capacity := blocked("a-capacity", train.ActionFastForward, train.BlockedSandboxCapacity)
	capacity.Entry, capacity.Segment = "", seg2
	mount := blocked("a-mount", train.ActionResumeSandbox, train.BlockedProjectSandbox)
	mount.Directory = "/srv/alpha"
	credential := blocked("a-cred", train.ActionCheckCredentials, train.BlockedCredential)
	credential.Credentials = []string{"npm-token", "build-key"}
	other := blocked("a-other", train.ActionSweepRefs, train.BlockedOther)
	other.Entry = ""
	r.blocked[projA] = []train.BlockedAction{token, limit, unreadable, backend, capacity, mount, credential, other}
	r.blocked[projB] = []train.BlockedAction{blocked("b-1", train.ActionBasicCheck, train.BlockedOther)}

	key := func(k reconcile.CauseKey, err error) *reconcile.CauseKey {
		if err != nil {
			t.Fatal(err)
		}
		return &k
	}
	mark := func(k reconcile.CauseKey) *reconcile.CauseKey { return &k }
	entry := trainObj(reconcile.ObjectTrainEntry, projA, "entry-1")
	fact := func(id string, e reconcile.Object, platform, sandbox bool, step reconcile.BlockedStep, cause *reconcile.CauseKey, class string) reconcile.BlockedActionFact {
		return reconcile.BlockedActionFact{
			Entry: e, ID: id, NeedsPlatform: platform, NeedsSandbox: sandbox, Step: step, FirstFailureAt: at(1),
			LastError: "failed: " + class, Cause: cause,
		}
	}
	want := []reconcile.BlockedActionFact{
		fact("a-token", entry, true, true, reconcile.BlockedStepBuild, mark(reconcile.CausePlatformToken), "platform-token"),
		fact("a-limit", entry, true, true, reconcile.BlockedStepBuild, mark(reconcile.CausePlatformRateLimit), "platform-rate-limit"),
		fact("a-unreadable", entry, true, false, reconcile.BlockedStepOther, mark(reconcile.CausePlatformUnreadable), "platform-unreadable"),
		fact("a-backend", entry, false, true, reconcile.BlockedStepBuild, mark(reconcile.CauseSandboxBackend), "sandbox-backend"),
		fact("a-capacity", trainObj(reconcile.ObjectMergeSegment, projA, "segment-2"), true, false, reconcile.BlockedStepLand, mark(reconcile.CauseSandboxCapacity), "sandbox-capacity"),
		fact("a-mount", entry, false, true, reconcile.BlockedStepBuild, key(reconcile.ProjectSandboxKey(projA)), "project-sandbox"),
		fact("a-cred", entry, false, false, reconcile.BlockedStepBuild, key(reconcile.CredentialKey("build-key")), "credential"),
		fact("a-other", trainObj(reconcile.ObjectProject, projA, ""), false, true, reconcile.BlockedStepOther, nil, "other"),
		fact("b-1", trainObj(reconcile.ObjectTrainEntry, projB, "entry-1"), false, true, reconcile.BlockedStepBuild, nil, "other"),
	}
	if got := r.facts().Blocked; !reflect.DeepEqual(got, want) {
		t.Errorf("Blocked =\n%+v\nwant\n%+v", got, want)
	}

	bad := map[string]func(*train.BlockedAction){
		"class":      func(b *train.BlockedAction) { b.Class = "haunted" },
		"credential": func(b *train.BlockedAction) { b.Class, b.Credentials = train.BlockedCredential, nil },
		"action":     func(b *train.BlockedAction) { b.ID = "" },
	}
	for name, mutate := range bad {
		t.Run("refuses "+name, func(t *testing.T) {
			r := newTrainRig(t)
			r.confirm(projA, "alpha")
			b := blocked("a-bad", train.ActionPush, train.BlockedOther)
			mutate(&b)
			r.blocked[projA] = []train.BlockedAction{b}
			r.refused(string(projA))
		})
	}
}

// TestTrainBranchFaults checks that only the periods in which a target was
// broken become faults, each with its target branch, an open period with no
// end, and that a broken period without a target fails the read.
func TestTrainBranchFaults(t *testing.T) {
	r := newTrainRig(t)
	r.confirm(projA, "alpha")
	r.confirm(projB, "beta")
	r.periods[projA] = []train.UnavailablePeriod{
		{Project: projA, Target: "main", Reason: train.UnavailableBroken, Start: at(1), End: at(5)},
		{Project: projA, Target: "main", Reason: train.UnavailableFull, Start: at(2), End: at(3)},
		{Project: projA, Reason: train.UnavailablePaused, Start: at(2)},
		{Project: projA, Target: "release", Reason: train.UnavailableMissing, Start: at(2)},
		{Project: projA, Target: "release", Reason: train.UnavailableBroken, Start: at(6)},
	}
	r.periods[projB] = []train.UnavailablePeriod{{Project: projB, Target: "dev", Reason: train.UnavailableBroken, Start: at(7), End: at(8)}}
	want := []reconcile.BranchFaultFact{
		{Project: projA, Branch: "main", Start: at(1), End: ptr(at(5))},
		{Project: projA, Branch: "release", Start: at(6)},
		{Project: projB, Branch: "dev", Start: at(7), End: ptr(at(8))},
	}
	if got := r.facts().BranchFaults; !reflect.DeepEqual(got, want) {
		t.Errorf("BranchFaults = %+v, want %+v", got, want)
	}

	t.Run("broken without a branch", func(t *testing.T) {
		r := newTrainRig(t)
		r.confirm(projA, "alpha")
		r.periods[projA] = []train.UnavailablePeriod{{Project: projA, Reason: train.UnavailableBroken, Start: at(1)}}
		r.refused(string(projA))
	})
}

// TestTrainUnprocessed checks that the events of each confirmed project after
// its position list the entries they concern, each once, as entries and not
// as their units, that events of no entry list nothing, that a project
// missing from the positions reads from 0, that every page is read, and that
// a position above the event numbers and a page that does not advance fail
// the read.
func TestTrainUnprocessed(t *testing.T) {
	r := newTrainRig(t)
	r.confirm(projA, "alpha")
	r.confirm(projB, "beta")
	event := func(p ids.ProjectID, seq int64, e train.EntryID, unit ids.ItemID) train.Event {
		ev := train.Event{Project: p, Seq: seq, Kind: train.EventBoarded, At: at(int(seq))}
		if e != "" {
			ev.Entry = &train.EntryRef{ID: e, Unit: unit, Target: "main"}
		}
		return ev
	}
	r.events[projA] = []train.Event{
		event(projA, 1, ent1, unit1), event(projA, 2, ent2, unit2), event(projA, 3, "", ""),
		event(projA, 4, ent1, unit1), event(projA, 5, ent3, unit2),
	}
	r.events[projB] = []train.Event{event(projB, 1, ent1, unitB)}
	r.source.pageSize = 2

	got, err := r.source.Unprocessed(r.ctx, r.tx, reconcile.Positions{projA: 1})
	if err != nil {
		t.Fatalf("Unprocessed: %v", err)
	}
	want := []reconcile.Object{
		trainObj(reconcile.ObjectTrainEntry, projA, "entry-2"), trainObj(reconcile.ObjectTrainEntry, projA, "entry-1"),
		trainObj(reconcile.ObjectTrainEntry, projA, "entry-3"), trainObj(reconcile.ObjectTrainEntry, projB, "entry-1"),
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Unprocessed =\n%+v\nwant\n%+v", got, want)
	}
	var reads [][]any
	for _, c := range r.fake.Calls() {
		if c.Method == "ReadEvents" {
			reads = append(reads, c.Args)
		}
	}
	wantReads := [][]any{{projA, int64(1), 2}, {projA, int64(3), 2}, {projA, int64(5), 2}, {projB, int64(0), 2}}
	if !reflect.DeepEqual(reads, wantReads) {
		t.Errorf("ReadEvents reads = %v, want %v", reads, wantReads)
	}

	t.Run("position above the event numbers", func(t *testing.T) {
		r := newTrainRig(t)
		r.confirm(projA, "alpha")
		if _, err := r.source.Unprocessed(r.ctx, r.tx, reconcile.Positions{projA: 1 << 63}); err == nil || !strings.Contains(err.Error(), string(projA)) {
			t.Errorf("Unprocessed: %v, want an error naming %s", err, projA)
		}
	})
	t.Run("page not advancing", func(t *testing.T) {
		r := newTrainRig(t)
		r.confirm(projA, "alpha")
		r.source.pageSize = 1
		r.fake.ReadEventsFunc = func(context.Context, *gorm.DB, ids.ProjectID, int64, int) ([]train.Event, error) {
			return []train.Event{event(projA, 1, ent1, unit1)}, nil
		}
		if _, err := r.source.Unprocessed(r.ctx, r.tx, reconcile.Positions{projA: 1}); err == nil || !strings.Contains(err.Error(), string(projA)) {
			t.Errorf("Unprocessed: %v, want an error naming %s", err, projA)
		}
	})
}

// TestTrainUsesCallerTx checks that every query of the train and of the
// project lister runs in the caller's tx and tenant, and that the error of a
// failing query is returned unchanged.
func TestTrainUsesCallerTx(t *testing.T) {
	r := newTrainRig(t)
	r.confirm(projA, "alpha")
	e := entryView(ent1, unit1, train.EntryBuilding, at(1))
	r.entries[projA] = []train.EntryView{e}
	r.views[projA] = train.TrainView{Branches: []train.BranchView{{Train: []train.SegmentView{segmentView(seg1, ent1, train.SegmentChecking)}}}}
	r.events[projA] = []train.Event{{Project: projA, Seq: 1, Kind: train.EventBoarded, At: at(1), Entry: &train.EntryRef{ID: ent1}}}
	r.facts()
	if _, err := r.source.Unprocessed(r.ctx, r.tx, nil); err != nil {
		t.Fatalf("Unprocessed: %v", err)
	}

	methods := map[string]bool{}
	for _, c := range r.calls {
		methods[c.method] = true
		if c.tx != r.tx {
			t.Errorf("%s ran in tx %p, want the caller's %p", c.method, c.tx, r.tx)
		}
		if c.tenant != "tenant-a" {
			t.Errorf("%s ran in tenant %q, want tenant-a", c.method, c.tenant)
		}
	}
	for _, m := range []string{"RecentEntries", "TrainView", "BlockedActions", "UnavailablePeriods", "BuildDurations", "CheckDurations", "ReadEvents"} {
		if !methods[m] {
			t.Errorf("no %s call", m)
		}
	}
	for _, c := range r.ext.Calls() {
		if c.Tx != r.tx {
			t.Errorf("external %s ran in tx %p, want the caller's %p", c.Method, c.Tx, r.tx)
		}
	}

	boom := errors.New("train failed")
	for _, fail := range []string{"RecentEntries", "TrainView", "BlockedActions", "UnavailablePeriods", "BuildDurations", "CheckDurations"} {
		rr := newTrainRig(t)
		rr.confirm(projA, "alpha")
		rr.views[projA] = train.TrainView{Branches: []train.BranchView{{Train: []train.SegmentView{segmentView(seg1, ent1, train.SegmentChecking)}}}}
		switch fail {
		case "RecentEntries":
			rr.fake.RecentEntriesFunc = func(context.Context, *gorm.DB, ids.ProjectID, time.Time) ([]train.EntryView, error) { return nil, boom }
		case "TrainView":
			rr.fake.TrainViewFunc = func(context.Context, *gorm.DB, ids.ProjectID) (train.TrainView, error) {
				return train.TrainView{}, boom
			}
		case "BlockedActions":
			rr.fake.BlockedActionsFunc = func(context.Context, *gorm.DB, ids.ProjectID) ([]train.BlockedAction, error) { return nil, boom }
		case "UnavailablePeriods":
			rr.fake.UnavailablePeriodsFunc = func(context.Context, *gorm.DB, train.Filter) ([]train.UnavailablePeriod, error) { return nil, boom }
		case "BuildDurations":
			rr.fake.BuildDurationsFunc = func(context.Context, *gorm.DB, train.Filter) ([]train.BuildDuration, error) { return nil, boom }
		case "CheckDurations":
			rr.fake.CheckDurationsFunc = func(context.Context, *gorm.DB, train.Filter) ([]train.CheckDuration, error) { return nil, boom }
		}
		if _, err := rr.source.Facts(rr.ctx, rr.tx); !errors.Is(err, boom) {
			t.Errorf("Facts with %s failing: %v, want %v unchanged", fail, err, boom)
		}
	}
	r = newTrainRig(t)
	r.confirm(projA, "alpha")
	r.fake.ReadEventsFunc = func(context.Context, *gorm.DB, ids.ProjectID, int64, int) ([]train.Event, error) { return nil, boom }
	if _, err := r.source.Unprocessed(r.ctx, r.tx, nil); !errors.Is(err, boom) {
		t.Errorf("Unprocessed with ReadEvents failing: %v, want %v unchanged", err, boom)
	}
}

// TestTrainRefusesZeroInstants checks that a zero time where the fact needs
// one fails the read naming what it belongs to: an entry's state time, its
// hold time, a blocked action's first failure, a period's start and a
// duration's ends.
func TestTrainRefusesZeroInstants(t *testing.T) {
	cases := map[string]struct {
		set   func(*trainRig)
		names []string
	}{
		"state time": {func(r *trainRig) {
			r.entries[projA] = []train.EntryView{entryView(ent1, unit1, train.EntryQueued, time.Time{})}
		}, []string{"entry-1"}},
		"hold time": {func(r *trainRig) {
			e := entryView(ent1, unit1, train.EntryBuilding, at(1))
			e.Held = true
			r.entries[projA] = []train.EntryView{e}
		}, []string{"entry-1"}},
		"first failure": {func(r *trainRig) {
			r.blocked[projA] = []train.BlockedAction{{ID: "a-1", Kind: train.ActionPush, Entry: ent1, Class: train.BlockedOther}}
		}, []string{"a-1"}},
		"fault start": {func(r *trainRig) {
			r.periods[projA] = []train.UnavailablePeriod{{Project: projA, Target: "main", Reason: train.UnavailableBroken}}
		}, []string{"main"}},
		"check duration": {func(r *trainRig) {
			r.views[projA] = train.TrainView{Branches: []train.BranchView{{Train: []train.SegmentView{segmentView(seg1, ent1, train.SegmentChecking)}}}}
			r.checks[projA] = []train.CheckDuration{{Segment: seg3, Start: at(1)}}
		}, []string{"segment-3"}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			r := newTrainRig(t)
			r.confirm(projA, "alpha")
			c.set(r)
			r.refused(append(c.names, string(projA))...)
		})
	}
}
