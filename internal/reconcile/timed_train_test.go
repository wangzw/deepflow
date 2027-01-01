package reconcile

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func timedTrainAt(h, m int) time.Time { return time.Date(2026, 3, 2, h, m, 0, 0, time.UTC) }

func timedTrainPtr(t time.Time) *time.Time { return &t }

// timedTrainPeriod returns the period of excluded periods that each span 10:00 to
// 10:45, one per kind, scoped as the design scopes them.
func timedTrainPeriod(kind PeriodKind) Period {
	end := timedTrainAt(10, 45)
	p := Period{Kind: kind, Start: timedTrainAt(10, 0), End: &end}
	switch kind {
	case PeriodPlatformUnreadable, PeriodProjectPaused:
		p.Scope = Object{Project: "p", Kind: ObjectProject}
	case PeriodTargetBranchFault:
		p.Scope = Object{Project: "p", Kind: ObjectProject, ID: "main"}
	case PeriodHold:
		p.Scope = Object{Project: "p", Kind: ObjectItem, ID: "u1"}
	}
	return p
}

// timedTrainElapsed is an Elapsed that subtracts the overlap of the periods
// with [start, now], counting the periods in this test as disjoint.
type timedTrainElapsed struct {
	now     time.Time
	periods []Period
}

func (f timedTrainElapsed) Waited(start time.Time, ex Exclusion) time.Duration {
	d := f.now.Sub(start)
	for _, p := range f.periods {
		if !timedTrainMatch(p, ex) {
			continue
		}
		from, to := p.Start, *p.End
		if from.Before(start) {
			from = start
		}
		if to.After(f.now) {
			to = f.now
		}
		if to.After(from) {
			d -= to.Sub(from)
		}
	}
	return max(d, 0)
}

func (f timedTrainElapsed) SilentSince(last time.Time, _ Exclusion) time.Time { return last }

func timedTrainMatch(p Period, ex Exclusion) bool {
	matched := false
	for _, k := range ex.Kinds {
		matched = matched || k == p.Kind
	}
	if !matched {
		return false
	}
	s := p.Scope
	switch {
	case s == (Object{}):
		return true
	case s.Kind == ObjectProject && s.ID == "":
		return s.Project == ex.Project
	case s.Kind == ObjectProject:
		return s.Project == ex.Project && ex.Branch != "" && s.ID == ex.Branch
	case s.Kind == ObjectItem:
		return s.Project == ex.Project && ex.Item != "" && s.ID == string(ex.Item)
	}
	return false
}

func timedTrainSnapshot() Snapshot {
	half := ResolvedLimits{SegmentBuild: 30 * time.Minute, SegmentCheck: 30 * time.Minute, ActionBlocked: 30 * time.Minute}
	return Snapshot{
		Now:    timedTrainAt(11, 0),
		Limits: LimitSet{Default: Limits{Resolved: half}},
	}
}

func timedTrainEntry(id string) TrainEntryFact {
	return TrainEntryFact{
		Object: Object{Project: "p", Kind: ObjectTrainEntry, ID: id},
		Unit:   "u1", Branch: "main", State: EntryBuilding, Since: timedTrainAt(10, 0),
	}
}

func timedTrainRun(t *testing.T, s Snapshot, periods ...Period) TimedResult {
	t.Helper()
	res, err := timedJudgeTrain(s, timedTrainElapsed{now: s.Now, periods: periods})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func timedTrainKeys(as []Anomaly) []string {
	var out []string
	for _, a := range as {
		out = append(out, string(a.Key))
	}
	return out
}

func timedTrainWant(t *testing.T, res TimedResult, found, cand []string) {
	t.Helper()
	if got := strings.Join(timedTrainKeys(res.Found), ","); got != strings.Join(found, ",") {
		t.Errorf("Found = %q, want %q", got, strings.Join(found, ","))
	}
	if got := strings.Join(timedTrainKeys(res.Candidates), ","); got != strings.Join(cand, ",") {
		t.Errorf("Candidates = %q, want %q", got, strings.Join(cand, ","))
	}
	if len(res.Propose)+len(res.Clear) != 0 {
		t.Errorf("train rows proposed or cleared runs: %+v", res)
	}
}

func TestJudgeSegment(t *testing.T) {
	const build = "segment-build:e1"
	const check = "segment-check:s1"

	buildSnap := func(mut func(*TrainEntryFact)) Snapshot {
		s := timedTrainSnapshot()
		e := timedTrainEntry("e1")
		if mut != nil {
			mut(&e)
		}
		s.Train.Entries = []TrainEntryFact{e}
		return s
	}
	checkSnap := func(mut func(*SegmentFact)) Snapshot {
		s := timedTrainSnapshot()
		e := timedTrainEntry("e1")
		e.State = EntryOnTrain
		s.Train.Entries = []TrainEntryFact{e}
		sg := SegmentFact{
			Object: Object{Project: "p", Kind: ObjectMergeSegment, ID: "s1"},
			Entry:  Object{Project: "p", Kind: ObjectTrainEntry, ID: "e1"},
			State:  SegmentChecking, CheckStartedAt: timedTrainPtr(timedTrainAt(10, 0)),
		}
		if mut != nil {
			mut(&sg)
		}
		s.Train.Segments = []SegmentFact{sg}
		return s
	}

	buildCases := []struct {
		name   string
		mut    func(*TrainEntryFact)
		period PeriodKind
		found  bool
	}{
		{name: "over the limit", found: true},
		{name: "backend unreachable is not counted", period: PeriodSandboxBackendUnreachable},
		{name: "platform unreadable is not counted", period: PeriodPlatformUnreadable},
		{name: "target branch fault is not counted", period: PeriodTargetBranchFault},
		{
			name: "urgent keeps the branch fault time", period: PeriodTargetBranchFault, found: true,
			mut: func(e *TrainEntryFact) { e.Urgent = true },
		},
		{name: "project paused is not counted", period: PeriodProjectPaused},
		{name: "hold of the unit is not counted", period: PeriodHold},
		{name: "not building is not judged", mut: func(e *TrainEntryFact) { e.State = EntryQueued }},
		{name: "under the limit", mut: func(e *TrainEntryFact) { e.Since = timedTrainAt(10, 40) }},
	}
	for _, tc := range buildCases {
		t.Run("build/"+tc.name, func(t *testing.T) {
			var periods []Period
			if tc.period != 0 {
				periods = append(periods, timedTrainPeriod(tc.period))
			}
			res := timedTrainRun(t, buildSnap(tc.mut), periods...)
			var want []string
			if tc.found {
				want = []string{build}
			}
			timedTrainWant(t, res, want, nil)
		})
	}

	t.Run("build/the entry is carried with its waits", func(t *testing.T) {
		wait := WaitFact{Since: timedTrainAt(9, 0), Detail: "queue"}
		res := timedTrainRun(t, buildSnap(func(e *TrainEntryFact) { e.Waits = []WaitFact{wait} }))
		if len(res.Found) != 1 {
			t.Fatalf("Found = %d", len(res.Found))
		}
		a := res.Found[0]
		if a.Source != SourceReconcile || a.StopsDispatch || len(a.Affected) != 1 ||
			a.Affected[0].Object.ID != "e1" || !a.Affected[0].Since.Equal(timedTrainAt(10, 0)) ||
			len(a.Affected[0].Waiting) != 1 || a.Affected[0].Waiting[0].Detail != "queue" {
			t.Errorf("anomaly = %+v", a)
		}
	})

	t.Run("build/a blocked action moves the entry out of the build row", func(t *testing.T) {
		s := buildSnap(nil)
		s.Train.Blocked = []BlockedActionFact{{
			Entry: Object{Project: "p", Kind: ObjectTrainEntry, ID: "e1"}, ID: "a1",
			Step: BlockedStepBuild, FirstFailureAt: timedTrainAt(10, 50),
		}}
		timedTrainWant(t, timedTrainRun(t, s), nil, nil)
	})

	t.Run("build/a blocked action of an entry of another project does not move the entry", func(t *testing.T) {
		s := buildSnap(nil)
		s.Train.Blocked = []BlockedActionFact{{
			Entry: Object{Project: "q", Kind: ObjectTrainEntry, ID: "e1"}, ID: "a1",
			Step: BlockedStepOther, FirstFailureAt: timedTrainAt(10, 50),
		}}
		timedTrainWant(t, timedTrainRun(t, s), []string{build}, nil)
	})

	checkCases := []struct {
		name   string
		mut    func(*SegmentFact)
		period PeriodKind
		found  bool
	}{
		{name: "over the limit", found: true},
		{name: "platform unreadable is not counted", period: PeriodPlatformUnreadable},
		{name: "project paused is not counted", period: PeriodProjectPaused},
		{name: "hold of the entry's unit is not counted", period: PeriodHold},
		{name: "backend unreachable is still counted", period: PeriodSandboxBackendUnreachable, found: true},
		{name: "branch fault is still counted", period: PeriodTargetBranchFault, found: true},
		{name: "not checking is not judged", mut: func(sg *SegmentFact) { sg.State = SegmentAwaitingCheck }},
		{name: "not checking and not started is not judged", mut: func(sg *SegmentFact) {
			sg.State, sg.CheckStartedAt = SegmentAwaitingCheck, nil
		}},
		{name: "entry missing still judged", found: true, mut: func(sg *SegmentFact) { sg.Entry.ID = "gone" }},
	}
	for _, tc := range checkCases {
		t.Run("check/"+tc.name, func(t *testing.T) {
			var periods []Period
			if tc.period != 0 {
				periods = append(periods, timedTrainPeriod(tc.period))
			}
			res := timedTrainRun(t, checkSnap(tc.mut), periods...)
			var want []string
			if tc.found {
				want = []string{check}
			}
			timedTrainWant(t, res, want, nil)
		})
	}

	t.Run("check/checking without a start is an error", func(t *testing.T) {
		s := checkSnap(func(sg *SegmentFact) { sg.CheckStartedAt = nil })
		res, err := timedJudgeTrain(s, timedTrainElapsed{now: s.Now})
		if !errors.Is(err, ErrInvalidCauseKey) || !strings.Contains(err.Error(), "s1") ||
			!strings.Contains(err.Error(), "CheckStartedAt") || len(res.Found) != 0 {
			t.Errorf("res = %+v, err = %v; want an ErrInvalidCauseKey error naming s1 and CheckStartedAt", res, err)
		}
	})

	t.Run("check/the segment's entry is looked up with its project", func(t *testing.T) {
		s := checkSnap(nil)
		other := timedTrainEntry("e1")
		other.Object.Project, other.Unit, other.State = "q", "u9", EntryOnTrain
		s.Train.Entries = append(s.Train.Entries, other)
		// The hold of u1, the unit of p's entry e1, is not counted.
		timedTrainWant(t, timedTrainRun(t, s, timedTrainPeriod(PeriodHold)), nil, nil)
	})

	t.Run("check/entry missing keeps the hold time", func(t *testing.T) {
		// Without the entry the unit is unknown, so its hold cannot be subtracted.
		res := timedTrainRun(t, checkSnap(func(sg *SegmentFact) { sg.Entry.ID = "gone" }), timedTrainPeriod(PeriodHold))
		timedTrainWant(t, res, []string{check}, nil)
	})

	t.Run("a limit that is not resolved is an error", func(t *testing.T) {
		s := buildSnap(nil)
		s.Limits = LimitSet{}
		if _, err := timedJudgeTrain(s, timedTrainElapsed{now: s.Now}); err == nil || !strings.Contains(err.Error(), "SegmentBuild") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestJudgeTrainBlocked(t *testing.T) {
	ckey := func(t *testing.T, name string) *CauseKey {
		t.Helper()
		k, err := CredentialKey(name)
		if err != nil {
			t.Fatal(err)
		}
		return &k
	}
	plat := CausePlatformUnreadable
	const own = "action-blocked:a1"

	base := func(mut func(*BlockedActionFact)) BlockedActionFact {
		b := BlockedActionFact{
			Entry: Object{Project: "p", Kind: ObjectTrainEntry, ID: "e1"}, ID: "a1",
			Step: BlockedStepOther, FirstFailureAt: timedTrainAt(10, 0), LastError: "boom",
		}
		if mut != nil {
			mut(&b)
		}
		return b
	}
	snap := func(b BlockedActionFact, mut func(*Snapshot)) Snapshot {
		s := timedTrainSnapshot()
		s.Train.Entries = []TrainEntryFact{timedTrainEntry("e1")}
		s.Train.Blocked = []BlockedActionFact{b}
		if mut != nil {
			mut(&s)
		}
		return s
	}

	tests := []struct {
		name   string
		b      BlockedActionFact
		mut    func(*Snapshot)
		period PeriodKind
		found  []string
		cand   []string
	}{
		{name: "own key over the limit", b: base(nil), found: []string{own}},
		{name: "own key under the limit is nothing", b: base(func(b *BlockedActionFact) { b.FirstFailureAt = timedTrainAt(10, 40) })},
		{
			name: "shared cause over the limit", b: base(func(b *BlockedActionFact) { b.Cause = &plat }),
			found: []string{string(plat)},
		},
		{
			name: "shared cause under the limit is a candidate",
			b:    base(func(b *BlockedActionFact) { b.Cause = &plat; b.FirstFailureAt = timedTrainAt(10, 40) }),
			cand: []string{string(plat)},
		},
		{
			name: "dispatch-stopping cause over the limit is a candidate only",
			b: base(func(b *BlockedActionFact) {
				backend := CauseSandboxBackend
				b.Cause = &backend
			}),
			cand: []string{string(CauseSandboxBackend)},
		},
		{
			name: "platform need subtracts unreadable time",
			b:    base(func(b *BlockedActionFact) { b.NeedsPlatform = true }), period: PeriodPlatformUnreadable,
		},
		{
			name: "no platform need keeps unreadable time",
			b:    base(nil), period: PeriodPlatformUnreadable, found: []string{own},
		},
		{
			name: "sandbox need subtracts backend time",
			b:    base(func(b *BlockedActionFact) { b.NeedsSandbox = true }), period: PeriodSandboxBackendUnreachable,
		},
		{
			name: "no sandbox need keeps backend time",
			b:    base(nil), period: PeriodSandboxBackendUnreachable, found: []string{own},
		},
		{
			name: "build step subtracts branch fault",
			b:    base(func(b *BlockedActionFact) { b.Step = BlockedStepBuild }), period: PeriodTargetBranchFault,
		},
		{
			name: "land step subtracts branch fault",
			b:    base(func(b *BlockedActionFact) { b.Step = BlockedStepLand }), period: PeriodTargetBranchFault,
		},
		{
			name: "other step keeps branch fault",
			b:    base(nil), period: PeriodTargetBranchFault, found: []string{own},
		},
		{
			name: "urgent entry keeps branch fault",
			b:    base(func(b *BlockedActionFact) { b.Step = BlockedStepBuild }),
			mut:  func(s *Snapshot) { s.Train.Entries[0].Urgent = true }, period: PeriodTargetBranchFault, found: []string{own},
		},
		{name: "project paused is not counted", b: base(nil), period: PeriodProjectPaused},
		{name: "hold of the unit is not counted", b: base(nil), period: PeriodHold},
		{
			name: "credential with an unanswered pending item is nothing",
			b:    base(func(b *BlockedActionFact) { b.Cause = ckey(t, "token") }),
			mut: func(s *Snapshot) {
				s.Ledger.Pending = []PendingFact{{Project: "p", ID: "pd1", Unanswered: true, Credential: "token"}}
			},
		},
		{
			name: "credential with an answered pending item is found",
			b:    base(func(b *BlockedActionFact) { b.Cause = ckey(t, "token") }),
			mut: func(s *Snapshot) {
				s.Ledger.Pending = []PendingFact{{Project: "p", ID: "pd1", Credential: "token"}}
			},
			found: []string{"credential:token"},
		},
		{
			name: "credential with a pending item for another credential is found",
			b:    base(func(b *BlockedActionFact) { b.Cause = ckey(t, "token") }),
			mut: func(s *Snapshot) {
				s.Ledger.Pending = []PendingFact{{Project: "p", ID: "pd1", Unanswered: true, Credential: "other"}}
			},
			found: []string{"credential:token"},
		},
		{
			name: "credential with a pending item of another project is found",
			b:    base(func(b *BlockedActionFact) { b.Cause = ckey(t, "token") }),
			mut: func(s *Snapshot) {
				s.Ledger.Pending = []PendingFact{{Project: "q", ID: "pd1", Unanswered: true, Credential: "token"}}
			},
			found: []string{"credential:token"},
		},
		{
			name: "credential with a pending item naming only the unit is found",
			b:    base(func(b *BlockedActionFact) { b.Cause = ckey(t, "token") }),
			mut: func(s *Snapshot) {
				s.Ledger.Pending = []PendingFact{{Project: "p", ID: "pd1", Unanswered: true, Items: []ids.ItemID{"u1"}}}
			},
			found: []string{"credential:token"},
		},
		{
			name: "credential of a missing entry with an unanswered pending item is nothing",
			b:    base(func(b *BlockedActionFact) { b.Cause = ckey(t, "token"); b.Entry.ID = "gone" }),
			mut: func(s *Snapshot) {
				s.Train.Entries = nil
				s.Ledger.Pending = []PendingFact{{Project: "p", ID: "pd1", Unanswered: true, Credential: "token"}}
			},
		},
		{
			name: "credential without pending item is found",
			b:    base(func(b *BlockedActionFact) { b.Cause = ckey(t, "token") }), found: []string{"credential:token"},
		},
		{
			name:   "missing entry is judged without entry exclusions",
			b:      base(func(b *BlockedActionFact) { b.Entry.ID = "gone"; b.Step = BlockedStepBuild }),
			period: PeriodTargetBranchFault, found: []string{own},
		},
		{
			name: "missing entry keeps the hold time",
			b:    base(func(b *BlockedActionFact) { b.Entry.ID = "gone" }), period: PeriodHold, found: []string{own},
		},
		{
			name: "missing entry still subtracts a paused project",
			b:    base(func(b *BlockedActionFact) { b.Entry.ID = "gone" }), period: PeriodProjectPaused,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var periods []Period
			if tc.period != 0 {
				periods = append(periods, timedTrainPeriod(tc.period))
			}
			res := timedTrainRun(t, snap(tc.b, tc.mut), periods...)
			timedTrainWant(t, res, tc.found, tc.cand)
		})
	}

	t.Run("the affected entry carries its waits and the last error", func(t *testing.T) {
		wait := WaitFact{Since: timedTrainAt(9, 0), Detail: "queue"}
		res := timedTrainRun(t, snap(base(nil), func(s *Snapshot) { s.Train.Entries[0].Waits = []WaitFact{wait} }))
		if len(res.Found) != 1 {
			t.Fatalf("Found = %d", len(res.Found))
		}
		a := res.Found[0].Affected[0]
		if a.LastError != "boom" || a.Object.ID != "e1" || !a.Since.Equal(timedTrainAt(10, 0)) || len(a.Waiting) != 1 {
			t.Errorf("affected = %+v", a)
		}
	})

	t.Run("the action's entry is looked up with its project", func(t *testing.T) {
		b := base(func(b *BlockedActionFact) { b.Step = BlockedStepBuild })
		s := snap(b, func(s *Snapshot) {
			other := timedTrainEntry("e1")
			other.Object.Project, other.Urgent, other.State = "q", true, EntryOnTrain
			s.Train.Entries = append(s.Train.Entries, other)
		})
		// p's entry e1 is not urgent, so the branch fault is not counted.
		timedTrainWant(t, timedTrainRun(t, s, timedTrainPeriod(PeriodTargetBranchFault)), nil, nil)
	})

	t.Run("an empty action id is an error", func(t *testing.T) {
		s := snap(base(func(b *BlockedActionFact) { b.ID = "" }), nil)
		if _, err := timedJudgeTrain(s, timedTrainElapsed{now: s.Now}); err == nil {
			t.Error("want an error")
		}
	})
}
