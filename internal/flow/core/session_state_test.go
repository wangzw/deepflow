package core_test

import (
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	ssProject ids.ProjectID = "0190a0b2-0000-7000-8000-000000000b01"
	ssUnit    ids.ItemID    = "0190a0b2-0000-7000-8000-000000000b02"
	ssOther   ids.ItemID    = "0190a0b2-0000-7000-8000-000000000b03"
	ssS1      ids.SessionID = "0190a0b2-0000-7000-8000-000000000b11"
	ssS2      ids.SessionID = "0190a0b2-0000-7000-8000-000000000b12"
	ssS3      ids.SessionID = "0190a0b2-0000-7000-8000-000000000b13"
	ssR1      ids.RunID     = "0190a0b2-0000-7000-8000-000000000b21"
	ssR2      ids.RunID     = "0190a0b2-0000-7000-8000-000000000b22"
	ssR3      ids.RunID     = "0190a0b2-0000-7000-8000-000000000b23"
	ssR4      ids.RunID     = "0190a0b2-0000-7000-8000-000000000b24"
)

var (
	ssNow     = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	ssUnitRef = core.ObjectRef{Kind: core.ObjectUnit, ID: string(ssUnit)}
	ssOthRef  = core.ObjectRef{Kind: core.ObjectUnit, ID: string(ssOther)}
)

func startedAt(d time.Duration) func(*core.RunView) {
	return func(r *core.RunView) { r.StartedAt = ssNow.Add(d) }
}

func ended(r *core.RunView) { r.Ended = true }

// TestSessionOf checks that the newest session of the role on the object is
// the one whose newest run began last, a run lost before confirming its
// start included, that ended sessions, other roles and other objects are
// skipped, that a session without a run is the oldest and among those the
// one created last wins, and that ties go to the greater identifier.
func TestSessionOf(t *testing.T) {
	endSession := func(v *core.SessionView) { v.Ended = true }
	snap := func(opts ...coretest.Option) *core.Snapshot {
		return coretest.NewSnapshot(ssProject, ssNow, opts...)
	}
	eng := port.SessionKindEngineer
	lostUnconfirmed := func(r *core.RunView) {
		r.Ended, r.Outcome = true, &port.Outcome{Kind: port.OutcomeLost, NeverConfirmedStarted: true}
	}
	latest := func(session ids.SessionID, run ids.RunID) coretest.Option {
		return func(s *core.Snapshot) { s.Sessions[session].Latest = run }
	}
	for _, tc := range []struct {
		name string
		s    *core.Snapshot
		role port.SessionKind
		want ids.SessionID
	}{
		{"none", snap(), eng, ""},
		{"newest latest run wins", snap(
			coretest.WithSession(ssS1, eng, ssUnitRef), coretest.WithSessionRun(ssS1, ssR1, startedAt(time.Hour)),
			coretest.WithSession(ssS2, eng, ssUnitRef), coretest.WithSessionRun(ssS2, ssR2, startedAt(2*time.Hour)),
		), eng, ssS2},
		{"ended skipped", snap(
			coretest.WithSession(ssS1, eng, ssUnitRef), coretest.WithSessionRun(ssS1, ssR1, startedAt(time.Hour)),
			coretest.WithSession(ssS2, eng, ssUnitRef, endSession), coretest.WithSessionRun(ssS2, ssR2, startedAt(2*time.Hour)),
		), eng, ssS1},
		{"other role and object", snap(
			coretest.WithSession(ssS1, port.SessionKindReviewer, ssUnitRef),
			coretest.WithSession(ssS2, eng, ssOthRef),
		), eng, ""},
		{"a run lost before confirming its start counts", snap(
			coretest.WithSession(ssS1, eng, ssUnitRef), coretest.WithSessionRun(ssS1, ssR1, startedAt(time.Hour), ended),
			coretest.WithSession(ssS2, eng, ssUnitRef), coretest.WithSessionRun(ssS2, ssR2, startedAt(2*time.Hour), lostUnconfirmed),
			latest(ssS2, ""),
		), eng, ssS2},
		{"the newest run begun, not the latest confirmed", snap(
			coretest.WithSession(ssS1, eng, ssUnitRef), coretest.WithSessionRun(ssS1, ssR1, startedAt(time.Hour)),
			coretest.WithSession(ssS2, eng, ssUnitRef), coretest.WithSessionRun(ssS2, ssR2, ended),
			coretest.WithSessionRun(ssS2, ssR3, startedAt(2*time.Hour), lostUnconfirmed), latest(ssS2, ssR2),
		), eng, ssS2},
		{"a session without a run is oldest", snap(
			coretest.WithSession(ssS3, eng, ssUnitRef),
			coretest.WithSession(ssS1, eng, ssUnitRef), coretest.WithSessionRun(ssS1, ssR1, startedAt(-time.Hour)),
		), eng, ssS1},
		{"only sessions without a run: the one created last", snap(
			coretest.WithSession(ssS1, eng, ssUnitRef), coretest.WithSession(ssS2, eng, ssUnitRef),
		), eng, ssS2},
		{"tie on start: greater id", snap(
			coretest.WithSession(ssS2, eng, ssUnitRef), coretest.WithSessionRun(ssS2, ssR2),
			coretest.WithSession(ssS1, eng, ssUnitRef), coretest.WithSessionRun(ssS1, ssR1),
		), eng, ssS2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id, v, ok := tc.s.SessionOf(ssUnitRef, tc.role)
			if id != tc.want || ok != (tc.want != "") || (v != nil) != ok {
				t.Fatalf("SessionOf = %q, %v, %v; want %q", id, v, ok, tc.want)
			}
			if ok && v != tc.s.Sessions[id] {
				t.Errorf("view is not the snapshot's")
			}
		})
	}
}

// TestRunsOf checks that only runs not ended of the object's sessions are
// returned, whatever the role, ordered by start and then identifier.
func TestRunsOf(t *testing.T) {
	eng := port.SessionKindEngineer
	s := coretest.NewSnapshot(ssProject, ssNow,
		coretest.WithSession(ssS1, eng, ssUnitRef),
		coretest.WithSessionRun(ssS1, ssR2, startedAt(time.Hour)),
		coretest.WithSessionRun(ssS1, ssR1, ended),
		coretest.WithSession(ssS2, port.SessionKindReviewer, ssUnitRef),
		coretest.WithSessionRun(ssS2, ssR4, startedAt(time.Hour)),
		coretest.WithSessionRun(ssS2, ssR3, startedAt(-time.Hour)),
		coretest.WithSession(ssS3, eng, ssOthRef),
		coretest.WithSessionRun(ssS3, "0190a0b2-0000-7000-8000-000000000b25"),
	)
	var got []ids.RunID
	for _, r := range s.RunsOf(ssUnitRef) {
		got = append(got, r.ID)
	}
	if want := []ids.RunID{ssR3, ssR2, ssR4}; !slices.Equal(got, want) {
		t.Errorf("RunsOf = %v, want %v", got, want)
	}
	if got := s.RunsOf(core.ObjectRef{Kind: core.ObjectTask, ID: string(ssUnit)}); len(got) != 0 {
		t.Errorf("runs of an object without sessions: %v", got)
	}
}

// TestCountInvalidRuns checks the count of runs without a valid result, from
// the newest run ended after since backwards, one case per outcome.
func TestCountInvalidRuns(t *testing.T) {
	at := func(i int) time.Time { return ssNow.Add(time.Duration(i) * time.Hour) }
	run := func(i int, k port.OutcomeKind, edit ...func(*port.Outcome)) port.RunInfo {
		o := &port.Outcome{Kind: k}
		for _, e := range edit {
			e(o)
		}
		return port.RunInfo{
			ID:        ids.RunID("0190a0b2-0000-7000-8000-0000000000" + string(rune('0'+i/10)) + string(rune('0'+i%10))),
			StartedAt: at(i).Add(-time.Minute), EndedAt: at(i), Outcome: o,
		}
	}
	never := func(o *port.Outcome) { o.NeverConfirmedStarted = true }
	withResult := func(o *port.Outcome) { o.Result = &port.Result{Kind: "engineer.submit"} }
	bad := port.OutcomeInvalidResult
	for _, tc := range []struct {
		name        string
		runs        []port.RunInfo
		since       time.Time
		unconcluded map[ids.RunID]bool
		want        int
	}{
		{"none", nil, time.Time{}, nil, 0},
		{"no result and invalid result count", []port.RunInfo{run(1, port.OutcomeNoResult), run(2, bad)}, time.Time{}, nil, 2},
		{"lost counts", []port.RunInfo{run(1, port.OutcomeLost), run(2, bad)}, time.Time{}, nil, 2},
		{"lost never confirmed does not count", []port.RunInfo{run(1, port.OutcomeLost, never), run(2, bad)}, time.Time{}, nil, 1},
		{"server error neither counts nor ends", []port.RunInfo{run(1, bad), run(2, port.OutcomeServerError), run(3, bad)}, time.Time{}, nil, 2},
		{"stopped neither counts nor ends", []port.RunInfo{run(1, bad), run(2, port.OutcomeStopped), run(3, bad)}, time.Time{}, nil, 2},
		{"stopped with a valid result ends", []port.RunInfo{run(1, bad), run(2, port.OutcomeStopped, withResult), run(3, bad)}, time.Time{}, nil, 1},
		{"login expired neither counts nor ends", []port.RunInfo{run(1, bad), run(2, port.OutcomeLoginExpired), run(3, bad)}, time.Time{}, nil, 2},
		{"rate limited neither counts nor ends", []port.RunInfo{run(1, bad), run(2, port.OutcomeRateLimited), run(3, bad)}, time.Time{}, nil, 2},
		{"not started neither counts nor ends", []port.RunInfo{run(1, bad), run(2, port.OutcomeNotStarted), run(3, bad)}, time.Time{}, nil, 2},
		{"valid result ends", []port.RunInfo{run(1, bad), run(2, port.OutcomeValidResult), run(3, bad), run(4, bad)}, time.Time{}, nil, 2},
		{
			"unconcluded valid result counts and the count goes on",
			[]port.RunInfo{run(1, bad), run(2, port.OutcomeValidResult), run(3, bad)},
			time.Time{},
			map[ids.RunID]bool{run(2, bad).ID: true},
			3,
		},
		{"input order does not matter", []port.RunInfo{run(4, bad), run(2, port.OutcomeValidResult), run(3, bad), run(1, bad)}, time.Time{}, nil, 2},
		{"since cuts earlier runs", []port.RunInfo{run(1, bad), run(2, bad), run(3, bad)}, at(1), nil, 2},
		{"a run ended at since is cut", []port.RunInfo{run(1, bad)}, at(1), nil, 0},
		{"runs not ended are skipped", []port.RunInfo{run(1, bad), {ID: "running", StartedAt: at(5)}}, time.Time{}, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := core.CountInvalidRuns(tc.runs, tc.since, tc.unconcluded); got != tc.want {
				t.Errorf("CountInvalidRuns = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestSessionAtLimit checks that the limit is reached only by an open
// no-valid-result stall about the object whose session is a session of the
// role on it.
func TestSessionAtLimit(t *testing.T) {
	eng := port.SessionKindEngineer
	stall := func(k flow.StallKind, o core.ObjectRef, run ids.RunID) coretest.Option {
		return coretest.WithStall(core.StallView{Kind: k, Object: o, Run: run, Since: ssNow})
	}
	base := func(opts ...coretest.Option) *core.Snapshot {
		return coretest.NewSnapshot(ssProject, ssNow, append([]coretest.Option{
			coretest.WithSession(ssS1, eng, ssUnitRef), coretest.WithSessionRun(ssS1, ssR1, ended),
		}, opts...)...)
	}
	for _, tc := range []struct {
		name string
		s    *core.Snapshot
		o    core.ObjectRef
		role port.SessionKind
		want bool
	}{
		{"no stall", base(), ssUnitRef, eng, false},
		{"at the limit", base(stall(flow.StallNoValidResult, ssUnitRef, ssR1)), ssUnitRef, eng, true},
		{"other stall kind", base(stall(flow.StallRetryLimit, ssUnitRef, ssR1)), ssUnitRef, eng, false},
		{"other role", base(stall(flow.StallNoValidResult, ssUnitRef, ssR1)), ssUnitRef, port.SessionKindReviewer, false},
		{"other object", base(stall(flow.StallNoValidResult, ssOthRef, ssR1)), ssUnitRef, eng, false},
		{"session of another object", base(stall(flow.StallNoValidResult, ssOthRef, ssR1)), ssOthRef, eng, false},
		{"stall without a run", base(stall(flow.StallNoValidResult, ssUnitRef, "")), ssUnitRef, eng, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := core.SessionAtLimit(tc.s, tc.o, tc.role); got != tc.want {
				t.Errorf("SessionAtLimit = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestRunStallsCleared checks that exactly the run-silent and run-not-stopping
// records of the run are cleared, and that the writes make a valid plan.
func TestRunStallsCleared(t *testing.T) {
	got := core.RunStallsCleared(ssUnitRef, ssR1)
	want := []core.FlowWrite{
		core.StallWrite{Kind: flow.StallRunSilent, Object: ssUnitRef, Run: ssR1, Cleared: true},
		core.StallWrite{Kind: flow.StallRunNotStopping, Object: ssUnitRef, Run: ssR1, Cleared: true},
	}
	if len(got) != len(want) {
		t.Fatalf("%d writes, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i].(core.StallWrite).Kind != want[i].(core.StallWrite).Kind || got[i].(core.StallWrite).Run != ssR1 ||
			got[i].(core.StallWrite).Object != ssUnitRef || !got[i].(core.StallWrite).Cleared {
			t.Errorf("write %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	p := core.Plan{Row: "design-flow#错误与失败语义|运行结束", Verdict: core.VerdictApply, Flow: got}
	if err := p.Validate(); err != nil {
		t.Errorf("Plan.Validate: %v", err)
	}
}
