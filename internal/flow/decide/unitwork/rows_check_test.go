package unitwork_test

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// earlier gives the unit a submission that is no longer valid, as after a
// return of the review.
func earlier(id ids.SubmissionID, tip port.Commit, registered time.Duration) coretest.UnitEdit {
	return func(u *core.UnitView) {
		submitted(id, tip, registered)(u)
		u.Ledger.ValidSubmission = ""
		u.Ledger.Submissions[len(u.Ledger.Submissions)-1].PlanVersion = 1
	}
}

func submitRun(result kinds.Result) core.Input {
	return coretest.Run(project, now, "run-1", "engineer", "", result)
}

// handedSession adds unitA's engineer session of submitRun, whose latest
// recorded start handed it plan version v.
func handedSession(v int) coretest.Option {
	return coretest.WithSession("engineer", port.SessionKindEngineer, unitRef(unitA), func(s *core.SessionView) { s.PlanVersion = v })
}

func submitResult() kinds.Result {
	return &kinds.EngineerSubmit{Envelope: kinds.Envelope{Kind: kinds.KindEngineerSubmit}}
}

func reportResult() kinds.Result {
	return &kinds.EngineerReport{Envelope: kinds.Envelope{Kind: kinds.KindEngineerReport}}
}

// startUnfinished gives unitA an unfinished start of its engineer.
func startUnfinished(u *core.UnitView) {
	u.Flow.Advancing = &core.ActionRef{Kind: core.ActionStartEngineer, Key: "start-engineer/a", Object: unitRef(unitA)}
}

// newPlan makes plan version 2 current, with handed the version the engine
// record says the engineer received.
func newPlan(handed int) coretest.UnitEdit {
	return func(u *core.UnitView) {
		u.Ledger.Current = 2
		u.Ledger.Versions = append(u.Ledger.Versions, port.PlanVersion{Version: 2, State: port.PlanVersionStateCurrent})
		u.Flow.Engine.HandedPlanVersion = handed
	}
}

func TestSubmitOrReportRow(t *testing.T) {
	engineRecord := func(p core.Plan) []core.EngineRecordWrite { return flowWrites[core.EngineRecordWrite](p.Flow) }
	clearsStalls := func(t *testing.T, p core.Plan) {
		t.Helper()
		want := []core.StallWrite{
			{Kind: flow.StallRunSilent, Object: unitRef(unitA), Run: "run-1", Cleared: true},
			{Kind: flow.StallRunNotStopping, Object: unitRef(unitA), Run: "run-1", Cleared: true},
		}
		if got := flowWrites[core.StallWrite](p.Flow); !reflect.DeepEqual(got, want) {
			t.Errorf("stall writes %+v, want the run's stalls cleared %+v", got, want)
		}
	}
	t.Run("a submission is pending", func(t *testing.T) {
		p := registerOf(t, branchSnap(handedSession(1), implementing()), submitRun(submitResult()), inSubmitOrReport, unitA)
		w := engineRecord(p)
		want := &core.PendingReturn{Kind: kinds.KindEngineerSubmit, Run: "run-1", At: now}
		if len(w) != 1 || !reflect.DeepEqual(w[0].Record.PendingReturn, want) || w[0].Unit != unitA {
			t.Fatalf("engine record writes %+v, want pending return %+v", w, want)
		}
		clearsStalls(t, p)
	})
	t.Run("a report is pending", func(t *testing.T) {
		p := registerOf(t, branchSnap(handedSession(1), implementing()), submitRun(reportResult()), inSubmitOrReport, unitA)
		if w := engineRecord(p); len(w) != 1 || w[0].Record.PendingReturn == nil || w[0].Record.PendingReturn.Kind != kinds.KindEngineerReport {
			t.Errorf("engine record writes %+v", w)
		}
		clearsStalls(t, p)
	})
	t.Run("not adopted while a question waits", func(t *testing.T) {
		p := registerOf(t, branchSnap(handedSession(1), implementing(question(false))), submitRun(submitResult()), inSubmitOrReport, unitA)
		if w := engineRecord(p); len(w) != 0 || p.Verdict != core.VerdictApply {
			t.Errorf("plan %+v, want no pending return", p)
		}
		clearsStalls(t, p)
	})
	t.Run("adopted before the result of the start that began the run", func(t *testing.T) {
		// The run's outcome is processed first: the start is unfinished and
		// the engine record has no handed version yet, but the start's
		// recorded result gave the session the current version.
		starting := func(u *core.UnitView) {
			u.Flow.Engine.HandedPlanVersion = 0
			startUnfinished(u)
		}
		p := registerOf(t, branchSnap(handedSession(1), implementing(starting)), submitRun(submitResult()), inSubmitOrReport, unitA)
		w := engineRecord(p)
		if len(w) != 1 || w[0].Record.PendingReturn == nil || w[0].Record.PendingReturn.Run != "run-1" {
			t.Fatalf("engine record writes %+v, want the submission pending", w)
		}
		if w[0].Record.HandedPlanVersion != 0 {
			t.Errorf("handed version %d, want it left to the start's result", w[0].Record.HandedPlanVersion)
		}
		clearsStalls(t, p)
	})
	// While the start that began the run is unfinished, the session's
	// version is none or an earlier start's: the return is kept for the
	// check row, which reads the version once the start's result is
	// processed.
	for _, c := range []struct {
		name  string
		opts  []coretest.Option
		edits []coretest.UnitEdit
	}{
		{
			"kept before the first start's version is known",
			[]coretest.Option{handedSession(0)},
			[]coretest.UnitEdit{engine(func(e *core.EngineRecord) { e.HandedPlanVersion = 0 }), startUnfinished},
		},
		{
			"kept while a resume with a new plan is unfinished",
			[]coretest.Option{handedSession(1)},
			[]coretest.UnitEdit{newPlan(1), startUnfinished},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := registerOf(t, branchSnap(append(c.opts, implementing(c.edits...))...), submitRun(submitResult()), inSubmitOrReport, unitA)
			if w := engineRecord(p); len(w) != 1 || w[0].Record.PendingReturn == nil || w[0].Record.PendingReturn.Run != "run-1" {
				t.Fatalf("engine record writes %+v, want the submission pending", w)
			}
			clearsStalls(t, p)
		})
	}
	t.Run("not adopted from a session handed an earlier version", func(t *testing.T) {
		p := registerOf(t, branchSnap(handedSession(1), implementing(newPlan(2))), submitRun(submitResult()), inSubmitOrReport, unitA)
		if w := engineRecord(p); len(w) != 0 || p.Verdict != core.VerdictApply {
			t.Errorf("plan %+v, want no pending return", p)
		}
		clearsStalls(t, p)
	})
	t.Run("another result", func(t *testing.T) {
		in := submitRun(&kinds.EngineerWait{Envelope: kinds.Envelope{Kind: kinds.KindEngineerWait}})
		if w := engineRecord(registerOf(t, branchSnap(implementing()), in, inSubmitOrReport, unitA)); len(w) != 0 {
			t.Errorf("engine record writes %+v", w)
		}
	})
}

func TestCheckRow(t *testing.T) {
	worktree := coretest.WithWorktree(core.WorktreeRecord{Needed: true, ChangesCode: true, Ready: true, StartCommit: tipA, Path: "wt", Branch: "unit/x"})
	policy := coretest.WithProjectView(func(p *core.ProjectView) { p.Policy.StepTimeout = time.Minute })
	args := func(t *testing.T, n core.Next) core.CheckSubmissionArgs {
		t.Helper()
		if n.Action == nil || n.Action.Kind != core.ActionCheckSubmission || n.Action.Object != unitRef(unitA) {
			t.Fatalf("next = %+v, want a check", n)
		}
		var a core.CheckSubmissionArgs
		if err := json.Unmarshal(n.Action.Payload, &a); err != nil {
			t.Fatal(err)
		}
		return a
	}
	t.Run("a returned submission", func(t *testing.T) {
		ret := engine(func(e *core.EngineRecord) {
			e.PendingReturn = &core.PendingReturn{Kind: kinds.KindEngineerSubmit, Run: "run-1", At: now}
		})
		s := branchSnap(policy, implementing(worktree, ret, earlier("s0", tipB, -time.Hour)))
		n, _ := nextOf(t, true, s, unitA)
		want := core.CheckSubmissionArgs{
			Kind: kinds.KindEngineerSubmit, Run: "run-1", StartCommit: tipA, Path: "wt", Branch: "unit/x", PlanVersion: 1,
			Commits: true, Since: now.Add(-time.Hour), ExportDir: ".workflow/units/" + string(unitA), Timeout: time.Minute,
		}
		if got := args(t, n); !reflect.DeepEqual(got, want) {
			t.Errorf("args %+v, want %+v", got, want)
		}
		if n.Action.Key != s.NextAdvanceKey(core.ActionCheckSubmission, unitRef(unitA)) {
			t.Errorf("key %q", n.Action.Key)
		}
	})
	t.Run("a returned report since the start", func(t *testing.T) {
		ret := engine(func(e *core.EngineRecord) {
			e.PendingReturn = &core.PendingReturn{Kind: kinds.KindEngineerReport, Run: "run-2", At: now}
		})
		s := branchSnap(implementing(ret, func(u *core.UnitView) { u.Ledger.StatusSince = now.Add(-2 * time.Hour) }))
		a := args(t, firstNext(t, s))
		if a.Commits || a.Kind != kinds.KindEngineerReport || !a.Since.Equal(now.Add(-2*time.Hour)) || a.Path != "" {
			t.Errorf("args %+v", a)
		}
	})
	t.Run("the engine's own check", func(t *testing.T) {
		chk := engine(func(e *core.EngineRecord) { e.EngineCheck = &core.EngineCheck{Submission: "s0", At: now} })
		a := args(t, firstNext(t, branchSnap(implementing(worktree, chk, earlier("s0", tipB, -time.Hour)))))
		if a.Submission != "s0" || a.Tip != tipB || a.Kind != "" || a.Run != "" || !a.Commits {
			t.Errorf("args %+v", a)
		}
	})
	t.Run("nothing to check", func(t *testing.T) {
		if n, ok := nextOf(t, true, branchSnap(engineerSession, implementing()), unitA); ok && n.Action != nil {
			t.Errorf("next = %+v", n)
		}
	})
	pending := engine(func(e *core.EngineRecord) {
		e.PendingReturn = &core.PendingReturn{Kind: kinds.KindEngineerSubmit, Run: "run-1", At: now}
	})
	t.Run("not before the start that began the returning run has finished", func(t *testing.T) {
		n, ok := nextOf(t, true, branchSnap(handedSession(0), implementing(pending, startUnfinished)), unitA)
		if ok && (n.Action != nil && n.Action.Kind == core.ActionCheckSubmission || len(flowWrites[core.EngineRecordWrite](n.Flow)) > 0) {
			t.Errorf("next = %+v, want the return left until the start's result is processed", n)
		}
	})
	ended := func(r *core.RunView) { r.Ended = true }
	for _, c := range []struct {
		name string
		opts []coretest.Option
	}{
		{"a return of a session handed an earlier version is dropped", []coretest.Option{
			handedSession(1), coretest.WithSessionRun("engineer", "run-1", ended),
		}},
		{"a return whose run is not held is judged by the unit's session", []coretest.Option{handedSession(1)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			n, ok := nextOf(t, true, branchSnap(append(c.opts, implementing(pending, newPlan(2)))...), unitA)
			w := flowWrites[core.EngineRecordWrite](n.Flow)
			if !ok || n.Action != nil || n.Wait != "" || len(w) != 1 || w[0].Record.PendingReturn != nil || w[0].Record.HandedPlanVersion != 2 {
				t.Errorf("next = %+v, want only the pending return dropped", n)
			}
		})
	}
}

func firstNext(t *testing.T, s *core.Snapshot) core.Next {
	t.Helper()
	n, _ := nextOf(t, true, s, unitA)
	return n
}

func checkOutcome(t *testing.T, d core.SubmissionChecked, status core.ActionStatus) core.Input {
	t.Helper()
	raw, err := json.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	ref := core.ActionRef{Kind: core.ActionCheckSubmission, Key: "check-key", Object: unitRef(unitA)}
	return coretest.ActionResult(project, now, ref, core.ActionOutcome{Status: status, Data: raw})
}

func passing(commits bool) core.SubmissionChecked {
	d := core.SubmissionChecked{
		Passed: true, PlanVersion: 1, Kind: kinds.KindEngineerReport, Run: "run-1",
		Report:   &port.Artifact{Path: "r.md", Digest: "d1"},
		Evidence: &port.Artifact{Path: "e.md", Digest: "d2"},
		Export:   &port.Artifact{Path: "x", Digest: "d3"},
		Size:     &port.ChangeSize{Files: 2, CodeAdded: 10, CodeDeleted: 5},
	}
	if commits {
		d.Kind, d.Report = kinds.KindEngineerSubmit, nil
		d.Commits = &port.CommitRange{Base: tipA, Tip: tipB}
	}
	return d
}

func withPending(kind kinds.Name) coretest.UnitEdit {
	return engine(func(e *core.EngineRecord) {
		e.PendingReturn = &core.PendingReturn{Kind: kind, Run: "run-1", At: now}
		e.CheckFailures = []core.CheckFailure{{At: now.Add(-time.Hour), Reason: "old"}}
	})
}

func ledgerOf[T port.LedgerWrite](p core.Plan) []T {
	var out []T
	for _, w := range p.Ledger {
		if v, ok := w.(T); ok {
			out = append(out, v)
		}
	}
	return out
}

func events[T any](p core.Plan) []T {
	var out []T
	for _, e := range ledgerOf[port.RecordEvent](p) {
		if v, ok := e.Payload.(T); ok {
			out = append(out, v)
		}
	}
	return out
}

func clearedRecord(t *testing.T, p core.Plan) core.EngineRecord {
	t.Helper()
	w := flowWrites[core.EngineRecordWrite](p.Flow)
	if len(w) == 0 {
		t.Fatalf("no engine record write in %+v", p.Flow)
	}
	rec := w[len(w)-1].Record
	if rec.PendingReturn != nil || rec.EngineCheck != nil {
		t.Errorf("pending return or engine check kept: %+v", rec)
	}
	return rec
}

func TestCheckPassed(t *testing.T) {
	s := branchSnap(engineerSession, implementing(withPending(kinds.KindEngineerSubmit), earlier("s0", tipA, -time.Hour)))
	p := registerOf(t, s, checkOutcome(t, passing(true), core.StatusDone), inCheckResult, unitA)
	regs := ledgerOf[port.RegisterSubmission](p)
	d := passing(true)
	if len(regs) != 1 || len(events[port.Approved](p)) != 0 {
		t.Fatalf("ledger writes %+v", p.Ledger)
	}
	want := port.RegisterSubmission{
		Unit: unitA, PlanVersion: 1, Commits: d.Commits, Evidence: d.Evidence, Export: d.Export, Size: d.Size,
		By: regs[0].By,
	}
	if !reflect.DeepEqual(regs[0], want) {
		t.Fatalf("submission %+v, want %+v", regs[0], want)
	}
	if regs[0].By.Registrant.Kind != port.RegistrantKindEngine {
		t.Errorf("registrant %+v", regs[0].By)
	}
	if rec := clearedRecord(t, p); len(rec.CheckFailures) != 1 {
		t.Errorf("check failures %+v", rec.CheckFailures)
	}
	if len(flowWrites[core.MailboxWrite](p.Flow)) != 0 {
		t.Errorf("mailbox writes %+v", p.Flow)
	}
}

func TestCheckReportPassed(t *testing.T) {
	s := branchSnap(engineerSession, implementing(withPending(kinds.KindEngineerReport), earlier("s0", tipA, -time.Hour)))
	p := registerOf(t, s, checkOutcome(t, passing(false), core.StatusDone), inCheckResult, unitA)
	regs := ledgerOf[port.RegisterSubmission](p)
	d := passing(false)
	if len(regs) != 1 || regs[0].Commits != nil || !reflect.DeepEqual(regs[0].Report, d.Report) || !reflect.DeepEqual(regs[0].Export, d.Export) || len(events[port.Approved](p)) != 0 {
		t.Fatalf("ledger writes %+v, want a new submission with the report and the command-record export", p.Ledger)
	}
}

func TestCheckApprovesUnchanged(t *testing.T) {
	same := func(edits ...coretest.UnitEdit) coretest.Option {
		return implementing(append([]coretest.UnitEdit{withPending(kinds.KindEngineerSubmit), earlier("s0", tipB, -time.Hour)}, edits...)...)
	}
	t.Run("same tip and plan version", func(t *testing.T) {
		p := registerOf(t, branchSnap(engineerSession, same()), checkOutcome(t, passing(true), core.StatusDone), inCheckResult, unitA)
		ap := events[port.Approved](p)
		if len(ap) != 1 || ap[0].Submission != "s0" || len(ledgerOf[port.RegisterSubmission](p)) != 0 {
			t.Fatalf("ledger writes %+v, want an approval of s0", p.Ledger)
		}
		clearedRecord(t, p)
	})
	for name, edit := range map[string]coretest.UnitEdit{
		"an open issue":        func(u *core.UnitView) { u.Ledger.OpenIssues = []port.ReviewIssue{{ID: "i1"}} },
		"another plan version": func(u *core.UnitView) { u.Ledger.Submissions[0].PlanVersion = 2 },
		"another tip":          func(u *core.UnitView) { u.Ledger.Submissions[0].Commits.Tip = tipC },
	} {
		t.Run(name, func(t *testing.T) {
			p := registerOf(t, branchSnap(engineerSession, same(edit)), checkOutcome(t, passing(true), core.StatusDone), inCheckResult, unitA)
			if len(ledgerOf[port.RegisterSubmission](p)) != 1 || len(events[port.Approved](p)) != 0 {
				t.Errorf("ledger writes %+v, want a new submission", p.Ledger)
			}
		})
	}
}

func engineCheckData(pass bool, tip port.Commit) core.SubmissionChecked {
	d := core.SubmissionChecked{Passed: pass, PlanVersion: 1, Submission: "s0", Commits: &port.CommitRange{Base: tipA, Tip: tip}}
	if !pass {
		d.Problems = []string{"uncommitted changes"}
	}
	return d
}

func TestEngineCheck(t *testing.T) {
	chk := engine(func(e *core.EngineRecord) { e.EngineCheck = &core.EngineCheck{Submission: "s0", At: now} })
	snapOf := func(edits ...coretest.UnitEdit) *core.Snapshot {
		return branchSnap(engineerSession, implementing(append([]coretest.UnitEdit{chk, earlier("s0", tipB, -time.Hour)}, edits...)...))
	}
	handed := func(p core.Plan) []flow.EngineerItemKind {
		var out []flow.EngineerItemKind
		for _, w := range flowWrites[core.EngineerItemWrite](p.Flow) {
			out = append(out, w.Item.Kind)
		}
		return out
	}
	t.Run("unchanged approves", func(t *testing.T) {
		p := registerOf(t, snapOf(), checkOutcome(t, engineCheckData(true, tipB), core.StatusDone), inCheckResult, unitA)
		if ap := events[port.Approved](p); len(ap) != 1 || ap[0].Submission != "s0" || len(ledgerOf[port.RegisterSubmission](p)) != 0 {
			t.Fatalf("ledger writes %+v", p.Ledger)
		}
		clearedRecord(t, p)
	})
	t.Run("a moved tip registers nothing and hands the conclusion", func(t *testing.T) {
		p := registerOf(t, snapOf(), checkOutcome(t, engineCheckData(true, tipC), core.StatusDone), inCheckResult, unitA)
		if len(p.Ledger) != 0 || !slices.Equal(handed(p), []flow.EngineerItemKind{flow.EngineerItemArchitectConclusion, flow.EngineerItemCheckFailure}) {
			t.Fatalf("plan %+v", p)
		}
		if rec := clearedRecord(t, p); len(rec.CheckFailures) != 0 {
			t.Errorf("a round was counted: %+v", rec.CheckFailures)
		}
	})
	t.Run("a failed check counts nothing", func(t *testing.T) {
		limit := coretest.WithProjectView(func(pv *core.ProjectView) { pv.Policy.Loops.SubmissionCheckFailures = 1 })
		s := branchSnap(limit, engineerSession, implementing(chk, earlier("s0", tipB, -time.Hour)))
		p := registerOf(t, s, checkOutcome(t, engineCheckData(false, tipB), core.StatusDone), inCheckResult, unitA)
		if len(p.Ledger) != 0 || len(handed(p)) != 2 {
			t.Errorf("plan %+v, want the two items and no hold", p)
		}
	})
	t.Run("an open issue keeps the approval back", func(t *testing.T) {
		s := snapOf(func(u *core.UnitView) { u.Ledger.OpenIssues = []port.ReviewIssue{{ID: "i1"}} })
		p := registerOf(t, s, checkOutcome(t, engineCheckData(true, tipB), core.StatusDone), inCheckResult, unitA)
		if len(events[port.Approved](p)) != 0 || len(handed(p)) != 2 {
			t.Errorf("plan %+v", p)
		}
	})
}

// TestCheckProblemsReachEngineer checks that what a check that did not pass or
// approve found reaches the engineer with the next resume, and that the
// engine's own check records no check failure while an engineer's return
// records one.
func TestCheckProblemsReachEngineer(t *testing.T) {
	chk := engine(func(e *core.EngineRecord) { e.EngineCheck = &core.EngineCheck{Submission: "s0", At: now} })
	tests := []struct {
		name     string
		edit     coretest.UnitEdit
		data     core.SubmissionChecked
		text     string
		failures int
	}{
		{name: "the engine's check fails", edit: chk, data: engineCheckData(false, tipB), text: "uncommitted changes"},
		{name: "the engine's check cannot approve", edit: chk, data: engineCheckData(true, tipC)},
		{name: "a returned submission fails", edit: withPending(kinds.KindEngineerSubmit), data: failing("lint failed"), text: "lint failed", failures: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := branchSnap(engineerSession, implementing(tt.edit, earlier("s0", tipB, -time.Hour)))
			p := registerOf(t, s, checkOutcome(t, tt.data, core.StatusDone), inCheckResult, unitA)
			if rec := clearedRecord(t, p); len(rec.CheckFailures) != tt.failures {
				t.Errorf("check failures %+v, want %d", rec.CheckFailures, tt.failures)
			}
			handed := func(u *core.UnitView) {
				for _, w := range flowWrites[core.EngineerItemWrite](p.Flow) {
					u.Flow.ForEngineer = append(u.Flow.ForEngineer, w.Item)
				}
			}
			n, _ := nextOf(t, true, branchSnap(engineerSession, implementing(earlier("s0", tipB, -time.Hour), handed)), unitA)
			b := decodeBrief(t, n.Action)
			if !slices.ContainsFunc(b.Materials, func(m core.Material) bool { return m.Text != "" && strings.Contains(m.Text, tt.text) }) {
				t.Errorf("materials %+v, want the check's findings %q", b.Materials, tt.text)
			}
		})
	}
}

func failing(problems ...string) core.SubmissionChecked {
	d := passing(true)
	d.Passed, d.Problems = false, problems
	return d
}

func TestCheckFailed(t *testing.T) {
	limit := func(n int) coretest.Option {
		return coretest.WithProjectView(func(p *core.ProjectView) { p.Policy.Loops.SubmissionCheckFailures = n })
	}
	t.Run("a failed check", func(t *testing.T) {
		s := branchSnap(limit(5), engineerSession, implementing(withPending(kinds.KindEngineerSubmit)))
		p := registerOf(t, s, checkOutcome(t, failing("uncommitted changes"), core.StatusDone), inCheckResult, unitA)
		rec := clearedRecord(t, p)
		if len(rec.CheckFailures) != 2 || rec.CheckFailures[1].At != now || rec.CheckFailures[1].Reason == "" {
			t.Errorf("check failures %+v", rec.CheckFailures)
		}
		items := flowWrites[core.EngineerItemWrite](p.Flow)
		if len(items) != 1 || items[0].Item.Kind != flow.EngineerItemCheckFailure || items[0].Item.Since != now {
			t.Errorf("items %+v", items)
		}
		if len(p.Ledger) != 0 {
			t.Errorf("ledger writes %+v", p.Ledger)
		}
	})
	t.Run("a pass with open work items", func(t *testing.T) {
		s := branchSnap(limit(5), engineerSession, implementing(withPending(kinds.KindEngineerSubmit), func(u *core.UnitView) { u.Ledger.OpenWorkItems = []ids.ItemID{"w1"} }))
		p := registerOf(t, s, checkOutcome(t, passing(true), core.StatusDone), inCheckResult, unitA)
		if len(ledgerOf[port.RegisterSubmission](p)) != 0 || len(clearedRecord(t, p).CheckFailures) != 2 {
			t.Errorf("plan %+v, want a failed round", p)
		}
	})
}

func TestCheckFailureLimit(t *testing.T) {
	limit := coretest.WithProjectView(func(p *core.ProjectView) { p.Policy.Loops.SubmissionCheckFailures = 2 })
	fails := func(ds ...time.Duration) coretest.UnitEdit {
		return engine(func(e *core.EngineRecord) {
			e.PendingReturn = &core.PendingReturn{Kind: kinds.KindEngineerSubmit, Run: "run-1", At: now}
			for _, d := range ds {
				e.CheckFailures = append(e.CheckFailures, core.CheckFailure{At: now.Add(d), Reason: "x"})
			}
		})
	}
	in := checkOutcome(t, failing("bad"), core.StatusDone)
	t.Run("reaches the limit", func(t *testing.T) {
		p := registerOf(t, branchSnap(limit, engineerSession, implementing(fails(-time.Hour))), in, inCheckResult, unitA)
		holds := placed(p)
		if len(holds) != 1 || holds[0].Reason != string(flow.HoldIterationLimit) || holds[0].Detail != core.LoopSubmissionCheckFailures.String() {
			t.Fatalf("holds %+v", holds)
		}
		if got := originsOf(p); !slices.Equal(got, []flow.QueueOrigin{flow.OriginIterationLimit}) {
			t.Errorf("origins %v", got)
		}
		if len(p.Bound) == 0 {
			t.Fatal("no bound mark write")
		}
		// the mark write keeps the cleared record and the new failure
		results := []port.WriteResult{{Hold: "h-new"}}
		w, err := p.Bound[len(p.Bound)-1].Flow(results)
		if err != nil {
			t.Fatal(err)
		}
		rec := w.(core.EngineRecordWrite).Record
		if rec.PendingReturn != nil || len(rec.CheckFailures) != 2 || rec.Holds["h-new"].Loop != core.LoopSubmissionCheckFailures {
			t.Errorf("record under the mark %+v", rec)
		}
	})
	t.Run("below the limit", func(t *testing.T) {
		p := registerOf(t, branchSnap(limit, engineerSession, implementing(fails())), in, inCheckResult, unitA)
		if len(placed(p)) != 0 {
			t.Errorf("holds %+v", placed(p))
		}
	})
	t.Run("rounds before the last submission do not count", func(t *testing.T) {
		p := registerOf(t, branchSnap(limit, engineerSession, implementing(fails(-3*time.Hour), earlier("s0", tipA, -time.Hour))), in, inCheckResult, unitA)
		if len(placed(p)) != 0 {
			t.Errorf("holds %+v", placed(p))
		}
	})
	t.Run("rounds before the last release do not count", func(t *testing.T) {
		released := func(u *core.UnitView) {
			u.Ledger.Holds = append(u.Ledger.Holds, port.Hold{ID: "lim", Item: unitA, Reason: string(flow.HoldIterationLimit), PlacedAt: now.Add(-3 * time.Hour), ReleasedAt: at(-2 * time.Hour)})
			u.Flow.Engine.Holds = map[port.HoldID]core.HoldMark{"lim": {Loop: core.LoopSubmissionCheckFailures}}
		}
		p := registerOf(t, branchSnap(limit, engineerSession, implementing(fails(-4*time.Hour), released)), in, inCheckResult, unitA)
		if len(placed(p)) != 0 {
			t.Errorf("holds %+v", placed(p))
		}
	})
}

func TestCheckSizeOverLimit(t *testing.T) {
	size := func(n int) coretest.Option {
		return coretest.WithProjectView(func(p *core.ProjectView) { p.Policy.Sizes.ChangeSize = n })
	}
	mail := func(p core.Plan) []core.MailboxWrite { return flowWrites[core.MailboxWrite](p.Flow) }
	in := checkOutcome(t, passing(true), core.StatusDone)
	p := registerOf(t, branchSnap(size(14), engineerSession, implementing(withPending(kinds.KindEngineerSubmit))), in, inCheckResult, unitA)
	m := mail(p)
	if len(ledgerOf[port.RegisterSubmission](p)) != 1 || len(m) != 1 || m[0].Task != task || m[0].Entry.Kind != flow.MailboxSizeExceeded || !slices.Equal(m[0].Entry.Units, []ids.ItemID{unitA}) || m[0].Entry.Since != now {
		t.Fatalf("plan %+v, want a submission and a size-exceeded entry", p)
	}
	for _, n := range []int{15, 0} {
		p = registerOf(t, branchSnap(size(n), engineerSession, implementing(withPending(kinds.KindEngineerSubmit))), in, inCheckResult, unitA)
		if len(mail(p)) != 0 {
			t.Errorf("limit %d: mailbox writes %+v", n, mail(p))
		}
	}
}

func TestCheckDuringNewPlan(t *testing.T) {
	s := branchSnap(engineerSession, implementing(withPending(kinds.KindEngineerSubmit), func(u *core.UnitView) {
		u.Ledger.Current = 2
		u.Ledger.Versions = append(u.Ledger.Versions, port.PlanVersion{Version: 2, State: port.PlanVersionStateCurrent})
	}))
	p := registerOf(t, s, checkOutcome(t, passing(true), core.StatusDone), inCheckResult, unitA)
	if len(p.Ledger) != 0 || p.Verdict != core.VerdictApply || len(flowWrites[core.EngineerItemWrite](p.Flow)) != 0 {
		t.Fatalf("plan %+v, want nothing registered", p)
	}
	clearedRecord(t, p)
}

func TestCheckOutcomes(t *testing.T) {
	s := branchSnap(engineerSession, implementing(withPending(kinds.KindEngineerSubmit)))
	for _, status := range []core.ActionStatus{core.StatusFailed, core.StatusNoSandboxPlace, core.StatusSandboxBackendUnreachable} {
		p := registerOf(t, s, checkOutcome(t, core.SubmissionChecked{}, status), inCheckResult, unitA)
		if p.Verdict != core.VerdictApply || len(p.Ledger)+len(p.Flow) != 0 {
			t.Errorf("%s: plan %+v, want nothing", status, p)
		}
	}
	p := registerOf(t, s, checkOutcome(t, core.SubmissionChecked{}, core.StatusRetryLimit), inCheckResult, unitA)
	if st := flowWrites[core.StallWrite](p.Flow); len(st) != 1 || st[0].Kind != flow.StallRetryLimit || st[0].Object != unitRef(unitA) {
		t.Errorf("retry limit: flow writes %+v, want its stall", p.Flow)
	}
	bad := coretest.ActionResult(project, now, core.ActionRef{Kind: core.ActionCheckSubmission, Key: "k", Object: unitRef(unitA)}, core.ActionOutcome{Status: core.StatusDone, Data: json.RawMessage(`[1]`)})
	if p := registerOf(t, s, bad, inCheckResult, unitA); p.Verdict != core.VerdictStall {
		t.Errorf("undecodable data: plan %+v, want a stall", p)
	}
}

func goneOutcome(t *testing.T, kind core.ActionKind, status core.ActionStatus, gone bool) core.Input {
	t.Helper()
	raw, _ := json.Marshal(core.WorktreeChecked{WorkBranchGone: gone})
	ref := core.ActionRef{Kind: kind, Key: "k", Object: unitRef(unitA)}
	return coretest.ActionResult(project, now, ref, core.ActionOutcome{Status: status, Data: raw})
}

func TestWorkBranchGoneRow(t *testing.T) {
	gone := goneOutcome(t, core.ActionStartReview, core.StatusDone, true)
	states := map[flow.UnitState]coretest.Option{}
	for _, st := range []flow.UnitState{flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport} {
		states[st] = coretest.WithUnit(unitA, st, coretest.OfTask(task))
	}
	for st, opt := range states {
		t.Run(string(st), func(t *testing.T) {
			p := registerOf(t, branchSnap(opt), gone, inBranchGone, unitA)
			holds := placed(p)
			if len(holds) != 1 || holds[0].Reason != string(flow.HoldAwaitingArchitect) || holds[0].Detail != "work-branch-gone" {
				t.Fatalf("holds %+v", holds)
			}
			if got := originsOf(p); !slices.Equal(got, []flow.QueueOrigin{flow.OriginWorkBranchGone}) {
				t.Errorf("origins %v", got)
			}
			if len(p.Bound) != 1 {
				t.Fatalf("bound writes %d, want the mark", len(p.Bound))
			}
			w, err := p.Bound[0].Flow([]port.WriteResult{{Hold: "h-new"}})
			if err != nil {
				t.Fatal(err)
			}
			mark, ok := w.(core.EngineRecordWrite).Record.Holds["h-new"]
			want := core.HoldMark{}
			if st == flow.UnitHandlingTrainReport {
				want.Report = 1
			}
			same := mark.Report == want.Report && mark.ReReview == want.ReReview &&
				mark.Loop == want.Loop && len(mark.Credentials) == len(want.Credentials)
			if !ok || !same {
				t.Errorf("mark %+v (%v), want %+v", mark, ok, want)
			}
		})
	}
	t.Run("hold and entry exist", func(t *testing.T) {
		held := func(u *core.UnitView) {
			u.Ledger.Holds = append(u.Ledger.Holds, port.Hold{ID: "g", Item: unitA, Reason: string(flow.HoldAwaitingArchitect), Detail: "work-branch-gone"})
		}
		s := branchSnap(queued(flow.OriginWorkBranchGone, nil), coretest.WithUnit(unitA, flow.UnitApproved, coretest.OfTask(task), held))
		p := registerOf(t, s, gone, inBranchGone, unitA)
		if len(p.Ledger)+len(queueWrites(p)) != 0 {
			t.Errorf("plan %+v, want nothing", p)
		}
	})
	t.Run("a fix export that checked the branch", func(t *testing.T) {
		in := goneOutcome(t, core.ActionExportAndCheckFix, core.StatusDone, true)
		if p := registerOf(t, branchSnap(implementing()), in, inBranchGone, unitA); len(placed(p)) != 1 {
			t.Errorf("plan %+v", p)
		}
		in = goneOutcome(t, core.ActionExportAndCheckFix, core.StatusDone, false)
		if p := registerOf(t, branchSnap(implementing()), in, inBranchGone, unitA); len(p.Ledger)+len(p.Flow) != 0 {
			t.Errorf("a branch that is there: plan %+v", p)
		}
		in = goneOutcome(t, core.ActionExportAndCheckFix, core.StatusRetryLimit, false)
		if p := registerOf(t, branchSnap(implementing()), in, inBranchGone, unitA); len(flowWrites[core.StallWrite](p.Flow)) != 1 {
			t.Errorf("retry limit: plan %+v", p)
		}
	})
	t.Run("a submission check that found the branch gone", func(t *testing.T) {
		d := core.SubmissionChecked{WorktreeChecked: core.WorktreeChecked{WorkBranchGone: true}, PlanVersion: 1}
		s := branchSnap(engineerSession, implementing(withPending(kinds.KindEngineerSubmit)))
		p := registerOf(t, s, checkOutcome(t, d, core.StatusDone), inCheckResult, unitA)
		if len(placed(p)) != 1 || len(ledgerOf[port.RegisterSubmission](p)) != 0 || !slices.Equal(originsOf(p), []flow.QueueOrigin{flow.OriginWorkBranchGone}) {
			t.Fatalf("plan %+v", p)
		}
		w, err := p.Bound[0].Flow([]port.WriteResult{{Hold: "h-new"}})
		if err != nil {
			t.Fatal(err)
		}
		rec := w.(core.EngineRecordWrite).Record
		if rec.PendingReturn != nil || len(rec.Holds) != 1 {
			t.Errorf("record %+v, want the pending return cleared and the mark", rec)
		}
	})
}

func TestImpossibleRows(t *testing.T) {
	for _, state := range []flow.UnitState{flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart} {
		s := branchSnap(coretest.WithUnit(unitA, state, coretest.OfTask(task)))
		if p := registerOf(t, s, goneOutcome(t, core.ActionCheckSubmission, core.StatusDone, true), inBranchGone, unitA); p.Verdict != core.VerdictStall || p.Row != "design-flow#不会出现的输入|工作分支不在了" {
			t.Errorf("%s: gone: plan %+v", state, p)
		}
	}
	for _, state := range []flow.UnitState{flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport} {
		s := branchSnap(coretest.WithUnit(unitA, state, coretest.OfTask(task)))
		if p := registerOf(t, s, checkOutcome(t, passing(true), core.StatusDone), inCheckResult, unitA); p.Verdict != core.VerdictStall || p.Row != "design-flow#不会出现的输入|送审核对的结果" {
			t.Errorf("%s: check result: plan %+v", state, p)
		}
	}
}

func TestPrepareRetryLimitStall(t *testing.T) {
	ref := core.ActionRef{Kind: core.ActionPrepareWorktree, Key: "k", Object: unitRef(unitA)}
	in := coretest.ActionResult(project, now, ref, core.ActionOutcome{Status: core.StatusRetryLimit})
	p := registerOf(t, branchSnap(implementing()), in, "worktree 备好", unitA)
	if st := flowWrites[core.StallWrite](p.Flow); len(st) != 1 || st[0].Kind != flow.StallRetryLimit {
		t.Errorf("flow writes %+v, want the retry-limit stall", p.Flow)
	}
}
