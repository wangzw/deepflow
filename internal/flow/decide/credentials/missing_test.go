package credentials_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/credentials"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const foundReason = "credentials found in the credential directory"

func raises(p core.Plan) (out []port.RaisePending) {
	for _, w := range p.Ledger {
		if r, ok := w.(port.RaisePending); ok {
			out = append(out, r)
		}
	}
	return out
}

// chain checks the bound chain of a grant-attached credential: the hold
// waits for the pending item raised at ledger index at, and the hold's mark
// is written with the unit's record. It returns the hold write and the record.
func chain(t *testing.T, p core.Plan, at int) (port.PlaceHold, core.EngineRecordWrite) {
	t.Helper()
	ledger, flows := applyBound(t, p)
	if len(ledger) != 1 || len(flows) != 1 {
		t.Fatalf("bound writes: %d ledger, %d flow", len(ledger), len(flows))
	}
	hold, ok := ledger[0].(port.PlaceHold)
	if !ok {
		t.Fatalf("bound ledger write is %T", ledger[0])
	}
	rec, ok := flows[0].(core.EngineRecordWrite)
	if !ok {
		t.Fatalf("bound flow write is %T", flows[0])
	}
	if want := ids.PendingID("p" + string(rune('0'+at))); hold.Awaiting.Pending != want {
		t.Errorf("hold waits for %q, want %q", hold.Awaiting.Pending, want)
	}
	if hold.Item != unitA || hold.Reason != string(flow.HoldAwaitingPending) {
		t.Errorf("hold %+v", hold)
	}
	return hold, rec
}

// TestMissingGrantAttached checks a start that found names missing which a
// grant would have carried: a pending item about the unit, a hold waiting
// for it and the hold's mark, for both kinds of input that carry the names.
func TestMissingGrantAttached(t *testing.T) {
	r := rules(t)
	for name, in := range map[string]core.Input{
		"action result": notStartedAction(t, "SSH_KEY", "DEPLOY"),
		"run outcome":   notStartedRun("SSH_KEY", "DEPLOY"),
	} {
		t.Run(name, func(t *testing.T) {
			s := snapshot(flow.UnitImplementing, []string{"NPM"}, func(u *core.UnitView) { u.Flow.Engine.HandedPlanVersion = 2 })
			p := unitRule(t, r, s, in)
			if p.Verdict != core.VerdictApply || p.Row != "design-flow#各状态通用的规定|凭证取不到而没有启动" {
				t.Fatalf("plan %s %s", p.Verdict, p.Row)
			}
			if len(p.Actions) != 0 {
				t.Errorf("actions %v: the work to hand the engineer stays where it is", p.Actions)
			}
			rp := raises(p)
			if len(rp) != 1 {
				t.Fatalf("%d pending items raised", len(rp))
			}
			if rp[0].Subject != (port.PendingSubject{Project: project, Item: unitA}) || rp[0].Stops != port.PendingStopsItem ||
				rp[0].Kind != port.PendingKindBlocker || rp[0].Raiser != "" {
				t.Errorf("pending item %+v", rp[0])
			}
			for _, n := range []string{"SSH_KEY", "DEPLOY"} {
				if !strings.Contains(rp[0].Question, n) {
					t.Errorf("question %q does not name %s", rp[0].Question, n)
				}
			}
			hold, rec := chain(t, p, 0)
			mark := rec.Record.Holds["b0"]
			if !slices.Equal(mark.Credentials, []string{"SSH_KEY", "DEPLOY"}) || mark.Report != 0 {
				t.Errorf("mark %+v", mark)
			}
			if rec.Unit != unitA || rec.Record.HandedPlanVersion != 2 {
				t.Errorf("record write %+v keeps the rest of the record", rec)
			}
			if hold.Awaiting.Change != "" {
				t.Errorf("hold waits for a change: %+v", hold.Awaiting)
			}
		})
	}
}

// TestMissingGrantAttachedMarks checks the marks of a hold: the report when
// the engineer was resumed for an open train report, and the note about an
// earlier answer that the credential is not provided.
func TestMissingGrantAttachedMarks(t *testing.T) {
	r := rules(t)
	answered := func(id ids.PendingID) port.PendingValue {
		return port.PendingValue{ID: id, Subject: port.PendingSubject{Project: project, Item: unitA}, Answered: true, Answer: "not provided"}
	}
	t.Run("train report", func(t *testing.T) {
		p := unitRule(t, r, snapshot(flow.UnitHandlingTrainReport, nil), notStartedAction(t, "SSH_KEY"))
		_, rec := chain(t, p, 0)
		if got := rec.Record.Holds["b0"].Report; got != 1 {
			t.Errorf("mark report %d, want the open report 1", got)
		}
	})
	t.Run("earlier not provided", func(t *testing.T) {
		s := snapshot(flow.UnitImplementing, nil,
			withHold("old", "p-old", core.HoldMark{Credentials: []string{"SSH_KEY"}}, "the architect changed the plan"),
			withPending(answered("p-old")))
		p := unitRule(t, r, s, notStartedAction(t, "SSH_KEY"))
		if bg := raises(p)[0].Background; !strings.Contains(bg, "earlier answered") {
			t.Errorf("background %q does not say the user answered before", bg)
		}
	})
	t.Run("earlier found", func(t *testing.T) {
		s := snapshot(flow.UnitImplementing, nil,
			withHold("old", "p-old", core.HoldMark{Credentials: []string{"SSH_KEY"}}, foundReason),
			withPending(answered("p-old")))
		p := unitRule(t, r, s, notStartedAction(t, "SSH_KEY"))
		if bg := raises(p)[0].Background; strings.Contains(bg, "earlier answered") {
			t.Errorf("background %q: the earlier answer was that the files are placed", bg)
		}
	})
	t.Run("other names", func(t *testing.T) {
		s := snapshot(flow.UnitImplementing, nil,
			withHold("old", "p-old", core.HoldMark{Credentials: []string{"OTHER"}}, "the architect changed the plan"),
			withPending(answered("p-old")))
		p := unitRule(t, r, s, notStartedAction(t, "SSH_KEY"))
		if bg := raises(p)[0].Background; strings.Contains(bg, "earlier answered") {
			t.Errorf("background %q: the earlier answer was about other names", bg)
		}
	})
	t.Run("open hold covers the names", func(t *testing.T) {
		s := snapshot(flow.UnitImplementing, nil,
			withHold("open", "p-open", core.HoldMark{Credentials: []string{"SSH_KEY", "DEPLOY"}}, ""))
		p := unitRule(t, r, s, notStartedAction(t, "SSH_KEY"))
		if p.Verdict != core.VerdictApply || len(p.Ledger)+len(p.Bound)+len(p.Flow)+len(p.Actions) != 0 {
			t.Errorf("a second hold for names a hold already waits for: %+v", p)
		}
	})
}

// TestMissingBuildOnce checks build credentials: one pending item for the
// project, about the first name, naming all; no hold; none while one is open.
func TestMissingBuildOnce(t *testing.T) {
	r := rules(t)
	s := snapshot(flow.UnitImplementing, []string{"NPM", "PIP"})
	p := unitRule(t, r, s, notStartedAction(t, "NPM", "PIP"))
	rp := raises(p)
	if len(rp) != 1 || len(p.Ledger) != 1 || len(p.Bound) != 0 || len(p.Flow) != 0 || len(p.Actions) != 0 {
		t.Fatalf("plan %+v", p)
	}
	if rp[0].Subject != (port.PendingSubject{Project: project, Credential: "NPM"}) || rp[0].Stops != port.PendingStopsAction {
		t.Errorf("pending item %+v", rp[0])
	}
	if !strings.Contains(rp[0].Question, "NPM") || !strings.Contains(rp[0].Question, "PIP") {
		t.Errorf("question %q", rp[0].Question)
	}

	open := snapshot(flow.UnitImplementing, []string{"NPM", "PIP"})
	open.ProjectView.Pendings = []port.PendingValue{{ID: "p-build", Subject: port.PendingSubject{Project: project, Credential: "NPM"}}}
	q := unitRule(t, r, open, notStartedAction(t, "PIP"))
	if q.Verdict != core.VerdictApply || len(q.Ledger) != 0 || len(q.Flow) != 0 || len(q.Actions) != 0 {
		t.Errorf("raised again while one is open: %+v", q)
	}
}

// TestMissingBuildAfterAnswer follows the project's build item through the
// ledger: once the user answered it, it still stands, so the next start that
// finds the names missing raises no second one; once a change of the policy
// withdrew it, the next miss raises a new one.
func TestMissingBuildAfterAnswer(t *testing.T) {
	r := rules(t)
	s := snapshot(flow.UnitImplementing, []string{"NPM", "PIP"})
	b := booked(t, s)
	first := raises(unitRule(t, r, s, notStartedAction(t, "NPM", "PIP")))
	if len(first) != 1 {
		t.Fatalf("first miss raised %+v", first)
	}
	item := b.record(first[0])[0].Pending
	b.record(port.AnswerPending{Pending: item, Text: "placed", By: userBy})
	if p := unitRule(t, r, s, notStartedAction(t, "NPM", "PIP")); len(p.Ledger) != 0 {
		t.Errorf("raised again after the answer: %+v", p.Ledger)
	}

	next := s.ProjectView.Policy
	next.BuildCredentials = []string{"PIP"}
	withdrawn := credentials.PolicyChanged(s, next)
	if len(withdrawn) != 1 {
		t.Fatalf("policy change writes %+v", withdrawn)
	}
	b.record(withdrawn...)
	s.ProjectView.Policy = next
	again := raises(unitRule(t, r, s, notStartedAction(t, "PIP")))
	if len(again) != 1 || again[0].Subject.Credential != "PIP" {
		t.Errorf("miss after the withdrawal raised %+v", again)
	}
}

// TestMissingBothKinds checks names of both kinds in one start: the build
// item and the chain side by side.
func TestMissingBothKinds(t *testing.T) {
	r := rules(t)
	p := unitRule(t, r, snapshot(flow.UnitImplementing, []string{"NPM"}), notStartedRun("NPM", "SSH_KEY"))
	rp := raises(p)
	if len(rp) != 2 || rp[0].Subject.Credential != "NPM" || rp[1].Subject.Item != unitA {
		t.Fatalf("pending items %+v", rp)
	}
	if strings.Contains(rp[0].Question, "SSH_KEY") || strings.Contains(rp[1].Question, "NPM") {
		t.Errorf("questions mix the kinds: %q, %q", rp[0].Question, rp[1].Question)
	}
	hold, rec := chain(t, p, 1)
	if hold.Item != unitA || !slices.Equal(rec.Record.Holds["b0"].Credentials, []string{"SSH_KEY"}) {
		t.Errorf("hold %+v, record %+v", hold, rec)
	}
}

// TestMissingUnitDefects checks inputs the row cannot have: no names, or a
// result that is not credentials-missing.
func TestMissingUnitDefects(t *testing.T) {
	r := rules(t)
	done := input(core.InputActionResult, core.ActionResultInput{Action: startRef, Try: 1, Outcome: core.ActionOutcome{Status: core.StatusDone}})
	for name, in := range map[string]core.Input{"no names": notStartedRun(), "not missing": done} {
		if p := unitRule(t, r, snapshot(flow.UnitImplementing, nil), in); p.Verdict != core.VerdictStall || p.Stall.Detail == "" {
			t.Errorf("%s: plan %+v", name, p)
		}
	}
}

// TestMissingOtherSessionStall checks that a session other than an engineer's
// that did not start for credentials is a defect.
func TestMissingOtherSessionStall(t *testing.T) {
	r := rules(t)
	s := coretest.NewSnapshot(project, now)
	p := otherRule(t, r, "服务重启后重发启动之前取不到凭证，按凭证取不到而没有启动处理", s, notStartedRun("SSH_KEY"), core.ObjectRef{Kind: core.ObjectTask, ID: "t"})
	if p.Verdict != core.VerdictStall || p.Stall == nil || p.Stall.Detail == "" {
		t.Fatalf("plan %+v", p)
	}
	if strings.Contains(p.Stall.Detail, "SSH_KEY") == false {
		t.Errorf("detail %q does not name the credential", p.Stall.Detail)
	}
}

// TestBuildMissing checks the exported writes: none for no names, none while
// an item stands, answered or not, and one when the only item is withdrawn.
func TestBuildMissing(t *testing.T) {
	s := snapshot(flow.UnitImplementing, []string{"NPM"})
	if w := credentials.BuildMissing(s, nil); len(w) != 0 {
		t.Errorf("no names: %v", w)
	}
	w := credentials.BuildMissing(s, []string{"NPM", "PIP"})
	if len(w) != 1 {
		t.Fatalf("writes %v", w)
	}
	if rp, ok := w[0].(port.RaisePending); !ok || rp.Subject.Credential != "NPM" || rp.Subject.Project != project {
		t.Errorf("write %+v", w[0])
	}
	s.ProjectView.Pendings = []port.PendingValue{{ID: "x", Subject: port.PendingSubject{Project: project, Credential: "PIP"}}}
	if w := credentials.BuildMissing(s, []string{"NPM"}); len(w) != 0 {
		t.Errorf("raised while one is open: %v", w)
	}
	s.ProjectView.Pendings[0].Answered, s.ProjectView.Pendings[0].Answer = true, "placed"
	if w := credentials.BuildMissing(s, []string{"NPM"}); len(w) != 0 {
		t.Errorf("raised while an answered one stands: %v", w)
	}
	s.ProjectView.Pendings[0].Withdrawn = true
	if w := credentials.BuildMissing(s, []string{"NPM"}); len(w) != 1 {
		t.Errorf("writes while the only item is withdrawn: %v", w)
	}
}
