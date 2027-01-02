package ledgermodel_test

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/ledgermodel"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const project ids.ProjectID = "0190a0b2-0000-7000-8000-000000000001"

type applier struct {
	t   *testing.T
	l   *ledgermodel.Ledger
	now time.Time
}

func (a *applier) do(w port.LedgerWrite) port.WriteResult {
	a.t.Helper()
	a.now = a.now.Add(time.Minute)
	res, _, err := a.l.Apply(w, a.now)
	if err != nil {
		a.t.Fatalf("%s: %v", w.Op(), err)
	}
	return res
}

func parses[T ids.ID](t *testing.T, what string, id T) {
	t.Helper()
	if _, err := ids.Parse[T](string(id)); err != nil {
		t.Errorf("%s %q: %v", what, id, err)
	}
}

// setup registers a unit with a submission, the way a flow scenario does.
func setup(t *testing.T) (a *applier, unit ids.ItemID, res port.WriteResult) {
	a = &applier{t: t, l: ledgermodel.New(), now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	by := port.By{Reason: "because"}
	items := a.do(port.CreateItems{
		Project: project, By: by,
		Tasks: []port.NewTask{{Ref: "t", Title: "task", Origin: port.Origin{Requirement: "0190a0b2-0000-7000-8000-000000000002"}}},
	})
	parses(t, "task", items.Items["t"])
	items = a.do(port.CreateItems{Project: project, By: by, Units: []port.NewUnit{{
		Ref: "u", Task: port.ItemRef{ID: items.Items["t"]}, Title: "unit", Priority: port.PriorityNormal,
	}}})
	unit = items.Items["u"]
	parses(t, "unit", unit)
	version := a.do(port.RegisterPlanVersion{Item: unit, CopyPath: "plan.md", Digest: "d", By: by}).Version
	res = a.do(port.RegisterSubmission{Unit: unit, PlanVersion: version, By: by})
	return a, unit, res
}

func TestModelIDsAreEngineIDs(t *testing.T) {
	a, unit, sub := setup(t)
	by := port.By{Reason: "because"}
	parses(t, "submission", sub.Submission)
	parses(t, "event", sub.Event)
	parses(t, "approval", a.do(port.RecordEvent{Item: unit, Payload: port.Approved{Submission: sub.Submission}, By: by}).Approval)
	parses(t, "hold", ids.HoldID(a.do(port.PlaceHold{Item: unit, Reason: "x", By: by}).Hold))
	parses(t, "decision", a.do(port.RecordDecision{
		Project: project, Item: unit, Source: port.DecisionSourceUser, Question: "q", Choice: "c", By: by,
	}).Decision)
	parses(t, "pending", a.do(port.RaisePending{
		Subject: port.PendingSubject{Project: project, Item: unit}, Kind: port.PendingKindDecision,
		Stops: port.PendingStopsItem, Question: "q", Background: "b", Options: []string{"yes"}, By: by,
	}).Pending)
}

func TestModelSubmissionReviewedAndPendingAnswered(t *testing.T) {
	a, unit, sub := setup(t)
	in := core.Input{
		Kind: core.InputRunOutcome, Project: project, At: a.now,
		Payload: core.RunInput{
			Run: ids.New[ids.RunID](), Session: ids.New[ids.SessionID](), Submission: sub.Submission,
			Outcome: port.Outcome{Kind: port.OutcomeNoResult},
		},
	}
	in.Identity = in.Payload.Identity()
	if err := in.Validate(); err != nil {
		t.Errorf("a review run of the registered submission: %v", err)
	}

	raised := a.do(port.RaisePending{
		Subject: port.PendingSubject{Project: project, Item: unit}, Kind: port.PendingKindDecision,
		Stops: port.PendingStopsItem, Question: "q", Background: "b", Options: []string{"yes"},
		By: port.By{Reason: "because"},
	})
	if err := (flow.AnswerPending{Pending: raised.Pending, Choice: "yes"}).Validate(); err != nil {
		t.Errorf("a control answering the raised pending item: %v", err)
	}
}
