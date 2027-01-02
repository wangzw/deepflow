package credentials_test

import (
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/tablecheck"
	"github.com/wangzw/deepflow/internal/flow/decide/credentials"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const reread core.TableInput = "用户答复凭证已经放好之后再读一次凭证目录"

func checkRef(pending ids.PendingID) core.ActionRef {
	return core.ActionRef{Kind: core.ActionCheckCredentials, Key: ids.IdempotencyKey("check-credentials/" + string(pending)), Object: projObj}
}

// checkInput is the result of the check for pending with the status and the
// missing names; it adds the action record to s.
func checkInput(t *testing.T, s *core.Snapshot, pending ids.PendingID, status core.ActionStatus, missing []string) core.Input {
	t.Helper()
	data, err := credentials.EncodeCheckResult(missing)
	must(t, err)
	ref := checkRef(pending)
	coretest.WithAction(core.ActionView{Ref: ref, For: string(pending), Status: status})(s)
	return input(core.InputActionResult, core.ActionResultInput{
		Action: ref, Try: 1, Outcome: core.ActionOutcome{Status: status, Data: data},
	})
}

// checkResult is the result of the check for pending with the status and the
// missing names, and a snapshot that holds the action record.
func checkResult(t *testing.T, pending ids.PendingID, status core.ActionStatus, missing []string, edits ...coretest.UnitEdit) (*core.Snapshot, core.Input) {
	t.Helper()
	s := snapshot(flow.UnitImplementing, []string{"NPM"}, edits...)
	return s, checkInput(t, s, pending, status, missing)
}

func hasReason(t *testing.T, note port.NotePending, want string) {
	t.Helper()
	if !strings.Contains(note.Text, want) {
		t.Errorf("note %q lacks %q", note.Text, want)
	}
}

// TestCheckResult checks what the second reading of the credential directory
// does: release the hold marked with the names once all are found, withdraw
// the project's build item once its names are found, answered or not, so
// that a later miss raises a new one, and note the pending item while any
// is still missing, the project's build item once the user answered it too,
// but not once it is withdrawn.
func TestCheckResult(t *testing.T) {
	r := rules(t)
	mark := core.HoldMark{Credentials: []string{"SSH_KEY", "DEPLOY"}}
	held := withHold("h", "p-unit", mark, "")

	t.Run("released", func(t *testing.T) {
		s, in := checkResult(t, "p-unit", core.StatusDone, nil, held)
		p := otherRule(t, r, reread, s, in, projObj)
		if p.Verdict != core.VerdictApply || len(p.Ledger) != 1 || len(p.Flow) != 0 || len(p.Actions) != 0 {
			t.Fatalf("plan %+v", p)
		}
		rel, ok := p.Ledger[0].(port.ReleaseHold)
		if !ok || rel.Hold != "h" || rel.By.Reason != foundReason {
			t.Errorf("write %+v", p.Ledger[0])
		}
	})
	t.Run("noted", func(t *testing.T) {
		s, in := checkResult(t, "p-unit", core.StatusDone, []string{"DEPLOY"}, held)
		p := otherRule(t, r, reread, s, in, projObj)
		if len(p.Ledger) != 1 {
			t.Fatalf("plan %+v", p)
		}
		note, ok := p.Ledger[0].(port.NotePending)
		if !ok || note.Pending != "p-unit" {
			t.Fatalf("write %+v", p.Ledger[0])
		}
		hasReason(t, note, "again")
		hasReason(t, note, "DEPLOY")
		if strings.Contains(note.Text, "SSH_KEY") {
			t.Errorf("note %q names a credential that was found", note.Text)
		}
	})
	t.Run("build found", func(t *testing.T) {
		s, in := checkResult(t, "p-build", core.StatusDone, nil)
		s.ProjectView.Pendings = []port.PendingValue{{ID: "p-build", Subject: port.PendingSubject{Project: project, Credential: "NPM"}}}
		p := otherRule(t, r, reread, s, in, projObj)
		if p.Verdict != core.VerdictApply || len(p.Ledger) != 1 || len(p.Flow)+len(p.Actions)+len(p.Bound) != 0 {
			t.Fatalf("plan %+v", p)
		}
		if w, ok := p.Ledger[0].(port.WithdrawPending); !ok || w.Pending != "p-build" || w.By.Reason != foundReason {
			t.Errorf("write %+v", p.Ledger[0])
		}
	})
	t.Run("build found after the answer, then missing again", func(t *testing.T) {
		s := snapshot(flow.UnitImplementing, []string{"NPM"})
		b := booked(t, s)
		item := b.record(credentials.BuildMissing(s, []string{"NPM"})...)[0].Pending
		b.record(port.AnswerPending{Pending: item, Text: "placed", By: userBy})
		p := otherRule(t, r, reread, s, checkInput(t, s, item, core.StatusDone, nil), projObj)
		if p.Verdict != core.VerdictApply || len(p.Ledger) != 1 {
			t.Fatalf("plan %+v", p)
		}
		if w, ok := p.Ledger[0].(port.WithdrawPending); !ok || w.Pending != item {
			t.Fatalf("write %+v", p.Ledger[0])
		}
		b.record(p.Ledger...)
		again := credentials.BuildMissing(s, []string{"NPM"})
		if len(again) != 1 {
			t.Fatalf("a later miss wrote %+v", again)
		}
		if raise, ok := again[0].(port.RaisePending); !ok || raise.Subject.Credential != "NPM" {
			t.Errorf("a later miss wrote %+v", again[0])
		}
	})
	t.Run("build missing", func(t *testing.T) {
		s, in := checkResult(t, "p-build", core.StatusDone, []string{"NPM"})
		s.ProjectView.Pendings = []port.PendingValue{{ID: "p-build", Subject: port.PendingSubject{Project: project, Credential: "NPM"}}}
		p := otherRule(t, r, reread, s, in, projObj)
		if len(p.Ledger) != 1 {
			t.Fatalf("plan %+v", p)
		}
		if note, ok := p.Ledger[0].(port.NotePending); !ok || note.Pending != "p-build" {
			t.Errorf("write %+v", p.Ledger[0])
		}
	})
	t.Run("build missing after the answer", func(t *testing.T) {
		s := snapshot(flow.UnitImplementing, []string{"NPM"})
		b := booked(t, s)
		item := b.record(credentials.BuildMissing(s, []string{"NPM"})...)[0].Pending
		b.record(port.AnswerPending{Pending: item, Text: "placed", By: userBy})
		p := otherRule(t, r, reread, s, checkInput(t, s, item, core.StatusDone, []string{"NPM"}), projObj)
		if p.Verdict != core.VerdictApply || len(p.Ledger) != 1 {
			t.Fatalf("plan %+v", p)
		}
		note, ok := p.Ledger[0].(port.NotePending)
		if !ok || note.Pending != item {
			t.Fatalf("write %+v", p.Ledger[0])
		}
		hasReason(t, note, "again")
	})
	t.Run("build withdrawn", func(t *testing.T) {
		s, in := checkResult(t, "p-build", core.StatusDone, []string{"NPM"})
		s.ProjectView.Pendings = []port.PendingValue{{ID: "p-build", Subject: port.PendingSubject{Project: project, Credential: "NPM"}, Withdrawn: true}}
		if p := otherRule(t, r, reread, s, in, projObj); p.Verdict != core.VerdictDiscard {
			t.Errorf("plan %+v", p)
		}
	})
	t.Run("nothing waits", func(t *testing.T) {
		s, in := checkResult(t, "p-gone", core.StatusDone, nil)
		if p := otherRule(t, r, reread, s, in, projObj); p.Verdict != core.VerdictDiscard {
			t.Errorf("plan %+v", p)
		}
	})
	t.Run("released hold", func(t *testing.T) {
		s, in := checkResult(t, "p-unit", core.StatusDone, nil, withHold("h", "p-unit", mark, "the architect changed the plan"))
		if p := otherRule(t, r, reread, s, in, projObj); p.Verdict != core.VerdictDiscard {
			t.Errorf("plan %+v", p)
		}
	})
	t.Run("failed is retried", func(t *testing.T) {
		s, in := checkResult(t, "p-unit", core.StatusFailed, nil, held)
		if p := otherRule(t, r, reread, s, in, projObj); p.Verdict != core.VerdictApply || len(p.Ledger)+len(p.Flow) != 0 {
			t.Errorf("plan %+v", p)
		}
	})
	t.Run("retry limit", func(t *testing.T) {
		s, in := checkResult(t, "p-unit", core.StatusRetryLimit, nil, held)
		p := otherRule(t, r, reread, s, in, projObj)
		if len(p.Flow) != 1 || len(p.Ledger) != 0 {
			t.Fatalf("plan %+v", p)
		}
		if st, ok := p.Flow[0].(core.StallWrite); !ok || st.Kind != flow.StallRetryLimit || st.Object != projObj {
			t.Errorf("write %+v", p.Flow[0])
		}
	})
	t.Run("no record of the action", func(t *testing.T) {
		s, in := checkResult(t, "p-unit", core.StatusDone, nil, held)
		delete(s.Actions, checkRef("p-unit").Key)
		p := otherRule(t, r, reread, s, in, projObj)
		if p.Verdict != core.VerdictStall || p.Stall == nil || p.Stall.Detail != "the check names no pending item, or its data does not decode" {
			t.Errorf("plan %+v, stall %+v", p, p.Stall)
		}
	})
}

// TestAnsweredPlacedAndNotProvided checks the action an answer leads to: the
// check for the names of a hold's mark or the declared build credentials when
// the files are placed, none otherwise.
func TestAnsweredPlacedAndNotProvided(t *testing.T) {
	mark := core.HoldMark{Credentials: []string{"SSH_KEY", "DEPLOY"}}
	s := snapshot(flow.UnitImplementing, []string{"NPM", "PIP"}, withHold("h", "p-unit", mark, ""))
	unitItem := port.PendingValue{ID: "p-unit", Subject: port.PendingSubject{Project: project, Item: unitA}}
	buildItem := port.PendingValue{ID: "p-build", Subject: port.PendingSubject{Project: project, Credential: "NPM"}}

	for _, c := range []struct {
		name  string
		item  port.PendingValue
		names []string
	}{
		{"hold mark", unitItem, []string{"SSH_KEY", "DEPLOY"}},
		{"build", buildItem, []string{"NPM", "PIP"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := credentials.Answered(s, c.item, true)
			if len(got) != 1 {
				t.Fatalf("actions %v", got)
			}
			a := got[0]
			if err := a.Validate(); err != nil {
				t.Fatal(err)
			}
			if a.Kind != core.ActionCheckCredentials || a.Project != project || a.Object != projObj || a.For != string(c.item.ID) ||
				a.Key != ids.IdempotencyKey("check-credentials/"+string(c.item.ID)) {
				t.Errorf("action %+v", a)
			}
			names, err := credentials.DecodeCheck(a)
			must(t, err)
			if !slices.Equal(names, c.names) {
				t.Errorf("names %v, want %v", names, c.names)
			}
			if got := credentials.Answered(s, c.item, false); len(got) != 0 {
				t.Errorf("not provided gave %v", got)
			}
		})
	}
	other := port.PendingValue{ID: "p-other", Subject: port.PendingSubject{Project: project, Item: unitA}}
	if got := credentials.Answered(s, other, true); len(got) != 0 {
		t.Errorf("an item no credential hold waits for gave %v", got)
	}
	none := snapshot(flow.UnitImplementing, nil)
	if got := credentials.Answered(none, buildItem, true); len(got) != 0 {
		t.Errorf("no build credential declared gave %v", got)
	}
}

// TestPolicyChangedWithdraws checks that the build item, answered or not, is
// withdrawn once its credential is no longer declared, and only then; one
// already withdrawn is left alone.
func TestPolicyChangedWithdraws(t *testing.T) {
	s := snapshot(flow.UnitImplementing, []string{"NPM", "PIP"})
	s.ProjectView.Pendings = []port.PendingValue{
		{ID: "p-old", Subject: port.PendingSubject{Project: project, Credential: "NPM"}, Withdrawn: true},
		{ID: "p-build", Subject: port.PendingSubject{Project: project, Credential: "NPM"}, Answered: true, Answer: "not provided"},
		{ID: "p-branch", Subject: port.PendingSubject{Project: project, TargetBranch: "main"}},
	}
	with := func(build ...string) flow.Policy { p := s.ProjectView.Policy; p.BuildCredentials = build; return p }

	w := credentials.PolicyChanged(s, with("PIP"))
	if len(w) != 1 {
		t.Fatalf("writes %v", w)
	}
	if wd, ok := w[0].(port.WithdrawPending); !ok || wd.Pending != "p-build" || wd.By.Reason == "" {
		t.Errorf("write %+v", w[0])
	}
	if w := credentials.PolicyChanged(s, with("NPM", "PIP")); len(w) != 0 {
		t.Errorf("still declared: %v", w)
	}
	if w := credentials.PolicyChanged(s, with()); len(w) != 1 {
		t.Errorf("none declared: %v", w)
	}
	if w := credentials.PolicyChanged(snapshot(flow.UnitImplementing, nil), with()); len(w) != 0 {
		t.Errorf("no item: %v", w)
	}
}

// TestCheckCodec checks the payload and the data of a check, and that they
// have the shape of the data of a start that found credentials missing.
func TestCheckCodec(t *testing.T) {
	a := credentials.CheckAction(project, "p1", []string{"A", "B"})
	names, err := credentials.DecodeCheck(a)
	must(t, err)
	if !slices.Equal(names, []string{"A", "B"}) {
		t.Errorf("names %v", names)
	}
	start, err := core.EncodeCredentialsMissing([]string{"A", "B"})
	must(t, err)
	for what, raw := range map[string]json.RawMessage{"payload": a.Payload, "start data": start} {
		if string(raw) != `{"names":["A","B"]}` {
			t.Errorf("%s %s", what, raw)
		}
	}
	wrongKind := a
	wrongKind.Kind = core.ActionEndSession
	empty := credentials.CheckAction(project, "p1", nil)
	bad := a
	bad.Payload = json.RawMessage(`{"a":1}`)
	for name, x := range map[string]core.Action{"kind": wrongKind, "empty": empty, "shape": bad} {
		if _, derr := credentials.DecodeCheck(x); derr == nil {
			t.Errorf("%s: decoded", name)
		}
	}
	raw, err := credentials.EncodeCheckResult([]string{"A"})
	must(t, err)
	got, err := credentials.DecodeCheckResult(core.ActionOutcome{Status: core.StatusDone, Data: raw})
	must(t, err)
	if !slices.Equal(got, []string{"A"}) {
		t.Errorf("missing %v", got)
	}
	if got, err := credentials.DecodeCheckResult(core.ActionOutcome{Status: core.StatusDone}); err != nil || len(got) != 0 {
		t.Errorf("no data: %v, %v", got, err)
	}
}

const designFlow = "../../../../docs/design/modules/design-flow.md"

// TestCredentialRowsCovered checks that the rules of this package register
// without error, cover five states of the unit row 凭证取不到而没有启动, and
// that every row they name is in design-flow.
func TestCredentialRowsCovered(t *testing.T) {
	var r core.Rules
	if err := credentials.Register(&r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := credentials.Register(&r); err == nil {
		t.Error("registering twice succeeded")
	}
	data, err := os.ReadFile(designFlow)
	if err != nil {
		t.Fatal(err)
	}
	tables, err := tablecheck.Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range tablecheck.Coverage(tables, &r, nil).Problems {
		t.Errorf("coverage: %+v", p)
	}
	for _, st := range []flow.UnitState{
		flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport,
	} {
		e, ok := r.Units.Lookup("凭证取不到而没有启动", st)
		if !ok || e.Where != core.WhereGeneral {
			t.Errorf("cell of %s: %+v", st, e)
		}
	}
	if n := len(r.Units.Cells()); n != 5 {
		t.Errorf("%d unit cells, want 5", n)
	}
	for _, want := range []core.TableInput{reread, "服务重启后重发启动之前取不到凭证，按凭证取不到而没有启动处理"} {
		if _, ok := r.Other.Lookup(want); !ok || !strings.Contains(string(data), string(want)) {
			t.Errorf("%s: rule %v, in design-flow %v", want, ok, strings.Contains(string(data), string(want)))
		}
	}
}
