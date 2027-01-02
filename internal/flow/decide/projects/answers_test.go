package projects_test

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/projects"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	answerUnit       = ids.ItemID("0190a0b2-0000-7000-8000-0000000000e1")
	answerTask       = ids.ItemID("0190a0b2-0000-7000-8000-0000000000e2")
	pendingOfUnit    = ids.PendingID("0190a0b2-0000-7000-8000-0000000000f1")
	pendingOfTask    = ids.PendingID("0190a0b2-0000-7000-8000-0000000000f2")
	pendingOfProject = ids.PendingID("0190a0b2-0000-7000-8000-0000000000f3")
	pendingWithdrawn = ids.PendingID("0190a0b2-0000-7000-8000-0000000000f4")
	pendingAnswered  = ids.PendingID("0190a0b2-0000-7000-8000-0000000000f5")
	pendingUnknown   = ids.PendingID("0190a0b2-0000-7000-8000-0000000000f6")
)

// answerSnapshot returns a snapshot holding an open pending item of a unit,
// one of a task, and open, withdrawn and answered ones of the project itself.
func answerSnapshot() *core.Snapshot {
	return coretest.NewSnapshot(project, now,
		coretest.WithUnit(answerUnit, flow.UnitImplementing, func(u *core.UnitView) {
			u.Ledger.Pendings = []port.PendingValue{{ID: pendingOfUnit, Subject: port.PendingSubject{Project: project, Item: answerUnit}}}
		}),
		coretest.WithTask(answerTask, flow.TaskDecomposing, func(t *core.TaskView) {
			t.Ledger.Pendings = []port.PendingValue{{ID: pendingOfTask, Subject: port.PendingSubject{Project: project, Item: answerTask}}}
		}),
		coretest.WithProjectView(func(v *core.ProjectView) {
			at := now.Add(-time.Hour)
			v.Pendings = []port.PendingValue{
				{ID: pendingOfProject, Subject: port.PendingSubject{Project: project, Credential: "NPM_TOKEN"}},
				{ID: pendingWithdrawn, Subject: port.PendingSubject{Project: project, TargetBranch: "main"}, Withdrawn: true},
				{ID: pendingAnswered, Subject: port.PendingSubject{Project: project, Credential: "PYPI_TOKEN"}, Answered: true, AnsweredAt: &at, Answer: "不提供"},
			}
		}))
}

// recordAnswer runs RecordAnswer for the answer a given by call with words on
// s, and checks that the fragment makes a valid plan, has no bound write or
// action, and that its control results are valid replies to a.
func recordAnswer(t *testing.T, s *core.Snapshot, words string, a flow.AnswerPending) (core.Input, core.Fragment, bool) {
	t.Helper()
	in := control(call, words, a)
	f, ok := projects.RecordAnswer(s, in, a)
	p := core.Plan{Row: "design-flow#输入的清单|答复待定事项", Verdict: core.VerdictApply}
	f.AppendTo(&p)
	if err := p.Validate(); err != nil {
		t.Errorf("plan of the fragment: %v", err)
	}
	if len(f.Bound)+len(f.Actions) > 0 {
		t.Errorf("bound writes %d, actions %v, want none", len(f.Bound), f.Actions)
	}
	for _, w := range f.Flow {
		if r, isResult := w.(core.ControlResultWrite); isResult {
			if err := r.Reply.Validate(flow.ControlAnswerPending); err != nil {
				t.Errorf("reply %+v: %v", r.Reply, err)
			}
		}
	}
	return in, f, ok
}

// checkRegistered checks that f records text as the answer to pending,
// registered by the control call, and then has the flow writes want.
func checkRegistered(t *testing.T, f core.Fragment, pending ids.PendingID, text string, want ...core.FlowWrite) {
	t.Helper()
	if len(f.Ledger) != 1 {
		t.Fatalf("ledger writes %#v, want the answer only", f.Ledger)
	}
	w, isAnswer := f.Ledger[0].(port.AnswerPending)
	if !isAnswer {
		t.Fatalf("ledger write %#v, want an answer", f.Ledger[0])
	}
	if w.Pending != pending || w.Text != text {
		t.Errorf("answer to %s with text %q, want to %s with %q", w.Pending, w.Text, pending, text)
	}
	by := port.Registrant{Kind: port.RegistrantKindControl, Control: string(call)}
	cause := port.Cause{Kind: port.CauseKindControl, Control: string(call)}
	if w.By.Registrant != by || w.By.Cause != cause || w.By.Reason == "" {
		t.Errorf("answer registered by %+v, want the control %s as registrant and cause with a reason", w.By, call)
	}
	if !reflect.DeepEqual(f.Flow, want) {
		t.Errorf("flow writes\n got %#v\nwant %#v", f.Flow, want)
	}
}

// checkRefused checks that f holds only the control result of call, not
// applied with the detail d, and returns its reason.
func checkRefused(t *testing.T, f core.Fragment, d flow.ControlDetail) string {
	t.Helper()
	if len(f.Ledger) > 0 || len(f.Flow) != 1 {
		t.Fatalf("ledger writes %#v, flow writes %#v, want only the control result", f.Ledger, f.Flow)
	}
	w, isResult := f.Flow[0].(core.ControlResultWrite)
	if !isResult || w.Control != call || w.Reply.Outcome != flow.OutcomeNotApplied || !reflect.DeepEqual(w.Reply.Detail, d) {
		t.Fatalf("write %#v, want the control result of %s not applied with detail %#v", f.Flow[0], call, d)
	}
	return w.Reply.Reason
}

// TestRecordAnswer checks the registration of an answer to a pending item of
// a unit, a task and the project: the ledger text is the choice, then the
// content on the next line when there is one; a grant is stored with the
// control's grant id; an item withdrawn before still takes the answer and the
// grant; an item answered before takes nothing and names the earlier answer;
// an unknown item and a grant whose end has come are refused with no write.
func TestRecordAnswer(t *testing.T) {
	forever := flow.GrantTerms{Scope: "publish npm releases", UntilRevoked: true, Credentials: []string{"NPM_TOKEN"}}

	t.Run("open item of a unit", func(t *testing.T) {
		_, f, ok := recordAnswer(t, answerSnapshot(), "继续，先做文档", flow.AnswerPending{Pending: pendingOfUnit, Choice: "继续", Content: "先做文档"})
		if !ok {
			t.Error("the answer does not apply")
		}
		checkRegistered(t, f, pendingOfUnit, "继续\n先做文档", result(call, flow.OutcomeApplied, "", flow.AnswerPendingDetail{}))
	})
	t.Run("open item of a task with a grant", func(t *testing.T) {
		a := flow.AnswerPending{Pending: pendingOfTask, Choice: "同意", Grant: &forever}
		in, f, ok := recordAnswer(t, answerSnapshot(), "同意，以后也照此办", a)
		if !ok {
			t.Error("the answer does not apply")
		}
		g := projects.StoreGrant(in, forever, "同意，以后也照此办", pendingOfTask)
		if g.Grant != projects.GrantID(call) {
			t.Fatalf("grant %s, want the control's %s", g.Grant, projects.GrantID(call))
		}
		checkRegistered(t, f, pendingOfTask, "同意", g, result(call, flow.OutcomeApplied, "", flow.AnswerPendingDetail{Grant: g.Grant}))
	})
	t.Run("open item of the project, choice only", func(t *testing.T) {
		_, f, ok := recordAnswer(t, answerSnapshot(), "放好了", flow.AnswerPending{Pending: pendingOfProject, Choice: "已经放好"})
		if !ok {
			t.Error("the answer does not apply")
		}
		checkRegistered(t, f, pendingOfProject, "已经放好", result(call, flow.OutcomeApplied, "", flow.AnswerPendingDetail{}))
	})
	t.Run("content only", func(t *testing.T) {
		_, f, ok := recordAnswer(t, answerSnapshot(), "用 v2 的接口", flow.AnswerPending{Pending: pendingOfProject, Content: "用 v2 的接口"})
		if !ok {
			t.Error("the answer does not apply")
		}
		checkRegistered(t, f, pendingOfProject, "用 v2 的接口", result(call, flow.OutcomeApplied, "", flow.AnswerPendingDetail{}))
	})
	t.Run("withdrawn item", func(t *testing.T) {
		a := flow.AnswerPending{Pending: pendingWithdrawn, Choice: "同意", Grant: &forever}
		in, f, ok := recordAnswer(t, answerSnapshot(), "同意", a)
		if !ok {
			t.Error("the answer to a withdrawn item does not apply")
		}
		g := projects.StoreGrant(in, forever, "同意", pendingWithdrawn)
		checkRegistered(t, f, pendingWithdrawn, "同意", g, result(call, flow.OutcomeApplied, "", flow.AnswerPendingDetail{Grant: g.Grant}))
	})
	t.Run("answered before", func(t *testing.T) {
		_, f, ok := recordAnswer(t, answerSnapshot(), "提供", flow.AnswerPending{Pending: pendingAnswered, Choice: "已经放好", Grant: &forever})
		if ok {
			t.Error("an answer to an item answered before applies")
		}
		if reason := checkRefused(t, f, flow.AnswerPendingDetail{EarlierAnswer: "不提供"}); reason == "" {
			t.Error("no reason")
		}
	})
	t.Run("unknown item", func(t *testing.T) {
		_, f, ok := recordAnswer(t, answerSnapshot(), "继续", flow.AnswerPending{Pending: pendingUnknown, Choice: "继续"})
		if ok {
			t.Error("an answer to an unknown item applies")
		}
		if reason := checkRefused(t, f, nil); !strings.Contains(reason, string(pendingUnknown)) {
			t.Errorf("reason %q does not name the pending item", reason)
		}
	})
	t.Run("grant whose end has come", func(t *testing.T) {
		ended := forever
		ended.UntilRevoked, ended.Until = false, &now
		_, f, ok := recordAnswer(t, answerSnapshot(), "同意", flow.AnswerPending{Pending: pendingOfProject, Choice: "同意", Grant: &ended})
		if ok {
			t.Error("an answer with an ended grant applies")
		}
		if got, want := checkRefused(t, f, nil), projects.CheckTerms(ended, now); got != want || got == "" {
			t.Errorf("reason %q, want CheckTerms's %q", got, want)
		}
	})
}
