package service_test

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestCallRefusals checks every refusal a call decides: the control is
// recorded not applied, final, with its reason and one recorded record, no
// input is added, and a repeat returns the refusal.
func TestCallRefusals(t *testing.T) {
	r := open(t)
	world(r)
	const otherConversation ids.ConversationID = "00000000-0000-0000-0000-000000000002"
	const serviceAction ids.IdempotencyKey = "act:service-step"
	if err := r.s.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
		_, _, err := r.s.AddAction(ctx, tx, store.Action{
			Key: serviceAction, Kind: "start-session", Object: store.Object{Kind: "unit", ID: string(unit)},
			Status: "failed", RecordedAt: at(0),
		})
		return err
	}); err != nil {
		t.Fatalf("store the service-level action: %v", err)
	}
	text := "corrected"
	for i, c := range []struct {
		name    string
		c       flow.Control
		project ids.ProjectID
		reason  string
	}{
		{
			"unregistered project",
			flow.SubmitRequirement{Project: unregistered, Statement: "s"},
			"",
			"project " + string(unregistered) + " is not registered",
		},
		{
			"unregistered dispatch",
			flow.Retry{Target: flow.RetryTarget{Dispatch: unregistered}},
			"",
			"project " + string(unregistered) + " is not registered",
		},
		{"unknown requirement", flow.WithdrawRequirement{Requirement: unknown}, "", "requirement " + unknown + " does not exist"},
		{"unknown pending item", flow.AnswerPending{Pending: unknown, Choice: "yes"}, "", "pending item " + unknown + " does not exist"},
		{"unknown grant", flow.RevokeGrant{Grant: unknown}, "", "grant " + unknown + " does not exist"},
		{"unknown instruction", flow.DeleteInstruction{Instruction: unknown}, "", "instruction " + unknown + " does not exist"},
		{"unknown item", flow.HoldItem{Item: unknown}, "", "item " + unknown + " does not exist"},
		{"halt of a task", flow.HaltUnit{Unit: task}, registered, "item " + string(task) + " is not a unit"},
		{"reopen of a unit", flow.ReopenTask{Task: unit}, registered, "item " + string(unit) + " is not a task"},
		{"unknown counterpart", flow.ChangeDependency{Unit: unit, Add: []flow.DependencySpec{
			{On: unknown, Until: "landed", Blocks: "start", Reason: "r"},
		}}, registered, "item " + unknown + " does not exist"},
		{"unknown action", flow.Retry{Target: flow.RetryTarget{Action: "act:none"}}, "", "action act:none does not exist"},
		{
			"unknown session retried",
			flow.Retry{Target: flow.RetryTarget{Session: sessionGone}},
			"",
			"session " + string(sessionGone) + " does not exist",
		},
		{
			"retry of an assistant session",
			flow.Retry{Target: flow.RetryTarget{Session: sessionAss}},
			"",
			"session " + string(sessionAss) + " is an assistant session; its stalls are resolved by discarding its conversation, " +
				"or by interrupting or terminating its run",
		},
		{
			"retry of a service-level action",
			flow.Retry{Target: flow.RetryTarget{Action: serviceAction}},
			"",
			"action " + string(serviceAction) + " belongs to no project; a retry reaches only an action of a project",
		},
		{"unknown session", flow.DiscardSession{Session: sessionGone}, "", "session " + string(sessionGone) + " does not exist"},
		{
			"unknown session told",
			flow.TellSession{Session: sessionGone, Text: "hi"},
			"",
			"session " + string(sessionGone) + " does not exist",
		},
		{
			"tell to an assistant",
			flow.TellSession{Session: sessionAss, Text: "hi"},
			"",
			"session " + string(sessionAss) + " is an assistant session; intake delivers words to it",
		},
		{
			"discard of an assistant",
			flow.DiscardSession{Session: sessionAss},
			"",
			"session " + string(sessionAss) + " is an assistant session; discard its conversation to end it",
		},
		{"unknown run", flow.InterruptRun{Run: unknown}, "", "run " + unknown + " does not exist"},
		{"unknown run terminated", flow.TerminateRun{Run: unknown}, "", "run " + unknown + " does not exist"},
		{
			"discard of a managed session",
			flow.DiscardConversation{Conversation: conversation, Session: sessionEng},
			"",
			"session " + string(sessionEng) + " is not the assistant session of conversation " + string(conversation),
		},
		{
			"discard of another conversation",
			flow.DiscardConversation{Conversation: otherConversation, Session: sessionAss},
			"",
			"session " + string(sessionAss) + " is not the assistant session of conversation " + string(otherConversation),
		},
		{"unknown event", flow.DeleteEvent{Event: unknown, Reason: "r"}, "", "event " + unknown + " does not exist"},
		{
			"unknown event corrected",
			flow.CorrectLedger{Event: unknown, Reason: "r", EventFix: &flow.EventFix{Reason: &text}},
			"",
			"event " + unknown + " does not exist",
		},
		{
			"unknown decision",
			flow.CorrectLedger{Decision: unknown, Reason: "r", DecisionFix: &flow.DecisionFix{Rationale: &text}},
			"",
			"decision " + unknown + " does not exist",
		},
	} {
		id := ids.IdempotencyKey(fmt.Sprintf("conv:r%d", i))
		want := flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: c.reason}
		reply, err := r.svc.Call(r.ctx, request(id, c.c))
		if err != nil || !reflect.DeepEqual(reply, want) {
			t.Errorf("%s: Call = %+v, %v; want %+v", c.name, reply, err, want)
			continue
		}
		r.checkRecorded(id, c.project, want)
		if again, err := r.svc.Call(r.ctx, request(id, c.c)); err != nil || !reflect.DeepEqual(again, want) {
			t.Errorf("%s: repeat = %+v, %v; want the refusal", c.name, again, err)
		}
	}
	if in, w := r.inputs(), r.wakes.got(); len(in) != 0 || len(w) != 0 {
		t.Errorf("inputs %+v and wakes %q; want none", in, w)
	}
}

// TestCallGrantAndInstructionOfTheirProject checks that a control naming a
// grant or an instruction reaches only the line of the project that holds
// it, whatever project another grant or instruction belongs to; that an id no
// project of the tenant holds, one of another tenant included, is refused;
// and that no call changes a grant or an instruction.
func TestCallGrantAndInstructionOfTheirProject(t *testing.T) {
	r := open(t)
	world(r)
	const elsewhere = "00000000-0000-0000-0000-0000000000f9"
	other := tenanttest.Enter(t, t.Context(), "tenant-two")
	if err := r.s.Transact(other, func(ctx context.Context, tx *gorm.DB) error {
		g := store.Grant{ID: elsewhere, Project: registered, Words: "w", Source: records.GrantByUser, GrantedAt: at(0)}
		if _, _, err := r.s.AddGrant(ctx, tx, g); err != nil {
			return err
		}
		_, _, err := r.s.AddDirective(ctx, tx, store.Directive{ID: elsewhere, Project: registered, Words: "w", AddedAt: at(0)})
		return err
	}); err != nil {
		t.Fatalf("store the other tenant's grant and instruction: %v", err)
	}
	for i, c := range []struct {
		c       flow.Control
		project ids.ProjectID
		reason  string
	}{
		{flow.RevokeGrant{Grant: grantA}, registered, ""},
		{flow.RevokeGrant{Grant: grantB}, projectB, ""},
		{flow.DeleteInstruction{Instruction: instructionA}, registered, ""},
		{flow.DeleteInstruction{Instruction: instructionB}, projectB, ""},
		{flow.RevokeGrant{Grant: elsewhere}, "", "grant " + elsewhere + " does not exist"},
		{flow.DeleteInstruction{Instruction: elsewhere}, "", "instruction " + elsewhere + " does not exist"},
	} {
		id := ids.IdempotencyKey(fmt.Sprintf("conv:g%d", i))
		want := pendingReply()
		if c.reason != "" {
			want = flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: c.reason}
		}
		if reply, err := r.svc.Call(r.ctx, request(id, c.c)); err != nil || !reflect.DeepEqual(reply, want) {
			t.Errorf("%s of %s: Call = %+v, %v; want %+v", c.c.Kind(), records.ControlTarget(c.c), reply, err, want)
			continue
		}
		r.checkRecorded(id, c.project, want)
		for _, in := range r.inputs() {
			if in.Identity == string(id) && (c.reason != "" || in.Project != c.project) {
				t.Errorf("%s of %s: input on the line of %q", c.c.Kind(), records.ControlTarget(c.c), in.Project)
			}
		}
	}
	for _, ctx := range []context.Context{r.ctx, other} {
		grants, err := r.s.Grants(ctx, nil, store.GrantFilter{})
		if err != nil {
			t.Fatalf("Grants: %v", err)
		}
		directives, err := r.s.Directives(ctx, nil, store.DirectiveFilter{IncludeDeleted: true})
		if err != nil {
			t.Fatalf("Directives: %v", err)
		}
		for _, g := range grants {
			if g.RevokedAt != nil {
				t.Errorf("grant %s was revoked", g.ID)
			}
		}
		for _, d := range directives {
			if d.DeletedAt != nil {
				t.Errorf("instruction %s was deleted", d.ID)
			}
		}
	}
}
