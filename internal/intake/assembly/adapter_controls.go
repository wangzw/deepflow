package assembly

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/intake"
)

// flowControls implements intake's ports to flow's user controls over
// flow.Controls.Call.
type flowControls struct{ ctl flow.Controls }

func newFlowControls(c flow.Controls) intake.FlowControls { return flowControls{ctl: c} }

func newFlowItemControls(c flow.Controls) intake.FlowItemControls { return flowControls{ctl: c} }

// call sends c to flow for o and returns flow's reply as intake shows it and
// its detail. A request flow refuses as invalid is an error wrapping
// intake.ErrInvalidRequest that keeps flow's text naming the field; a reply
// that fails flow.ControlReply.Validate for the kind of c is a failure.
func (a flowControls) call(ctx context.Context, o intake.ControlOrigin, c flow.Control) (intake.ControlReply, flow.ControlDetail, error) {
	reply, err := a.ctl.Call(ctx, flow.ControlRequest{ID: o.Key, Conversation: o.Conversation, Words: o.Words, Control: c})
	switch {
	case errors.Is(err, flow.ErrInvalidRequest):
		return intake.ControlReply{}, nil, fmt.Errorf("%w: %w", intake.ErrInvalidRequest, err)
	case err != nil:
		return intake.ControlReply{}, nil, failure("flow", "call control", err)
	}
	if err := reply.Validate(c.Kind()); err != nil {
		return intake.ControlReply{}, nil, failure("flow", "check control reply", err)
	}
	return intake.ControlReply{Outcome: intake.ControlOutcome(reply.Outcome), Reason: reply.Reason}, reply.Detail, nil
}

func (a flowControls) reply(ctx context.Context, o intake.ControlOrigin, c flow.Control) (intake.ControlReply, error) {
	r, _, err := a.call(ctx, o, c)
	return r, err
}

func (a flowControls) RegisterProject(ctx context.Context, o intake.ControlOrigin, directory string) (intake.ProjectRegistration, error) {
	r, detail, err := a.call(ctx, o, flow.RegisterProject{Directory: directory})
	d, _ := detail.(flow.RegisterProjectDetail)
	return intake.ProjectRegistration{ControlReply: r, Project: d.Project, Remote: d.Remote}, err
}

func (a flowControls) SetPolicy(ctx context.Context, o intake.ControlOrigin, project ids.ProjectID, parameters json.RawMessage) (intake.PolicySet, error) {
	r, detail, err := a.call(ctx, o, flow.SetPolicy{Project: project, Parameters: parameters})
	d, _ := detail.(flow.SetPolicyDetail)
	return intake.PolicySet{ControlReply: r, MissingCredentials: d.MissingCredentials}, err
}

func (a flowControls) SubmitRequirement(ctx context.Context, o intake.ControlOrigin, s intake.RequirementSubmission) (intake.RequirementSubmitted, error) {
	r, detail, err := a.call(ctx, o, flow.SubmitRequirement{
		Project: s.Project, Statement: s.Statement, DesignDocument: s.DesignDocument, TargetBranch: s.TargetBranch,
		CompletionCriteria: s.CompletionCriteria,
	})
	d, _ := detail.(flow.SubmitRequirementDetail)
	return intake.RequirementSubmitted{ControlReply: r, Requirement: d.Requirement}, err
}

func (a flowControls) WithdrawRequirement(ctx context.Context, o intake.ControlOrigin, requirement ids.RequirementID) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.WithdrawRequirement{Requirement: requirement})
}

func (a flowControls) AnswerPending(ctx context.Context, o intake.ControlOrigin, p intake.PendingAnswer) (intake.PendingAnswered, error) {
	c := flow.AnswerPending{Pending: p.Pending, Choice: p.Choice, Content: p.Content}
	if p.Grant != nil {
		c.Grant = new(grantTerms(*p.Grant))
	}
	r, detail, err := a.call(ctx, o, c)
	d, _ := detail.(flow.AnswerPendingDetail)
	return intake.PendingAnswered{
		ControlReply: r, EarlierAnswer: d.EarlierAnswer, Grant: string(d.Grant), MissingCredentials: d.MissingCredentials,
	}, err
}

func (a flowControls) GiveGrant(ctx context.Context, o intake.ControlOrigin, g intake.GrantRequest) (intake.GrantGiven, error) {
	r, detail, err := a.call(ctx, o, flow.GiveGrant{Project: g.Project, Terms: grantTerms(g.GrantTerms)})
	d, _ := detail.(flow.GiveGrantDetail)
	return intake.GrantGiven{ControlReply: r, Grant: string(d.Grant), MissingCredentials: d.MissingCredentials}, err
}

func grantTerms(t intake.GrantTerms) flow.GrantTerms {
	return flow.GrantTerms{Scope: t.Scope, Until: t.Until, UntilRevoked: t.UntilRevoked, Credentials: t.Credentials}
}

func (a flowControls) RevokeGrant(ctx context.Context, o intake.ControlOrigin, grant string) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.RevokeGrant{Grant: flow.GrantID(grant)})
}

func (a flowControls) AddInstruction(ctx context.Context, o intake.ControlOrigin, project ids.ProjectID) (intake.InstructionAdded, error) {
	r, detail, err := a.call(ctx, o, flow.AddInstruction{Project: project, Words: o.Words})
	d, _ := detail.(flow.AddInstructionDetail)
	return intake.InstructionAdded{ControlReply: r, Instruction: string(d.Instruction)}, err
}

func (a flowControls) DeleteInstruction(ctx context.Context, o intake.ControlOrigin, instruction string) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.DeleteInstruction{Instruction: flow.InstructionID(instruction)})
}

func (a flowControls) HoldItem(ctx context.Context, o intake.ControlOrigin, item ids.ItemID) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.HoldItem{Item: item})
}

func (a flowControls) ReleaseHold(ctx context.Context, o intake.ControlOrigin, item ids.ItemID) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.ReleaseHold{Item: item})
}

func (a flowControls) PauseProject(ctx context.Context, o intake.ControlOrigin, project ids.ProjectID) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.PauseProject{Project: project})
}

func (a flowControls) ResumeProject(ctx context.Context, o intake.ControlOrigin, project ids.ProjectID) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.ResumeProject{Project: project})
}

func (a flowControls) HaltUnit(ctx context.Context, o intake.ControlOrigin, unit ids.ItemID) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.HaltUnit{Unit: unit})
}

func (a flowControls) AlightUnit(ctx context.Context, o intake.ControlOrigin, unit ids.ItemID) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.AlightUnit{Unit: unit})
}

func (a flowControls) SetPriority(ctx context.Context, o intake.ControlOrigin, unit ids.ItemID, priority string) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.SetPriority{Unit: unit, Priority: flow.Priority(priority)})
}

func (a flowControls) ChangeDependency(ctx context.Context, o intake.ControlOrigin, c intake.ControlDependencyChange) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.ChangeDependency{Unit: c.Unit, Add: dependencySpecs(c.Add), Remove: dependencySpecs(c.Remove)})
}

func dependencySpecs(ds []intake.ControlDependency) []flow.DependencySpec {
	if ds == nil {
		return nil
	}
	out := make([]flow.DependencySpec, len(ds))
	for i, d := range ds {
		out[i] = flow.DependencySpec{On: d.On, Until: d.Until, Blocks: d.Blocks, Reason: d.Reason}
	}
	return out
}

func (a flowControls) CancelUnit(ctx context.Context, o intake.ControlOrigin, unit ids.ItemID) (intake.ControlCancelReply, error) {
	r, detail, err := a.call(ctx, o, flow.CancelUnit{Unit: unit})
	d, _ := detail.(flow.CancelDetail)
	return intake.ControlCancelReply{ControlReply: r, Landed: d.Landed}, err
}

func (a flowControls) ReopenTask(ctx context.Context, o intake.ControlOrigin, task ids.ItemID) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.ReopenTask{Task: task})
}

func (a flowControls) Retry(ctx context.Context, o intake.ControlOrigin, t intake.ControlRetryTarget) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.Retry{Target: flow.RetryTarget{Action: t.Action, Session: t.Session, Dispatch: t.Dispatch}})
}

func (a flowControls) DiscardSession(ctx context.Context, o intake.ControlOrigin, session ids.SessionID) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.DiscardSession{Session: session})
}

func (a flowControls) InterruptRun(ctx context.Context, o intake.ControlOrigin, run ids.RunID) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.InterruptRun{Run: run})
}

func (a flowControls) TerminateRun(ctx context.Context, o intake.ControlOrigin, run ids.RunID) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.TerminateRun{Run: run})
}

func (a flowControls) CorrectLedger(ctx context.Context, o intake.ControlOrigin, c intake.ControlLedgerCorrection) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.CorrectLedger{
		Event: c.Event, Decision: c.Decision, Reason: c.Reason, EventFix: eventFix(c.EventFix), DecisionFix: decisionFix(c.DecisionFix),
	})
}

func eventFix(f *intake.ControlEventFix) *flow.EventFix {
	if f == nil {
		return nil
	}
	out := &flow.EventFix{Reason: f.Reason, IssueTexts: f.IssueTexts}
	if c := f.Cause; c != nil {
		out.Cause = &flow.EventCause{
			Event: c.Event, Decision: c.Decision, Pending: c.Pending, Run: c.Run, TrainReport: c.TrainReport, Control: c.Control,
		}
	}
	return out
}

func decisionFix(f *intake.ControlDecisionFix) *flow.DecisionFix {
	if f == nil {
		return nil
	}
	out := &flow.DecisionFix{Question: f.Question, Options: f.Options, Choice: f.Choice, Rationale: f.Rationale, Undo: f.Undo}
	if b := f.Basis; b != nil {
		out.Basis = &flow.DecisionBasis{Grant: flow.GrantID(b.Grant), Pending: b.Pending}
	}
	return out
}

func (a flowControls) DeleteEvent(ctx context.Context, o intake.ControlOrigin, event ids.EventID, reason string) (intake.ControlReply, error) {
	return a.reply(ctx, o, flow.DeleteEvent{Event: event, Reason: reason})
}
