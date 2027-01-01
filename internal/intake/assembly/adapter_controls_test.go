package assembly

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
	"github.com/wangzw/deepflow/internal/intake"
)

const controlWords = "please do it, as I said"

// controlCase is one call of a control adapter: the reply flow gives for the
// payload's kind, the payload flow must receive, and what the adapter returns.
type controlCase struct {
	name    string
	reply   flow.ControlReply
	payload flow.Control
	call    func(context.Context, intake.ControlOrigin) (any, error)
	want    any
}

func controlOrigin(conv ids.ConversationID, key string) intake.ControlOrigin {
	return intake.ControlOrigin{Key: ids.IdempotencyKey(string(conv) + ":" + key), Conversation: conv, Words: controlWords}
}

func runControlCases(t *testing.T, f *flowtest.Fake, cases []controlCase) {
	t.Helper()
	ctx, conv := context.Background(), ids.New[ids.ConversationID]()
	for _, tc := range cases {
		must(t, f.SetReply(tc.payload.Kind(), tc.reply))
		o := controlOrigin(conv, tc.name)
		got, err := tc.call(ctx, o)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s = %+v, %v; want %+v", tc.name, got, err, tc.want)
		}
		want := flow.ControlRequest{ID: o.Key, Conversation: conv, Words: controlWords, Control: tc.payload}
		if c := lastFlowCall(t, f); c.Method != "Call" || !reflect.DeepEqual(c.Request, want) {
			t.Errorf("%s: last call %s %+v; want Call %+v", tc.name, c.Method, c.Request, want)
		}
	}
}

var (
	appliedReply = intake.ControlReply{Outcome: intake.ControlApplied}
	pendingReply = intake.ControlReply{Outcome: intake.ControlPending}
)

// TestFlowControlsBuildPayloads checks, for every method of FlowControls, the
// request flow receives and flow's reply and detail mapped back.
func TestFlowControlsBuildPayloads(t *testing.T) {
	f := &flowtest.Fake{}
	a := newFlowControls(f)
	project, requirement, pending := ids.New[ids.ProjectID](), ids.New[ids.RequirementID](), ids.New[ids.PendingID]()
	grant, instruction := flow.GrantID(ids.New[ids.ItemID]()), flow.InstructionID(ids.New[ids.ItemID]())
	until := flowNow.Add(24 * time.Hour)
	terms := intake.GrantTerms{Scope: "push to main", Until: &until, Credentials: []string{"gh-token"}}
	flowTerms := flow.GrantTerms{Scope: "push to main", Until: &until, Credentials: []string{"gh-token"}}
	forever := intake.GrantTerms{Scope: "open pull requests", UntilRevoked: true}
	params := json.RawMessage(`{"engineers":3}`)
	submission := intake.RequirementSubmission{
		Project: project, Statement: "add a login page", DesignDocument: "docs/login.md", TargetBranch: "main", CompletionCriteria: "the login test passes",
	}
	answer := intake.PendingAnswer{Pending: pending, Choice: "yes", Content: "go ahead", Grant: &terms}
	refused := flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "already answered", Detail: flow.AnswerPendingDetail{EarlierAnswer: "no"}}
	runControlCases(t, f, []controlCase{
		{
			"register",
			flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.RegisterProjectDetail{Project: project, Remote: "git@host:p.git"}},
			flow.RegisterProject{Directory: "/srv/p"},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.RegisterProject(ctx, o, "/srv/p")
			},
			intake.ProjectRegistration{ControlReply: appliedReply, Project: project, Remote: "git@host:p.git"},
		},
		{
			"policy",
			flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.SetPolicyDetail{MissingCredentials: []string{"npm-token"}}},
			flow.SetPolicy{Project: project, Parameters: params},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.SetPolicy(ctx, o, project, params)
			},
			intake.PolicySet{ControlReply: appliedReply, MissingCredentials: []string{"npm-token"}},
		},
		{
			"submit",
			flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.SubmitRequirementDetail{Requirement: requirement}},
			flow.SubmitRequirement{
				Project: project, Statement: "add a login page", DesignDocument: "docs/login.md", TargetBranch: "main", CompletionCriteria: "the login test passes",
			},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.SubmitRequirement(ctx, o, submission)
			},
			intake.RequirementSubmitted{ControlReply: appliedReply, Requirement: requirement},
		},
		{
			"submit-pending",
			flow.ControlReply{Outcome: flow.OutcomePending},
			flow.SubmitRequirement{Project: project, Statement: "add a logout button"},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.SubmitRequirement(ctx, o, intake.RequirementSubmission{Project: project, Statement: "add a logout button"})
			},
			intake.RequirementSubmitted{ControlReply: pendingReply},
		},
		{
			"withdraw",
			flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "the requirement has landed"},
			flow.WithdrawRequirement{Requirement: requirement},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.WithdrawRequirement(ctx, o, requirement)
			},
			intake.ControlReply{Outcome: intake.ControlNotApplied, Reason: "the requirement has landed"},
		},
		{
			"answer",
			flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.AnswerPendingDetail{Grant: grant, MissingCredentials: []string{"gh-token"}}},
			flow.AnswerPending{Pending: pending, Choice: "yes", Content: "go ahead", Grant: &flowTerms},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) { return a.AnswerPending(ctx, o, answer) },
			intake.PendingAnswered{ControlReply: appliedReply, Grant: string(grant), MissingCredentials: []string{"gh-token"}},
		},
		{
			"answer-again", refused,
			flow.AnswerPending{Pending: pending, Content: "go ahead"},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.AnswerPending(ctx, o, intake.PendingAnswer{Pending: pending, Content: "go ahead"})
			},
			intake.PendingAnswered{ControlReply: intake.ControlReply{Outcome: intake.ControlNotApplied, Reason: "already answered"}, EarlierAnswer: "no"},
		},
		{
			"grant",
			flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.GiveGrantDetail{Grant: grant, MissingCredentials: []string{"gh-token"}}},
			flow.GiveGrant{Project: project, Terms: flowTerms},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.GiveGrant(ctx, o, intake.GrantRequest{Project: project, GrantTerms: terms})
			},
			intake.GrantGiven{ControlReply: appliedReply, Grant: string(grant), MissingCredentials: []string{"gh-token"}},
		},
		{
			"grant-forever",
			flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.GiveGrantDetail{Grant: grant}},
			flow.GiveGrant{Project: project, Terms: flow.GrantTerms{Scope: "open pull requests", UntilRevoked: true}},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.GiveGrant(ctx, o, intake.GrantRequest{Project: project, GrantTerms: forever})
			},
			intake.GrantGiven{ControlReply: appliedReply, Grant: string(grant)},
		},
		{
			"revoke",
			flow.ControlReply{Outcome: flow.OutcomePending},
			flow.RevokeGrant{Grant: grant},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.RevokeGrant(ctx, o, string(grant))
			},
			pendingReply,
		},
		{
			"instruct",
			flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.AddInstructionDetail{Instruction: instruction}},
			flow.AddInstruction{Project: project, Words: controlWords},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.AddInstruction(ctx, o, project)
			},
			intake.InstructionAdded{ControlReply: appliedReply, Instruction: string(instruction)},
		},
		{
			"uninstruct",
			flow.ControlReply{Outcome: flow.OutcomeApplied},
			flow.DeleteInstruction{Instruction: instruction},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.DeleteInstruction(ctx, o, string(instruction))
			},
			appliedReply,
		},
	})
}

// TestItemControlsBuildPayloads checks, for every method of FlowItemControls,
// the request flow receives and flow's reply and detail mapped back.
func TestItemControlsBuildPayloads(t *testing.T) {
	f := &flowtest.Fake{}
	a := newFlowItemControls(f)
	item, unit, task, other := ids.New[ids.ItemID](), ids.New[ids.ItemID](), ids.New[ids.ItemID](), ids.New[ids.ItemID]()
	project, session, run := ids.New[ids.ProjectID](), ids.New[ids.SessionID](), ids.New[ids.RunID]()
	event, decision, pending := ids.New[ids.EventID](), ids.New[ids.DecisionID](), ids.New[ids.PendingID]()
	grant := ids.New[ids.ItemID]()
	reason, question := "the reason was wrong", "merge now?"
	applied := flow.ControlReply{Outcome: flow.OutcomeApplied}
	change := intake.ControlDependencyChange{
		Unit:   unit,
		Add:    []intake.ControlDependency{{On: other, Until: "landed", Blocks: "board", Reason: "needs its schema"}},
		Remove: []intake.ControlDependency{{On: task, Until: "approved", Blocks: "start"}},
	}
	eventFix := intake.ControlLedgerCorrection{
		Reason: "typo", Event: event,
		EventFix: &intake.ControlEventFix{Reason: &reason, Cause: &intake.ControlEventCause{Run: run}, IssueTexts: map[string]string{"12": "fixed text"}},
	}
	grantFix := intake.ControlLedgerCorrection{
		Reason: "wrong basis", Decision: decision,
		DecisionFix: &intake.ControlDecisionFix{Question: &question, Options: []string{"yes", "no"}, Basis: &intake.ControlDecisionBasis{Grant: string(grant)}},
	}
	pendingFix := intake.ControlLedgerCorrection{
		Reason: "wrong basis", Decision: decision, DecisionFix: &intake.ControlDecisionFix{Basis: &intake.ControlDecisionBasis{Pending: pending}},
	}
	runControlCases(t, f, []controlCase{
		{
			"hold", applied,
			flow.HoldItem{Item: item},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) { return a.HoldItem(ctx, o, item) }, appliedReply,
		},
		{
			"release",
			flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "no hold of the user"},
			flow.ReleaseHold{Item: item},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) { return a.ReleaseHold(ctx, o, item) },
			intake.ControlReply{Outcome: intake.ControlNotApplied, Reason: "no hold of the user"},
		},
		{
			"pause",
			flow.ControlReply{Outcome: flow.OutcomePending},
			flow.PauseProject{Project: project},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) { return a.PauseProject(ctx, o, project) }, pendingReply,
		},
		{
			"resume", applied,
			flow.ResumeProject{Project: project},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.ResumeProject(ctx, o, project)
			}, appliedReply,
		},
		{
			"halt", applied,
			flow.HaltUnit{Unit: unit},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) { return a.HaltUnit(ctx, o, unit) }, appliedReply,
		},
		{
			"alight", applied,
			flow.AlightUnit{Unit: unit},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) { return a.AlightUnit(ctx, o, unit) }, appliedReply,
		},
		{
			"priority", applied,
			flow.SetPriority{Unit: unit, Priority: flow.PriorityHigh},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.SetPriority(ctx, o, unit, "high")
			}, appliedReply,
		},
		{
			"dependency", applied,
			flow.ChangeDependency{
				Unit:   unit,
				Add:    []flow.DependencySpec{{On: other, Until: "landed", Blocks: "board", Reason: "needs its schema"}},
				Remove: []flow.DependencySpec{{On: task, Until: "approved", Blocks: "start"}},
			},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.ChangeDependency(ctx, o, change)
			}, appliedReply,
		},
		{
			"dependency-add", applied,
			flow.ChangeDependency{Unit: unit, Add: []flow.DependencySpec{{On: other, Until: "landed", Blocks: "board", Reason: "needs its schema"}}},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.ChangeDependency(ctx, o, intake.ControlDependencyChange{Unit: unit, Add: change.Add})
			},
			appliedReply,
		},
		{
			"cancel",
			flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "the unit landed", Detail: flow.CancelDetail{Landed: true}},
			flow.CancelUnit{Unit: unit},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) { return a.CancelUnit(ctx, o, unit) },
			intake.ControlCancelReply{ControlReply: intake.ControlReply{Outcome: intake.ControlNotApplied, Reason: "the unit landed"}, Landed: true},
		},
		{
			"cancel-applied", applied,
			flow.CancelUnit{Unit: other},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) { return a.CancelUnit(ctx, o, other) },
			intake.ControlCancelReply{ControlReply: appliedReply},
		},
		{
			"reopen", applied,
			flow.ReopenTask{Task: task},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) { return a.ReopenTask(ctx, o, task) }, appliedReply,
		},
		{
			"retry",
			flow.ControlReply{Outcome: flow.OutcomePending},
			flow.Retry{Target: flow.RetryTarget{Session: session}},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.Retry(ctx, o, intake.ControlRetryTarget{Session: session})
			},
			pendingReply,
		},
		{
			"retry-action", applied,
			flow.Retry{Target: flow.RetryTarget{Action: "push-7"}},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.Retry(ctx, o, intake.ControlRetryTarget{Action: "push-7"})
			},
			appliedReply,
		},
		{
			"discard", applied,
			flow.DiscardSession{Session: session},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.DiscardSession(ctx, o, session)
			}, appliedReply,
		},
		{
			"interrupt", applied,
			flow.InterruptRun{Run: run},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) { return a.InterruptRun(ctx, o, run) }, appliedReply,
		},
		{
			"terminate", applied,
			flow.TerminateRun{Run: run},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) { return a.TerminateRun(ctx, o, run) }, appliedReply,
		},
		{
			"correct-event", applied,
			flow.CorrectLedger{
				Event: event, Reason: "typo",
				EventFix: &flow.EventFix{Reason: &reason, Cause: &flow.EventCause{Run: run}, IssueTexts: map[string]string{"12": "fixed text"}},
			},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.CorrectLedger(ctx, o, eventFix)
			}, appliedReply,
		},
		{
			"correct-decision", applied,
			flow.CorrectLedger{
				Decision: decision, Reason: "wrong basis",
				DecisionFix: &flow.DecisionFix{Question: &question, Options: []string{"yes", "no"}, Basis: &flow.DecisionBasis{Grant: flow.GrantID(grant)}},
			},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.CorrectLedger(ctx, o, grantFix)
			}, appliedReply,
		},
		{
			"correct-basis", applied,
			flow.CorrectLedger{Decision: decision, Reason: "wrong basis", DecisionFix: &flow.DecisionFix{Basis: &flow.DecisionBasis{Pending: pending}}},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.CorrectLedger(ctx, o, pendingFix)
			}, appliedReply,
		},
		{
			"delete-event", applied,
			flow.DeleteEvent{Event: event, Reason: "recorded twice"},
			func(ctx context.Context, o intake.ControlOrigin) (any, error) {
				return a.DeleteEvent(ctx, o, event, "recorded twice")
			},
			appliedReply,
		},
	})
}

func wantInvalid(t *testing.T, what string, err error, text string) {
	t.Helper()
	if !errors.Is(err, intake.ErrInvalidRequest) || !errors.Is(err, flow.ErrInvalidRequest) || !strings.Contains(err.Error(), text) {
		t.Errorf("%s: error %v; want intake.ErrInvalidRequest with flow's text %q", what, err, text)
	}
}

func wantControlFailure(t *testing.T, what string, err, cause error, text string) {
	t.Helper()
	wantFailure(t, what, err, cause, text)
	if errors.Is(err, intake.ErrInvalidRequest) {
		t.Errorf("%s: error %v matches intake.ErrInvalidRequest; want a failure", what, err)
	}
}

// TestControlAdaptersMapErrors checks that flow's refusal of an invalid
// request is intake's invalid request with flow's text in both groups, and
// that an identifier conflict and any other error of flow are failures hiding
// flow's text.
func TestControlAdaptersMapErrors(t *testing.T) {
	ctx, conv := context.Background(), ids.New[ids.ConversationID]()
	f := &flowtest.Fake{}
	controls, items := newFlowControls(f), newFlowItemControls(f)
	project, unit := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
	calls := len(f.Calls())

	_, err := items.SetPriority(ctx, controlOrigin(conv, "priority"), unit, "urgent")
	wantInvalid(t, "SetPriority(urgent)", err, `priority: unknown "urgent"`)
	got, err := controls.GiveGrant(ctx, controlOrigin(conv, "grant"), intake.GrantRequest{Project: project, GrantTerms: intake.GrantTerms{Scope: "push"}})
	wantInvalid(t, "GiveGrant(no end)", err, "until: exactly one of a non-zero until and until revoked is required")
	if !reflect.DeepEqual(got, intake.GrantGiven{}) {
		t.Errorf("GiveGrant(no end) = %+v; want the zero reply", got)
	}
	if n := len(f.Calls()); n != calls+2 {
		t.Errorf("flow calls = %d; want %d", n, calls+2)
	}

	_, err = items.HoldItem(ctx, controlOrigin(conv, "dup"), unit)
	must(t, err)
	_, err = items.PauseProject(ctx, controlOrigin(conv, "dup"), project)
	wantControlFailure(t, "PauseProject(key of a hold)", err, flow.ErrIDConflict, "intake: flow: call control")
	_, err = controls.RevokeGrant(ctx, controlOrigin(conv, "dup"), string(ids.New[ids.ItemID]()))
	wantControlFailure(t, "RevokeGrant(key of a hold)", err, flow.ErrIDConflict, "intake: flow: call control")

	f.SetError(flow.ControlHaltUnit, errFlow)
	_, err = items.HaltUnit(ctx, controlOrigin(conv, "halt"), unit)
	wantControlFailure(t, "HaltUnit(failure)", err, errFlow, "intake: flow: call control")
	f.SetError(flow.ControlRegisterProject, errFlow)
	reg, err := controls.RegisterProject(ctx, controlOrigin(conv, "register"), "/srv/p")
	wantControlFailure(t, "RegisterProject(failure)", err, errFlow, "intake: flow: call control")
	if !reflect.DeepEqual(reg, intake.ProjectRegistration{}) {
		t.Errorf("RegisterProject(failure) = %+v; want the zero reply", reg)
	}
}

// TestControlAdaptersValidateReplies checks that a reply flow's
// ControlReply.Validate refuses for the control's kind is a failure, not an
// invalid request, in both groups.
func TestControlAdaptersValidateReplies(t *testing.T) {
	ctx, conv := context.Background(), ids.New[ids.ConversationID]()
	f := &flowtest.Fake{}
	unit, pending := ids.New[ids.ItemID](), ids.New[ids.PendingID]()
	with := func(r flow.ControlReply) replying { return replying{Fake: f, reply: r} }
	for _, tc := range []struct {
		name string
		call func(o intake.ControlOrigin) error
	}{
		{"register-project pending", func(o intake.ControlOrigin) error {
			_, err := newFlowControls(with(flow.ControlReply{Outcome: flow.OutcomePending})).RegisterProject(ctx, o, "/srv/p")
			return err
		}},
		{"not-applied without reason", func(o intake.ControlOrigin) error {
			_, err := newFlowItemControls(with(flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: " "})).HoldItem(ctx, o, unit)
			return err
		}},
		{"detail of another kind", func(o intake.ControlOrigin) error {
			r := flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.GiveGrantDetail{Grant: flow.GrantID(ids.New[ids.ItemID]())}}
			_, err := newFlowControls(with(r)).AnswerPending(ctx, o, intake.PendingAnswer{Pending: pending, Choice: "yes"})
			return err
		}},
		{"tell outcome on a cancel", func(o intake.ControlOrigin) error {
			r := flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.TellDetail{Outcome: flow.TellDelivered}}
			_, err := newFlowItemControls(with(r)).CancelUnit(ctx, o, unit)
			return err
		}},
		{"unknown outcome", func(o intake.ControlOrigin) error {
			_, err := newFlowItemControls(with(flow.ControlReply{Outcome: "done"})).ReopenTask(ctx, o, unit)
			return err
		}},
	} {
		err := tc.call(controlOrigin(conv, strings.ReplaceAll(tc.name, " ", "-")))
		wantControlFailure(t, tc.name, err, flow.ErrInvalidRequest, "intake: flow: check control reply")
	}
}

// TestFlowAcceptsIntakeControlValues checks that flow's payload validation
// accepts the payloads the adapter builds for every priority, until and
// blocks value the control tools accept.
func TestFlowAcceptsIntakeControlValues(t *testing.T) {
	ctx, conv := context.Background(), ids.New[ids.ConversationID]()
	f := &flowtest.Fake{}
	a := newFlowItemControls(f)
	unit, on := ids.New[ids.ItemID](), ids.New[ids.ItemID]()
	priorities, untils, blocks := intake.ControlValues()
	if len(priorities) == 0 || len(untils) == 0 || len(blocks) == 0 {
		t.Fatalf("ControlValues() = %q, %q, %q; want every list non-empty", priorities, untils, blocks)
	}
	n := 0
	accepted := func(what string, call func(o intake.ControlOrigin) (intake.ControlReply, error), want flow.Control) {
		t.Helper()
		n++
		if _, err := call(controlOrigin(conv, strconv.Itoa(n))); err != nil {
			t.Errorf("%s: %v", what, err)
		}
		c := lastFlowCall(t, f)
		if !reflect.DeepEqual(c.Request.Control, want) {
			t.Errorf("%s: payload %+v; want %+v", what, c.Request.Control, want)
		} else if err := c.Request.Control.Validate(); err != nil {
			t.Errorf("%s: flow refuses the payload: %v", what, err)
		}
	}
	for _, p := range priorities {
		accepted("SetPriority("+p+")", func(o intake.ControlOrigin) (intake.ControlReply, error) {
			return a.SetPriority(ctx, o, unit, p)
		}, flow.SetPriority{Unit: unit, Priority: flow.Priority(p)})
	}
	for _, u := range untils {
		for _, b := range blocks {
			d := intake.ControlDependency{On: on, Until: u, Blocks: b, Reason: "needs its schema"}
			spec := flow.DependencySpec{On: on, Until: u, Blocks: b, Reason: "needs its schema"}
			accepted("add "+u+" "+b, func(o intake.ControlOrigin) (intake.ControlReply, error) {
				return a.ChangeDependency(ctx, o, intake.ControlDependencyChange{Unit: unit, Add: []intake.ControlDependency{d}})
			}, flow.ChangeDependency{Unit: unit, Add: []flow.DependencySpec{spec}})
			d.Reason, spec.Reason = "", ""
			accepted("remove "+u+" "+b, func(o intake.ControlOrigin) (intake.ControlReply, error) {
				return a.ChangeDependency(ctx, o, intake.ControlDependencyChange{Unit: unit, Remove: []intake.ControlDependency{d}})
			}, flow.ChangeDependency{Unit: unit, Remove: []flow.DependencySpec{spec}})
		}
	}
}
