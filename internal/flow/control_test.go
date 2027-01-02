package flow_test

import (
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
)

// init adds the enums of the control files to the checks of
// TestVocabularyEnums.
func init() {
	enums["ControlKind"] = enum(flow.ParseControlKind)
	enums["ControlOutcome"] = enum(flow.ParseControlOutcome)
	enums["TellOutcome"] = enum(flow.ParseTellOutcome)
}

const (
	convID        = ids.ConversationID("5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d")
	sessionID     = ids.SessionID("6b7c8d9e-0f1a-4b2c-9d3e-4f5a6b7c8d9e")
	runID         = ids.RunID("7c8d9e0f-1a2b-4c3d-8e4f-5a6b7c8d9e0f")
	pendingID     = ids.PendingID("8d9e0f1a-2b3c-4d4e-9f5a-6b7c8d9e0f1a")
	requirementID = ids.RequirementID("9e0f1a2b-3c4d-4e5f-8a6b-7c8d9e0f1a2b")
	eventID       = ids.EventID("0f1a2b3c-4d5e-4f6a-9b7c-8d9e0f1a2b3c")
	decisionID    = ids.DecisionID("1a2b3c4d-5e6f-4a7b-8c8d-9e0f1a2b3c4d")
	grantID       = flow.GrantID("2b3c4d5e-6f7a-4b8c-9d9e-0f1a2b3c4d5e")
	instructionID = flow.InstructionID("3c4d5e6f-7a8b-4c9d-8e0f-1a2b3c4d5e6f")
)

var until = time.Date(2027, 3, 1, 12, 0, 0, 0, time.UTC)

func ptr[T any](v T) *T { return &v }

// samples returns one valid payload of every control kind, in the order of
// the kinds.
func samples() []flow.Control {
	return []flow.Control{
		flow.RegisterProject{Directory: "/srv/projects/app"},
		flow.SubmitRequirement{
			Project: project, Statement: "add a login page", DesignDocument: "docs/login.md",
			TargetBranch: "main", CompletionCriteria: "a user can log in",
		},
		flow.WithdrawRequirement{Requirement: requirementID},
		flow.AnswerPending{
			Pending: pendingID, Choice: "continue", Content: "go on with it",
			Grant: &flow.GrantTerms{Scope: "push release tags", UntilRevoked: true, Credentials: []string{"REGISTRY_USER"}},
		},
		flow.GiveGrant{Project: project, Terms: flow.GrantTerms{Scope: "publish releases", Until: ptr(until)}},
		flow.RevokeGrant{Grant: grantID},
		flow.AddInstruction{Project: project, Words: "check the migration notes when comparing plans"},
		flow.DeleteInstruction{Instruction: instructionID},
		flow.TellSession{Session: sessionID, Text: "use the new schema"},
		flow.HoldItem{Item: unitA},
		flow.ReleaseHold{Item: unitA},
		flow.PauseProject{Project: project},
		flow.ResumeProject{Project: project},
		flow.HaltUnit{Unit: unitA},
		flow.AlightUnit{Unit: unitA},
		flow.SetPriority{Unit: unitA, Priority: flow.PriorityHigh},
		flow.ChangeDependency{
			Unit:   unitA,
			Add:    []flow.DependencySpec{{On: unitB, Until: "approved", Blocks: "start", Reason: "uses its schema"}},
			Remove: []flow.DependencySpec{{On: unitB, Until: "landed", Blocks: "start"}},
		},
		flow.CancelUnit{Unit: unitA},
		flow.ReopenTask{Task: unitB},
		flow.Retry{Target: flow.RetryTarget{Action: "start-session:7"}},
		flow.DiscardSession{Session: sessionID},
		flow.InterruptRun{Run: runID},
		flow.TerminateRun{Run: runID},
		flow.DiscardConversation{Conversation: convID, Session: sessionID},
		flow.SetPolicy{Project: project, Parameters: json.RawMessage(`{"engineers":3,"train":{"max-segments":2}}`)},
		flow.CorrectLedger{
			Event: eventID, Reason: "the reason named the wrong unit",
			EventFix: &flow.EventFix{
				Reason: ptr("waits for the schema unit"), Cause: &flow.EventCause{Decision: decisionID},
				IssueTexts: map[string]string{"i1": "the test does not cover an empty list"},
			},
		},
		flow.DeleteEvent{Event: eventID, Reason: "registered on the wrong unit"},
	}
}

// moreSamples returns valid payloads in the forms samples leaves out.
func moreSamples() []flow.Control {
	return []flow.Control{
		flow.AnswerPending{Pending: pendingID, Content: "not now"},
		flow.Retry{Target: flow.RetryTarget{Session: sessionID}},
		flow.Retry{Target: flow.RetryTarget{Dispatch: project}},
		flow.CorrectLedger{
			Decision: decisionID, Reason: "the rationale was cut off",
			DecisionFix: &flow.DecisionFix{
				Question: ptr("which schema"), Options: []string{"old", "new"}, Choice: ptr("new"),
				Rationale: ptr("the old one is gone"), Undo: ptr("cannot be undone"),
				Basis: &flow.DecisionBasis{Grant: grantID},
			},
		},
		flow.CorrectLedger{
			Event: eventID, Reason: "the cause was a train report",
			EventFix: &flow.EventFix{Cause: &flow.EventCause{TrainReport: 12}},
		},
		flow.CorrectLedger{
			Decision: decisionID, Reason: "the basis was the answer",
			DecisionFix: &flow.DecisionFix{Options: []string{}, Basis: &flow.DecisionBasis{Pending: pendingID}},
		},
	}
}

// designControls maps each control of the row 用户的控制 of design-flow
// "输入的清单" to its control kinds.
var designControls = map[string][]flow.ControlKind{
	"登记项目":       {flow.ControlRegisterProject},
	"提交需求":       {flow.ControlSubmitRequirement},
	"撤回需求":       {flow.ControlWithdrawRequirement},
	"答复待定事项":     {flow.ControlAnswerPending},
	"授予授权":       {flow.ControlGiveGrant},
	"收回授权":       {flow.ControlRevokeGrant},
	"增加和删除项目的指示": {flow.ControlAddInstruction, flow.ControlDeleteInstruction},
	"向会话发话":      {flow.ControlTellSession},
	"搁置条目":       {flow.ControlHoldItem},
	"解除条目":       {flow.ControlReleaseHold},
	"暂停项目":       {flow.ControlPauseProject},
	"恢复项目":       {flow.ControlResumeProject},
	"叫停单元":       {flow.ControlHaltUnit},
	"让单元下车":      {flow.ControlAlightUnit},
	"改优先级":       {flow.ControlSetPriority},
	"改单元的依赖":     {flow.ControlChangeDependency},
	"撤销单元":       {flow.ControlCancelUnit},
	"重开任务":       {flow.ControlReopenTask},
	"重试":         {flow.ControlRetry},
	"丢弃会话":       {flow.ControlDiscardSession},
	"中断运行":       {flow.ControlInterruptRun},
	"终止运行":       {flow.ControlTerminateRun},
	"丢弃助理对话":     {flow.ControlDiscardConversation},
	"设定策略参数":     {flow.ControlSetPolicy},
	"更正账上的内容":    {flow.ControlCorrectLedger},
	"删除账上的事件":    {flow.ControlDeleteEvent},
}

// TestControlKindsCoverDesign checks that every control of design-flow's row
// 用户的控制 maps to a control kind and that every control kind is reached.
func TestControlKindsCoverDesign(t *testing.T) {
	doc, err := os.ReadFile("../../docs/design/modules/design-flow.md")
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(doc), "\n")
	start := slices.Index(lines, "### 输入的清单")
	if start < 0 {
		t.Fatal(`design-flow has no section "输入的清单"`)
	}
	row := slices.IndexFunc(lines[start:], func(l string) bool { return strings.HasPrefix(l, "| 用户的控制 |") })
	if row < 0 {
		t.Fatal("the section has no row 用户的控制")
	}
	cells := strings.Split(lines[start+row], "|")
	segments := strings.Split(strings.TrimSpace(cells[2]), "；")
	if len(segments) != 26 {
		t.Errorf("read %d controls %q, want 26", len(segments), segments)
	}

	reached := map[flow.ControlKind]bool{}
	for _, s := range segments {
		kinds := designControls[s]
		if len(kinds) == 0 {
			t.Errorf("control %q maps to no control kind", s)
		}
		for _, k := range kinds {
			reached[k] = true
		}
	}
	for s := range designControls {
		if !slices.Contains(segments, s) {
			t.Errorf("mapped control %q is not in the row", s)
		}
	}
	for _, s := range constantTexts(t)["ControlKind"] {
		if !reached[flow.ControlKind(s)] {
			t.Errorf("control kind %q is reached by no control of the design", s)
		}
	}
}

// TestControlRequestValidate checks that valid requests of every kind pass,
// whatever the length of the user's words, and that each malformed part of a
// request or a payload is refused naming the field.
func TestControlRequestValidate(t *testing.T) {
	key := ids.IdempotencyKey(string(convID) + ":call-1")
	request := func(c flow.Control) flow.ControlRequest {
		r := flow.ControlRequest{ID: key, Conversation: convID, Words: strings.Repeat("用户的话", 50000), Control: c}
		if c != nil && c.Kind() == flow.ControlDiscardConversation {
			r.Conversation, r.Words = "", ""
		}
		return r
	}
	for _, c := range append(samples(), moreSamples()...) {
		if err := request(c).Validate(); err != nil {
			t.Errorf("%s: %v", c.Kind(), err)
		}
	}

	requestCases := []struct {
		name  string
		edit  func(*flow.ControlRequest)
		field string
	}{
		{"missing id", func(r *flow.ControlRequest) { r.ID = "" }, "id"},
		{"blank in id", func(r *flow.ControlRequest) { r.ID = "a b" }, "id"},
		{"id over 255 bytes", func(r *flow.ControlRequest) { r.ID = ids.IdempotencyKey(strings.Repeat("k", 256)) }, "id"},
		{"nil control", func(r *flow.ControlRequest) { r.Control = nil }, "control"},
		{"missing conversation", func(r *flow.ControlRequest) { r.Conversation = "" }, "conversation"},
		{"malformed conversation", func(r *flow.ControlRequest) { r.Conversation = "c1" }, "conversation"},
		{"discard with a conversation", func(r *flow.ControlRequest) {
			r.Control = flow.DiscardConversation{Conversation: convID, Session: sessionID}
		}, "conversation"},
	}
	for _, c := range requestCases {
		t.Run(c.name, func(t *testing.T) {
			r := request(flow.HoldItem{Item: unitA})
			c.edit(&r)
			wantInvalid(t, r.Validate(), c.field)
		})
	}

	terms := flow.GrantTerms{Scope: "publish", UntilRevoked: true}
	withTerms := func(edit func(*flow.GrantTerms)) flow.GiveGrant {
		g := flow.GiveGrant{Project: project, Terms: terms}
		edit(&g.Terms)
		return g
	}
	dep := flow.DependencySpec{On: unitB, Until: "approved", Blocks: "start", Reason: "uses it"}
	withDep := func(edit func(*flow.DependencySpec)) flow.ChangeDependency {
		d := dep
		edit(&d)
		return flow.ChangeDependency{Unit: unitA, Add: []flow.DependencySpec{d}}
	}
	eventFix := func(f flow.EventFix) flow.CorrectLedger {
		return flow.CorrectLedger{Event: eventID, Reason: "wrong", EventFix: &f}
	}
	decisionFix := func(f flow.DecisionFix) flow.CorrectLedger {
		return flow.CorrectLedger{Decision: decisionID, Reason: "wrong", DecisionFix: &f}
	}
	payloadCases := []struct {
		name    string
		control flow.Control
		field   string
	}{
		{"register without directory", flow.RegisterProject{Directory: " "}, "directory"},
		{"submit without project", flow.SubmitRequirement{Statement: "s"}, "project"},
		{"submit without statement", flow.SubmitRequirement{Project: project}, "statement"},
		{"withdraw without requirement", flow.WithdrawRequirement{}, "requirement"},
		{"answer without pending", flow.AnswerPending{Choice: "yes"}, "pending"},
		{"answer without choice or content", flow.AnswerPending{Pending: pendingID, Content: " "}, "choice"},
		{"answer with a grant without end", flow.AnswerPending{
			Pending: pendingID, Choice: "yes", Grant: &flow.GrantTerms{Scope: "s"},
		}, "until"},
		{"grant without project", flow.GiveGrant{Terms: terms}, "project"},
		{"grant without scope", withTerms(func(g *flow.GrantTerms) { g.Scope = "" }), "scope"},
		{"grant with both ends", withTerms(func(g *flow.GrantTerms) { g.Until = ptr(until) }), "until"},
		{"grant with neither end", withTerms(func(g *flow.GrantTerms) { g.UntilRevoked = false }), "until"},
		{"grant until the zero time", withTerms(func(g *flow.GrantTerms) {
			g.UntilRevoked, g.Until = false, &time.Time{}
		}), "until"},
		{"grant with an empty credential", withTerms(func(g *flow.GrantTerms) { g.Credentials = []string{""} }), "credentials"},
		{"grant naming a credential twice", withTerms(func(g *flow.GrantTerms) {
			g.Credentials = []string{"A_KEY", "A_KEY"}
		}), "credentials"},
		{"revoke without grant", flow.RevokeGrant{}, "grant"},
		{"instruction without project", flow.AddInstruction{Words: "t"}, "project"},
		{"instruction without words", flow.AddInstruction{Project: project}, "words"},
		{"delete without instruction", flow.DeleteInstruction{Instruction: "i"}, "instruction"},
		{"tell without session", flow.TellSession{Text: "t"}, "session"},
		{"tell with blank text", flow.TellSession{Session: sessionID, Text: " \n"}, "text"},
		{"hold without item", flow.HoldItem{}, "item"},
		{"release of a malformed item", flow.ReleaseHold{Item: "x"}, "item"},
		{"pause without project", flow.PauseProject{}, "project"},
		{"resume without project", flow.ResumeProject{}, "project"},
		{"halt without unit", flow.HaltUnit{}, "unit"},
		{"alight without unit", flow.AlightUnit{}, "unit"},
		{"priority without unit", flow.SetPriority{Priority: flow.PriorityHigh}, "unit"},
		{"unknown priority", flow.SetPriority{Unit: unitA, Priority: "urgent"}, "priority"},
		{"dependencies without unit", flow.ChangeDependency{Add: []flow.DependencySpec{dep}}, "unit"},
		{"no dependency", flow.ChangeDependency{Unit: unitA}, "dependency"},
		{"dependency added without reason", withDep(func(d *flow.DependencySpec) { d.Reason = "" }), "reason"},
		{"dependency on the unit itself", withDep(func(d *flow.DependencySpec) { d.On = unitA }), "on"},
		{"dependency on a malformed item", withDep(func(d *flow.DependencySpec) { d.On = "u" }), "on"},
		{"dependency until an unknown step", withDep(func(d *flow.DependencySpec) { d.Until = "reviewed" }), "until"},
		{"dependency blocking an unknown step", withDep(func(d *flow.DependencySpec) { d.Blocks = "land" }), "blocks"},
		{"removed dependency without blocks", flow.ChangeDependency{
			Unit: unitA, Remove: []flow.DependencySpec{{On: unitB, Until: "landed"}},
		}, "blocks"},
		{"cancel without unit", flow.CancelUnit{}, "unit"},
		{"reopen without task", flow.ReopenTask{}, "task"},
		{"retry without target", flow.Retry{}, "target"},
		{"retry with two targets", flow.Retry{Target: flow.RetryTarget{Session: sessionID, Dispatch: project}}, "target"},
		{"retry of a malformed action", flow.Retry{Target: flow.RetryTarget{Action: "a b"}}, "action"},
		{"retry of a malformed session", flow.Retry{Target: flow.RetryTarget{Session: "s"}}, "session"},
		{"retry of a malformed dispatch", flow.Retry{Target: flow.RetryTarget{Dispatch: "p"}}, "dispatch"},
		{"discard session without session", flow.DiscardSession{}, "session"},
		{"interrupt without run", flow.InterruptRun{}, "run"},
		{"terminate without run", flow.TerminateRun{Run: "r"}, "run"},
		{"discard without conversation", flow.DiscardConversation{Session: sessionID}, "conversation"},
		{"discard without session", flow.DiscardConversation{Conversation: convID}, "session"},
		{"policy without project", flow.SetPolicy{Parameters: json.RawMessage(`{}`)}, "project"},
		{"policy without parameters", flow.SetPolicy{Project: project}, "parameters"},
		{"policy with an unknown key", flow.SetPolicy{Project: project, Parameters: json.RawMessage(`{"colour":1}`)}, "colour"},
		{"correction without reason", flow.CorrectLedger{Event: eventID, EventFix: &flow.EventFix{Reason: ptr("r")}}, "reason"},
		{"correction without target", flow.CorrectLedger{Reason: "wrong"}, "event"},
		{"correction of an event without fix", flow.CorrectLedger{Event: eventID, Reason: "wrong"}, "event"},
		{"correction of both targets", flow.CorrectLedger{
			Event: eventID, Decision: decisionID, Reason: "wrong",
			EventFix: &flow.EventFix{Reason: ptr("r")}, DecisionFix: &flow.DecisionFix{Choice: ptr("c")},
		}, "event"},
		{"correction of an event with a decision fix", flow.CorrectLedger{
			Event: eventID, Reason: "wrong", DecisionFix: &flow.DecisionFix{Choice: ptr("c")},
		}, "event"},
		{"correction of a malformed event", flow.CorrectLedger{
			Event: "e", Reason: "wrong", EventFix: &flow.EventFix{Reason: ptr("r")},
		}, "event"},
		{"event fix changing nothing", eventFix(flow.EventFix{}), "event fix"},
		{"cause with no member", eventFix(flow.EventFix{Cause: &flow.EventCause{}}), "cause"},
		{"cause with no member beside a reason", eventFix(flow.EventFix{Reason: ptr("r"), Cause: &flow.EventCause{}}), "cause"},
		{"cause with two members", eventFix(flow.EventFix{Cause: &flow.EventCause{Event: eventID, Run: runID}}), "cause"},
		{"cause with a negative report", eventFix(flow.EventFix{Cause: &flow.EventCause{TrainReport: -1}}), "cause"},
		{"cause naming a malformed run", eventFix(flow.EventFix{Cause: &flow.EventCause{Run: "r"}}), "cause: run"},
		{"cause naming a malformed control", eventFix(flow.EventFix{Cause: &flow.EventCause{Control: "a b"}}), "cause: control"},
		{"issue text left empty", eventFix(flow.EventFix{IssueTexts: map[string]string{"i1": ""}}), "issue texts"},
		{"decision fix changing nothing", decisionFix(flow.DecisionFix{}), "decision fix"},
		{"basis with both members", decisionFix(flow.DecisionFix{
			Basis: &flow.DecisionBasis{Grant: grantID, Pending: pendingID},
		}), "basis"},
		{"basis naming a malformed grant", decisionFix(flow.DecisionFix{Basis: &flow.DecisionBasis{Grant: "g"}}), "grant"},
		{"deletion without event", flow.DeleteEvent{Reason: "wrong"}, "event"},
		{"deletion without reason", flow.DeleteEvent{Event: eventID}, "reason"},
	}
	refused := map[flow.ControlKind]bool{}
	for _, c := range payloadCases {
		refused[c.control.Kind()] = true
		t.Run(c.name, func(t *testing.T) {
			wantInvalid(t, request(c.control).Validate(), c.field)
			wantInvalid(t, c.control.Validate(), c.field)
		})
	}
	for _, s := range constantTexts(t)["ControlKind"] {
		if !refused[flow.ControlKind(s)] {
			t.Errorf("no refusal case for control kind %s", s)
		}
	}
}

// TestControlEncodingRoundTrip checks that every payload type belongs to one
// kind and reads back equal, and that a stored payload is refused under
// another kind, an unknown kind, or with unknown or extra data.
func TestControlEncodingRoundTrip(t *testing.T) {
	var kinds []string
	types := map[reflect.Type]bool{}
	for _, c := range samples() {
		kinds = append(kinds, string(c.Kind()))
		types[reflect.TypeOf(c)] = true
	}
	if want := constantTexts(t)["ControlKind"]; !slices.Equal(kinds, want) || len(types) != len(want) {
		t.Fatalf("sample kinds %q over %d types, want one type for each of %q", kinds, len(types), want)
	}

	for _, c := range append(samples(), moreSamples()...) {
		raw, err := flow.EncodeControl(c)
		if err != nil {
			t.Errorf("encode %s: %v", c.Kind(), err)
			continue
		}
		got, err := flow.DecodeControl(c.Kind(), raw)
		if err != nil {
			t.Errorf("decode %s: %v", c.Kind(), err)
		} else if !reflect.DeepEqual(got, c) {
			t.Errorf("%s: read back %#v, want %#v", c.Kind(), got, c)
		}
		for _, k := range kinds {
			if flow.ControlKind(k) == c.Kind() {
				continue
			}
			if _, err := flow.DecodeControl(flow.ControlKind(k), raw); !errors.Is(err, flow.ErrInvalidRequest) {
				t.Errorf("%s payload read as %s: got %v, want ErrInvalidRequest", c.Kind(), k, err)
			}
		}
	}

	hold, err := flow.EncodeControl(flow.HoldItem{Item: unitA})
	if err != nil {
		t.Fatal(err)
	}
	refusals := []struct {
		name string
		kind flow.ControlKind
		raw  string
	}{
		{"unknown kind", "launch", string(hold)},
		{"unknown payload field", flow.ControlHoldItem, `{"kind":"hold-item","payload":{"item":"` + string(unitA) + `","why":"x"}}`},
		{"unknown envelope field", flow.ControlHoldItem, `{"kind":"hold-item","payload":{},"at":1}`},
		{"no payload", flow.ControlHoldItem, `{"kind":"hold-item"}`},
		{"data after the value", flow.ControlHoldItem, string(hold) + `{}`},
		{"malformed", flow.ControlHoldItem, `{"kind":`},
	}
	for _, c := range refusals {
		if _, err := flow.DecodeControl(c.kind, json.RawMessage(c.raw)); !errors.Is(err, flow.ErrInvalidRequest) {
			t.Errorf("%s: got %v, want ErrInvalidRequest", c.name, err)
		}
	}
	if _, err := flow.EncodeControl(nil); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("encode nil: got %v, want ErrInvalidRequest", err)
	}
}

// TestControlReplyDetails checks the outcome texts, that each detail type
// answers exactly one control kind, and the refusals of ControlReply.Validate.
func TestControlReplyDetails(t *testing.T) {
	texts := constantTexts(t)
	if got, want := texts["ControlOutcome"], []string{"pending", "applied", "not-applied"}; !slices.Equal(got, want) {
		t.Errorf("control outcomes: got %q, want %q", got, want)
	}
	if got, want := texts["TellOutcome"], []string{"delivered", "handed-to-engine", "ended"}; !slices.Equal(got, want) {
		t.Errorf("tell outcomes: got %q, want %q", got, want)
	}

	details := []struct {
		detail flow.ControlDetail
		kind   flow.ControlKind
	}{
		{flow.RegisterProjectDetail{Project: project, Remote: "git@example.com:team/app.git"}, flow.ControlRegisterProject},
		{flow.SetPolicyDetail{MissingCredentials: []string{"REGISTRY_USER"}}, flow.ControlSetPolicy},
		{flow.SubmitRequirementDetail{Requirement: requirementID}, flow.ControlSubmitRequirement},
		{flow.AnswerPendingDetail{EarlierAnswer: "stop", Grant: grantID}, flow.ControlAnswerPending},
		{flow.GiveGrantDetail{Grant: grantID, MissingCredentials: []string{"REGISTRY_USER"}}, flow.ControlGiveGrant},
		{flow.AddInstructionDetail{Instruction: instructionID}, flow.ControlAddInstruction},
		{flow.TellDetail{Outcome: flow.TellDelivered}, flow.ControlTellSession},
		{flow.CancelDetail{Landed: true}, flow.ControlCancelUnit},
	}
	answered := map[flow.ControlKind]bool{}
	for _, d := range details {
		if d.detail.Kind() != d.kind {
			t.Errorf("%T answers %s, want %s", d.detail, d.detail.Kind(), d.kind)
		}
		if answered[d.kind] {
			t.Errorf("two detail types answer %s", d.kind)
		}
		answered[d.kind] = true
		for _, s := range texts["ControlKind"] {
			err := flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: d.detail}.Validate(flow.ControlKind(s))
			if flow.ControlKind(s) == d.kind {
				if err != nil {
					t.Errorf("%T for %s: %v", d.detail, s, err)
				}
			} else if !errors.Is(err, flow.ErrInvalidRequest) || !strings.Contains(err.Error(), "detail") {
				t.Errorf("%T for %s: got %v, want ErrInvalidRequest naming the detail", d.detail, s, err)
			}
		}
	}

	valid := []struct {
		name  string
		reply flow.ControlReply
		kind  flow.ControlKind
	}{
		{"applied without detail", flow.ControlReply{Outcome: flow.OutcomeApplied}, flow.ControlHoldItem},
		{"refused with reason", flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "the unit has ended"}, flow.ControlHoldItem},
		{"pending submission", flow.ControlReply{
			Outcome: flow.OutcomePending, Detail: flow.SubmitRequirementDetail{},
		}, flow.ControlSubmitRequirement},
		{"tell handed to the engine", flow.ControlReply{
			Outcome: flow.OutcomeApplied, Detail: flow.TellDetail{Outcome: flow.TellHandedToEngine},
		}, flow.ControlTellSession},
		{"tell to an ended session", flow.ControlReply{
			Outcome: flow.OutcomeApplied, Reason: "the requirement was withdrawn", Detail: flow.TellDetail{Outcome: flow.TellEnded},
		}, flow.ControlTellSession},
		{"refused tell", flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "no such session"}, flow.ControlTellSession},
	}
	for _, c := range valid {
		if err := c.reply.Validate(c.kind); err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
	}

	refusals := []struct {
		name  string
		reply flow.ControlReply
		kind  flow.ControlKind
		field string
	}{
		{"unknown kind", flow.ControlReply{Outcome: flow.OutcomeApplied}, "launch", "kind"},
		{"unknown outcome", flow.ControlReply{Outcome: "done"}, flow.ControlHoldItem, "outcome"},
		{"refused without reason", flow.ControlReply{Outcome: flow.OutcomeNotApplied}, flow.ControlHoldItem, "reason"},
		{"tell without detail", flow.ControlReply{Outcome: flow.OutcomeApplied}, flow.ControlTellSession, "detail"},
		{"tell with unknown outcome", flow.ControlReply{
			Outcome: flow.OutcomeApplied, Detail: flow.TellDetail{Outcome: "read"},
		}, flow.ControlTellSession, "detail"},
		{"tell to an ended session without reason", flow.ControlReply{
			Outcome: flow.OutcomeApplied, Detail: flow.TellDetail{Outcome: flow.TellEnded},
		}, flow.ControlTellSession, "reason"},
		{"pending tell", flow.ControlReply{
			Outcome: flow.OutcomePending, Detail: flow.TellDetail{Outcome: flow.TellHandedToEngine},
		}, flow.ControlTellSession, "outcome:"},
		{"pending registration", flow.ControlReply{
			Outcome: flow.OutcomePending, Detail: flow.RegisterProjectDetail{Project: project, Remote: "git@example.com:team/app.git"},
		}, flow.ControlRegisterProject, "outcome:"},
		{"pending registration without detail", flow.ControlReply{Outcome: flow.OutcomePending}, flow.ControlRegisterProject, "outcome:"},
	}
	for _, c := range refusals {
		t.Run(c.name, func(t *testing.T) { wantInvalid(t, c.reply.Validate(c.kind), c.field) })
	}
}

// TestControlKindsReturnsACopy checks that ControlKinds lists the valid kinds
// without repeats and that changing the result leaves the next one as it was.
func TestControlKindsReturnsACopy(t *testing.T) {
	kinds := flow.ControlKinds()
	seen := map[flow.ControlKind]bool{}
	for _, k := range kinds {
		if !k.Valid() || seen[k] {
			t.Errorf("ControlKinds has %q, which is not valid or repeated", k)
		}
		seen[k] = true
	}
	if len(kinds) == 0 {
		t.Fatal("ControlKinds is empty")
	}
	kinds[0] = "changed"
	if again := flow.ControlKinds(); again[0] == "changed" {
		t.Error("changing the result of ControlKinds changed the next result")
	}
}
