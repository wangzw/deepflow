package flow_test

import (
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
)

// init adds the enums of the stream and stall files to the checks of
// TestVocabularyEnums.
func init() {
	enums["ControlRecordKind"] = enum(flow.ParseControlRecordKind)
	enums["Situation"] = enum(flow.ParseSituation)
}

var writtenAt = time.Date(2027, 2, 1, 9, 30, 0, 0, time.UTC)

const tellKey = ids.IdempotencyKey(string(convID) + ":tell-1")

// TestControlRecordValidate checks valid records of the two kinds, tells and
// the discard of a conversation included, and that each malformed field is
// refused naming it: a later result of a tell carries its tell outcome, and a
// record of any other control carries none.
func TestControlRecordValidate(t *testing.T) {
	hold := flow.ControlRecord{
		Pos: 1, Kind: flow.ControlRecordRecorded, ID: ids.IdempotencyKey(string(convID) + ":hold-1"),
		Conversation: convID, Project: project, Control: flow.ControlHoldItem, Target: string(unitA),
		Outcome: flow.OutcomeApplied, At: writtenAt,
	}
	tell := flow.ControlRecord{
		Pos: 2, Kind: flow.ControlRecordRecorded, ID: tellKey, Conversation: convID, Project: project,
		Control: flow.ControlTellSession, Target: string(sessionID), Outcome: flow.OutcomeApplied,
		Tell: flow.TellDelivered, Detail: flow.TellDetail{Outcome: flow.TellDelivered}, At: writtenAt,
	}
	edited := func(r flow.ControlRecord, edit func(*flow.ControlRecord)) flow.ControlRecord {
		edit(&r)
		return r
	}

	valid := map[string]flow.ControlRecord{
		"applied at the call": hold,
		"refused at the call": edited(hold, func(r *flow.ControlRecord) {
			r.Outcome, r.Reason = flow.OutcomeNotApplied, "the unit has ended"
		}),
		"pending submission": edited(hold, func(r *flow.ControlRecord) {
			r.Control, r.Target, r.Outcome, r.Detail = flow.ControlSubmitRequirement, string(project),
				flow.OutcomePending, flow.SubmitRequirementDetail{}
		}),
		"later result of a submission": edited(hold, func(r *flow.ControlRecord) {
			r.Kind, r.Control, r.Target, r.Detail = flow.ControlRecordResulted, flow.ControlSubmitRequirement,
				string(project), flow.SubmitRequirementDetail{Requirement: requirementID}
		}),
		"control on no project": edited(hold, func(r *flow.ControlRecord) {
			r.Project, r.Control, r.Target = "", flow.ControlInterruptRun, string(runID)
		}),
		"discard of a conversation": edited(hold, func(r *flow.ControlRecord) {
			r.Conversation, r.Project, r.Control, r.Target = "", "", flow.ControlDiscardConversation, string(convID)
		}),
		"tell delivered": tell,
		"tell handed to the engine later": edited(tell, func(r *flow.ControlRecord) {
			r.Kind, r.Tell, r.Detail = flow.ControlRecordResulted, flow.TellHandedToEngine,
				flow.TellDetail{Outcome: flow.TellHandedToEngine}
		}),
		"tell to an ended session": edited(tell, func(r *flow.ControlRecord) {
			r.Tell, r.Reason, r.Detail = flow.TellEnded, "the session has ended", flow.TellDetail{Outcome: flow.TellEnded}
		}),
		"refused tell": edited(tell, func(r *flow.ControlRecord) {
			r.Outcome, r.Reason, r.Tell, r.Detail = flow.OutcomeNotApplied, "no such session", "", nil
		}),
	}
	for name, r := range valid {
		if err := r.Validate(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}

	refusals := []struct {
		name  string
		base  flow.ControlRecord
		edit  func(*flow.ControlRecord)
		field string
	}{
		{"no position", hold, func(r *flow.ControlRecord) { r.Pos = 0 }, "pos"},
		{"unknown kind", hold, func(r *flow.ControlRecord) { r.Kind = "changed" }, "kind"},
		{"missing id", hold, func(r *flow.ControlRecord) { r.ID = "" }, "id"},
		{"unknown control", hold, func(r *flow.ControlRecord) { r.Control = "launch" }, "control"},
		{"missing conversation", hold, func(r *flow.ControlRecord) { r.Conversation = "" }, "conversation"},
		{"discard with a conversation", hold, func(r *flow.ControlRecord) {
			r.Control, r.Target = flow.ControlDiscardConversation, string(convID)
		}, "conversation"},
		{"malformed project", hold, func(r *flow.ControlRecord) { r.Project = "p1" }, "project"},
		{"missing target", hold, func(r *flow.ControlRecord) { r.Target = " " }, "target"},
		{"no write time", hold, func(r *flow.ControlRecord) { r.At = time.Time{} }, "at"},
		{"refused without reason", hold, func(r *flow.ControlRecord) { r.Outcome = flow.OutcomeNotApplied }, "reason"},
		{"detail of another control", hold, func(r *flow.ControlRecord) { r.Detail = flow.CancelDetail{} }, "detail"},
		{"pending later result", hold, func(r *flow.ControlRecord) {
			r.Kind, r.Outcome = flow.ControlRecordResulted, flow.OutcomePending
		}, "outcome"},
		{"tell outcome on another control", hold, func(r *flow.ControlRecord) { r.Tell = flow.TellDelivered }, "tell"},
		{"tell without its detail", tell, func(r *flow.ControlRecord) { r.Detail = nil }, "detail"},
		{"tell outcome differing from the detail", tell, func(r *flow.ControlRecord) {
			r.Tell = flow.TellHandedToEngine
		}, "tell"},
		{"later result of a tell without its tell outcome", tell, func(r *flow.ControlRecord) {
			r.Kind, r.Outcome, r.Reason, r.Tell, r.Detail = flow.ControlRecordResulted, flow.OutcomeNotApplied,
				"the run did not read the words", "", nil
		}, "tell"},
	}
	for _, c := range refusals {
		t.Run(c.name, func(t *testing.T) { wantInvalid(t, edited(c.base, c.edit).Validate(), c.field) })
	}
}

// TestReplyValidate checks a session's answer and the engine's answers, with
// and without an owner, and that each malformed field is refused naming it.
func TestReplyValidate(t *testing.T) {
	answer := flow.Reply{
		Pos: 1, ID: "reply-1", Control: tellKey, Session: sessionID,
		Owner: flow.ObjectRef{Kind: flow.ObjectUnit, Project: project, ID: string(unitA)},
		Text:  "The build fails on the new test; I am fixing it.", Words: "Why is the build red?", At: writtenAt,
	}
	edited := func(edit func(*flow.Reply)) flow.Reply {
		r := answer
		edit(&r)
		return r
	}

	valid := map[string]flow.Reply{
		"session's answer": answer,
		"engine's answer for an ended session": edited(func(r *flow.Reply) {
			r.ByEngine, r.Text = true, "The session has ended."
		}),
		"engine's answer for no such session": edited(func(r *flow.Reply) {
			r.ByEngine, r.Owner, r.Text = true, flow.ObjectRef{}, "No such session."
		}),
	}
	for name, r := range valid {
		if err := r.Validate(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}

	refusals := []struct {
		name  string
		edit  func(*flow.Reply)
		field string
	}{
		{"no position", func(r *flow.Reply) { r.Pos = 0 }, "pos"},
		{"missing id", func(r *flow.Reply) { r.ID = "" }, "id"},
		{"missing control", func(r *flow.Reply) { r.Control = "" }, "control"},
		{"malformed session", func(r *flow.Reply) { r.Session = "s1" }, "session"},
		{"owner of unknown kind", func(r *flow.Reply) { r.Owner.Kind = "team" }, "owner"},
		{"engine's answer without text", func(r *flow.Reply) { r.ByEngine, r.Text = true, "" }, "text"},
		{"session's answer without text", func(r *flow.Reply) { r.Text = "" }, "text"},
		{"missing words", func(r *flow.Reply) { r.Words = "" }, "words"},
		{"no write time", func(r *flow.Reply) { r.At = time.Time{} }, "at"},
	}
	for _, c := range refusals {
		t.Run(c.name, func(t *testing.T) { wantInvalid(t, edited(c.edit).Validate(), c.field) })
	}
}

// TestSituationTexts fixes the texts of the situations; the first two equal
// those of reconcile's situations, written here as literals because the root
// does not import reconcile.
func TestSituationTexts(t *testing.T) {
	if got, want := constantTexts(t)["Situation"], []string{"no-output", "not-stopping", "assistant-invalid"}; !slices.Equal(got, want) {
		t.Errorf("situations: got %q, want %q", got, want)
	}
	for s, reconcileText := range map[flow.Situation]string{
		flow.SituationNoOutput:    "no-output",
		flow.SituationNotStopping: "not-stopping",
	} {
		if s.String() != reconcileText {
			t.Errorf("%s: want reconcile's text %q", s, reconcileText)
		}
	}
}
