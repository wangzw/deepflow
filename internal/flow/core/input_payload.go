package core

import (
	"encoding/json"
	"slices"
	"strconv"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Payload is the content of an input, one type per Source. Only the types of
// this package implement it.
type Payload interface {
	// Source returns the source the payload belongs to.
	Source() Source
	// Identity returns what, together with the input kind, recognises a
	// repeated input of this source (design-flow "输入的清单", first
	// paragraph).
	Identity() string
	validate(k InputKind) error
}

// ControlInput is one call of a user's control. Its identity is the call's
// identifier.
type ControlInput struct {
	Request flow.ControlRequest
}

// RunInput is how one run of a session the engine manages ended. Its identity
// is the run, so each run of a review session that judged one submission,
// the re-review included, is an input of its own.
type RunInput struct {
	Run     ids.RunID
	Session ids.SessionID
	// Submission is the submission a review session's run judged; empty for
	// every other run.
	Submission ids.SubmissionID
	// Outcome is the run's outcome; the replies a valid result carries are in
	// Outcome.Result.Replies. A stopped run carries the valid result it wrote
	// before it stopped, if any (design-flow "会话交回的结果").
	Outcome port.Outcome
	// Result is Outcome.Result decoded with the kinds package, nil when the
	// outcome carries no result.
	Result kinds.Result
}

// QuestionInput is a question a run asked, or its answer. Its identity is the
// question.
type QuestionInput struct {
	// Question is the question's record; its Answer is set for an answer,
	// including one another project's processing line released.
	Question port.QuestionRecord
}

// ActionResultInput is how one execution of a recorded action ended. Its
// identity is the action's idempotency key and Try.
type ActionResultInput struct {
	Action  ActionRef
	Outcome ActionOutcome
	// Try is the outcome's ordinal among the action's recorded outcomes,
	// from 1.
	Try int
}

// TrainInput is an event of the project's merge train. Its identity is the
// report number for the two report events and the event's sequence number
// for the others.
type TrainInput struct {
	Event port.TrainEvent
}

// LedgerInput is a change in the ledger's change stream. Its identity is the
// change's number.
type LedgerInput struct {
	Change port.LedgerChange
}

// ExternalInput is a change observed on the code hosting platform. Its
// identity is the change's number.
type ExternalInput struct {
	Change port.ExternalChange
}

// SituationInput is a situation reconcile or intake raised about a run, or
// the notice that it has passed; the input kind says which. Its identity is
// the run, so the run and the kind recognise a repeated one.
type SituationInput struct {
	Run     ids.RunID
	Session ids.SessionID
}

// AssistantInput is the end of an assistant session's run. Its identity is
// the run.
type AssistantInput struct {
	Run     ids.RunID
	Session ids.SessionID
}

// DeliveryInput is what another project delivered about a cross-project
// report (design-flow "跨项目的报告和受理"); the input kind says whether it
// is the report, the conclusion of its triage, the completion note or the
// notice that the originator withdrew. Its identity is the report and the
// delivery's number.
type DeliveryInput struct {
	Report ids.ReportID
	// Number counts the deliveries of the same content, from 1.
	Number int
	// From is the sending project.
	From ids.ProjectID
	// Task is the originating task; set for a report.
	Task ids.ItemID
	// Follows is the earlier, unaccepted report a report follows; empty when
	// it follows none.
	Follows ids.ReportID
	// Content is the report's content, the conclusion's words or the
	// completion note; empty for a withdrawal.
	Content string
	// Existing are the receiving project's items the originator found; for a
	// report.
	Existing []ids.ItemID
	// Decisions are the decisions a report rests on.
	Decisions []ids.DecisionID
	// Conclusion is the triage's final conclusion: accepted, an existing item
	// does it, or declined; set for a conclusion.
	Conclusion flow.ReportProgress
	// Items are the tasks registered for an accepted report or the existing
	// item the conclusion points to.
	Items []ids.ItemID
}

// TimerInput is an entry of the timer table that fell due (design-flow
// "核心数据结构", row 定时表); the input kind says which timer. Its identity
// is the entry's key and Due.
type TimerInput struct {
	// Key identifies the entry; its text rules are those of
	// ids.IdempotencyKey.
	Key string
	// Object is what the timer is about.
	Object ObjectRef
	// Due is when the entry fell due.
	Due time.Time
	// Payload is the entry's payload: empty when it had none, otherwise one
	// JSON value.
	Payload json.RawMessage `json:",omitempty"`
}

// Source returns SourceControl.
func (ControlInput) Source() Source { return SourceControl }

// Source returns SourceRun.
func (RunInput) Source() Source { return SourceRun }

// Source returns SourceQuestion.
func (QuestionInput) Source() Source { return SourceQuestion }

// Source returns SourceAction.
func (ActionResultInput) Source() Source { return SourceAction }

// Source returns SourceTrain.
func (TrainInput) Source() Source { return SourceTrain }

// Source returns SourceLedger.
func (LedgerInput) Source() Source { return SourceLedger }

// Source returns SourceExternal.
func (ExternalInput) Source() Source { return SourceExternal }

// Source returns SourceSituation.
func (SituationInput) Source() Source { return SourceSituation }

// Source returns SourceAssistant.
func (AssistantInput) Source() Source { return SourceAssistant }

// Source returns SourceDelivery.
func (DeliveryInput) Source() Source { return SourceDelivery }

// Source returns SourceTimer.
func (TimerInput) Source() Source { return SourceTimer }

// Identity returns the control call's identifier.
func (p ControlInput) Identity() string { return string(p.Request.ID) }

// Identity returns the run.
func (p RunInput) Identity() string { return string(p.Run) }

// Identity returns the question's identifier.
func (p QuestionInput) Identity() string { return string(p.Question.ID) }

// Identity returns "<key>#<try>", Try in decimal.
func (p ActionResultInput) Identity() string {
	return string(p.Action.Key) + "#" + strconv.Itoa(p.Try)
}

// Identity returns the report number of a report event, otherwise the
// event's sequence number, in decimal.
func (p TrainInput) Identity() string {
	if r, ok := p.Event.Payload.(port.ReportPayload); ok {
		return strconv.FormatInt(r.Report, 10)
	}
	return strconv.FormatInt(p.Event.Seq, 10)
}

// Identity returns the change's number in decimal.
func (p LedgerInput) Identity() string { return strconv.FormatInt(p.Change.Number, 10) }

// Identity returns the change's number in decimal.
func (p ExternalInput) Identity() string { return strconv.FormatInt(p.Change.Number, 10) }

// Identity returns the run.
func (p SituationInput) Identity() string { return string(p.Run) }

// Identity returns the run.
func (p AssistantInput) Identity() string { return string(p.Run) }

// Identity returns "<report>/<number>".
func (p DeliveryInput) Identity() string {
	return string(p.Report) + "/" + strconv.Itoa(p.Number)
}

// Identity returns "<key>@<due>", Due in UTC as RFC 3339 with nanoseconds.
func (p TimerInput) Identity() string {
	return p.Key + "@" + p.Due.UTC().Format(time.RFC3339Nano)
}

func (p ControlInput) validate(k InputKind) error {
	if err := p.Request.Validate(); err != nil {
		return invalid("control request: %v", err)
	}
	if c := p.Request.Control.Kind(); ControlInputKind(c) != k {
		return invalid("control %s for input %s", c, k)
	}
	return nil
}

func (p RunInput) validate(InputKind) error {
	if err := validRun(p.Run, p.Session); err != nil {
		return err
	}
	if p.Submission != "" {
		if err := validID("submission", p.Submission); err != nil {
			return err
		}
	}
	if !p.Outcome.Kind.Valid() {
		return invalid("outcome kind %q", p.Outcome.Kind)
	}
	carries, k := p.Outcome.Result != nil, p.Outcome.Kind
	switch {
	case carries && k != port.OutcomeValidResult && k != port.OutcomeStopped:
		return invalid("outcome %s with a result", k)
	case !carries && k == port.OutcomeValidResult:
		return invalid("outcome %s without a result", k)
	case carries != (p.Result != nil):
		return invalid("decoded result present: %v, outcome result present: %v", p.Result != nil, carries)
	case carries && string(p.Result.ResultKind()) != p.Outcome.Result.Kind:
		return invalid("decoded result of kind %s for a result of kind %s", p.Result.ResultKind(), p.Outcome.Result.Kind)
	}
	return nil
}

func (p QuestionInput) validate(k InputKind) error {
	q := p.Question
	if _, err := port.ParseQuestionID(string(q.ID)); err != nil {
		return invalid("question: %v", err)
	}
	if err := validRun(q.Run, q.Session); err != nil {
		return err
	}
	if answered := q.Answer != nil; answered != (k != InputQuestionAsked) {
		return invalid("question answered: %v for input %s", answered, k)
	}
	return nil
}

func (p ActionResultInput) validate(InputKind) error {
	a := p.Action
	if !a.Kind.Valid() {
		return invalid("action kind %q", a.Kind)
	}
	if err := a.Object.Validate(); err != nil {
		return err
	}
	if want := a.Kind.Props().Object; a.Object.Kind != want {
		return invalid("object kind %q for action %s, want %q", a.Object.Kind, a.Kind, want)
	}
	if _, err := ids.ParseKey(string(a.Key)); err != nil {
		return invalid("key: %v", err)
	}
	if !p.Outcome.Status.Valid() {
		return invalid("action status %q", p.Outcome.Status)
	}
	if p.Outcome.Uncounted && p.Outcome.Status != StatusFailed {
		return invalid("uncounted outcome of status %s", p.Outcome.Status)
	}
	if len(p.Outcome.Data) > 0 && !json.Valid(p.Outcome.Data) {
		return invalid("data of action %s is not JSON", a.Kind)
	}
	return positive("try of action "+string(a.Kind), int64(p.Try))
}

func (p TrainInput) validate(k InputKind) error {
	e := p.Event
	if TrainInputKind(e.Kind) != k {
		return invalid("train event %q for input %s", e.Kind, k)
	}
	if e.Payload == nil || e.Payload.Kind() != e.Kind {
		return invalid("payload of train event %s missing or of another kind", e.Kind)
	}
	if r, ok := e.Payload.(port.ReportPayload); ok && r.Report <= 0 {
		return invalid("report number %d", r.Report)
	}
	return positive("train event sequence", e.Seq)
}

func (p LedgerInput) validate(k InputKind) error {
	if LedgerInputKind(p.Change.Kind) != k {
		return invalid("ledger change %q for input %s", p.Change.Kind, k)
	}
	return positive("ledger change number", p.Change.Number)
}

func (p ExternalInput) validate(k InputKind) error {
	if ExternalInputKind(p.Change.Kind) != k {
		return invalid("external change %q for input %s", p.Change.Kind, k)
	}
	return positive("external change number", p.Change.Number)
}

func (p SituationInput) validate(InputKind) error { return validRun(p.Run, p.Session) }

func (p AssistantInput) validate(InputKind) error { return validRun(p.Run, p.Session) }

var finalConclusions = []flow.ReportProgress{flow.ReportAccepted, flow.ReportExistingItem, flow.ReportDeclined}

func (p DeliveryInput) validate(k InputKind) error {
	if err := validID("report", p.Report); err != nil {
		return err
	}
	if err := positive("delivery number", int64(p.Number)); err != nil {
		return err
	}
	if err := validID("from", p.From); err != nil {
		return err
	}
	switch k {
	case InputDeliveryReport:
		if err := validID("task", p.Task); err != nil {
			return err
		}
		if p.Content == "" {
			return invalid("content missing for input %s", k)
		}
	case InputDeliveryConclusion:
		if !slices.Contains(finalConclusions, p.Conclusion) {
			return invalid("conclusion %q", p.Conclusion)
		}
	case InputDeliveryCompletion:
		if p.Content == "" {
			return invalid("content missing for input %s", k)
		}
	}
	return nil
}

func (p TimerInput) validate(InputKind) error {
	if _, err := ids.ParseKey(p.Key); err != nil {
		return invalid("timer key: %v", err)
	}
	if p.Due.IsZero() {
		return invalid("due time missing for timer %s", p.Key)
	}
	if len(p.Payload) > 0 && !json.Valid(p.Payload) {
		return invalid("payload of timer %s is not JSON", p.Key)
	}
	return p.Object.Validate()
}

func validRun(run ids.RunID, session ids.SessionID) error {
	if err := validID("run", run); err != nil {
		return err
	}
	return validID("session", session)
}

func positive(field string, n int64) error {
	if n <= 0 {
		return invalid("%s %d", field, n)
	}
	return nil
}
