package core

import (
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Source is where an input comes from; each source has one payload type.
type Source string

// The sources, in the order of the rows of design-flow "输入的清单"; the
// results of the five session kinds and of any run are SourceRun.
const (
	SourceControl   Source = "control"
	SourceRun       Source = "run"
	SourceQuestion  Source = "question"
	SourceAction    Source = "action"
	SourceTrain     Source = "train"
	SourceLedger    Source = "ledger"
	SourceExternal  Source = "external"
	SourceSituation Source = "situation"
	SourceAssistant Source = "assistant"
	SourceDelivery  Source = "delivery"
	SourceTimer     Source = "timer"
)

var sources = []Source{
	SourceControl, SourceRun, SourceQuestion, SourceAction, SourceTrain, SourceLedger,
	SourceExternal, SourceSituation, SourceAssistant, SourceDelivery, SourceTimer,
}

// Valid reports whether s is one of the constants.
func (s Source) Valid() bool { return slices.Contains(sources, s) }

// String returns the text of s.
func (s Source) String() string { return string(s) }

// Values returns every source in declaration order.
func (Source) Values() []Source { return slices.Clone(sources) }

// ParseSource accepts exactly the texts of the constants; any other text is
// ErrInvalid.
func ParseSource(s string) (Source, error) { return parseEnum("source", sources, s) }

// InputKind is the kind of an input: one value per input of design-flow
// "输入的清单". Its text is the source's text, a hyphen and the input's name;
// for a control, a train event, a ledger change and an external change the
// name is the text of the flow or port kind it stands for.
type InputKind string

// The inputs of the user's controls, one per flow.ControlKind.
const (
	InputControlRegisterProject     InputKind = "control-register-project"
	InputControlSubmitRequirement   InputKind = "control-submit-requirement"
	InputControlWithdrawRequirement InputKind = "control-withdraw-requirement"
	InputControlAnswerPending       InputKind = "control-answer-pending"
	InputControlGiveGrant           InputKind = "control-give-grant"
	InputControlRevokeGrant         InputKind = "control-revoke-grant"
	InputControlAddInstruction      InputKind = "control-add-instruction"
	InputControlDeleteInstruction   InputKind = "control-delete-instruction"
	InputControlTellSession         InputKind = "control-tell-session"
	InputControlHoldItem            InputKind = "control-hold-item"
	InputControlReleaseHold         InputKind = "control-release-hold"
	InputControlPauseProject        InputKind = "control-pause-project"
	InputControlResumeProject       InputKind = "control-resume-project"
	InputControlHaltUnit            InputKind = "control-halt-unit"
	InputControlAlightUnit          InputKind = "control-alight-unit"
	InputControlSetPriority         InputKind = "control-set-priority"
	InputControlChangeDependency    InputKind = "control-change-dependency"
	InputControlCancelUnit          InputKind = "control-cancel-unit"
	InputControlReopenTask          InputKind = "control-reopen-task"
	InputControlRetry               InputKind = "control-retry"
	InputControlDiscardSession      InputKind = "control-discard-session"
	InputControlInterruptRun        InputKind = "control-interrupt-run"
	InputControlTerminateRun        InputKind = "control-terminate-run"
	InputControlDiscardConversation InputKind = "control-discard-conversation"
	InputControlSetPolicy           InputKind = "control-set-policy"
	InputControlCorrectLedger       InputKind = "control-correct-ledger"
	InputControlDeleteEvent         InputKind = "control-delete-event"
)

// The inputs of runs, questions and actions. The whole result of one run is
// one input.
const (
	InputRunOutcome             InputKind = "run-outcome"
	InputQuestionAsked          InputKind = "question-asked"
	InputQuestionAnswered       InputKind = "question-answered"
	InputQuestionAnswerReleased InputKind = "question-answer-released"
	InputActionResult           InputKind = "action-result"
)

// The inputs of train events, one per port.TrainEventKind.
const (
	InputTrainBoarded           InputKind = "train-boarded"
	InputTrainVoided            InputKind = "train-voided"
	InputTrainLanded            InputKind = "train-landed"
	InputTrainNeedsAuthor       InputKind = "train-needs-author"
	InputTrainNeedsJudgement    InputKind = "train-needs-judgement"
	InputTrainYielded           InputKind = "train-yielded"
	InputTrainTargetBroken      InputKind = "train-target-broken"
	InputTrainTargetRecovered   InputKind = "train-target-recovered"
	InputTrainLandedContentGone InputKind = "train-landed-content-gone"
	InputTrainSandboxUnusable   InputKind = "train-sandbox-unusable"
)

// The inputs of ledger changes, one per port.LedgerChangeKind.
const (
	InputLedgerEvent              InputKind = "ledger-event"
	InputLedgerEventCorrected     InputKind = "ledger-event-corrected"
	InputLedgerEventDeleted       InputKind = "ledger-event-deleted"
	InputLedgerEventSized         InputKind = "ledger-event-sized"
	InputLedgerItemUpdated        InputKind = "ledger-item-updated"
	InputLedgerSubmissionUpdated  InputKind = "ledger-submission-updated"
	InputLedgerWaitStarted        InputKind = "ledger-wait-started"
	InputLedgerWaitCancelled      InputKind = "ledger-wait-cancelled"
	InputLedgerHoldPlaced         InputKind = "ledger-hold-placed"
	InputLedgerHoldUpdated        InputKind = "ledger-hold-updated"
	InputLedgerHoldReleased       InputKind = "ledger-hold-released"
	InputLedgerDecisionRecorded   InputKind = "ledger-decision-recorded"
	InputLedgerDecisionCorrected  InputKind = "ledger-decision-corrected"
	InputLedgerPendingRaised      InputKind = "ledger-pending-raised"
	InputLedgerPendingAnswered    InputKind = "ledger-pending-answered"
	InputLedgerPendingWithdrawn   InputKind = "ledger-pending-withdrawn"
	InputLedgerPendingNoted       InputKind = "ledger-pending-noted"
	InputLedgerConstraintMet      InputKind = "ledger-constraint-met"
	InputLedgerConstraintUnmet    InputKind = "ledger-constraint-unmet"
	InputLedgerConstraintNeverMet InputKind = "ledger-constraint-never-met"
	InputLedgerHoldItemEnded      InputKind = "ledger-hold-item-ended"
	InputLedgerUnitsEnded         InputKind = "ledger-units-ended"
)

// The inputs of external changes, one per port.ExternalChangeKind.
const (
	InputExternalIssueCommented InputKind = "external-issue-commented"
	InputExternalIssueClosed    InputKind = "external-issue-closed"
	InputExternalIssueReopened  InputKind = "external-issue-reopened"
	InputExternalBranchMoved    InputKind = "external-branch-moved"
	InputExternalTokenInvalid   InputKind = "external-token-invalid"
	InputExternalTokenRestored  InputKind = "external-token-restored"
)

// The situations reconcile and intake raise (design-flow "提出停住的运行"),
// each with the input saying it has passed: a run without output for too
// long, a run that did not exit in time after it was asked to stop, and an
// assistant session that reached the limit of runs without a valid result.
const (
	InputSituationNoOutput               InputKind = "situation-no-output"
	InputSituationNoOutputPassed         InputKind = "situation-no-output-passed"
	InputSituationNotStopping            InputKind = "situation-not-stopping"
	InputSituationNotStoppingPassed      InputKind = "situation-not-stopping-passed"
	InputSituationAssistantInvalid       InputKind = "situation-assistant-invalid"
	InputSituationAssistantInvalidPassed InputKind = "situation-assistant-invalid-passed"
)

// The end of an assistant run, the deliveries from other projects and the
// timers, in the order of their rows in "输入的清单".
const (
	InputAssistantRunEnded         InputKind = "assistant-run-ended"
	InputDeliveryReport            InputKind = "delivery-report"
	InputDeliveryConclusion        InputKind = "delivery-conclusion"
	InputDeliveryCompletion        InputKind = "delivery-completion"
	InputDeliveryWithdrawal        InputKind = "delivery-withdrawal"
	InputTimerRevisit              InputKind = "timer-revisit"
	InputTimerDispatchRetry        InputKind = "timer-dispatch-retry"
	InputTimerDeferredInputRetry   InputKind = "timer-deferred-input-retry"
	InputTimerUnboardAgain         InputKind = "timer-unboard-again"
	InputTimerSandboxIdle          InputKind = "timer-sandbox-idle"
	InputTimerFetchTargetBranch    InputKind = "timer-fetch-target-branch"
	InputTimerActionRecordsExpired InputKind = "timer-action-records-expired"
)

type inputProps struct {
	source       Source
	tables       bool
	serviceLevel bool
}

var inputTable = []struct {
	kind  InputKind
	props inputProps
}{
	{InputControlRegisterProject, inputProps{source: SourceControl}},
	{InputControlSubmitRequirement, inputProps{source: SourceControl, tables: true}},
	{InputControlWithdrawRequirement, inputProps{source: SourceControl, tables: true}},
	{InputControlAnswerPending, inputProps{source: SourceControl, tables: true}},
	{InputControlGiveGrant, inputProps{source: SourceControl}},
	{InputControlRevokeGrant, inputProps{source: SourceControl}},
	{InputControlAddInstruction, inputProps{source: SourceControl}},
	{InputControlDeleteInstruction, inputProps{source: SourceControl}},
	{InputControlTellSession, inputProps{source: SourceControl, tables: true}},
	{InputControlHoldItem, inputProps{source: SourceControl, tables: true}},
	{InputControlReleaseHold, inputProps{source: SourceControl, tables: true}},
	{InputControlPauseProject, inputProps{source: SourceControl, tables: true}},
	{InputControlResumeProject, inputProps{source: SourceControl, tables: true}},
	{InputControlHaltUnit, inputProps{source: SourceControl, tables: true}},
	{InputControlAlightUnit, inputProps{source: SourceControl, tables: true}},
	{InputControlSetPriority, inputProps{source: SourceControl, tables: true}},
	{InputControlChangeDependency, inputProps{source: SourceControl, tables: true}},
	{InputControlCancelUnit, inputProps{source: SourceControl, tables: true}},
	{InputControlReopenTask, inputProps{source: SourceControl, tables: true}},
	{InputControlRetry, inputProps{source: SourceControl, tables: true}},
	{InputControlDiscardSession, inputProps{source: SourceControl, tables: true}},
	{InputControlInterruptRun, inputProps{source: SourceControl, tables: true, serviceLevel: true}},
	{InputControlTerminateRun, inputProps{source: SourceControl, tables: true, serviceLevel: true}},
	{InputControlDiscardConversation, inputProps{source: SourceControl, serviceLevel: true}},
	{InputControlSetPolicy, inputProps{source: SourceControl, tables: true}},
	{InputControlCorrectLedger, inputProps{source: SourceControl}},
	{InputControlDeleteEvent, inputProps{source: SourceControl}},

	{InputRunOutcome, inputProps{source: SourceRun, tables: true}},
	{InputQuestionAsked, inputProps{source: SourceQuestion, tables: true}},
	{InputQuestionAnswered, inputProps{source: SourceQuestion, tables: true}},
	{InputQuestionAnswerReleased, inputProps{source: SourceQuestion, tables: true}},
	{InputActionResult, inputProps{source: SourceAction, tables: true}},

	{InputTrainBoarded, inputProps{source: SourceTrain, tables: true}},
	{InputTrainVoided, inputProps{source: SourceTrain, tables: true}},
	{InputTrainLanded, inputProps{source: SourceTrain, tables: true}},
	{InputTrainNeedsAuthor, inputProps{source: SourceTrain, tables: true}},
	{InputTrainNeedsJudgement, inputProps{source: SourceTrain, tables: true}},
	{InputTrainYielded, inputProps{source: SourceTrain, tables: true}},
	{InputTrainTargetBroken, inputProps{source: SourceTrain, tables: true}},
	{InputTrainTargetRecovered, inputProps{source: SourceTrain, tables: true}},
	{InputTrainLandedContentGone, inputProps{source: SourceTrain}},
	{InputTrainSandboxUnusable, inputProps{source: SourceTrain}},

	{InputLedgerEvent, inputProps{source: SourceLedger}},
	{InputLedgerEventCorrected, inputProps{source: SourceLedger}},
	{InputLedgerEventDeleted, inputProps{source: SourceLedger}},
	{InputLedgerEventSized, inputProps{source: SourceLedger}},
	{InputLedgerItemUpdated, inputProps{source: SourceLedger}},
	{InputLedgerSubmissionUpdated, inputProps{source: SourceLedger}},
	{InputLedgerWaitStarted, inputProps{source: SourceLedger}},
	{InputLedgerWaitCancelled, inputProps{source: SourceLedger}},
	{InputLedgerHoldPlaced, inputProps{source: SourceLedger}},
	{InputLedgerHoldUpdated, inputProps{source: SourceLedger}},
	{InputLedgerHoldReleased, inputProps{source: SourceLedger, tables: true}},
	{InputLedgerDecisionRecorded, inputProps{source: SourceLedger}},
	{InputLedgerDecisionCorrected, inputProps{source: SourceLedger}},
	{InputLedgerPendingRaised, inputProps{source: SourceLedger}},
	{InputLedgerPendingAnswered, inputProps{source: SourceLedger}},
	{InputLedgerPendingWithdrawn, inputProps{source: SourceLedger}},
	{InputLedgerPendingNoted, inputProps{source: SourceLedger}},
	{InputLedgerConstraintMet, inputProps{source: SourceLedger, tables: true}},
	{InputLedgerConstraintUnmet, inputProps{source: SourceLedger, tables: true}},
	{InputLedgerConstraintNeverMet, inputProps{source: SourceLedger, tables: true}},
	{InputLedgerHoldItemEnded, inputProps{source: SourceLedger, tables: true}},
	{InputLedgerUnitsEnded, inputProps{source: SourceLedger, tables: true}},

	{InputExternalIssueCommented, inputProps{source: SourceExternal, tables: true}},
	{InputExternalIssueClosed, inputProps{source: SourceExternal, tables: true}},
	{InputExternalIssueReopened, inputProps{source: SourceExternal, tables: true}},
	{InputExternalBranchMoved, inputProps{source: SourceExternal}},
	{InputExternalTokenInvalid, inputProps{source: SourceExternal}},
	{InputExternalTokenRestored, inputProps{source: SourceExternal}},

	{InputSituationNoOutput, inputProps{source: SourceSituation, tables: true, serviceLevel: true}},
	{InputSituationNoOutputPassed, inputProps{source: SourceSituation, tables: true, serviceLevel: true}},
	{InputSituationNotStopping, inputProps{source: SourceSituation, tables: true, serviceLevel: true}},
	{InputSituationNotStoppingPassed, inputProps{source: SourceSituation, tables: true, serviceLevel: true}},
	{InputSituationAssistantInvalid, inputProps{source: SourceSituation, serviceLevel: true}},
	{InputSituationAssistantInvalidPassed, inputProps{source: SourceSituation, serviceLevel: true}},

	{InputAssistantRunEnded, inputProps{source: SourceAssistant, serviceLevel: true}},
	{InputDeliveryReport, inputProps{source: SourceDelivery, tables: true}},
	{InputDeliveryConclusion, inputProps{source: SourceDelivery, tables: true}},
	{InputDeliveryCompletion, inputProps{source: SourceDelivery, tables: true}},
	{InputDeliveryWithdrawal, inputProps{source: SourceDelivery, tables: true}},
	{InputTimerRevisit, inputProps{source: SourceTimer, tables: true}},
	{InputTimerDispatchRetry, inputProps{source: SourceTimer}},
	{InputTimerDeferredInputRetry, inputProps{source: SourceTimer, serviceLevel: true}},
	{InputTimerUnboardAgain, inputProps{source: SourceTimer, tables: true}},
	{InputTimerSandboxIdle, inputProps{source: SourceTimer}},
	{InputTimerFetchTargetBranch, inputProps{source: SourceTimer, tables: true}},
	{InputTimerActionRecordsExpired, inputProps{source: SourceTimer}},
}

var (
	inputKinds = func() []InputKind {
		ks := make([]InputKind, len(inputTable))
		for i, row := range inputTable {
			ks[i] = row.kind
		}
		return ks
	}()
	inputPropsByKind = func() map[InputKind]inputProps {
		m := make(map[InputKind]inputProps, len(inputTable))
		for _, row := range inputTable {
			m[row.kind] = row.props
		}
		return m
	}()
)

// Valid reports whether k is one of the constants.
func (k InputKind) Valid() bool { _, ok := inputPropsByKind[k]; return ok }

// String returns the text of k.
func (k InputKind) String() string { return string(k) }

// Values returns every input kind in declaration order.
func (InputKind) Values() []InputKind { return slices.Clone(inputKinds) }

// Source returns the source of k, or the zero Source when k is not valid.
func (k InputKind) Source() Source { return inputPropsByKind[k].source }

// EntersTables reports whether inputs of kind k enter the decision tables.
// It is false exactly for the whole kinds the text after the table of
// design-flow "输入的清单" names as changing no item's state or as handled
// the same in every state; which results of an action or items of a run
// result the text names is decided by their kind in the rules.
func (k InputKind) EntersTables() bool { return inputPropsByKind[k].tables }

// ParseInputKind accepts exactly the texts of the constants; any other text
// is ErrInvalid.
func ParseInputKind(s string) (InputKind, error) {
	return parseEnum("input kind", inputKinds, s)
}

// ControlInputKind returns the input kind of the control kind c; it is not
// valid when c is not.
func ControlInputKind(c flow.ControlKind) InputKind {
	return InputKind(string(SourceControl) + "-" + string(c))
}

// TrainInputKind returns the input kind of the train event kind e; it is not
// valid when e is not.
func TrainInputKind(e port.TrainEventKind) InputKind {
	return InputKind(string(SourceTrain) + "-" + string(e))
}

// LedgerInputKind returns the input kind of the ledger change kind c; it is
// not valid when c is not.
func LedgerInputKind(c port.LedgerChangeKind) InputKind {
	return InputKind(string(SourceLedger) + "-" + string(c))
}

// ExternalInputKind returns the input kind of the external change kind c; it
// is not valid when c is not.
func ExternalInputKind(c port.ExternalChangeKind) InputKind {
	return InputKind(string(SourceExternal) + "-" + string(c))
}

// Input is one input of the engine, as a source produced it.
type Input struct {
	Kind InputKind
	// Identity, together with Kind, recognises a repeated input; it equals
	// Payload.Identity() (design-flow "输入的清单", first paragraph).
	Identity string
	// Project is the project whose processing line handles the input. It is
	// empty only for an input the service-level line handles: a situation, the
	// end of an assistant run, the discard of a conversation, the interrupt or
	// termination of a run, the result of an action on a session or the
	// service, and the retry of an input that line deferred.
	Project ids.ProjectID
	// At is when the input arose.
	At time.Time
	// Payload is the input's content; its type is the one of Kind's source.
	Payload Payload
	// Prepared is what the engine made of the input before registration:
	// copies of files and constraint checks. It is never stored; nil when
	// there is none (计划的生效).
	Prepared *Prepared
}

// Validate returns ErrInvalid, naming the field, when Kind is not valid;
// when Payload is nil, belongs to another source or fails its own checks;
// when Project is not canonical identifier text, or is empty for an input the
// service-level line does not handle; when At is zero; when Identity is
// not Payload.Identity(); or when Prepared fails Prepared.Validate.
func (in Input) Validate() error {
	if !in.Kind.Valid() {
		return invalid("input kind %q", in.Kind)
	}
	if in.Payload == nil {
		return invalid("payload missing for input %s", in.Kind)
	}
	if got, want := in.Payload.Source(), in.Kind.Source(); got != want {
		return invalid("payload of source %s for input %s of source %s", got, in.Kind, want)
	}
	switch {
	case in.Project != "":
		if err := validID("project", in.Project); err != nil {
			return err
		}
	case !in.serviceLevel():
		return invalid("project missing for input %s", in.Kind)
	}
	if in.At.IsZero() {
		return invalid("time missing for input %s", in.Kind)
	}
	if err := in.Payload.validate(in.Kind); err != nil {
		return err
	}
	if want := in.Payload.Identity(); in.Identity != want {
		return invalid("identity %q for input %s, want %q", in.Identity, in.Kind, want)
	}
	return in.Prepared.Validate()
}

// serviceLevel reports whether the service-level line handles the input: its
// kind is one of that line's, or it is the result of an action the line
// carries out (Action.Validate).
func (in Input) serviceLevel() bool {
	if inputPropsByKind[in.Kind].serviceLevel {
		return true
	}
	p, ok := in.Payload.(ActionResultInput)
	return ok && in.Kind == InputActionResult && p.Action.Object.Kind.serviceLevel()
}

func validID[T ids.ID](field string, v T) error {
	if _, err := ids.Parse[T](string(v)); err != nil {
		return invalid("%s: %v", field, err)
	}
	return nil
}
