package intake

import "strings"

// Tool IDs of the controls.
const (
	controlIDRegisterProject     = "control_register_project"
	controlIDSetPolicy           = "control_set_policy"
	controlIDSubmitRequirement   = "control_submit_requirement"
	controlIDWithdrawRequirement = "control_withdraw_requirement"
	controlIDAnswerPending       = "control_answer_pending"
	controlIDGiveGrant           = "control_give_grant"
	controlIDRevokeGrant         = "control_revoke_grant"
	controlIDAddInstruction      = "control_add_instruction"
	controlIDDeleteInstruction   = "control_delete_instruction"
	controlIDHoldItem            = "control_hold_item"
	controlIDReleaseHold         = "control_release_hold"
	controlIDPauseProject        = "control_pause_project"
	controlIDResumeProject       = "control_resume_project"
	controlIDHaltUnit            = "control_halt_unit"
	controlIDAlightUnit          = "control_alight_unit"
	controlIDSetPriority         = "control_set_priority"
	controlIDChangeDependency    = "control_change_dependency"
	controlIDCancelUnit          = "control_cancel_unit"
	controlIDReopenTask          = "control_reopen_task"
	controlIDRetry               = "control_retry"
	controlIDDiscardSession      = "control_discard_session"
	controlIDInterruptRun        = "control_interrupt_run"
	controlIDTerminateRun        = "control_terminate_run"
	controlIDCorrectLedger       = "control_correct_ledger"
	controlIDDeleteEvent         = "control_delete_event"
	controlIDMarkKnown           = "control_mark_known"
)

// controlSpec is one entry of the control catalogue.
type controlSpec struct {
	// ID is the tool ID; the tool is POST at controlPath(ID).
	ID string
	// BriefName is the control's name exactly as the first column of the
	// table under "## Before you call a control" in the assistant brief
	// writes it.
	BriefName string
	// Undoable is false for a control that cannot be undone; its tool is
	// declared Destructive.
	Undoable bool
}

// controlCatalog holds every control, in the order of the table in
// design-intake "控制工具". Callers do not modify it.
var controlCatalog = []controlSpec{
	{controlIDRegisterProject, "register a project", true},
	{controlIDSetPolicy, "set policy parameters", true},
	{controlIDSubmitRequirement, "submit a requirement", true},
	{controlIDWithdrawRequirement, "withdraw a requirement", false},
	{controlIDAnswerPending, "answer a pending item", true},
	{controlIDGiveGrant, "give a grant", true},
	{controlIDRevokeGrant, "revoke a grant", true},
	{controlIDAddInstruction, "add a project instruction", true},
	{controlIDDeleteInstruction, "delete a project instruction", true},
	{controlIDHoldItem, "hold an item", true},
	{controlIDReleaseHold, "release a hold", true},
	{controlIDPauseProject, "pause a project", true},
	{controlIDResumeProject, "resume a project", true},
	{controlIDHaltUnit, "halt a unit", true},
	{controlIDAlightUnit, "take a unit off the merge train", false},
	{controlIDSetPriority, "change a unit's priority", true},
	{controlIDChangeDependency, "change a unit's dependencies", true},
	{controlIDCancelUnit, "cancel a unit", false},
	{controlIDReopenTask, "reopen a task", true},
	{controlIDRetry, "retry", true},
	{controlIDDiscardSession, "discard a session", false},
	{controlIDInterruptRun, "interrupt a run", true},
	{controlIDTerminateRun, "terminate a run", false},
	{controlIDCorrectLedger, "correct ledger text", true},
	{controlIDDeleteEvent, "delete a ledger event", false},
	{controlIDMarkKnown, "mark an anomaly as acknowledged", true},
}

// controlByID returns the catalogue entry of the tool ID id and whether there
// is one.
func controlByID(id string) (controlSpec, bool) {
	for _, s := range controlCatalog {
		if s.ID == id {
			return s, true
		}
	}
	return controlSpec{}, false
}

// controlPath returns the path of the control tool id:
// /api/tools/intake/control/ followed by id without its "control_" prefix.
func controlPath(id string) string {
	return "/api/tools/intake/control/" + strings.TrimPrefix(id, "control_")
}
