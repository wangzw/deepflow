package intake

import (
	"context"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// controlOutcomeOut is what a control tool with no result beyond the
// control's outcome returns.
type controlOutcomeOut struct {
	Key     string         `json:"key"`
	Entry   EntryNo        `json:"entry"`
	Outcome ControlOutcome `json:"outcome"`
	Reason  string         `json:"reason,omitempty"`
}

type holdItemIn struct {
	Key  string `json:"key" description:"Your key for this control."`
	Item string `json:"item" description:"Identifier of the unit or task."`
}

type projectControlIn struct {
	Key     string `json:"key" description:"Your key for this control."`
	Project string `json:"project" description:"Identifier of the project; required."`
}

type unitControlIn struct {
	Key  string `json:"key" description:"Your key for this control."`
	Unit string `json:"unit" description:"Identifier of the unit."`
}

type reopenTaskIn struct {
	Key  string `json:"key" description:"Your key for this control."`
	Task string `json:"task" description:"Identifier of the task."`
}

// controlIdentifierTool builds the tool of a control that takes one
// identifier field, parsed as T and handed to call; the identifier is the
// control entry's target.
func controlIdentifierTool[T ids.ID, In any](d controlDeps, id, summary, what, field string,
	parts func(In) (key, value string),
	call func(ctx context.Context, o ControlOrigin, v T) (ControlReply, error),
) tool {
	op := controlOperation[In, controlOutcomeOut](id, summary, what)
	return newTool(d.Guard, op, AudienceAssistant, func(ctx context.Context, c Caller, in In) (controlOutcomeOut, error) {
		key, value := parts(in)
		v, err := controlParseID[T](field, value)
		if err != nil {
			return controlOutcomeOut{}, err
		}
		rec, err := controlRun(ctx, d, c, key, id, string(v), func(ctx context.Context, o ControlOrigin) (ControlReply, error) {
			return call(ctx, o, v)
		})
		if err != nil {
			return controlOutcomeOut{}, err
		}
		return controlOutcomeOut{Key: key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason}, nil
	})
}

// controlItemTools returns the tools of the hold, pause, halt, alight and
// reopen controls.
func controlItemTools(d controlDeps) []tool {
	item := func(in holdItemIn) (string, string) { return in.Key, in.Item }
	project := func(in projectControlIn) (string, string) { return in.Key, in.Project }
	unit := func(in unitControlIn) (string, string) { return in.Key, in.Unit }
	return []tool{
		controlIdentifierTool[ids.ItemID](d, controlIDHoldItem, "Hold an item",
			"Places a user pause hold on a unit or task: no new work starts on it until the hold is released.",
			"item", item, d.Items.HoldItem),
		controlIdentifierTool[ids.ItemID](d, controlIDReleaseHold, "Release a hold",
			"Removes the user pause hold from a unit or task; it removes that hold only, not other reasons the item waits.",
			"item", item, d.Items.ReleaseHold),
		controlIdentifierTool[ids.ProjectID](d, controlIDPauseProject, "Pause a project",
			"Pauses a project: all its work stops. Assistant sessions are not affected.",
			"project", project, d.Items.PauseProject),
		controlIdentifierTool[ids.ProjectID](d, controlIDResumeProject, "Resume a project",
			"Resumes a paused project.",
			"project", project, d.Items.ResumeProject),
		controlIdentifierTool[ids.ItemID](d, controlIDHaltUnit, "Halt a unit",
			"Halts a unit: it waits for its architect's new plan or decision before it goes on.",
			"unit", unit, d.Items.HaltUnit),
		controlIdentifierTool[ids.ItemID](d, controlIDAlightUnit, "Take a unit off the merge train",
			"Takes a held unit off the merge train; it keeps its approval. Applies to a held unit only.",
			"unit", unit, d.Items.AlightUnit),
		controlIdentifierTool[ids.ItemID](d, controlIDReopenTask, "Reopen a task",
			"Reopens a finished task. It fails for a task whose requirement was withdrawn.",
			"task", func(in reopenTaskIn) (string, string) { return in.Key, in.Task }, d.Items.ReopenTask),
	}
}
