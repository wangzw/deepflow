package intake

import (
	"context"
	"slices"
	"strconv"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var (
	controlPriorities = []string{"high", "normal"}
	controlUntils     = []string{"started", "submitted", "approved", "boarded", "landed", "completed"}
	controlBlocks     = []string{"plan", "start", "board"}
)

// ControlValues returns copies of the priorities, the until values and the
// blocks values the control tools accept.
func ControlValues() (priorities, untils, blocks []string) {
	return slices.Clone(controlPriorities), slices.Clone(controlUntils), slices.Clone(controlBlocks)
}

type setPriorityIn struct {
	Key      string `json:"key" description:"Your key for this control."`
	Unit     string `json:"unit" description:"Identifier of the unit."`
	Priority string `json:"priority" description:"The new priority: high or normal."`
}

type dependencyAddIn struct {
	On     string `json:"on" description:"Identifier of the item the unit depends on."`
	Until  string `json:"until" description:"What the other item must reach: started, submitted, approved, boarded, landed or completed."`
	Blocks string `json:"blocks" description:"What the dependency holds back: plan, start or board."`
	Reason string `json:"reason" description:"Why the dependency is added; required."`
}

type dependencyRemoveIn struct {
	On     string `json:"on" description:"Identifier of the item of the dependency to remove."`
	Until  string `json:"until" description:"The until value of the dependency to remove."`
	Blocks string `json:"blocks" description:"The blocks value of the dependency to remove."`
}

type changeDependencyIn struct {
	Key    string               `json:"key" description:"Your key for this control."`
	Unit   string               `json:"unit" description:"Identifier of the unit."`
	Add    []dependencyAddIn    `json:"add,omitempty" description:"Dependencies to add."`
	Remove []dependencyRemoveIn `json:"remove,omitempty" description:"Dependencies to remove."`
}

type cancelUnitOut struct {
	Key     string         `json:"key"`
	Entry   EntryNo        `json:"entry"`
	Outcome ControlOutcome `json:"outcome"`
	Reason  string         `json:"reason,omitempty"`
	Landed  bool           `json:"landed,omitempty"`
}

type retryIn struct {
	Key      string `json:"key" description:"Your key for this control."`
	Action   string `json:"action,omitempty" description:"Key of the action to retry, as the action's record shows it."`
	Session  string `json:"session,omitempty" description:"Identifier of a session that stopped at its limit."`
	Dispatch string `json:"dispatch,omitempty" description:"Identifier of a project whose dispatch stopped."`
}

func controlOneOf(field, value string, allowed []string) error {
	if !slices.Contains(allowed, value) {
		return controlInvalid(field, "must be one of %s", strings.Join(allowed, ", "))
	}
	return nil
}

func controlDependency(field string, on, until, blocks string, unit ids.ItemID) (ControlDependency, error) {
	item, err := controlParseID[ids.ItemID](field+".on", on)
	if err != nil {
		return ControlDependency{}, err
	}
	if item == unit {
		return ControlDependency{}, controlInvalid(field+".on", "a unit cannot depend on itself")
	}
	if err := controlOneOf(field+".until", until, controlUntils); err != nil {
		return ControlDependency{}, err
	}
	if err := controlOneOf(field+".blocks", blocks, controlBlocks); err != nil {
		return ControlDependency{}, err
	}
	return ControlDependency{On: item, Until: until, Blocks: blocks}, nil
}

func controlDependencyChange(in changeDependencyIn) (ControlDependencyChange, error) {
	unit, err := controlParseID[ids.ItemID]("unit", in.Unit)
	if err != nil {
		return ControlDependencyChange{}, err
	}
	if len(in.Add)+len(in.Remove) == 0 {
		return ControlDependencyChange{}, controlInvalid("add", "give at least one entry in add or remove")
	}
	c := ControlDependencyChange{Unit: unit}
	for i, a := range in.Add {
		field := "add[" + strconv.Itoa(i) + "]"
		d, err := controlDependency(field, a.On, a.Until, a.Blocks, unit)
		if err != nil {
			return ControlDependencyChange{}, err
		}
		if strings.TrimSpace(a.Reason) == "" {
			return ControlDependencyChange{}, controlInvalid(field+".reason", "is required for an added dependency")
		}
		d.Reason = a.Reason
		c.Add = append(c.Add, d)
	}
	for i, r := range in.Remove {
		d, err := controlDependency("remove["+strconv.Itoa(i)+"]", r.On, r.Until, r.Blocks, unit)
		if err != nil {
			return ControlDependencyChange{}, err
		}
		c.Remove = append(c.Remove, d)
	}
	return c, nil
}

func controlRetryTarget(in retryIn) (ControlRetryTarget, string, error) {
	n := 0
	for _, v := range []string{in.Action, in.Session, in.Dispatch} {
		if v != "" {
			n++
		}
	}
	if n != 1 {
		return ControlRetryTarget{}, "", controlInvalid("retry", "give exactly one of action, session and dispatch")
	}
	switch {
	case in.Action != "":
		k, err := ids.ParseKey(in.Action)
		if err != nil {
			return ControlRetryTarget{}, "", controlInvalid("action", "%v", err)
		}
		return ControlRetryTarget{Action: k}, "action:" + string(k), nil
	case in.Session != "":
		s, err := controlParseID[ids.SessionID]("session", in.Session)
		return ControlRetryTarget{Session: s}, "session:" + string(s), err
	default:
		p, err := controlParseID[ids.ProjectID]("dispatch", in.Dispatch)
		return ControlRetryTarget{Dispatch: p}, "dispatch:" + string(p), err
	}
}

// controlUnitTools returns the tools of the priority, dependency, cancel and
// retry controls.
func controlUnitTools(d controlDeps) []tool {
	priority := newTool(d.Guard, controlOperation[setPriorityIn, controlOutcomeOut](controlIDSetPriority,
		"Change a unit's priority",
		"Sets a unit's priority to high or normal."),
		AudienceAssistant, func(ctx context.Context, c Caller, in setPriorityIn) (controlOutcomeOut, error) {
			unit, err := controlParseID[ids.ItemID]("unit", in.Unit)
			if err != nil {
				return controlOutcomeOut{}, err
			}
			if err = controlOneOf("priority", in.Priority, controlPriorities); err != nil {
				return controlOutcomeOut{}, err
			}
			rec, err := controlRun(ctx, d, c, in.Key, controlIDSetPriority, string(unit), func(ctx context.Context, o ControlOrigin) (ControlReply, error) {
				return d.Items.SetPriority(ctx, o, unit, in.Priority)
			})
			if err != nil {
				return controlOutcomeOut{}, err
			}
			return controlOutcomeOut{Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason}, nil
		})

	dependency := newTool(d.Guard, controlOperation[changeDependencyIn, controlOutcomeOut](controlIDChangeDependency,
		"Change a unit's dependencies",
		"Adds and removes the dependencies of a unit in one call; changing a dependency is removing the old one and adding the new one together. "+
			"Each entry names the other item (on), what it must reach (until: started, submitted, approved, boarded, landed or completed) "+
			"and what the dependency holds back (blocks: plan, start or board); an added entry also gives the reason. "+
			"A task as the other item only has until completed. Whether the values fit the other item, and cycles or missing items, are refused with a reason."),
		AudienceAssistant, func(ctx context.Context, c Caller, in changeDependencyIn) (controlOutcomeOut, error) {
			change, err := controlDependencyChange(in)
			if err != nil {
				return controlOutcomeOut{}, err
			}
			rec, err := controlRun(ctx, d, c, in.Key, controlIDChangeDependency, string(change.Unit), func(ctx context.Context, o ControlOrigin) (ControlReply, error) {
				return d.Items.ChangeDependency(ctx, o, change)
			})
			if err != nil {
				return controlOutcomeOut{}, err
			}
			return controlOutcomeOut{Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason}, nil
		})

	cancel := newTool(d.Guard, controlOperation[unitControlIn, cancelUnitOut](controlIDCancelUnit,
		"Cancel a unit",
		"Cancels a unit. A unit that is landing is not cancelled: the outcome says so, possibly only later."),
		AudienceAssistant, func(ctx context.Context, c Caller, in unitControlIn) (cancelUnitOut, error) {
			unit, err := controlParseID[ids.ItemID]("unit", in.Unit)
			if err != nil {
				return cancelUnitOut{}, err
			}
			var landed bool
			rec, err := controlRun(ctx, d, c, in.Key, controlIDCancelUnit, string(unit), func(ctx context.Context, o ControlOrigin) (ControlReply, error) {
				r, callErr := d.Items.CancelUnit(ctx, o, unit)
				landed = r.Landed
				return r.ControlReply, callErr
			})
			if err != nil {
				return cancelUnitOut{}, err
			}
			return cancelUnitOut{Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason, Landed: landed}, nil
		})

	retry := newTool(d.Guard, controlOperation[retryIn, controlOutcomeOut](controlIDRetry,
		"Retry what stopped",
		"Retries one thing that stopped: an action (action), a session stopped at its limit (session) or a project whose dispatch stopped (dispatch). Give exactly one."),
		AudienceAssistant, func(ctx context.Context, c Caller, in retryIn) (controlOutcomeOut, error) {
			target, text, err := controlRetryTarget(in)
			if err != nil {
				return controlOutcomeOut{}, err
			}
			rec, err := controlRun(ctx, d, c, in.Key, controlIDRetry, text, func(ctx context.Context, o ControlOrigin) (ControlReply, error) {
				return d.Items.Retry(ctx, o, target)
			})
			if err != nil {
				return controlOutcomeOut{}, err
			}
			return controlOutcomeOut{Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason}, nil
		})

	return []tool{priority, dependency, cancel, retry}
}
