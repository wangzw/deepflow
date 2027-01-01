package intake

import (
	"context"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
)

type eventCauseIn struct {
	Event       string `json:"event,omitempty" description:"Identifier of the event that caused it."`
	Decision    string `json:"decision,omitempty" description:"Identifier of the decision that caused it."`
	Pending     string `json:"pending,omitempty" description:"Identifier of the pending item that caused it."`
	Run         string `json:"run,omitempty" description:"Identifier of the run that caused it."`
	TrainReport *int64 `json:"trainReport,omitempty" description:"Number of the merge train report that caused it; positive."`
	Control     string `json:"control,omitempty" description:"Key of the control that caused it."`
}

type eventFixIn struct {
	Reason     *string           `json:"reason,omitempty" description:"The event's new reason."`
	Cause      *eventCauseIn     `json:"cause,omitempty" description:"The event's new cause; set exactly one member."`
	IssueTexts map[string]string `json:"issueTexts,omitempty" description:"New texts of returned issues, by issue identifier."`
}

type decisionBasisIn struct {
	Grant   string `json:"grant,omitempty" description:"Identifier of the grant the action rests on."`
	Pending string `json:"pending,omitempty" description:"Identifier of the pending item whose answer the action rests on."`
}

type decisionFixIn struct {
	Question  *string          `json:"question,omitempty" description:"The decision's new question."`
	Options   []string         `json:"options,omitempty" description:"The decision's new options."`
	Choice    *string          `json:"choice,omitempty" description:"The decision's new choice."`
	Rationale *string          `json:"rationale,omitempty" description:"The decision's new rationale."`
	Undo      *string          `json:"undo,omitempty" description:"The decision's new way to undo it."`
	Basis     *decisionBasisIn `json:"basis,omitempty" description:"The decision's new basis; set exactly one member."`
}

type correctLedgerIn struct {
	Key         string         `json:"key" description:"Your key for this control."`
	Reason      string         `json:"reason" description:"Why the correction is made; required."`
	Event       string         `json:"event,omitempty" description:"Identifier of the event to correct; give it with eventFix."`
	EventFix    *eventFixIn    `json:"eventFix,omitempty" description:"What to change of the event."`
	Decision    string         `json:"decision,omitempty" description:"Identifier of the decision to correct; give it with decisionFix."`
	DecisionFix *decisionFixIn `json:"decisionFix,omitempty" description:"What to change of the decision."`
}

type deleteEventIn struct {
	Key    string `json:"key" description:"Your key for this control."`
	Event  string `json:"event" description:"Identifier of the event to delete."`
	Reason string `json:"reason" description:"Why the event is deleted; required."`
}

func controlEventCause(c *eventCauseIn) (*ControlEventCause, error) {
	const field = "eventFix.cause"
	n := 0
	out := &ControlEventCause{}
	if c.Event != "" {
		n++
		v, err := controlParseID[ids.EventID](field+".event", c.Event)
		if err != nil {
			return nil, err
		}
		out.Event = v
	}
	if c.Decision != "" {
		n++
		v, err := controlParseID[ids.DecisionID](field+".decision", c.Decision)
		if err != nil {
			return nil, err
		}
		out.Decision = v
	}
	if c.Pending != "" {
		n++
		v, err := controlParseID[ids.PendingID](field+".pending", c.Pending)
		if err != nil {
			return nil, err
		}
		out.Pending = v
	}
	if c.Run != "" {
		n++
		v, err := controlParseID[ids.RunID](field+".run", c.Run)
		if err != nil {
			return nil, err
		}
		out.Run = v
	}
	if c.TrainReport != nil {
		n++
		if *c.TrainReport <= 0 {
			return nil, controlInvalid(field+".trainReport", "must be positive")
		}
		out.TrainReport = *c.TrainReport
	}
	if c.Control != "" {
		n++
		k, err := ids.ParseKey(c.Control)
		if err != nil {
			return nil, controlInvalid(field+".control", "is not a valid key")
		}
		out.Control = k
	}
	if n != 1 {
		return nil, controlInvalid(field, "set exactly one member")
	}
	return out, nil
}

func controlEventFix(f *eventFixIn) (*ControlEventFix, error) {
	if f.Reason == nil && f.Cause == nil && len(f.IssueTexts) == 0 {
		return nil, controlInvalid("eventFix", "change at least one member")
	}
	out := &ControlEventFix{Reason: f.Reason}
	if f.Cause != nil {
		c, err := controlEventCause(f.Cause)
		if err != nil {
			return nil, err
		}
		out.Cause = c
	}
	for issue, text := range f.IssueTexts {
		if strings.TrimSpace(issue) == "" || strings.TrimSpace(text) == "" {
			return nil, controlInvalid("eventFix.issueTexts", "needs a non-blank issue identifier and text for every entry")
		}
	}
	out.IssueTexts = f.IssueTexts
	return out, nil
}

func controlDecisionFix(f *decisionFixIn) (*ControlDecisionFix, error) {
	if f.Question == nil && f.Options == nil && f.Choice == nil && f.Rationale == nil && f.Undo == nil && f.Basis == nil {
		return nil, controlInvalid("decisionFix", "change at least one member")
	}
	out := &ControlDecisionFix{Question: f.Question, Options: f.Options, Choice: f.Choice, Rationale: f.Rationale, Undo: f.Undo}
	if f.Basis != nil {
		const field = "decisionFix.basis"
		grant, pending := strings.TrimSpace(f.Basis.Grant) != "", f.Basis.Pending != ""
		if grant == pending {
			return nil, controlInvalid(field, "set exactly one of grant and pending")
		}
		b := &ControlDecisionBasis{}
		if grant {
			b.Grant = f.Basis.Grant
		} else {
			p, err := controlParseID[ids.PendingID](field+".pending", f.Basis.Pending)
			if err != nil {
				return nil, err
			}
			b.Pending = p
		}
		out.Basis = b
	}
	return out, nil
}

// controlLedgerCorrection checks the shape of a correction and returns it
// with the control entry's target.
func controlLedgerCorrection(in correctLedgerIn) (ControlLedgerCorrection, string, error) {
	if strings.TrimSpace(in.Reason) == "" {
		return ControlLedgerCorrection{}, "", controlInvalid("reason", "is required")
	}
	if (in.Event == "") == (in.Decision == "") {
		return ControlLedgerCorrection{}, "", controlInvalid("event", "give exactly one of event and decision")
	}
	c := ControlLedgerCorrection{Reason: in.Reason}
	if in.Event != "" {
		event, err := controlParseID[ids.EventID]("event", in.Event)
		if err != nil {
			return c, "", err
		}
		if in.EventFix == nil || in.DecisionFix != nil {
			return c, "", controlInvalid("eventFix", "give eventFix, and only eventFix, with event")
		}
		fix, err := controlEventFix(in.EventFix)
		if err != nil {
			return c, "", err
		}
		c.Event, c.EventFix = event, fix
		return c, "event:" + string(event), nil
	}
	decision, err := controlParseID[ids.DecisionID]("decision", in.Decision)
	if err != nil {
		return c, "", err
	}
	if in.DecisionFix == nil || in.EventFix != nil {
		return c, "", controlInvalid("decisionFix", "give decisionFix, and only decisionFix, with decision")
	}
	fix, err := controlDecisionFix(in.DecisionFix)
	if err != nil {
		return c, "", err
	}
	c.Decision, c.DecisionFix = decision, fix
	return c, "decision:" + string(decision), nil
}

// controlLedgerTools returns the tools of the ledger correction and event
// deletion controls.
func controlLedgerTools(d controlDeps) []tool {
	correct := newTool(d.Guard, controlOperation[correctLedgerIn, controlOutcomeOut](controlIDCorrectLedger,
		"Correct the ledger",
		"Corrects one event or one decision of the ledger for a stated reason, and keeps the original. "+
			"Give event with eventFix to change an event's reason, its cause or the texts of returned issues, "+
			"or decision with decisionFix to change a decision's texts and basis. Members left out stay as they are."),
		AudienceAssistant, func(ctx context.Context, c Caller, in correctLedgerIn) (controlOutcomeOut, error) {
			corr, target, err := controlLedgerCorrection(in)
			if err != nil {
				return controlOutcomeOut{}, err
			}
			rec, err := controlRun(ctx, d, c, in.Key, controlIDCorrectLedger, target, func(ctx context.Context, o ControlOrigin) (ControlReply, error) {
				return d.Items.CorrectLedger(ctx, o, corr)
			})
			if err != nil {
				return controlOutcomeOut{}, err
			}
			return controlOutcomeOut{Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason}, nil
		})

	remove := newTool(d.Guard, controlOperation[deleteEventIn, controlOutcomeOut](controlIDDeleteEvent,
		"Delete a ledger event",
		"Deletes an event from the ledger for a stated reason. Creation, a unit's start and landing cannot be deleted; "+
			"submissions and approvals only while the unit is idle. Anything else is refused with a reason."),
		AudienceAssistant, func(ctx context.Context, c Caller, in deleteEventIn) (controlOutcomeOut, error) {
			event, err := controlParseID[ids.EventID]("event", in.Event)
			if err != nil {
				return controlOutcomeOut{}, err
			}
			if strings.TrimSpace(in.Reason) == "" {
				return controlOutcomeOut{}, controlInvalid("reason", "is required")
			}
			rec, err := controlRun(ctx, d, c, in.Key, controlIDDeleteEvent, string(event), func(ctx context.Context, o ControlOrigin) (ControlReply, error) {
				return d.Items.DeleteEvent(ctx, o, event, in.Reason)
			})
			if err != nil {
				return controlOutcomeOut{}, err
			}
			return controlOutcomeOut{Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason}, nil
		})

	return []tool{correct, remove}
}
