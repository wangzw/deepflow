package tools

import (
	"context"
	"fmt"
	"strings"

	"github.com/vislake/speed/pkg/db"
	speedhttp "github.com/vislake/speed/pkg/http"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// recordDecisionIn has the members of kinds.Decision without its local
// references, so a session writes a decision the same way here and in a
// result.
type recordDecisionIn struct {
	Item           ids.ItemID   `json:"item,omitempty" description:"The item the decision belongs to: your task or an item of it. Leave it out for a decision that belongs to the project only."`
	Question       string       `json:"question" description:"What was decided."`
	Options        []string     `json:"options" description:"The options considered, at least one."`
	Choice         string       `json:"choice" description:"The option chosen."`
	Rationale      string       `json:"rationale" description:"Why it was chosen."`
	Revert         string       `json:"revert" description:"How to undo the decision, or that it cannot be undone."`
	Basis          *kinds.Basis `json:"basis,omitempty" description:"What the decision rests on, for an irreversible external action: exactly one of grant (the grant) and pending (the pending item whose answer it follows)."`
	RejectedIssues []string     `json:"rejected_issues,omitempty" description:"The review issues the decision declines to adopt."`
}

type recordDecisionOut struct {
	Decision ids.DecisionID `json:"decision" description:"The recorded decision's identifier."`
	Repeated bool           `json:"repeated" description:"True when this decision was already recorded by your session."`
}

func recordDecisionOperation() speedhttp.Operation[recordDecisionIn, recordDecisionOut] {
	return newOperation[recordDecisionIn, recordDecisionOut](
		IDRecordDecision,
		"Record a decision in the ledger",
		"Record a decision in the ledger now, written as in a result. Record the basis this way before an irreversible "+
			"external action and do not act when the call fails. item, when given, is your task or an item of it; "+
			"without it the decision belongs to the project only. Submitting a decision your session already recorded, "+
			"in this run or an earlier one, returns it with repeated true. A 422 names what is invalid, including "+
			"every problem the ledger finds in the text; a 404 means the item does not exist.",
		"The decision.",
		notFoundProblem("The named item does not exist."),
	)
}

func recordDecision(d Deps) func(context.Context, agent.Caller, recordDecisionIn) (recordDecisionOut, error) {
	return func(ctx context.Context, c agent.Caller, in recordDecisionIn) (recordDecisionOut, error) {
		content := port.DecisionContent{
			Question: in.Question, Options: in.Options, Choice: in.Choice, Rationale: in.Rationale,
			Undo: in.Revert, Basis: basisOf(in.Basis), RejectedIssues: in.RejectedIssues,
		}
		if err := checkContent(content); err != nil {
			return recordDecisionOut{}, err
		}
		if in.Item != "" {
			if _, err := ids.Parse[ids.ItemID](string(in.Item)); err != nil {
				return recordDecisionOut{}, fmt.Errorf("%w: item: %w", agent.ErrInvalidRequest, err)
			}
		}
		var out recordDecisionOut
		err := db.Transact(ctx, d.DB, func(ctx context.Context, tx *gorm.DB) error {
			if in.Item != "" {
				if err := checkItemOfTask(ctx, d.Ledger, tx, c, in.Item); err != nil {
					return err
				}
			}
			session, err := d.Store.Session(ctx, tx, c.Session)
			if err != nil {
				return err
			}
			id, repeated, err := d.Ledger.RecordDecision(ctx, tx, port.DecisionInput{
				Project: c.Owner.Project, Item: in.Item, Run: c.Run, SessionRuns: session.Runs, DecisionContent: content,
			})
			if err != nil {
				return err
			}
			out = recordDecisionOut{Decision: id, Repeated: repeated}
			return nil
		})
		if err != nil {
			return recordDecisionOut{}, err
		}
		return out, nil
	}
}

// checkItemOfTask refuses, with agent.ErrInvalidRequest, an item that is
// neither c's task nor an item of it.
func checkItemOfTask(ctx context.Context, l port.Ledger, tx *gorm.DB, c agent.Caller, item ids.ItemID) error {
	task, err := callerTask(ctx, l, tx, c)
	if err != nil {
		return err
	}
	info, err := l.Item(ctx, tx, item)
	if err != nil {
		return err
	}
	if info.Task != task {
		return fmt.Errorf("%w: item: %s is neither your task %s nor an item of it", agent.ErrInvalidRequest, item, task)
	}
	return nil
}

// callerTask returns the task c works for: its own item for an architect and
// the task of its unit for an engineer.
func callerTask(ctx context.Context, l port.Ledger, tx *gorm.DB, c agent.Caller) (ids.ItemID, error) {
	if c.Kind != agent.KindEngineer {
		return c.Owner.Item, nil
	}
	unit, err := l.Item(ctx, tx, c.Owner.Item)
	if err != nil {
		return "", err
	}
	if unit.Task == "" {
		return "", fmt.Errorf("tools: the engineer's unit %s has no task", c.Owner.Item)
	}
	return unit.Task, nil
}

func basisOf(b *kinds.Basis) *port.DecisionBasis {
	if b == nil {
		return nil
	}
	return &port.DecisionBasis{Grant: b.Grant, Pending: b.Pending}
}

// checkContent refuses what a decision's schema cannot: a blank question,
// choice, rationale or revert, no option, and a basis without exactly one
// member. The error wraps agent.ErrInvalidRequest and names the member.
func checkContent(c port.DecisionContent) error {
	for _, m := range []struct{ name, value string }{
		{"question", c.Question}, {"choice", c.Choice}, {"rationale", c.Rationale}, {"revert", c.Undo},
	} {
		if strings.TrimSpace(m.value) == "" {
			return fmt.Errorf("%w: %s is blank", agent.ErrInvalidRequest, m.name)
		}
	}
	if len(c.Options) == 0 {
		return fmt.Errorf("%w: options: give at least one option", agent.ErrInvalidRequest)
	}
	if c.Basis != nil && (c.Basis.Grant == "") == (c.Basis.Pending == "") {
		return fmt.Errorf("%w: basis: give exactly one of grant and pending", agent.ErrInvalidRequest)
	}
	return nil
}
