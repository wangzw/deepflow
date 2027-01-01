package tools

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/vislake/speed/pkg/db"
	speedhttp "github.com/vislake/speed/pkg/http"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
)

type correctDecisionIn struct {
	Decision  ids.DecisionID `json:"decision" description:"The decision to correct, as recording it returned."`
	Reason    string         `json:"reason" description:"Why the decision is corrected."`
	Question  string         `json:"question" description:"What was decided."`
	Options   []string       `json:"options" description:"The options considered, at least one."`
	Choice    string         `json:"choice" description:"The option chosen."`
	Rationale string         `json:"rationale" description:"Why it was chosen."`
	Revert    string         `json:"revert" description:"How to undo the decision, or that it cannot be undone."`
	Basis     *kinds.Basis   `json:"basis,omitempty" description:"What the decision rests on, for an irreversible external action: exactly one of grant (the grant) and pending (the pending item whose answer it follows)."`
}

type correctDecisionOut struct {
	Decision ids.DecisionID `json:"decision" description:"The corrected decision's identifier."`
}

func correctDecisionOperation() speedhttp.Operation[correctDecisionIn, correctDecisionOut] {
	return newOperation[correctDecisionIn, correctDecisionOut](
		IDCorrectDecision,
		"Correct a decision your session recorded",
		"Correct a decision your session recorded with "+IDRecordDecision+", in this run or an earlier one. The new "+
			"question, options, choice, rationale, revert and basis replace the old ones, which the ledger keeps, and "+
			"reason says why; the item and the rejected issues cannot be corrected. A 403 means the decision was "+
			"recorded by another session or not with "+IDRecordDecision+"; a 404 that it does not exist; a 422 names "+
			"what is invalid, including every problem the ledger finds in the text.",
		"The decision, its corrected content and the reason.",
		speedhttp.ProblemResponseOf(http.StatusForbidden,
			"The caller's session kind may not call this tool, or the caller's session did not record the decision with "+
				IDRecordDecision+".", problemKindNotAllowed),
		notFoundProblem("The decision does not exist."),
	)
}

func correctDecision(d Deps) func(context.Context, agent.Caller, correctDecisionIn) (correctDecisionOut, error) {
	return func(ctx context.Context, c agent.Caller, in correctDecisionIn) (correctDecisionOut, error) {
		if _, err := ids.Parse[ids.DecisionID](string(in.Decision)); err != nil {
			return correctDecisionOut{}, fmt.Errorf("%w: decision: %w", agent.ErrInvalidRequest, err)
		}
		if strings.TrimSpace(in.Reason) == "" {
			return correctDecisionOut{}, fmt.Errorf("%w: reason is blank", agent.ErrInvalidRequest)
		}
		content := port.DecisionContent{
			Question: in.Question, Options: in.Options, Choice: in.Choice, Rationale: in.Rationale,
			Undo: in.Revert, Basis: basisOf(in.Basis),
		}
		if err := checkContent(content); err != nil {
			return correctDecisionOut{}, err
		}
		err := db.Transact(ctx, d.DB, func(ctx context.Context, tx *gorm.DB) error {
			rec, err := d.Ledger.Decision(ctx, tx, in.Decision)
			if err != nil {
				return err
			}
			if !rec.RegisteredByTool {
				return fmt.Errorf("%w: decision %s was not recorded with %s", errNotOwnDecision, in.Decision, IDRecordDecision)
			}
			session, err := d.Store.Session(ctx, tx, c.Session)
			if err != nil {
				return err
			}
			if !slices.Contains(session.Runs, rec.Run) {
				return fmt.Errorf("%w: decision %s was recorded by another session", errNotOwnDecision, in.Decision)
			}
			return d.Ledger.CorrectDecision(ctx, tx, port.DecisionCorrection{
				Decision: in.Decision, Run: c.Run, Content: content, Reason: in.Reason,
			})
		})
		if err != nil {
			return correctDecisionOut{}, err
		}
		return correctDecisionOut{Decision: in.Decision}, nil
	}
}
