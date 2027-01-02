package queries

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/steps"
)

// Actions returns one page of the action records aq selects, in recording
// order. A cursor is the sequence number of the last action of the page
// before.
func (q *Queries) Actions(ctx context.Context, tx *gorm.DB, aq flow.ActionQuery) (flow.ActionPage, error) {
	check := checkList(listActions, aq.Validate(), aq.Cursor)
	return delegate(ctx, q, tx, check, func(tx *gorm.DB) (flow.ActionPage, error) {
		f := store.ActionFilter{Projects: projectFilter(aq.Project), Unfinished: aq.Open, Limit: aq.Limit + 1}
		if aq.Project != "" {
			registered, err := q.registeredProjects(ctx, tx, aq.Project)
			if err != nil || len(registered) == 0 {
				return flow.ActionPage{}, err
			}
		}
		if o := aq.Object; o != nil {
			f.Objects = []store.Object{{Kind: string(o.Kind), ID: o.ID}}
		}
		if aq.Cursor != "" {
			key, err := decodeCursor(listActions, aq.Cursor)
			if err == nil {
				f.After, err = strconv.ParseInt(key, 10, 64)
			}
			if err != nil || f.After < 1 {
				return flow.ActionPage{}, fmt.Errorf("%w: cursor: not given out by the %s list", flow.ErrInvalidRequest, listActions)
			}
		}
		stored, err := q.store.Actions(ctx, tx, f)
		if err != nil {
			return flow.ActionPage{}, readFailed("the actions", err)
		}
		var page flow.ActionPage
		if len(stored) > aq.Limit {
			stored = stored[:aq.Limit]
			page.Next = encodeCursor(listActions, strconv.FormatInt(stored[aq.Limit-1].Seq, 10))
		}
		for _, a := range stored {
			rec, err := actionRecord(a)
			if err != nil {
				return flow.ActionPage{}, err
			}
			page.Actions = append(page.Actions, rec)
		}
		return page, nil
	})
}

// actionRecord returns the record of a. An action of a kind or with a status
// flow does not know, or a result that does not decode, is core.ErrInvalid.
func actionRecord(a store.Action) (flow.ActionRecord, error) {
	kind, err := core.ParseActionKind(a.Kind)
	if err != nil {
		return flow.ActionRecord{}, fmt.Errorf("%w: action %s: %w", core.ErrInvalid, a.Key, err)
	}
	status, err := core.ParseActionStatus(a.Status)
	if err != nil {
		return flow.ActionRecord{}, fmt.Errorf("%w: action %s: %w", core.ErrInvalid, a.Key, err)
	}
	props := kind.Props()
	rec := flow.ActionRecord{
		Key: a.Key, Kind: a.Kind, Project: a.Project, For: a.Purpose, RecordedAt: a.RecordedAt,
		Object:   flow.ObjectRef{Kind: flow.ObjectKind(a.Object.Kind), Project: a.Project, ID: a.Object.ID},
		Attempts: a.Tries, Retrying: status == core.StatusFailed && a.FinishedAt == nil, FirstFailureAt: a.FirstFailureAt,
		LastError: a.LastError, Cause: a.Cause, AtRetryLimit: status == core.StatusRetryLimit, DoneAt: a.FinishedAt,
		Advancing: props.Advancing, StartsSession: props.StartsSession, NeedsPlatform: props.NeedsPlatform,
		NeedsSandbox: props.NeedsSandbox, HandsToTrain: props.HandsToTrain,
		CountsRetries: !props.RetriesByCause || countedCause(a.Cause),
	}
	if a.StartedAt != nil {
		rec.Step = string(actionSteps[kind])
	}
	if props.StartsSession && status == core.StatusDone && len(a.Result) > 0 {
		var started core.SessionStarted
		if err := json.Unmarshal(a.Result, &started); err != nil {
			return flow.ActionRecord{}, fmt.Errorf("%w: action %s: the result is not a session start", core.ErrInvalid, a.Key)
		}
		rec.Run = started.Run
	}
	return rec, nil
}

// actionSteps names the script step each kind runs while it executes; a kind
// that runs none is absent. A kind that runs a step and then starts a session
// names the step.
var actionSteps = map[core.ActionKind]steps.Name{
	core.ActionPrepareWorktree:          steps.WorktreeCreate,
	core.ActionCheckSubmission:          steps.VerifySubmission,
	core.ActionExportAndCheckFix:        steps.ExportFix,
	core.ActionCheckRequirement:         steps.CheckTarget,
	core.ActionCheckTriageConclusion:    steps.CheckTarget,
	core.ActionUpdateRemoteRefs:         steps.Fetch,
	core.ActionFetchTargetBranch:        steps.Fetch,
	core.ActionComputeChangeSize:        steps.ChangeSize,
	core.ActionCheckWorkBranch:          steps.WorktreeCheck,
	core.ActionCleanUpBranchAndWorktree: steps.WorktreeRemove,
}

// uncountedCauses are the shared causes of design-reconcile "停滞的清单" and
// the start causes whose failures design-flow "错误与失败语义" does not count
// toward the retry limit; the cause credential:<name> is one as well.
var uncountedCauses = []string{
	"platform-token", "platform-unreadable", "platform-rate-limit", "sandbox-backend", "sandbox-capacity",
	"model-server-error", string(flow.StallPlanCopyMismatch),
}

// countedCause reports whether a failure with cause counts toward the retry
// limit of a kind that decides by cause.
func countedCause(cause string) bool {
	for _, c := range uncountedCauses {
		if cause == c {
			return false
		}
	}
	return !strings.HasPrefix(cause, "credential:")
}
