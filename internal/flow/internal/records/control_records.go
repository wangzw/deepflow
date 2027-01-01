package records

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// ControlResult.Step: recorded means the control is saved, either with its
// input on the line or, for a refusal at call time, with its final result;
// resulted means its outcome is no longer pending.
const (
	StepRecorded = "recorded"
	StepResulted = "resulted"
)

// RecordControl appends a control record for the control id to the log when
// its stored result calls for one, at time at, and returns whether it did. A
// control without a record gets a recorded record once its stored reply is
// valid for its kind, which a pending tell's is not. A control with a record
// gets a resulted record when its outcome, reason or detail differ from the
// last record and the outcome is not pending. A stored request or detail that
// does not decode is an error wrapping core.ErrInvalid; an unknown control is
// store.ErrNotFound. tx is the caller's write transaction.
func RecordControl(ctx context.Context, tx *gorm.DB, repo store.Processing, id ids.IdempotencyKey, at time.Time) (bool, error) {
	c, err := repo.ControlResult(ctx, tx, id)
	if err != nil {
		return false, err
	}
	kind := flow.ControlKind(c.Kind)
	request, err := flow.DecodeControl(kind, c.Request)
	if err != nil {
		return false, fmt.Errorf("%w: request of control %q: %w", core.ErrInvalid, id, err)
	}
	detail, err := DecodeControlDetail(kind, c.Result)
	if err != nil {
		return false, err
	}
	reply := flow.ControlReply{Outcome: flow.ControlOutcome(c.Outcome), Reason: c.Reason, Detail: detail}
	if reply.Validate(kind) != nil {
		return false, nil
	}
	last, has, err := repo.LastControlRecord(ctx, tx, id)
	if err != nil {
		return false, err
	}
	recordKind := flow.ControlRecordRecorded
	if has {
		if reply.Outcome == flow.OutcomePending || (last.Outcome == c.Outcome && last.Reason == c.Reason &&
			bytes.Equal(last.Result, c.Result)) {
			return false, nil
		}
		recordKind = flow.ControlRecordResulted
	}
	_, err = repo.AddControlRecord(ctx, tx, store.ControlRecord{
		Control: id, Project: c.Project, Conversation: c.Conversation, ControlKind: c.Kind, Kind: string(recordKind),
		Target: ControlTarget(request), Outcome: c.Outcome, Reason: c.Reason, Result: c.Result, At: at,
	})
	return err == nil, err
}
