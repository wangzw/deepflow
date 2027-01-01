package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// Call executes req (design-flow "给 `intake` 的控制"). A project registration
// and a tell return with their final outcome (see register and awaitTell). A request failing
// Validate is flow.ErrInvalidRequest and is not recorded. A control already
// recorded under req.ID returns its stored reply, or flow.ErrIDConflict when
// it is of another kind or target. A control naming an object that does not
// exist, or refused by its kind's precheck, is recorded as not applied and
// returned so. Otherwise its pending result, its recorded record and its
// input are added in one transaction and the input's line is woken after the
// commit. Any other error wraps its cause, names only the cause's class, and
// means nothing was recorded.
func (s *Service) Call(ctx context.Context, req flow.ControlRequest) (flow.ControlReply, error) {
	if err := requireTenant(ctx); err != nil {
		return flow.ControlReply{}, err
	}
	if err := req.Validate(); err != nil {
		return flow.ControlReply{}, err
	}
	reply, done, err := s.repeat(ctx, req)
	if err != nil {
		return flow.ControlReply{}, err
	}
	kind := req.Control.Kind()
	if done {
		if kind == flow.ControlTellSession && reply.Outcome == flow.OutcomePending {
			return s.awaitTell(ctx, req)
		}
		return reply, nil
	}
	if kind == flow.ControlRegisterProject {
		return s.register(ctx, req)
	}
	sub, err := s.subjectOf(ctx, req.Control)
	if err != nil {
		return flow.ControlReply{}, classified(req.ID, "reading what it names", err)
	}
	if sub.refusal != "" {
		return s.write(ctx, req, sub.project, notApplied(sub.refusal), false)
	}
	var detail flow.ControlDetail
	if check := s.prechecks[kind]; check != nil {
		refusal, d, err := check(ctx, req, sub.project)
		switch {
		case err != nil:
			return flow.ControlReply{}, classified(req.ID, "its precheck", err)
		case refusal != "":
			return s.write(ctx, req, sub.project, notApplied(refusal), false)
		}
		detail = d
	}
	pending := flow.ControlReply{Outcome: flow.OutcomePending, Detail: detail}
	if kind == flow.ControlTellSession {
		if _, err := s.write(ctx, req, sub.project, pending, true); err != nil {
			return flow.ControlReply{}, err
		}
		return s.awaitTell(ctx, req)
	}
	return s.write(ctx, req, sub.project, pending, true)
}

func notApplied(reason string) flow.ControlReply {
	return flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: reason}
}

// repeat returns the reply of the control stored under req.ID, with done
// true, when there is one.
func (s *Service) repeat(ctx context.Context, req flow.ControlRequest) (flow.ControlReply, bool, error) {
	var c store.ControlResult
	err := dbtx.ReadOnly(ctx, s.db, nil, func(tx *gorm.DB) (err error) {
		c, err = s.store.ControlResult(ctx, tx, req.ID)
		return err
	})
	if errors.Is(err, store.ErrNotFound) {
		return flow.ControlReply{}, false, nil
	}
	if err != nil {
		return flow.ControlReply{}, false, classified(req.ID, "reading it", err)
	}
	reply, err := storedReply(c, req)
	return reply, true, err
}

// storedReply returns the reply stored in c, or flow.ErrIDConflict when c is
// a control of another kind or target than req's.
func storedReply(c store.ControlResult, req flow.ControlRequest) (flow.ControlReply, error) {
	kind := flow.ControlKind(c.Kind)
	payload, err := flow.DecodeControl(kind, c.Request)
	if err != nil {
		return flow.ControlReply{}, classified(req.ID, "reading it", fmt.Errorf("%w: %w", core.ErrInvalid, err))
	}
	if kind != req.Control.Kind() || records.ControlTarget(payload) != records.ControlTarget(req.Control) {
		return flow.ControlReply{}, fmt.Errorf("%w: %q", flow.ErrIDConflict, req.ID)
	}
	detail, err := records.DecodeControlDetail(kind, c.Result)
	if err != nil {
		return flow.ControlReply{}, classified(req.ID, "reading it", err)
	}
	return flow.ControlReply{Outcome: flow.ControlOutcome(c.Outcome), Reason: c.Reason, Detail: detail}, nil
}

// write adds req's control result with reply at the step recorded, final
// unless reply is pending, and its recorded record, and with input set the
// control's input on the line of project, in one transaction; it returns
// reply. A control another call stored under req.ID in the meantime is a
// repeat: its stored reply is returned and nothing is written.
func (s *Service) write(ctx context.Context, req flow.ControlRequest, project ids.ProjectID, reply flow.ControlReply,
	input bool,
) (flow.ControlReply, error) {
	kind := req.Control.Kind()
	now := s.clock.Now()
	c, err := controlRow(req, project, reply, records.StepRecorded, now)
	if err != nil {
		return flow.ControlReply{}, err
	}
	out := reply
	err = s.store.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		stored, added, txErr := s.store.AddControlResult(ctx, tx, c)
		if txErr != nil || !added {
			if txErr == nil {
				out, txErr = storedReply(stored, req)
			}
			return txErr
		}
		if input {
			in := core.Input{
				Kind: core.ControlInputKind(kind), Identity: string(req.ID), Project: project, At: now,
				Payload: core.ControlInput{Request: req},
			}
			if _, _, txErr = s.journal.Add(ctx, tx, in); txErr != nil {
				return txErr
			}
		}
		_, txErr = records.RecordControl(ctx, tx, s.store, req.ID, now)
		return txErr
	})
	switch {
	case errors.Is(err, flow.ErrIDConflict):
		return flow.ControlReply{}, err
	case err != nil:
		return flow.ControlReply{}, classified(req.ID, "recording it", err)
	}
	return out, nil
}

// controlRow returns the control result of req with reply at step. A tell is
// stored pending, although flow.ControlReply.Validate refuses that, until its
// outcome is written.
func controlRow(req flow.ControlRequest, project ids.ProjectID, reply flow.ControlReply, step string, now time.Time) (store.ControlResult, error) {
	kind := req.Control.Kind()
	if kind != flow.ControlTellSession || reply.Outcome != flow.OutcomePending {
		if err := reply.Validate(kind); err != nil {
			return store.ControlResult{}, classified(req.ID, "its reply", fmt.Errorf("%w: %w", core.ErrInvalid, err))
		}
	}
	raw, err := flow.EncodeControl(req.Control)
	if err != nil {
		return store.ControlResult{}, classified(req.ID, "encoding it", err)
	}
	result, err := records.EncodeControlDetail(reply.Detail)
	if err != nil {
		return store.ControlResult{}, classified(req.ID, "encoding its reply", err)
	}
	return store.ControlResult{
		ID: req.ID, Project: project, Conversation: req.Conversation, Words: req.Words, Kind: string(kind), Request: raw,
		Step: step, Outcome: string(reply.Outcome), Reason: reply.Reason, Result: result,
		Final: reply.Outcome != flow.OutcomePending, CreatedAt: now, UpdatedAt: now,
	}, nil
}

// callError is an error of Call whose text names the control and the class
// of its cause, never the cause's text.
type callError struct {
	text  string
	cause error
}

func (e *callError) Error() string { return e.text }
func (e *callError) Unwrap() error { return e.cause }

var callClasses = []errclass.Named{
	{Err: db.ErrBusy, Name: "busy"},
	{Err: core.ErrInvalid, Name: "invalid"},
	{Err: store.ErrConflict, Name: "conflict"},
}

func classified(id ids.IdempotencyKey, what string, err error) error {
	var ce *callError
	if errors.As(err, &ce) {
		return err
	}
	return &callError{text: fmt.Sprintf("flow: control %q: %s failed: %s", id, what, errclass.Of(err, callClasses...)), cause: err}
}
