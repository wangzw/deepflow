package service

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// register carries out a project registration through the registrar, which
// stores the project and records the reply in one transaction. No input is
// added, because no line exists yet (design-flow "登记项目"). The reply is the
// one the registrar gave.
func (s *Service) register(ctx context.Context, req flow.ControlRequest) (flow.ControlReply, error) {
	var (
		calls     atomic.Int32
		out       flow.ControlReply
		recordErr error
	)
	record := func(ctx context.Context, tx *gorm.DB, project ids.ProjectID, reply flow.ControlReply) error {
		if calls.Add(1) > 1 {
			return fmt.Errorf("%w: registrar recorded the registration twice", core.ErrInvalid)
		}
		stored, err := s.recordRegistration(ctx, tx, req, project, reply)
		out = stored
		recordErr = err
		return err
	}
	c, ok := req.Control.(flow.RegisterProject)
	if !ok {
		return flow.ControlReply{}, classified(req.ID, "its registration", fmt.Errorf("%w: not a registration", core.ErrInvalid))
	}
	err := s.registrar.Register(ctx, c, record)
	switch {
	case errors.Is(err, flow.ErrIDConflict):
		return flow.ControlReply{}, fmt.Errorf("%w: %q", flow.ErrIDConflict, req.ID)
	case err != nil:
		return flow.ControlReply{}, classified(req.ID, "its registration", err)
	case recordErr != nil:
		return flow.ControlReply{}, classified(req.ID, "its registration", recordErr)
	case calls.Load() != 1:
		return flow.ControlReply{}, classified(req.ID, "its registration", fmt.Errorf("%w: registrar did not record it", core.ErrInvalid))
	}
	return out, nil
}

// recordRegistration adds the final result of the registration req, at the
// step resulted, and its recorded record, in tx. A control another call
// stored under req.ID in the meantime is a repeat: its stored reply is
// returned and nothing is written.
func (s *Service) recordRegistration(ctx context.Context, tx *gorm.DB, req flow.ControlRequest, project ids.ProjectID,
	reply flow.ControlReply,
) (flow.ControlReply, error) {
	if reply.Outcome == flow.OutcomeApplied && project == "" {
		return flow.ControlReply{}, fmt.Errorf("%w: registration applied without a project", core.ErrInvalid)
	}
	now := s.clock.Now()
	c, err := controlRow(req, project, reply, records.StepResulted, now)
	if err != nil {
		return flow.ControlReply{}, err
	}
	stored, added, err := s.store.AddControlResult(ctx, tx, c)
	if err != nil {
		return flow.ControlReply{}, err
	}
	if !added {
		return storedReply(stored, req)
	}
	_, err = records.RecordControl(ctx, tx, s.store, req.ID, now)
	return reply, err
}

// awaitTell waits until the outcome of the tell req is no longer pending and
// returns its stored reply. The wait ends after Config.TellWait, or when ctx
// ends; then, in a transaction that ignores the cancellation, the outcome is
// written as handed to the engine if it is still pending (design-flow
// "提问、答复、队列和信箱"), and the stored reply is returned. A later
// delivery the line reads changes the stored outcome.
func (s *Service) awaitTell(ctx context.Context, req flow.ControlRequest) (flow.ControlReply, error) {
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	timer := s.clock.AfterFunc(s.tellWait, cancel)
	defer timer.Stop()
	for waitCtx.Err() == nil {
		seen := s.changes.ChangeSeq()
		c, err := s.readControl(waitCtx, req)
		if err != nil {
			if waitCtx.Err() != nil {
				break
			}
			return flow.ControlReply{}, classified(req.ID, "reading it", err)
		}
		if c.Outcome != string(flow.OutcomePending) {
			return storedReply(c, req)
		}
		if _, err := s.changes.WaitChange(waitCtx, seen); err != nil && waitCtx.Err() == nil {
			return flow.ControlReply{}, classified(req.ID, "waiting for it", err)
		}
	}
	return s.handToEngine(context.WithoutCancel(ctx), req)
}

func (s *Service) readControl(ctx context.Context, req flow.ControlRequest) (store.ControlResult, error) {
	var c store.ControlResult
	err := dbtx.ReadOnly(ctx, s.db, nil, func(tx *gorm.DB) (err error) {
		c, err = s.store.ControlResult(ctx, tx, req.ID)
		return err
	})
	return c, err
}

// handToEngine writes the outcome handed to the engine for the tell req when
// it is still pending, and returns the stored reply.
func (s *Service) handToEngine(ctx context.Context, req flow.ControlRequest) (flow.ControlReply, error) {
	var out flow.ControlReply
	err := s.store.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		c, err := s.store.ControlResult(ctx, tx, req.ID)
		if err != nil {
			return err
		}
		if c.Outcome == string(flow.OutcomePending) {
			handed := flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.TellDetail{Outcome: flow.TellHandedToEngine}}
			write := core.ControlResultWrite{Control: req.ID, Reply: handed}
			if err = records.NewWriter(s.store).Write(ctx, tx, c.Project, write, s.clock.Now()); err != nil {
				return err
			}
			if c, err = s.store.ControlResult(ctx, tx, req.ID); err != nil {
				return err
			}
		}
		out, err = storedReply(c, req)
		return err
	})
	if err != nil {
		if errors.Is(err, flow.ErrIDConflict) {
			return flow.ControlReply{}, err
		}
		return flow.ControlReply{}, classified(req.ID, "handing it to the engine", err)
	}
	return out, nil
}
