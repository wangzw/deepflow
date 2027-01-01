package runner

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Send registers msg on run and writes it through the run's processing line.
// A run without a live line, with stdin closed, with an unconfirmed
// uncertain write or whose first input is not written yet gets
// agent.DeliveryNotDelivered; the message stays registered.
func (r *Runner) Send(ctx context.Context, run ids.RunID, msg agent.MessageID, text string) (agent.Delivery, error) {
	if _, err := agent.ParseMessageID(string(msg)); err != nil {
		return "", err
	}
	if strings.TrimSpace(text) == "" || !utf8.ValidString(text) {
		return "", fmt.Errorf("%w: message text is blank or not valid UTF-8", agent.ErrInvalidRequest)
	}
	m := port.Message{ID: msg, Purpose: agent.PurposeUser, Text: text}
	ms, existed, err := r.cfg.Store.RecordMessage(ctx, run, m)
	if err != nil {
		return "", fmt.Errorf("runner: register message %s of run %s: %w", msg, run, err)
	}
	if existed {
		switch {
		case !ms.ConfirmedAt.IsZero():
			return agent.DeliveryConfirmed, nil
		case !ms.WrittenAt.IsZero():
			return agent.DeliveryWritten, nil
		}
	}
	l := r.liveLine(ctx, run)
	if l == nil {
		return agent.DeliveryNotDelivered, nil
	}
	d := agent.DeliveryNotDelivered
	var sendErr error
	err = l.do(ctx, func(lctx context.Context) {
		if !existed {
			d, sendErr = l.send(lctx, m)
		} else if known, ok := l.known[msg]; ok {
			d = known
		}
	})
	switch {
	case errors.Is(err, errLineEnded):
		return agent.DeliveryNotDelivered, nil
	case err != nil:
		return "", err
	case sendErr != nil:
		return "", fmt.Errorf("runner: send message %s to run %s: %w", msg, run, sendErr)
	}
	return d, nil
}

// RequestStop records the stop request and, the first time, has the run's
// processing line write the stop message after the first input.
func (r *Runner) RequestStop(ctx context.Context, run ids.RunID) error {
	rec, err := r.run(ctx, run)
	if err != nil || rec.Outcome != nil {
		return err
	}
	first, err := r.cfg.Store.RecordStop(ctx, run, port.StopLevelStop, r.cfg.Clock.Now())
	if err != nil {
		return fmt.Errorf("runner: record the stop of run %s: %w", run, err)
	}
	if !first {
		return nil
	}
	if l := r.liveLine(ctx, run); l != nil {
		if err := l.do(ctx, l.stop); err != nil && !errors.Is(err, errLineEnded) {
			return err
		}
	}
	return nil
}

// Interrupt returns the run's outcome when it has one. A run without a
// command gets the interrupt recorded, and written by its processing line
// when that is up by then; otherwise the run's processing line records it
// and writes the request. agent.ErrNotDelivered means the request was not
// written, whether or not the interrupt was recorded.
func (r *Runner) Interrupt(ctx context.Context, run ids.RunID) (*agent.Outcome, error) {
	rec, err := r.run(ctx, run)
	if err != nil || rec.Outcome != nil {
		return rec.Outcome, err
	}
	var l *line
	if rec.CommandID == "" {
		if err = r.recordStop(ctx, run, port.StopLevelInterrupt); err != nil {
			return nil, err
		}
		// Record before looking for the line: a launch that starts the line
		// later reads the run afterwards and delivers the interrupt itself.
		if l = r.liveLine(ctx, run); l == nil {
			return nil, nil
		}
	} else if l = r.liveLine(ctx, run); l == nil {
		return nil, fmt.Errorf("runner: interrupt run %s: %w", run, agent.ErrNotDelivered)
	}
	var res error
	err = l.do(ctx, func(lctx context.Context) { res = l.interrupt(lctx) })
	switch {
	case errors.Is(err, errLineEnded):
		res = agent.ErrNotDelivered
	case err != nil:
		return nil, err
	}
	if errors.Is(res, agent.ErrNotDelivered) {
		return nil, fmt.Errorf("runner: interrupt run %s: %w", run, res)
	}
	return nil, res
}

// Terminate returns the run's outcome when it has one; otherwise it records
// the termination and cancels the run's command, if the run has one by then,
// through exec.
func (r *Runner) Terminate(ctx context.Context, run ids.RunID) (*agent.Outcome, error) {
	rec, err := r.run(ctx, run)
	if err != nil || rec.Outcome != nil {
		return rec.Outcome, err
	}
	if err = r.recordStop(ctx, run, port.StopLevelTerminate); err != nil {
		return nil, err
	}
	// Read again after recording: a launch that records the command later
	// reads the run afterwards and cancels the command itself.
	if rec.CommandID == "" {
		if rec, err = r.run(ctx, run); err != nil || rec.CommandID == "" {
			return nil, err
		}
	}
	if err := r.cfg.Exec.Cancel(ctx, rec.CommandID); err != nil {
		return nil, fmt.Errorf("runner: cancel the command of run %s: %w", run, err)
	}
	return nil, nil
}

func (r *Runner) run(ctx context.Context, run ids.RunID) (agent.RunRecord, error) {
	rec, err := r.cfg.Store.Run(ctx, nil, run)
	if err != nil {
		return agent.RunRecord{}, fmt.Errorf("runner: read run %s: %w", run, err)
	}
	return rec, nil
}

func (r *Runner) recordStop(ctx context.Context, run ids.RunID, level port.StopLevel) error {
	if _, err := r.cfg.Store.RecordStop(ctx, run, level, r.cfg.Clock.Now()); err != nil {
		return fmt.Errorf("runner: record the %s of run %s: %w", level, run, err)
	}
	return nil
}
