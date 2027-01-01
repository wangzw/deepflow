package executor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"runtime/debug"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/log"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// handler runs one try of the unfinished action record r, as stored when the try began, and returns how it ended.
// It calls started once the try has begun what the project's later records may queue behind, such as a command on
// the main clone: the project's next due record is not tried before that, and returning counts as started. A try
// may be repeated after a restart or a failed delivery, so a handler acts only through the record's keys. ctx ends
// at Stop.
type handler func(ctx context.Context, r store.ActionRecord, started func()) result

// result is how a try ended: with the core's input to deliver to the processing line, nil when there is none, and
// the outcome to keep in the record. Without an input, a failure keeps the record unfinished and no failure
// finishes it.
type result struct {
	input core.Input
	outcome
	// reissue asks the settle to renew the record under a new platform key, after a retry the platform did not
	// apply. It is ignored with an input or a failure.
	reissue bool
	// wake asks for a processing of the project once a result without an input is written.
	wake bool
}

var (
	unrecorded = failure{class: train.BlockedOther, lastError: "the result of the try could not be recorded"}
	defective  = failure{class: train.BlockedOther, lastError: "the action handler failed"}
)

func (e *Executor) scan(ctx context.Context, rn *runner) error {
	e.mu.Lock()
	rn.pending, rn.scanning = false, true
	e.mu.Unlock()
	defer e.scanned(rn)
	now := e.clock.Now()
	if !now.Before(rn.pruneAt) {
		e.prune(ctx, rn.key.project, now)
		rn.pruneAt = now.Add(pruneInterval)
	}
	records, err := e.repo.Actions(ctx, nil, store.ActionFilter{Projects: []ids.ProjectID{rn.key.project}, Unfinished: true})
	if err != nil {
		return fmt.Errorf("executor: unfinished action records not read: %s", errorClass(err))
	}
	e.forget(rn, records)
	next := rn.pruneAt
	for _, r := range records {
		h := e.handlers[r.Kind]
		if h == nil {
			continue
		}
		due, claimed := e.claim(rn, r, now)
		if !claimed {
			if !due.IsZero() && due.Before(next) {
				next = due
			}
			continue
		}
		started := make(chan struct{})
		go e.run(rn, r, h, started)
		select {
		case <-started:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	e.arm(rn, next)
	return nil
}

func (e *Executor) scanned(rn *runner) {
	e.mu.Lock()
	rn.scanning = false
	e.mu.Unlock()
	if e.afterScan != nil {
		e.afterScan()
	}
}

// try is one try of a record: the record's Seq and its attempts when the try began.
type try struct {
	seq      int64
	attempts int
}

// forget drops the settled tries of keys that records, the project's unfinished records, do not hold: such a key
// is unfinished again only under a larger Seq.
func (e *Executor) forget(rn *runner, records []store.ActionRecord) {
	unfinished := make(map[ids.IdempotencyKey]bool, len(records))
	for _, r := range records {
		unfinished[r.Key] = true
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	maps.DeleteFunc(rn.settled, func(key ids.IdempotencyKey, _ try) bool { return !unfinished[key] })
}

// claim marks r running and reports true when it is due at now, not running, not read before the end of the
// last settled try of its key was written, and the executor not stopped. Otherwise it returns when r comes due,
// zero in the other cases; a try's end wakes the runner, so a later scan reads r again.
func (e *Executor) claim(rn *runner, r store.ActionRecord, now time.Time) (time.Time, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	s, settled := rn.settled[r.Key]
	if e.stopped || rn.running[r.Key] || settled && (r.Seq < s.seq || r.Seq == s.seq && r.Attempts <= s.attempts) {
		return time.Time{}, false
	}
	due := r.NextTryAt
	if hold := rn.holds[r.Key]; hold.After(due) {
		due = hold
	}
	if due.After(now) {
		return due, false
	}
	rn.running[r.Key] = true
	delete(rn.holds, r.Key)
	e.tries.Add(1)
	return due, true
}

func (e *Executor) arm(rn *runner, at time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if rn.timer != nil {
		rn.timer.Stop()
	}
	rn.armed++
	rn.timer, rn.deadline = nil, time.Time{}
	if e.stopped {
		return
	}
	armed := rn.armed
	rn.deadline = at
	rn.timer = e.clock.AfterFunc(at.Sub(e.clock.Now()), func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		if rn.armed == armed {
			rn.deadline = time.Time{}
			e.wakeLocked(rn)
		}
	})
}

func (e *Executor) run(rn *runner, r store.ActionRecord, h handler, started chan struct{}) {
	defer e.tries.Done()
	var once sync.Once
	start := func() { once.Do(func() { close(started) }) }
	res := e.call(rn.ctx, r, h, start)
	start()
	hold := e.settle(rn.ctx, r, res)
	e.mu.Lock()
	delete(rn.running, r.Key)
	if hold.IsZero() {
		rn.settled[r.Key] = try{seq: r.Seq, attempts: r.Attempts}
	} else {
		rn.holds[r.Key] = hold
	}
	e.wakeLocked(rn)
	e.mu.Unlock()
	if e.afterTry != nil {
		e.afterTry(r.Key)
	}
}

func (e *Executor) call(ctx context.Context, r store.ActionRecord, h handler, started func()) (res result) {
	defer func() {
		if p := recover(); p != nil {
			log.FromContext(ctx).LogAttrs(ctx, slog.LevelError, "action handler panicked",
				slog.String("project", string(r.Project)), slog.String("key", string(r.Key)),
				slog.String("kind", string(r.Kind)), slog.String("stack", string(debug.Stack())))
			f := defective
			res = result{outcome: outcome{failure: &f}}
		}
	}()
	return h(ctx, r, started)
}

// settle delivers res's input with the function that finishes r, finishes r in its own transaction when res has
// neither input nor failure, or records res's failure there. A delivery or a finish that fails counts as a failure
// of the try. It returns the time before which r is not tried again when even the failure could not be written,
// zero otherwise. After Stop it writes nothing.
func (e *Executor) settle(ctx context.Context, r store.ActionRecord, res result) time.Time {
	if ctx.Err() != nil {
		return time.Time{}
	}
	now := e.clock.Now()
	var err error
	switch {
	case res.input != nil:
		err = e.line.Deliver(ctx, r.Project, r.Target, res.input, e.finish(r, res.outcome, now))
	case res.failure == nil && res.reissue:
		err = e.repo.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
			_, rerr := e.reissue(ctx, tx, r, now)
			return rerr
		})
	case res.failure == nil:
		if err = e.repo.Transact(ctx, e.finish(r, res.outcome, now)); err == nil && res.wake {
			e.line.Wake(ctx, r.Project)
		}
	default:
		return e.keepTrying(ctx, r, res.outcome, now)
	}
	if err == nil || !e.failed(ctx, r, "action result not recorded", err) {
		return time.Time{}
	}
	f := unrecorded
	return e.keepTrying(ctx, r, outcome{failure: &f}, now)
}

func (e *Executor) keepTrying(ctx context.Context, r store.ActionRecord, o outcome, now time.Time) time.Time {
	err := e.repo.Transact(ctx, e.retry(r, o, now))
	if err == nil || !e.failed(ctx, r, "failed try of an action not recorded", err) {
		return time.Time{}
	}
	return now.Add(retryDelay(r.Attempts + 1))
}

// failed logs msg with the class of err and reports whether r is to be tried again: not after Stop, and not when r
// is no longer the try that ended.
func (e *Executor) failed(ctx context.Context, r store.ActionRecord, msg string, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	stale := errors.Is(err, errStale)
	level := slog.LevelError
	if stale {
		level = slog.LevelWarn
	}
	log.FromContext(ctx).LogAttrs(ctx, level, msg, slog.String("project", string(r.Project)),
		slog.String("key", string(r.Key)), slog.String("kind", string(r.Kind)), slog.String("error_class", errorClass(err)))
	return !stale
}

// errorClass returns the class of err that log records, and the errors handed to speed's loop, carry in place of
// err's text, which can hold host paths and statements: stale, conflict, not_found, invalid, outside_transact,
// canceled, deadline or other.
func errorClass(err error) string {
	for _, c := range []struct {
		err   error
		class string
	}{
		{errStale, "stale"},
		{store.ErrConflict, "conflict"},
		{store.ErrNotFound, "not_found"},
		{store.ErrInvalid, "invalid"},
		{store.ErrOutsideTransact, "outside_transact"},
		{context.Canceled, "canceled"},
		{context.DeadlineExceeded, "deadline"},
	} {
		if errors.Is(err, c.err) {
			return c.class
		}
	}
	return "other"
}

// retry returns the function that records in the transaction it is given that the try of r ended in o and leaves
// r unfinished, to be tried again when o.tried says. Like finish, it returns errStale, changing nothing, when the
// project's record of r's key is finished or has another Seq.
func (e *Executor) retry(r store.ActionRecord, o outcome, now time.Time) func(ctx context.Context, tx *gorm.DB) error {
	return func(ctx context.Context, tx *gorm.DB) error {
		stored, err := e.current(ctx, tx, r)
		if err != nil {
			return err
		}
		_, err = e.repo.UpdateAction(ctx, tx, o.tried(stored, now))
		return err
	}
}

func (e *Executor) prune(ctx context.Context, project ids.ProjectID, now time.Time) {
	err := e.repo.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		_, err := e.repo.PruneActions(ctx, tx, project, now.Add(-retention), capacityKey)
		return err
	})
	if err != nil && ctx.Err() == nil {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelError, "finished action records not pruned",
			slog.String("project", string(project)), slog.String("error_class", errorClass(err)))
	}
}

// progress writes command and step into the unfinished record of r's try, in its own transaction, and keeps the
// stored command when command is empty. It returns errStale when the record is finished or has another Seq.
func (e *Executor) progress(ctx context.Context, r store.ActionRecord, command ids.CommandID, step string) error {
	return e.repo.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		stored, err := e.current(ctx, tx, r)
		if err != nil {
			return err
		}
		if command != "" {
			stored.CommandID = command
		}
		stored.Step = step
		_, err = e.repo.UpdateAction(ctx, tx, stored)
		return err
	})
}
