package executor

import (
	"context"
	"errors"
	"log/slog"

	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// execute carries out the recorded action r as the execution x, then wakes
// the loop. byRelease is true when a pending place release started r, the
// head of the place queue; when that finds nothing to execute, the release is
// given back. When a transaction or the snapshot loader fails, the record
// stays as it is, the action runs again RetryMin later and the failure's
// class is logged.
func (e *Executor) execute(ctx context.Context, x execID, r store.Action, byRelease bool) {
	defer e.execs.Done()
	idle, err := e.executeOnce(ctx, x.tenant, r.Key, byRelease)
	failed := err != nil && ctx.Err() == nil
	e.mu.Lock()
	delete(e.running, x)
	if byRelease && idle && err == nil {
		e.release[x.tenant]++
	}
	if failed {
		e.retry[x] = e.cfg.Clock.Now().Add(e.cfg.RetryMin)
	}
	e.mu.Unlock()
	if failed {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelWarn, "flow executor: an execution failed; it is tried again later",
			slog.String("class", errclass.Of(err)), slog.String("project", string(r.Project)),
			slog.String("key", string(r.Key)), slog.String("kind", r.Kind))
	}
	e.loop.Wake()
}

// executeOnce executes the action keyed key once (design-flow "处理一条输入"):
// begin starts it in one transaction, the handler runs outside any
// transaction, and another transaction records the outcome with its result
// input. Once ctx is cancelled nothing more is recorded.
func (e *Executor) executeOnce(ctx context.Context, id tenant.ID, key ids.IdempotencyKey, byRelease bool) (idle bool, err error) {
	r, h, resend, idle, err := e.begin(ctx, id, key, byRelease)
	if err != nil || h == nil {
		return idle, err
	}
	ex := core.Execution{Key: string(ExecKey(r.Key, r.StartedFailures)), Resend: resend, Attempt: r.Attempts}
	o, class := call(ctx, h, actionOf(r), ex)
	if ctx.Err() != nil {
		return false, nil
	}
	return false, e.transact(ctx, func(ctx context.Context, tx *gorm.DB) (func(context.Context), error) {
		cur, err := e.cfg.Repo.Action(ctx, tx, key)
		if errors.Is(err, store.ErrNotFound) || err == nil && cur.FinishedAt != nil {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		return e.record(ctx, tx, id, cur, o, class, resend)
	})
}

// begin opens the execution of the action keyed key in one transaction: it
// marks the record started, counts the attempt and returns the record with
// its handler and whether the execution is a resend (isResend, read before
// the mark). It returns no
// handler when there is nothing to execute: the record is finished, gone or
// at a status that ends its execution, or not due yet (the run that chose it
// read it before an execution ended), or begin recorded an outcome instead,
// not-executed when the re-check of a session start that is not a resend
// finds it no longer due, or a defect. idle reports that it did none of
// these and changed nothing. A record waiting for a place runs before its
// NextTryAt only when byRelease, a pending release having started it.
func (e *Executor) begin(ctx context.Context, id tenant.ID, key ids.IdempotencyKey, byRelease bool) (run store.Action, h core.Handler, resend, idle bool, _ error) {
	err := e.transact(ctx, func(ctx context.Context, tx *gorm.DB) (func(context.Context), error) {
		h, resend, idle = nil, false, true
		r, err := e.cfg.Repo.Action(ctx, tx, key)
		if errors.Is(err, store.ErrNotFound) || err == nil && (r.FinishedAt != nil || endsExecution(core.ActionStatus(r.Status))) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if !byRelease && !due(r, e.cfg.Clock.Now()) {
			return nil, nil
		}
		a := actionOf(r)
		handler, found := e.cfg.Handlers.Lookup(a.Kind)
		var (
			o     core.ActionOutcome
			class string
		)
		switch {
		case !found:
			o, class = defectOutcome(defectNoHandler), defectNoHandler
		case a.Kind.Props().StartsSession && !isResend(r):
			s, err := e.cfg.Snapshots.RecheckSnapshot(ctx, tx, a)
			if err != nil {
				return nil, err
			}
			o, class = recheck(handler, s, a)
		}
		idle = false
		if o.Status != "" {
			return e.record(ctx, tx, id, r, o, class, false)
		}
		wasResend := isResend(r)
		now := e.cfg.Clock.Now()
		r.StartedAt = &now
		r.Attempts++
		if _, err := e.cfg.Repo.PutAction(ctx, tx, r); err != nil {
			return nil, err
		}
		run, h, resend = r, handler, wasResend
		return nil, nil
	})
	if err != nil {
		return store.Action{}, nil, false, false, err
	}
	return run, h, resend, idle, nil
}

// record applies the outcome o, of defect class class, to r in tx and adds
// its result input. When the execution was a resend and o ended before the
// downstream call (reachedNothing), r keeps its started mark, so that the
// next execution is a resend too. It returns what follows the commit: the project's line
// is woken, one record is logged, and a place release is marked when a done
// end-session or suspend-project-sandbox freed a sandbox place or when the
// head of the place queue ended neither done nor waiting for a place again.
func (e *Executor) record(ctx context.Context, tx *gorm.DB, id tenant.ID, r store.Action, o core.ActionOutcome, class string, resend bool) (func(context.Context), error) {
	limit, err := e.limit(ctx, tx, r.Project)
	if err != nil {
		return nil, err
	}
	now := e.cfg.Clock.Now()
	waited := r.Status == string(core.StatusNoSandboxPlace)
	before := r
	r, o = applyOutcome(before, o, now, limit, e.backoff)
	for attempt := 0; ; attempt++ {
		in, err := resultInput(r, o, now)
		if err != nil {
			return nil, err
		}
		_, added, err := e.cfg.Repo.AddInput(ctx, tx, in)
		if err != nil {
			return nil, err
		}
		if added {
			break
		}
		if attempt == 1 {
			return nil, errResultTaken
		}
		// The identity of the try is taken: record a defect at the next one.
		before.Tries++
		class = defectResultTaken
		r, o = applyOutcome(before, defectOutcome(class), now, limit, e.backoff)
	}
	if resend && reachedNothing(o) {
		r.StartedAt = before.StartedAt
	}
	if _, err := e.cfg.Repo.PutAction(ctx, tx, r); err != nil {
		return nil, err
	}
	kind := core.ActionKind(r.Kind)
	freed := o.Status == core.StatusDone && (kind == core.ActionEndSession || kind == core.ActionSuspendProjectSandbox) ||
		waited && o.Status != core.StatusDone && o.Status != core.StatusNoSandboxPlace
	return func(ctx context.Context) {
		e.cfg.Lines.Wake(ctx, r.Project)
		if freed {
			e.mu.Lock()
			e.release[id]++
			e.mu.Unlock()
		}
		level, attrs := slog.LevelInfo, []slog.Attr{
			slog.String("kind", r.Kind), slog.String("project", string(r.Project)), slog.String("key", string(r.Key)),
			slog.String("status", r.Status), slog.Int("tries", r.Tries), slog.String("cause", r.Cause),
		}
		if class != "" {
			level, attrs = slog.LevelError, append(attrs, slog.String("class", class))
		}
		log.FromContext(ctx).LogAttrs(ctx, level, "flow executor: recorded an action outcome", attrs...)
	}, nil
}

// limit returns the retry limit of project's actions. A policy document that
// does not decode gives DefaultActionRetries, and its class is logged.
func (e *Executor) limit(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (int, error) {
	if project == "" {
		return e.cfg.DefaultActionRetries, nil
	}
	policies, err := e.cfg.Repo.Policies(ctx, tx, []ids.ProjectID{project})
	if err != nil {
		return 0, err
	}
	limit, err := retryLimit(project, policies, e.cfg.DefaultActionRetries)
	if err != nil {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelError,
			"flow executor: the project's policy does not decode; the default retry limit applies",
			slog.String("class", errclass.Of(err)), slog.String("project", string(project)))
	}
	return limit, nil
}

// transact runs fn in one transaction and, after the commit, the function fn
// returned, if any, with ctx.
func (e *Executor) transact(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) (func(context.Context), error)) error {
	var after func(context.Context)
	err := e.cfg.Repo.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		after, err = fn(ctx, tx)
		return err
	})
	if err == nil && after != nil {
		after(ctx)
	}
	return err
}

// call executes a with h under ex and returns the outcome to record and
// its defect class; a panic is recovered as a defect.
func call(ctx context.Context, h core.Handler, a core.Action, ex core.Execution) (o core.ActionOutcome, class string) {
	defer func() {
		if recover() != nil {
			o, class = defectOutcome(defectPanic), defectPanic
		}
	}()
	out, err := h.Execute(ctx, a, ex)
	return checkOutcome(a.Kind, out, err)
}

// recheck asks h whether a is still due on s. It returns no outcome when a is
// due, not-executed when it is not, and a defect for an error or a panic.
func recheck(h core.Handler, s *core.Snapshot, a core.Action) (o core.ActionOutcome, class string) {
	defer func() {
		if recover() != nil {
			o, class = defectOutcome(defectPanic), defectPanic
		}
	}()
	switch due, err := h.Recheck(s, a); {
	case err != nil:
		return defectOutcome(defectHandlerError), defectHandlerError
	case !due:
		return core.ActionOutcome{Status: core.StatusNotExecuted}, ""
	}
	return core.ActionOutcome{}, ""
}
