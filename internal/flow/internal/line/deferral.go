package line

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/vislake/speed/pkg/log"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// retryPayload is what a deferred input's retry timer carries: the input,
// how many times it has been tried and how long the timer waited.
type retryPayload struct {
	Source   flow.InputSource `json:"source"`
	Position int64            `json:"position"`
	Attempts int              `json:"attempts"`
	Delay    time.Duration    `json:"delay"`
}

// failed counts e's failure err and returns the error the run ends with, or nil once e is
// deferred; a retry, an entry without a position or a failure while ctx ends is not counted.
func (ln *line) failed(ctx context.Context, e entry, err error) error {
	class := errclass.Of(err, classes...)
	if e.Position == 0 || ctx.Err() != nil || (e.Input != nil && e.Input.Kind == core.InputTimerDeferredInputRetry) {
		return classified("flow line: handling an input failed", err)
	}
	at := entry{Source: e.Source, Position: e.Position}
	if ln.failures[at]++; ln.failures[at] < ln.opts.DeferAfter {
		return classified("flow line: handling an input failed", err)
	}
	n := ln.failures[at]
	first := &retryPayload{Source: e.Source, Position: e.Position, Attempts: n, Delay: ln.opts.RetryDelay}
	if err := ln.deferEntry(ctx, e, fmt.Sprintf("handling failed %d times in a row, class %s", n, class), first); err != nil {
		return classified("flow line: deferring an input failed", err)
	}
	delete(ln.failures, at)
	log.FromContext(ctx).Warn("flow line deferred an input", "project", ln.proc.project, "source", e.Source, "position", e.Position, "class", class)
	return nil
}

// deferEntry writes e's stall with detail in a transaction that moves past e and, unless
// first is nil, arms e's first retry, which first describes.
func (ln *line) deferEntry(ctx context.Context, e entry, detail string, first *retryPayload) error {
	p := ln.proc
	return ln.commit(ctx, &e, func(ctx context.Context, tx *gorm.DB, now time.Time, out *applied) error {
		w := core.StallWrite{
			Kind: flow.StallDeferredInput, Object: ln.object(),
			Deferred: &flow.DeferredInput{Source: e.Source, Input: strconv.FormatInt(e.Position, 10)},
			Detail:   detail,
		}
		if first != nil {
			w.Deferred.Attempts, w.Deferred.RetryAt = first.Attempts, now.Add(first.Delay)
			if e.Input != nil {
				if routes, err := p.Router.Route(ctx, tx, *e.Input); err == nil {
					w.Affected = itemsOf(routes)
				}
			}
		}
		st, err := stallRecord(p.project, w, now)
		if err != nil {
			return err
		}
		if e.Input != nil {
			st.Deferred.Identity = e.Input.Identity
		}
		if _, _, err := p.Store.AddStall(ctx, tx, st); err != nil || first == nil {
			return err
		}
		return ln.arm(ctx, tx, *first, now, out)
	})
}

// retry handles the deferred input e names again, prepared first, in the transaction that
// moves past e and clears its stall; when that fails, a transaction moves past e and re-arms
// the retry with one attempt more and the delay doubled up to Options.MaxRetryDelay, never
// below Options.RetryDelay. A retry whose payload names no deferred input can never be
// handled: a transaction moves past it with a stall record about it and arms nothing.
func (ln *line) retry(ctx context.Context, e entry) error {
	p := ln.proc
	var rp retryPayload
	if t, ok := e.Input.Payload.(core.TimerInput); !ok || json.Unmarshal(t.Payload, &rp) != nil {
		if err := ln.deferEntry(ctx, e, "the retry names no deferred input", nil); err != nil {
			return err
		}
		log.FromContext(ctx).Warn("flow line passed a retry that names no deferred input", "project", p.project, "source", e.Source, "position", e.Position)
		return nil
	}
	d, ok, err := p.sources.at(ctx, nil, rp.Source, rp.Position)
	if err == nil && !ok {
		err = fmt.Errorf("%w: source %s holds no entry at position %d", core.ErrInvalid, rp.Source, rp.Position)
	}
	if err == nil && d.Input != nil && p.Preparer != nil {
		var in core.Input
		in, err = p.prepare(ctx, *d.Input)
		d.Input = &in
	}
	if err == nil {
		if err = ln.commit(ctx, &e, func(ctx context.Context, tx *gorm.DB, now time.Time, out *applied) error {
			var herr error
			if d.Input != nil && d.Input.Kind == core.InputTimerActionRecordsExpired {
				herr = ln.expire(ctx, tx, now, out)
			} else {
				herr = p.handle(ctx, tx, d, now, out)
			}
			if herr != nil {
				return herr
			}
			clear := core.StallWrite{
				Kind: flow.StallDeferredInput, Object: ln.object(), Cleared: true,
				Deferred: &flow.DeferredInput{Source: d.Source, Input: strconv.FormatInt(d.Position, 10)},
			}
			return p.apply.flow(ctx, tx, p.project, clear, now, out)
		}); err == nil {
			return nil
		}
	}
	rp.Attempts, rp.Delay = rp.Attempts+1, max(min(2*rp.Delay, ln.opts.MaxRetryDelay), ln.opts.RetryDelay)
	if rerr := ln.commit(ctx, &e, func(ctx context.Context, tx *gorm.DB, now time.Time, out *applied) error {
		return ln.arm(ctx, tx, rp, now, out)
	}); rerr != nil {
		return rerr
	}
	log.FromContext(ctx).Warn("flow line deferred an input again", "project", p.project,
		"source", rp.Source, "position", rp.Position, "class", errclass.Of(err, classes...))
	return nil
}

// arm puts the retry timer rp describes, due rp.Delay after now.
func (ln *line) arm(ctx context.Context, tx *gorm.DB, rp retryPayload, now time.Time, out *applied) error {
	raw, err := json.Marshal(rp)
	if err != nil {
		return err
	}
	return ln.proc.apply.flow(ctx, tx, ln.proc.project, core.TimerWrite{
		Key:  fmt.Sprintf("deferred-input-retry/%s/%d", rp.Source, rp.Position),
		Kind: core.InputTimerDeferredInputRetry, Object: ln.object(), At: now.Add(rp.Delay), Payload: raw,
	}, now, out)
}

// expire has the ActionRecorder prune the project's finished action records, and prunes its
// final control results, older than the retention of its snapshot's policy, which must be
// positive, and arms the next expiry.
func (ln *line) expire(ctx context.Context, tx *gorm.DB, now time.Time, out *applied) error {
	p := ln.proc
	s, err := p.Loader.Load(ctx, tx, p.project, core.Scope{}, now)
	if err != nil {
		return err
	}
	keep := s.ProjectView.Policy.Retention
	if keep <= 0 {
		return fmt.Errorf("%w: the policy of project %s keeps no retention", core.ErrInvalid, p.project)
	}
	if _, err := p.Actions.PruneActions(ctx, tx, p.project, now.Add(-keep)); err != nil {
		return err
	}
	if _, err := p.Store.PruneControlResults(ctx, tx, p.project, now.Add(-keep)); err != nil {
		return err
	}
	return p.apply.flow(ctx, tx, p.project, expiryTimer(now), now, out)
}

func expiryTimer(now time.Time) core.TimerWrite {
	return core.TimerWrite{
		Key: "action-records-expired", Kind: core.InputTimerActionRecordsExpired, Object: core.ObjectRef{Kind: core.ObjectProject}, At: now.Add(time.Hour),
	}
}

func (ln *line) object() core.ObjectRef {
	if ln.proc.project == "" {
		return core.ObjectRef{Kind: core.ObjectService}
	}
	return core.ObjectRef{Kind: core.ObjectProject}
}

// itemsOf returns the units and tasks routes name, each once.
func itemsOf(routes []core.Route) []core.ObjectRef {
	var out []core.ObjectRef
	for _, r := range routes {
		if (r.Object.Kind == core.ObjectUnit || r.Object.Kind == core.ObjectTask) && !slices.Contains(out, r.Object) {
			out = append(out, r.Object)
		}
	}
	return out
}
