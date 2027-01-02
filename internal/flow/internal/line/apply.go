package line

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// stallTimerStore is the part of the store the applier writes itself.
type stallTimerStore interface {
	AddStall(ctx context.Context, tx *gorm.DB, st store.Stall) (store.Stall, bool, error)
	ClearStall(ctx context.Context, tx *gorm.DB, project ids.ProjectID, key string, at time.Time) (bool, error)
	PutTimer(ctx context.Context, tx *gorm.DB, t store.Timer) error
	DeleteTimer(ctx context.Context, tx *gorm.DB, project ids.ProjectID, key string) (bool, error)
}

// applier applies registration plans and next steps in the line's
// transaction: stall records and timers to the store, action records and
// action writes through the ActionRecorder, every other flow write through
// the RecordWriter. Any error fails the input.
type applier struct {
	store   stallTimerStore
	ledger  port.LedgerWriter
	records RecordWriter
	actions ActionRecorder
}

// applied is what the applier applied for one input, from which the line
// builds the core.Registration.
type applied struct {
	// Flow are the flow writes applied, in order, bound writes resolved.
	Flow []core.FlowWrite
	// Actions are the actions recorded and those finished.
	Actions []core.ActionRef
	// Changed are the items the ledger writes changed, each once.
	Changed []ids.ItemID
	// Wake says the executor is woken after the commit.
	Wake bool
}

// add adds what b applied to a, an item b changed only once.
func (a *applied) add(b applied) {
	a.Flow = append(a.Flow, b.Flow...)
	a.Actions = append(a.Actions, b.Actions...)
	for _, id := range b.Changed {
		if !slices.Contains(a.Changed, id) {
			a.Changed = append(a.Changed, id)
		}
	}
	a.Wake = a.Wake || b.Wake
}

// plan applies p's ledger writes, flow writes and actions.
func (a *applier) plan(ctx context.Context, tx *gorm.DB, project ids.ProjectID, p core.Plan, at time.Time, out *applied) error {
	if err := p.Validate(); err != nil {
		return err
	}
	if err := a.writes(ctx, tx, project, p.Ledger, p.Bound, p.Flow, at, out); err != nil {
		return err
	}
	return a.record(ctx, tx, p.Actions, at, out)
}

// next applies n's ledger writes, flow writes, queue writes and actions;
// n.Start is not applied.
func (a *applier) next(ctx context.Context, tx *gorm.DB, project ids.ProjectID, n core.Next, at time.Time, out *applied) error {
	if err := n.Validate(); err != nil {
		return err
	}
	flows := slices.Clip(n.Flow)
	for _, q := range n.Queue {
		flows = append(flows, q)
	}
	if err := a.writes(ctx, tx, project, n.Ledger, n.Bound, flows, at, out); err != nil {
		return err
	}
	actions := n.Actions
	if n.Action != nil {
		actions = append([]core.Action{*n.Action}, n.Actions...)
	}
	return a.record(ctx, tx, actions, at, out)
}

// finish finishes the action whose result in is, when in is one.
func (a *applier) finish(ctx context.Context, tx *gorm.DB, in core.Input, out *applied) error {
	r, ok := in.Payload.(core.ActionResultInput)
	if !ok {
		return nil
	}
	done, err := a.actions.Finish(ctx, tx, in, in.At)
	if err != nil {
		return fmt.Errorf("finishing action %s: %w", r.Action.Key, err)
	}
	if done {
		out.Actions = append(out.Actions, r.Action)
	}
	return nil
}

// processed records, when in is a run's outcome, that the outcome of its run
// has been processed, for the session's role and object pre gives
// (core.RunProcessed).
func (a *applier) processed(ctx context.Context, tx *gorm.DB, project ids.ProjectID, pre *core.Snapshot, in core.Input, at time.Time, out *applied) error {
	w, ok := core.RunProcessed(pre, in)
	if !ok {
		return nil
	}
	return a.flow(ctx, tx, project, w, at, out)
}

// writes applies the ledger writes in order, each followed by the bound
// writes after it, and then the flow writes. A bound write gets the result
// of every ledger write applied before it (core.BoundWrite).
func (a *applier) writes(ctx context.Context, tx *gorm.DB, project ids.ProjectID, ledger []port.LedgerWrite, bound []core.BoundWrite, flows []core.FlowWrite, at time.Time, out *applied) error {
	var results []port.WriteResult
	write := func(w port.LedgerWrite) error {
		r, err := a.ledger.Write(ctx, tx, w)
		if err != nil {
			return fmt.Errorf("ledger write %s: %w", w.Op(), err)
		}
		results = append(results, r)
		for _, id := range r.Changed {
			if !slices.Contains(out.Changed, id) {
				out.Changed = append(out.Changed, id)
			}
		}
		return nil
	}
	next := 0
	for i, w := range ledger {
		if err := write(w); err != nil {
			return err
		}
		for ; next < len(bound) && bound[next].After == i; next++ {
			b := bound[next]
			if b.Ledger != nil {
				w, err := b.Ledger(slices.Clip(results))
				if err == nil {
					err = write(w)
				}
				if err != nil {
					return fmt.Errorf("bound write %d: %w", next, err)
				}
				continue
			}
			w, err := b.Flow(slices.Clip(results))
			if err == nil {
				err = a.flow(ctx, tx, project, w, at, out)
			}
			if err != nil {
				return fmt.Errorf("bound write %d: %w", next, err)
			}
		}
	}
	for _, w := range flows {
		if err := a.flow(ctx, tx, project, w, at, out); err != nil {
			return err
		}
	}
	return nil
}

func (a *applier) flow(ctx context.Context, tx *gorm.DB, project ids.ProjectID, w core.FlowWrite, at time.Time, out *applied) error {
	var err error
	wake := false
	switch w := w.(type) {
	case core.StallWrite:
		err = a.stall(ctx, tx, project, w, at)
	case core.TimerWrite:
		err, wake = a.timer(ctx, tx, project, w, at), true
	case core.ActionWrite:
		err, wake = a.actions.Update(ctx, tx, w, at), true
	default:
		err = a.records.Write(ctx, tx, project, w, at)
	}
	if err != nil {
		return fmt.Errorf("flow write %T: %w", w, err)
	}
	out.Flow = append(out.Flow, w)
	out.Wake = out.Wake || wake
	return nil
}

func (a *applier) record(ctx context.Context, tx *gorm.DB, actions []core.Action, at time.Time, out *applied) error {
	if len(actions) == 0 {
		return nil
	}
	if err := a.actions.Record(ctx, tx, actions, at); err != nil {
		return fmt.Errorf("recording actions: %w", err)
	}
	for _, x := range actions {
		out.Actions = append(out.Actions, x.Ref())
	}
	out.Wake = true
	return nil
}

func (a *applier) stall(ctx context.Context, tx *gorm.DB, project ids.ProjectID, w core.StallWrite, at time.Time) error {
	if w.Cleared {
		_, err := a.store.ClearStall(ctx, tx, project, stallKey(w), at)
		return err
	}
	st, err := stallRecord(project, w, at)
	if err != nil {
		return err
	}
	_, _, err = a.store.AddStall(ctx, tx, st)
	return err
}

// stallKey is the key of w's record: its kind, object kind and id, then the
// run, the dispatch-stop reason, and a deferred input's source and position
// when set, joined by "/".
func stallKey(w core.StallWrite) string {
	parts := []string{string(w.Kind), string(w.Object.Kind), w.Object.ID}
	if w.Run != "" {
		parts = append(parts, string(w.Run))
	}
	if w.Reason != "" {
		parts = append(parts, string(w.Reason))
	}
	if w.Deferred != nil {
		parts = append(parts, string(w.Deferred.Source), w.Deferred.Input)
	}
	return strings.Join(parts, "/")
}

// stallRecord is the record of w in project at at. The store keeps no
// session, so a write naming one is core.ErrInvalid; so are affected objects
// other than units and tasks, and a deferred input whose Input is not its
// position.
func stallRecord(project ids.ProjectID, w core.StallWrite, at time.Time) (store.Stall, error) {
	if w.Session != "" {
		return store.Stall{}, fmt.Errorf("%w: stall %s names session %s, which the store does not keep", core.ErrInvalid, w.Kind, w.Session)
	}
	st := store.Stall{
		Project: project, Key: stallKey(w), Kind: string(w.Kind),
		Object: store.Object{Kind: string(w.Object.Kind), ID: w.Object.ID}, Run: w.Run,
		StopsDispatch: w.StopsDispatch, DispatchReason: string(w.Reason), Detail: w.Detail, RecordedAt: at,
	}
	for _, o := range w.Affected {
		if o.Kind != core.ObjectUnit && o.Kind != core.ObjectTask {
			return store.Stall{}, fmt.Errorf("%w: stall %s affects %s %s, not an item", core.ErrInvalid, w.Kind, o.Kind, o.ID)
		}
		st.Affected = append(st.Affected, ids.ItemID(o.ID))
	}
	if d := w.Deferred; d != nil {
		position, err := strconv.ParseInt(d.Input, 10, 64)
		if err != nil {
			return store.Stall{}, fmt.Errorf("%w: deferred input %q of source %s is not a position", core.ErrInvalid, d.Input, d.Source)
		}
		st.Deferred = &store.InputRef{Source: string(d.Source), Project: project, Position: position}
	}
	return st, nil
}

func (a *applier) timer(ctx context.Context, tx *gorm.DB, project ids.ProjectID, w core.TimerWrite, at time.Time) error {
	if w.Cancelled {
		_, err := a.store.DeleteTimer(ctx, tx, project, w.Key)
		return err
	}
	return a.store.PutTimer(ctx, tx, store.Timer{
		Project: project, Key: w.Key, Kind: string(w.Kind),
		Object: store.Object{Kind: string(w.Object.Kind), ID: w.Object.ID},
		DueAt:  w.At, Payload: w.Payload, CreatedAt: at,
	})
}
