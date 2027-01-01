package modelcheck

import (
	"bytes"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The budget classes of the moves the model makes itself: time passing and a
// restart of the service.
const (
	ClassTime    = "time"
	ClassRestart = "restart"
)

// Source is an origin of events outside the engine: session results,
// controls, train, other projects, tool writes.
type Source struct {
	Name string
	// Events returns what the source may do next on w, in a fixed order; it
	// does not change w.
	Events func(w *World) []Event
}

// Event is one thing a source may do.
type Event struct {
	Label string
	// Class is the event's budget class, "" for a normal event.
	Class string
	// Fact names the external fact the event is, "" for none.
	Fact string
	// Apply changes w, a copy the event owns, and returns the inputs it
	// produced, which become pending.
	Apply func(w *World) ([]core.Input, error)
}

// Model is how worlds move on: the engine's stages, the execution of each
// action kind and the sources of events.
type Model struct {
	Stages  Stages
	Actions map[core.ActionKind]ActionModel
	Sources []Source
}

// Move is one transition out of a world.
type Move struct {
	Label string
	// Class is the move's budget class, "" for a normal move; Fact the
	// external fact a source's event names.
	Class string
	Fact  string
	To    *World
	// Step is what processing an input, or a restart's pass, did; nil for
	// other moves.
	Step *Step
	// Running is the session whose start the move began while that session
	// had a run (property 3), nil otherwise.
	Running *Session
}

// String returns the move's label.
func (m Move) String() string { return m.Label }

// Moves emits every move out of w in an order that depends only on w:
// processing each pending input, in the order of their keys, and the next
// entry of the ledger, train and external streams that belongs to the
// world's project; beginning each recorded action the executor may begin
// and ending each begun one with each outcome its model allows; each
// source's events; time passing; a restart. A move of a budget class is
// offered only while the class has budget left, and spends one. Moves
// returns an error when a stage or a model fails and when an action that
// could begin has no model.
func (m *Model) Moves(w *World, emit func(Move)) error {
	for _, f := range []func(*World, func(Move)) error{m.deliveries, m.executions, m.events, m.passTime, m.restarts} {
		if err := f(w, emit); err != nil {
			return err
		}
	}
	return nil
}

// deliveries emits the moves that process an input.
func (m *Model) deliveries(w *World, emit func(Move)) error {
	deliver := func(c *World, in core.Input) error {
		step, err := c.process(&m.Stages, in)
		if err != nil {
			return fmt.Errorf("processing input %s %s: %w", in.Kind, in.Identity, err)
		}
		emit(Move{Label: string(in.Kind) + " " + in.Identity, To: c, Step: step})
		return nil
	}
	keys := make([][]byte, len(w.Pending))
	for i, in := range w.Pending {
		keys[i] = appendValue(nil, reflect.ValueOf(in))
	}
	order := make([]int, len(keys))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int { return bytes.Compare(keys[a], keys[b]) })
	for n, i := range order {
		if n > 0 && bytes.Equal(keys[i], keys[order[n-1]]) {
			continue
		}
		c := w.Clone()
		in := c.Pending[i]
		c.Pending = slices.Delete(c.Pending, i, i+1)
		if err := deliver(c, in); err != nil {
			return err
		}
	}
	p := w.Snapshot.Project
	if i := slices.IndexFunc(w.Changes, func(x port.LedgerChange) bool { return x.Project == p }); i >= 0 {
		c := w.Clone()
		x := c.Changes[i]
		c.Changes = c.Changes[i+1:]
		if err := deliver(c, stream(core.LedgerInputKind(x.Kind), p, x.At, core.LedgerInput{Change: x})); err != nil {
			return err
		}
	}
	if i := slices.IndexFunc(w.TrainEvents, func(x port.TrainEvent) bool { return x.Project == p }); i >= 0 {
		c := w.Clone()
		x := c.TrainEvents[i]
		c.TrainEvents = c.TrainEvents[i+1:]
		if err := deliver(c, stream(core.TrainInputKind(x.Kind), p, x.At, core.TrainInput{Event: x})); err != nil {
			return err
		}
	}
	if i := slices.IndexFunc(w.External, func(x port.ExternalChange) bool { return x.Project == p }); i >= 0 {
		c := w.Clone()
		x := c.External[i]
		c.External = c.External[i+1:]
		return deliver(c, stream(core.ExternalInputKind(x.Kind), p, x.At, core.ExternalInput{Change: x}))
	}
	return nil
}

// stream returns the input a stream's entry gives the project's line.
func stream(kind core.InputKind, project ids.ProjectID, at time.Time, p core.Payload) core.Input {
	return core.Input{Kind: kind, Identity: p.Identity(), Project: project, At: at, Payload: p}
}

// executions emits the moves that begin or end an execution.
func (m *Model) executions(w *World, emit func(Move)) error {
	for i, r := range w.Actions {
		name := string(r.Action.Kind) + " " + string(r.Action.Key)
		switch {
		case r.Phase == PhaseRecorded && w.executable(i):
			am, ok := m.Actions[r.Action.Kind]
			if !ok {
				return fmt.Errorf("action %s of kind %s has no action model", r.Action.Key, r.Action.Kind)
			}
			c := w.Clone()
			running, err := c.begin(&m.Stages, am, i)
			if err != nil {
				return err
			}
			emit(Move{Label: "begin " + name, To: c, Running: running})
		case r.Phase == PhaseBegun:
			am, ok := m.Actions[r.Action.Kind]
			if !ok {
				return fmt.Errorf("action %s of kind %s has no action model", r.Action.Key, r.Action.Kind)
			}
			if am.Outcomes == nil {
				continue
			}
			for _, o := range am.Outcomes(w, r) {
				c, ok := w.spend(o.Class)
				if !ok {
					continue
				}
				if err := c.end(i, o); err != nil {
					return fmt.Errorf("ending action %s: %w", r.Action.Key, err)
				}
				emit(Move{Label: "end " + name + " " + string(o.Outcome.Status), Class: o.Class, To: c})
			}
		}
	}
	return nil
}

// events emits the moves of the sources' events.
func (m *Model) events(w *World, emit func(Move)) error {
	for _, src := range m.Sources {
		for _, ev := range src.Events(w) {
			c, ok := w.spend(ev.Class)
			if !ok {
				continue
			}
			ins, err := ev.Apply(c)
			if err != nil {
				return fmt.Errorf("event %s of source %s: %w", ev.Label, src.Name, err)
			}
			c.Pending = append(c.Pending, ins...)
			emit(Move{Label: src.Name + ": " + ev.Label, Class: ev.Class, Fact: ev.Fact, To: c})
		}
	}
	return nil
}

// passTime emits the move of time passing to the next due time, at which the
// timers due become pending inputs.
func (m *Model) passTime(w *World, emit func(Move)) error {
	due, ok := w.nextDue()
	if !ok {
		return nil
	}
	c, ok := w.spend(ClassTime)
	if !ok {
		return nil
	}
	c.Snapshot.Now = due
	for _, key := range slices.Sorted(maps.Keys(c.Timers)) {
		e := c.Timers[key]
		if e.At.After(due) {
			continue
		}
		c.dropTimer(key)
		c.Pending = append(c.Pending, stream(e.Kind, c.Snapshot.Project, due,
			core.TimerInput{Key: key, Object: e.Object, Due: e.At, Payload: e.Payload}))
	}
	emit(Move{Label: "time " + due.Format(time.RFC3339Nano), Class: ClassTime, To: c})
	return nil
}

// nextDue returns the time the next time move goes to: the earliest of the
// timers' times and of the later times the world waits for, the units' next
// looks, the dispatch stops' retry times and the next tries of actions
// waiting to execute, but not before the world's time.
func (w *World) nextDue() (time.Time, bool) {
	now := w.Snapshot.Now
	var due time.Time
	consider := func(t time.Time, timer bool) {
		if (timer || t.After(now)) && (due.IsZero() || t.Before(due)) {
			due = t
		}
	}
	for _, e := range w.Timers {
		consider(e.At, true)
	}
	for _, u := range w.Snapshot.Units {
		if u.Flow.NextLook != nil {
			consider(*u.Flow.NextLook, false)
		}
	}
	for _, d := range w.Snapshot.ProjectView.DispatchStops {
		if d.RetryAt != nil {
			consider(*d.RetryAt, false)
		}
	}
	for _, r := range w.Actions {
		if r.Phase == PhaseRecorded && !endsExecution(r.Status) && !r.NextTryAt.IsZero() {
			consider(r.NextTryAt, false)
		}
	}
	if due.IsZero() {
		return time.Time{}, false
	}
	if due.Before(now) {
		due = now
	}
	return due, true
}

// restarts emits the move of a restart of the service.
func (m *Model) restarts(w *World, emit func(Move)) error {
	c, ok := w.spend(ClassRestart)
	if !ok {
		return nil
	}
	step, err := c.restart(&m.Stages)
	if err != nil {
		return fmt.Errorf("restart: %w", err)
	}
	emit(Move{Label: "restart", Class: ClassRestart, To: c, Step: step})
	return nil
}

// spend returns a copy of w with one of class's budget spent, or false when
// class has none left; the class "" needs none.
func (w *World) spend(class string) (*World, bool) {
	if class != "" && w.Budgets[class] <= 0 {
		return nil, false
	}
	c := w.Clone()
	if class != "" {
		c.Budgets[class]--
	}
	return c, true
}

// WriteLedger applies lw through the world's ledger at the world's time, as a
// tool a session calls does, appends the changes it produced to the ledger
// stream and reads the ledger's values into the snapshot again.
func (w *World) WriteLedger(lw port.LedgerWrite) (port.WriteResult, error) {
	r, changes, err := w.Ledger.Apply(lw, w.Snapshot.Now)
	if err != nil {
		return port.WriteResult{}, fmt.Errorf("ledger write %s: %w", lw.Op(), err)
	}
	w.Changes = append(w.Changes, changes...)
	return r, w.Refresh()
}
