package modelcheck

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/flow/core"
)

// Order is the check of property 5 (design-flow "算法保持的性质和验证"): once
// the same external facts have happened and every input they gave has been
// processed, the outcome is the same whatever order the inputs arrived in.
// Under it a world keeps the multiset of the facts the sources' events named,
// as part of its key. A quiescent world, one with no input left to process
// and no recorded action left to execute, is compared with each quiescent
// world reached before it with the same facts at the same time: each unit's
// derived state, the reasons of its holds not released and who holds its
// worktree, each task's derived state and each report's progress must be
// equal. Time is part of what is compared because a timer that fell due is
// an input the facts do not name.
type Order struct {
	// Excuse reports whether the quiescent worlds first and then, reached in
	// that order with the same facts at the same time, may differ: the
	// exception property 5 writes. Nil excuses nothing.
	Excuse func(first, then *World) bool
}

// factsEnv is the entry of World.Env in which the order check keeps the
// facts, one per line in ascending order; no source may take its name.
const factsEnv = "property 5: facts"

// addFact adds fact to the facts w keeps.
func addFact(w *World, fact string) {
	var facts []string
	if s := w.Env[factsEnv]; s != "" {
		facts = strings.Split(s, "\n")
	}
	facts = append(facts, fact)
	slices.Sort(facts)
	if w.Env == nil {
		w.Env = map[string]string{}
	}
	w.Env[factsEnv] = strings.Join(facts, "\n")
}

// orderCheck is the state of one run's order check: the quiescent worlds
// reached so far with different outcomes, by their time and facts.
type orderCheck struct {
	excuse func(first, then *World) bool
	seen   map[string][]outcome
}

// outcome is a quiescent world and what property 5 compares of it.
type outcome struct {
	world *World
	lines []string
}

func newOrderCheck(o *Order) *orderCheck {
	return &orderCheck{excuse: o.Excuse, seen: map[string][]outcome{}}
}

// check compares w, when it is quiescent, with the quiescent worlds reached
// before it with the same facts at the same time. An outcome equal to one of
// theirs passes; a different one passes only when each of them excuses it,
// and is kept for the worlds reached later.
func (o *orderCheck) check(w *World) error {
	if !quiescent(w) {
		return nil
	}
	lines, err := outcomeOf(w)
	if err != nil {
		return err
	}
	key := w.Snapshot.Now.UTC().Format(time.RFC3339Nano) + "\n" + w.Env[factsEnv]
	seen := o.seen[key]
	if slices.ContainsFunc(seen, func(x outcome) bool { return slices.Equal(x.lines, lines) }) {
		return nil
	}
	for _, x := range seen {
		if o.excuse == nil || !o.excuse(x.world, w) {
			return &orderError{first: x.world, facts: w.Env[factsEnv], firstLines: x.lines, thenLines: lines}
		}
	}
	o.seen[key] = append(seen, outcome{world: w, lines: lines})
	return nil
}

// quiescent reports whether w has no input left to process and no recorded
// action left to execute: each action has finished or its latest outcome
// ended automatic execution.
func quiescent(w *World) bool {
	return len(w.Pending) == 0 && !streaming(w) && !slices.ContainsFunc(w.Actions, func(r ActionRecord) bool {
		return r.Phase == PhaseBegun || r.Phase == PhaseRecorded && !endsExecution(r.Status)
	})
}

// outcomeOf returns what property 5 compares of w, one line per object in
// order: a unit's derived state, the reasons of its holds not released and
// who holds its worktree, train when its train record says so, the engine
// when it has a worktree record, none otherwise; a task's derived state; a
// report's progress.
func outcomeOf(w *World) ([]string, error) {
	s := w.Snapshot
	var lines []string
	for _, id := range slices.Sorted(maps.Keys(s.Units)) {
		u := s.Units[id]
		state, err := s.UnitState(id)
		if err != nil {
			return nil, err
		}
		var holds []string
		for _, h := range u.Ledger.Holds {
			if h.ReleasedAt == nil {
				holds = append(holds, h.Reason)
			}
		}
		slices.Sort(holds)
		owner := "none"
		switch {
		case u.Flow.Train != nil:
			owner = string(u.Flow.Train.Worktree)
		case u.Flow.Worktree != nil:
			owner = string(core.WorktreeWithEngine)
		}
		lines = append(lines, fmt.Sprintf("unit %s: %s, holds %q, worktree %s", id, state, holds, owner))
	}
	for _, id := range slices.Sorted(maps.Keys(s.Tasks)) {
		state, err := s.TaskState(id)
		if err != nil {
			return nil, err
		}
		lines = append(lines, fmt.Sprintf("task %s: %s", id, state))
	}
	for _, id := range slices.Sorted(maps.Keys(s.Reports)) {
		p, err := s.ReportProgress(id)
		if err != nil {
			return nil, err
		}
		lines = append(lines, fmt.Sprintf("report %s: %s", id, p))
	}
	return lines, nil
}

// orderError is a failure of property 5: a quiescent world whose outcome,
// then, differs from that of the world first, reached before it with the
// same facts.
type orderError struct {
	first                 *World
	facts                 string
	firstLines, thenLines []string
}

func (e *orderError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "after the facts [%s] the outcome differs from that of a world reached before:",
		strings.ReplaceAll(e.facts, "\n", ", "))
	for _, l := range e.firstLines {
		if !slices.Contains(e.thenLines, l) {
			fmt.Fprintf(&b, "\nfirst %s", l)
		}
	}
	for _, l := range e.thenLines {
		if !slices.Contains(e.firstLines, l) {
			fmt.Fprintf(&b, "\nthen %s", l)
		}
	}
	return b.String()
}

// otherTrace returns, for a failure of property 5, the shortest trace of the
// world the failing one differs from; "" for another error.
func otherTrace(g *Graph[*World, edge], err error) string {
	var oe *orderError
	if !errors.As(err, &oe) {
		return ""
	}
	n, ok := g.seen[g.hash(oe.first)]
	if !ok {
		return "\nthe world it differs from was not reached"
	}
	trace, _, rerr := g.replay(g.path(n))
	if rerr != nil {
		return "\n" + rerr.Error()
	}
	return "\n" + (&Violation{Err: errors.New("the world it differs from"), Trace: trace}).Error()
}
