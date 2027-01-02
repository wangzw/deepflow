package core

import (
	"slices"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
)

// MatterRule is the rule of one origin of design-flow "交给 architect 的事和它的结论"
// for the architect's conclusion c on the entry e of task on s: the plan of
// what the engine does after the conclusion, the last column of that row.
// Validating the outcome against MatterEntry.Outcomes, removing the entry and
// releasing its holds are the dispatcher's. It is pure.
type MatterRule func(s *Snapshot, in Input, task ids.ItemID, e QueueEntry, c kinds.Conclusion) Plan

// MatterCheck judges the architect's conclusion c on the entry e of task on
// s, after its outcome was found among MatterEntry.Outcomes: changed are the
// units whose plan the conclusion changes, whose holds wait for the change to
// settle, and missing, when not empty, says what the conclusion lacks to
// conclude e (design-flow "交给 architect 的事和它的结论"). It is pure.
type MatterCheck func(s *Snapshot, in Input, task ids.ItemID, e QueueEntry, c kinds.Conclusion) (changed []ids.ItemID, missing string)

// MatterEntry is what MatterRules holds for one origin.
type MatterEntry struct {
	// Row is the design row of the origin, written like Plan.Row.
	Row string
	// Outcomes are the outcomes the row accepts.
	Outcomes []kinds.Outcome
	Rule     MatterRule
	// Check is the origin's judgement of a conclusion, nil when the units
	// the result returns plans for are those whose plan it changes.
	Check MatterCheck
}

// MatterRules holds the rules of the origins of design-flow "交给 architect
// 的事和它的结论", one per origin. The zero value is empty and ready to use,
// with the concurrency of OtherRules.
type MatterRules struct {
	entries map[flow.QueueOrigin]MatterEntry
	origins []flow.QueueOrigin
}

// Add registers rule for origin with the design row that holds it and the
// outcomes the row accepts. It returns ErrInvalid when origin is not valid,
// row is not written like Plan.Row, outcomes is empty or holds an invalid
// outcome, or rule is nil; and ErrDuplicate when origin already has a rule.
func (m *MatterRules) Add(origin flow.QueueOrigin, row string, outcomes []kinds.Outcome, rule MatterRule) error {
	return m.add(origin, MatterEntry{Row: row, Outcomes: outcomes, Rule: rule})
}

// AddChecked is Add with the check of the origin's conclusions. It also
// returns ErrInvalid when check is nil.
func (m *MatterRules) AddChecked(origin flow.QueueOrigin, row string, outcomes []kinds.Outcome, rule MatterRule, check MatterCheck) error {
	if check == nil {
		return invalid("nil check for matter %s", origin)
	}
	return m.add(origin, MatterEntry{Row: row, Outcomes: outcomes, Rule: rule, Check: check})
}

func (m *MatterRules) add(origin flow.QueueOrigin, e MatterEntry) error {
	row, outcomes := e.Row, e.Outcomes
	switch {
	case !origin.Valid():
		return invalid("queue origin %q", origin)
	case len(outcomes) == 0:
		return invalid("no outcome for matter %s", origin)
	case e.Rule == nil:
		return invalid("nil rule for matter %s", origin)
	}
	if err := validRow(row); err != nil {
		return err
	}
	valid := kinds.Outcomes()
	for _, o := range outcomes {
		if !slices.Contains(valid, o) {
			return invalid("outcome %q for matter %s", o, origin)
		}
	}
	if _, ok := m.entries[origin]; ok {
		return duplicate("rule of matter %s", origin)
	}
	if m.entries == nil {
		m.entries = make(map[flow.QueueOrigin]MatterEntry)
	}
	e.Outcomes = slices.Clone(outcomes)
	m.entries[origin] = e
	m.origins = append(m.origins, origin)
	return nil
}

// Lookup returns the entry of origin and whether it has one.
func (m *MatterRules) Lookup(origin flow.QueueOrigin) (MatterEntry, bool) {
	e, ok := m.entries[origin]
	e.Outcomes = slices.Clone(e.Outcomes)
	return e, ok
}

// Origins returns the origins that have an entry, in the order they were
// added.
func (m *MatterRules) Origins() []flow.QueueOrigin { return slices.Clone(m.origins) }
