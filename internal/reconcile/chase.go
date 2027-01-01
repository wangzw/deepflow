package reconcile

// ChaseResult is what Chase finds in one Snapshot.
type ChaseResult struct {
	// Units has one entry per open unit that waits for something, sorted by
	// unit id.
	Units []WaitingUnit
	// Cycles has one wait-cycle anomaly per cycle of waiting items that no
	// exempt item is on, sorted by key.
	Cycles []Anomaly
	// DeadEnds lists the places where a walk cannot tell what a unit waits
	// for, sorted by unit, then node.
	DeadEnds []DeadEnd
}

// Chase follows what every waiting unit waits for to the ends and finds the
// cycles of waiting items, as described in design-reconcile "顺着等的关系追到头".
//
// direct gives what one object directly waits for; the edges of the walk come
// from it alone. Chase calls it once for each item, session, train entry and
// merge segment that s has a fact of and for each object a wait leads to, and
// looks for cycles among all of these, not only among those a waiting unit
// reaches. A nil direct means nothing waits. exempt says that an item is left
// out of the wait-cycle judgement; a nil exempt exempts nothing. A cycle with
// no item on it is not reported as a cycle; a unit that reaches it appears in
// DeadEnds with DeadEndObjectCycle only when no end can be reached from the
// cycle.
//
// A wait fact whose target kind is not valid, or a cycle whose key cannot be
// built, gives an error wrapping ErrInvalidCauseKey and no result; the error
// of an invalid wait names the object direct gave it for.
func Chase(s Snapshot, direct func(Object) []WaitFact, exempt func(Object) bool) (ChaseResult, error) {
	if direct == nil {
		direct = func(Object) []WaitFact { return nil }
	}
	g, err := buildWaitGraph(s, direct)
	if err != nil {
		return ChaseResult{}, err
	}
	cycles, err := findCycles(g, s.Now, exempt)
	if err != nil {
		return ChaseResult{}, err
	}
	units, dead := walkToEnds(g)
	return ChaseResult{Units: units, Cycles: cycles, DeadEnds: dead}, nil
}
