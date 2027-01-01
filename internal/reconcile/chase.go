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
// from it alone. A nil direct means nothing waits. exempt says that an item is
// left out of the wait-cycle judgement; a nil exempt exempts nothing. A cycle
// with no item on it is not reported as a cycle: the units that reach it
// appear in DeadEnds with DeadEndObjectCycle.
//
// A cycle whose key cannot be built gives an error wrapping
// ErrInvalidCauseKey and no result.
func Chase(s Snapshot, direct func(Object) []WaitFact, exempt func(Object) bool) (ChaseResult, error) {
	if direct == nil {
		direct = func(Object) []WaitFact { return nil }
	}
	g := buildWaitGraph(s, direct)
	cycles, err := findCycles(g, s.Now, exempt)
	if err != nil {
		return ChaseResult{}, err
	}
	units, dead := walkToEnds(g)
	return ChaseResult{Units: units, Cycles: cycles, DeadEnds: dead}, nil
}
