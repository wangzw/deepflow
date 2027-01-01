package core

import "slices"

func (d *decider) update(in Update) {
	e := d.state.latestEntry(in.Unit)
	if e == nil {
		d.reject(ErrUnitNotSubmitted)
		return
	}
	if ended(e) {
		d.reply = &Reply{Outcome: e.Status, Unchanged: true}
		return
	}
	depsChanged := !sameDependencies(e.Dependencies, in.Dependencies)
	if depsChanged && d.state.landingIn(e.Sequence) {
		d.reject(ErrLandingInProgress)
		return
	}
	if !depsChanged && e.Urgent == in.Urgent && e.Priority == in.Priority {
		d.reply = &Reply{Unchanged: true}
		return
	}
	d.reply = &Reply{}
	e.Urgent, e.Priority = in.Urgent, in.Priority
	if depsChanged {
		e.Dependencies = slices.Clone(in.Dependencies)
		if g := d.state.firstSegment(e.Sequence); g != nil && !d.state.dependenciesMetAhead(e, g) {
			d.voidFrom(g, VoidDependencyUnmet, NextRequeue)
		}
	}
	d.markBlocking()
}

// sameDependencies compares a and b as sets.
func sameDependencies(a, b []Dependency) bool {
	covers := func(x, y []Dependency) bool {
		return !slices.ContainsFunc(y, func(dep Dependency) bool { return !slices.Contains(x, dep) })
	}
	return covers(a, b) && covers(b, a)
}

// dependenciesMetAhead tells whether the dependencies of e are met for its segment g on the train.
func (s *State) dependenciesMetAhead(e *BoardingEntry, g *Segment) bool {
	for _, dep := range e.Dependencies {
		if !s.dependencyMet(dep) {
			return false
		}
		t := s.latestEntry(dep.Unit)
		if s.ForeignLanded[dep.Unit] || t == nil || t.Status == EntryLanded {
			continue
		}
		if f := s.firstSegment(t.Sequence); f == nil || f.Position >= g.Position {
			return false
		}
	}
	return true
}
