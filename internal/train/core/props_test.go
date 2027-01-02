package core

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// Mark bits of a configuration, read by the reachability checks.
const (
	// markAllLanded: every unit of the scenario has landed.
	markAllLanded = iota
	// markSettled: every boarding entry has landed or alighted.
	markSettled
	// markPriority: bit markPriority+2i while unit i's latest boarding entry is a priority entry that is unfinished,
	// not held, not awaiting an answer, has every dependency landed and waits for no base holding a held segment
	// (heldInBase), the target branch is not broken and the project is not paused; bit markPriority+2i+1 once it
	// has landed.
	markPriority
)

// stateCheck is a property checked on every configuration reached.
type stateCheck struct {
	property int
	check    func(sc *scenario, w *world) error
}

// stepCheck is a property checked on every transition explored.
type stepCheck struct {
	property int
	check    func(sc *scenario, from *world, t *transition[world, step]) error
}

var stateChecks = []stateCheck{
	{1, checkLinearHistory},
	{6, checkOneBuild},
	{7, checkOneOpenReport},
	{9, checkLocationUser},
	{15, checkGoneReported},
}

var stepChecks = []stepCheck{
	{1, checkTipMoves},
	{2, checkLandsPassedHead},
	{3, checkLandsAfterDependencies},
	{4, checkHeldNotAdvanced},
	{4, checkPausedNotAdvanced},
	{5, checkBrokenStopsRegular},
	{8, checkLandingNotVoided},
	{10, checkReplies},
	{11, checkNoOvertaking},
	{15, checkGoneEvent},
}

func (sc *scenario) invariant(w world) error {
	for _, c := range stateChecks {
		if c.property == sc.unchecked {
			continue
		}
		if err := c.check(sc, &w); err != nil {
			return fmt.Errorf("property %d: %w", c.property, err)
		}
	}
	return nil
}

func (sc *scenario) stepProperty(from world, t transition[world, step]) error {
	for _, c := range stepChecks {
		if c.property == sc.unchecked {
			continue
		}
		if err := c.check(sc, &from, &t); err != nil {
			return fmt.Errorf("property %d: %w", c.property, err)
		}
	}
	return nil
}

// check explores sc with every state, transition and self-loop check, then runs the reachability checks on the graph
// it built. observe, when not nil, sees the label of every transition explored.
func (sc *scenario) check(observe func(step)) (*exploration[world, step], error) {
	return sc.checkWith(func(from world, t transition[world, step]) error {
		if observe != nil {
			observe(t.label)
		}
		return sc.stepProperty(from, t)
	})
}

// checkObserved is check with observe seeing every transition explored and the configuration it leaves. Handing
// observe the configurations moves them to the heap on every transition, so check, which the large scenarios use,
// does not go through it.
func (sc *scenario) checkObserved(observe func(*world, *transition[world, step])) (*exploration[world, step], error) {
	return sc.checkWith(func(from world, t transition[world, step]) error {
		observe(&from, &t)
		return sc.stepProperty(from, t)
	})
}

// checkWith is check with stepCheck run on every transition explored.
func (sc *scenario) checkWith(stepCheck func(world, transition[world, step]) error) (*exploration[world, step], error) {
	sys := sc.system()
	sys.invariant = sc.invariant
	sys.step = stepCheck
	if sc.unchecked != 12 {
		sys.loop = property12Loop
	}
	sys.marks = sc.marks
	g, err := explore(sys)
	if err == nil {
		err = sc.reachability(g)
	}
	return g, err
}

func (sc *scenario) reachability(g *exploration[world, step]) error {
	for _, c := range []struct {
		property int
		check    func(*exploration[world, step]) error
	}{{12, property12}, {13, property13}, {14, sc.property14}} {
		if c.property == sc.unchecked {
			continue
		}
		if err := c.check(g); err != nil {
			return err
		}
	}
	return nil
}

func (sc *scenario) marks(w world) uint64 {
	m := sc.landedMark(w) << markAllLanded
	s := &w.State
	if !slices.ContainsFunc(s.Entries, func(e BoardingEntry) bool { return e.unfinished() }) {
		m |= 1 << markSettled
	}
	for i, u := range sc.units {
		e := s.latestEntry(u.unit)
		if e == nil || e.Priority != PriorityHigh {
			continue
		}
		if e.Status == EntryLanded {
			m |= 1 << (markPriority + 2*i + 1)
		}
		if e.unfinished() && !e.Held && e.Status != EntryAwaitingAnswer && !s.Branch.Broken && !s.Paused &&
			!slices.ContainsFunc(e.Dependencies, func(d Dependency) bool { return !hasLanded(s, d.Unit) }) &&
			!heldInBase(s, e) && !reportPending(e) {
			m |= 1 << (markPriority + 2*i)
		}
	}
	return m
}

// reportPending tells whether e's build has found what its own report will say and has not issued it yet: the basic
// check failed on the build's tip and the check on its base or the report is still to come, or the replay changed
// nothing and the read of whether the entry's voided segments are on the target branch is in flight.
func reportPending(e *BoardingEntry) bool {
	return e.Build != nil && (e.Build.Step == StepBaseCheck || e.Build.ContainsKey != "")
}

// heldInBase tells whether e waits, after an answer to end as landed, for a base that holds a segment of a held
// entry: one of the segments on the train from the head up to the one whose tip is the base.
func heldInBase(s *State, e *BoardingEntry) bool {
	if e.LandAsLandedBase == "" {
		return false
	}
	order := s.trainOrder()
	n := slices.IndexFunc(order, func(i int) bool { return s.Segments[i].Tip == e.LandAsLandedBase })
	return n >= 0 && slices.ContainsFunc(order[:n+1], func(i int) bool {
		o := s.entryBySequence(s.Segments[i].Entry)
		return o != nil && o.Held
	})
}

// property12Kinds are the transitions that, by property 12, must not repeat without the caller: rounds,
// environment results, pending reads included, and time advances.
var property12Kinds = kindsOf(kindSuccess, kindFailure, kindPending, kindRound, kindTime)

// property12 fails when transitions of property12Kinds alone form a cycle through two or more configurations.
func property12(g *exploration[world, step]) error {
	return g.cycle(property12Kinds, "property 12")
}

// property12Loop fails when a transition of property12Kinds that leads back to its own configuration emits an event
// or an action: such a step could repeat it without end.
func property12Loop(_ world, t transition[world, step]) error {
	if !property12Kinds.has(t.kind) || len(t.label.events)+len(t.label.actions) == 0 {
		return nil
	}
	return fmt.Errorf("property 12: a %s step that changes nothing emits %d events and %d actions",
		kindNames[t.kind], len(t.label.events), len(t.label.actions))
}

// property13 fails when a configuration cannot reach one where every boarding entry has landed or alighted, with
// every transition except submitting a unit no entry depends on, hold, pause, alight of an entry that is not held,
// an update that flips a priority, and the changes others make on the platform; the caller creating a deleted target
// branch again and updating dependencies or an urgent flag count.
func property13(g *exploration[world, step]) error {
	return g.cannotReach(-1, markSettled, kindsOf(kindSubmitDependency, kindRelease, kindAlightHeld, kindUntangle,
		kindAnswer, kindSuccess, kindFailure, kindPending, kindRound, kindTime, kindTargetRecreated, kindResume), "property 13")
}

// property14 fails when a priority entry that is not held, not awaiting an answer and has its dependencies landed
// cannot land with successful results, rounds and time advances alone, unless the target branch is broken, the
// project is paused, the entry waits for an end-as-landed base holding a held segment, or its own report is pending
// (reportPending) and will await an answer. A regular unit's entry is a priority entry after an update that flips
// its priority. The exceptions for the project sandbox and the build credentials need no mark: their successful
// results are among the transitions allowed.
func (sc *scenario) property14(g *exploration[world, step]) error {
	for i, u := range sc.units {
		if !slices.ContainsFunc(g.marks, func(m uint64) bool { return m&(1<<(markPriority+2*i)) != 0 }) {
			continue
		}
		what := "property 14 for " + string(u.unit)
		if err := g.cannotReach(markPriority+2*i, markPriority+2*i+1, kindsOf(kindSuccess, kindRound, kindTime), what); err != nil {
			return err
		}
	}
	return nil
}

// tipUnits returns the units whose content a commit of the fake environment holds, in order.
func tipUnits(c CommitRef) []UnitRef {
	parts := strings.Split(string(c), "+")
	units := make([]UnitRef, 0, len(parts)-1)
	for _, p := range parts[1:] {
		units = append(units, UnitRef(strings.TrimSuffix(p, "!")))
	}
	return units
}

// oneOn returns the content tip adds on base when it adds exactly one unit's content.
func oneOn(base, tip CommitRef) (UnitRef, bool) {
	rest, ok := strings.CutPrefix(string(tip), string(base)+"+")
	if !ok || rest == "" || strings.Contains(rest, "+") {
		return "", false
	}
	return UnitRef(strings.TrimSuffix(rest, "!")), true
}

func segmentByID(s *State, id SegmentID) *Segment {
	for i := range s.Segments {
		if s.Segments[i].ID == id {
			return &s.Segments[i]
		}
	}
	return nil
}

// segmentOn returns the segment on the train that match selects; nil when none does.
func segmentOn(s *State, match func(*Segment) bool) *Segment {
	for i := range s.Segments {
		if g := &s.Segments[i]; onTrain(g.Status) && match(g) {
			return g
		}
	}
	return nil
}

// hasLanded tells whether unit u has landed: on another target branch, or as a boarding entry of this one.
func hasLanded(s *State, u UnitRef) bool {
	return s.ForeignLanded[u] || slices.ContainsFunc(s.Entries, func(e BoardingEntry) bool {
		return e.Unit == u && e.Status == EntryLanded
	})
}

// stepLocation returns the build location a script step runs on; a restore of the location is one.
func stepLocation(a Action) (BuildLocationRef, bool) {
	switch a := a.(type) {
	case Fetch:
		return a.Location, true
	case Replay:
		return a.Location, true
	case RunBasicCheck:
		return a.Location, true
	case Push:
		return a.Location, true
	case Restore:
		return a.Location, true
	}
	return "", false
}

func (sc *scenario) locationUnit(loc BuildLocationRef) int {
	return slices.IndexFunc(sc.units, func(u scenarioUnit) bool { return location(u.unit) == loc })
}

// checkLinearHistory checks the state part of property 1: the recorded tip holds the units landed by a segment, each
// once, and otherwise only units that ended as landed and commits of no scenario unit; it is on the platform's
// target branch; the segments on the train follow each other from the recorded tip, each adding its own unit. A unit
// that ended as landed lands no commit: the caller judged its content to be on its base, which the environment names
// without it. In a scenario where the target branch can be rolled back or deleted, the recorded tip holds only landed
// units, each once, and may be off the platform's branch until the core reads it: property 15 holds the landed units
// it lost.
func checkLinearHistory(sc *scenario, w *world) error {
	s := &w.State
	rewinds := sc.budget[budgetRollback]+sc.budget[budgetTargetDeleted] > 0
	units := slices.DeleteFunc(tipUnits(s.Branch.RecordedTip), func(u UnitRef) bool { return u == foreignUnit })
	onTip := slices.Sorted(slices.Values(units))
	var landed, bySegment []UnitRef
	for i := range s.Entries {
		e := &s.Entries[i]
		if e.Status != EntryLanded {
			continue
		}
		landed = append(landed, e.Unit)
		if _, _, asLanded := landedTip(s, e); !asLanded || e.LandAsLandedBase == "" {
			bySegment = append(bySegment, e.Unit)
		}
	}
	slices.Sort(landed)
	if len(slices.Compact(slices.Clone(onTip))) != len(onTip) || len(slices.Compact(slices.Clone(landed))) != len(landed) {
		return fmt.Errorf("a unit landed twice: landed entries of %v, recorded tip %s", landed, s.Branch.RecordedTip)
	}
	notIn := func(of []UnitRef) func(UnitRef) bool { return func(u UnitRef) bool { return !slices.Contains(of, u) } }
	switch {
	case !rewinds && slices.ContainsFunc(bySegment, notIn(onTip)), slices.ContainsFunc(onTip, notIn(landed)):
		return fmt.Errorf("the landed entries are of %v, the recorded tip is %s", landed, s.Branch.RecordedTip)
	case !rewinds && !onBranch(s.Branch.RecordedTip, w.Tip):
		return fmt.Errorf("the recorded tip %s is not on the target branch at %s", s.Branch.RecordedTip, w.Tip)
	}
	base := s.Branch.RecordedTip
	for _, i := range s.trainOrder() {
		g := &s.Segments[i]
		if g.Base != base {
			return fmt.Errorf("segment %d on the train has base %s, not %s", g.ID, g.Base, base)
		}
		e := s.entryBySequence(g.Entry)
		if u, ok := oneOn(g.Base, g.Tip); !ok || e == nil || u != e.Unit {
			return fmt.Errorf("segment %d has tip %s, not its unit on base %s", g.ID, g.Tip, g.Base)
		}
		base = g.Tip
	}
	return nil
}

// checkOneBuild checks property 6: at most one script step in flight, those of alighted and held entries included;
// at most one boarding entry holding a build; an urgent segment only at the head of the train.
func checkOneBuild(_ *scenario, w *world) error {
	steps := 0
	for _, a := range w.Flights {
		if _, ok := stepLocation(a); ok {
			steps++
		}
	}
	if steps > 1 {
		return fmt.Errorf("%d script steps in flight", steps)
	}
	builds := 0
	for i := range w.State.Entries {
		if w.State.Entries[i].Build != nil {
			builds++
		}
	}
	if builds > 1 {
		return fmt.Errorf("%d boarding entries hold a build", builds)
	}
	for n, i := range w.State.trainOrder() {
		if g := &w.State.Segments[i]; g.Urgent && n > 0 {
			return fmt.Errorf("urgent segment %d is not at the head of the train", g.ID)
		}
	}
	return nil
}

// checkOneOpenReport checks property 7: no boarding entry has two unanswered reports, in the state or among the
// reports the caller has read and not answered.
func checkOneOpenReport(_ *scenario, w *world) error {
	s := &w.State
	for i := range s.Entries {
		open := 0
		for j := range s.Reports {
			if s.Reports[j].Entry == s.Entries[i].Sequence && s.Reports[j].Answer == nil {
				open++
			}
		}
		if open > 1 {
			return fmt.Errorf("entry %d has %d unanswered reports", s.Entries[i].Sequence, open)
		}
		read := 0
		for _, n := range w.Open {
			if r := s.reportByNumber(n); r != nil && r.Entry == s.Entries[i].Sequence {
				read++
			}
		}
		if read > 1 {
			return fmt.Errorf("the caller has read %d unanswered reports of entry %d", read, s.Entries[i].Sequence)
		}
	}
	return nil
}

// checkLocationUser checks property 9: every script step in flight runs on a build location the train holds by what
// the caller has read, and no two run on one location.
func checkLocationUser(sc *scenario, w *world) error {
	var busy []BuildLocationRef
	for _, a := range w.Flights {
		loc, ok := stepLocation(a)
		if !ok {
			continue
		}
		if slices.Contains(busy, loc) {
			return fmt.Errorf("two script steps run on %s", loc)
		}
		busy = append(busy, loc)
		if i := sc.locationUnit(loc); i < 0 || !w.Views[i].TrainOwns {
			return fmt.Errorf("%T runs on %s, which the caller holds by the events", a, loc)
		}
	}
	return nil
}

// platformKinds are the transitions that change the target branch on the platform other than by the train.
var platformKinds = kindsOf(kindExternalPush, kindTipPush, kindRollback, kindTargetDeleted, kindTargetRecreated)

// checkTipMoves checks the transition part of property 1: the platform's tip moves only by the result of a
// fast-forward, by one unit, or by a change others make; the recorded tip moves only by a landing from it to the
// new tip, on the result of a fast-forward or of an observation, or to the tip an observation read.
func checkTipMoves(_ *scenario, from *world, t *transition[world, step]) error {
	if (t.to.Tip != from.Tip || t.to.Deleted != from.Deleted) && !platformKinds.has(t.kind) {
		_, ff := t.label.input.(FastForwardDone)
		if _, one := oneOn(from.Tip, t.to.Tip); !ff || !one {
			return fmt.Errorf("the target branch moved from %s to %s other than by a fast-forward", from.Tip, t.to.Tip)
		}
	}
	old, now := from.State.Branch.RecordedTip, t.to.State.Branch.RecordedTip
	if old == now {
		return nil
	}
	if in, ok := t.label.input.(TipReadDone); ok && in.Tip == now {
		return nil
	}
	switch t.label.input.(type) {
	case FastForwardDone, TipReadDone:
		if slices.ContainsFunc(t.label.events, func(ev Event) bool {
			l, ok := ev.(Landed)
			return ok && l.Base == old && l.Tip == now
		}) {
			return nil
		}
	}
	return fmt.Errorf("the recorded tip moved from %s to %s without a landing of the train from it", old, now)
}

// foundLanding tells whether the landing of segment g on input in was found on the target branch by an observation,
// not made by the train: g had no landing intent.
func foundLanding(in Input, g *Segment) bool {
	_, observed := in.(TipReadDone)
	return observed && g != nil && g.Landing == ""
}

// checkLandsPassedHead checks property 2: a segment the train lands is at the head of the train, passed or waived,
// with its waiver in the landed event, and a boarding entry ends as landed only with the landing of its own segment,
// the train's or one found on the target branch, or by an answer to end as landed (checkLandedAsLanded).
func checkLandsPassedHead(_ *scenario, from *world, t *transition[world, step]) error {
	s := &from.State
	head := s.headSegment()
	for _, ev := range t.label.events {
		l, ok := ev.(Landed)
		if !ok {
			continue
		}
		if l.AsLanded {
			if err := checkLandedAsLanded(from, t, l); err != nil {
				return err
			}
			continue
		}
		g := segmentByID(s, l.Segment)
		if foundLanding(t.label.input, g) {
			continue
		}
		switch {
		case g == nil || !onTrain(g.Status):
			return fmt.Errorf("segment %d landed from off the train", l.Segment)
		case g.Status != SegmentPassed && g.Waiver == nil:
			return fmt.Errorf("segment %d landed while %s", g.ID, g.Status)
		case g != head:
			return fmt.Errorf("segment %d landed behind segment %d", g.ID, head.ID)
		case (l.Waiver == nil) != (g.Waiver == nil) || l.Waiver != nil && *l.Waiver != *g.Waiver:
			return fmt.Errorf("segment %d landed with waiver %+v, its waiver is %+v", g.ID, l.Waiver, g.Waiver)
		}
	}
	for i := range t.to.State.Entries {
		e := &t.to.State.Entries[i]
		if was := s.entryBySequence(e.Sequence); e.Status != EntryLanded || was != nil && was.Status == EntryLanded {
			continue
		}
		if !slices.ContainsFunc(t.label.events, func(ev Event) bool {
			l, ok := ev.(Landed)
			if !ok {
				return false
			}
			if l.AsLanded {
				return l.Unit == e.Unit && l.Approval == e.Approval
			}
			g := segmentByID(s, l.Segment)
			return g != nil && g.Entry == e.Sequence
		}) {
			return fmt.Errorf("entry %d of %s ended as landed without a landing of its segment", e.Sequence, e.Unit)
		}
	}
	return nil
}

// checkLandedAsLanded checks a landing l by an answer to end as landed: the entry it ends was unfinished and has
// answered a report that its content is on l's base with end as landed, it waits for that base, and the base is on
// the target branch as the state after the transition records it.
func checkLandedAsLanded(from *world, t *transition[world, step], l Landed) error {
	to := &t.to.State
	i := slices.IndexFunc(to.Entries, func(e BoardingEntry) bool {
		was := from.State.entryBySequence(e.Sequence)
		return e.Unit == l.Unit && e.Approval == l.Approval && e.Status == EntryLanded && was != nil && was.unfinished()
	})
	if i < 0 {
		return fmt.Errorf("%s ended as landed on %s, and no unfinished entry of it landed", l.Unit, l.Base)
	}
	e := &to.Entries[i]
	answered := slices.ContainsFunc(to.Reports, func(r TrainReport) bool {
		return r.Entry == e.Sequence && r.Reason == ReasonContentOnBase && r.Answer != nil &&
			r.Answer.Kind == AnswerLandAsLanded && r.Evidence.Base == l.Base
	})
	switch {
	case l.Segment != 0 || !answered || e.LandAsLandedBase != l.Base:
		return fmt.Errorf("entry %d of %s ended as landed on %s without an answer to end as landed on it", e.Sequence, e.Unit, l.Base)
	case !onBranch(l.Base, to.Branch.RecordedTip):
		return fmt.Errorf("entry %d of %s ended as landed on %s, which is not on the target branch at %s",
			e.Sequence, e.Unit, l.Base, to.Branch.RecordedTip)
	}
	return nil
}

// checkLandsAfterDependencies checks property 3: the train lands a segment only when every dependency of its entry
// has landed.
func checkLandsAfterDependencies(_ *scenario, from *world, t *transition[world, step]) error {
	s := &from.State
	for _, ev := range t.label.events {
		l, ok := ev.(Landed)
		if !ok {
			continue
		}
		g := segmentByID(s, l.Segment)
		if g == nil || foundLanding(t.label.input, g) {
			continue
		}
		e := s.entryBySequence(g.Entry)
		if e == nil {
			continue
		}
		for _, d := range e.Dependencies {
			if !hasLanded(s, d.Unit) {
				return fmt.Errorf("segment %d of %s landed before its dependency %s", g.ID, e.Unit, d.Unit)
			}
		}
	}
	return nil
}

// checkHeldNotAdvanced checks property 4 for hold: while an entry is held, a transition other than its release or
// alight starts no script step on its location other than a restore, starts or retries no check and starts no
// landing for its segments, and voids its segments only as a cascade, to let a priority entry go first, when an
// urgent segment boards, on an update of it that leaves its dependencies unmet, because their check request was
// closed outside the train, because the protection rules refused the landing of a waived segment, or because of
// another change others made on the platform: the void on an update comes from the update, not from the hold.
func checkHeldNotAdvanced(_ *scenario, from *world, t *transition[world, step]) error {
	s := &from.State
	for i := range s.Entries {
		e := &s.Entries[i]
		if !e.Held || liftsHold(t.label.input, e.Unit) {
			continue
		}
		for _, a := range t.label.actions {
			switch a := a.(type) {
			case StartCheck:
				if g := segmentOn(s, func(g *Segment) bool { return g.Branch == a.Branch }); g != nil && g.Entry == e.Sequence {
					return fmt.Errorf("a check started for segment %d of held %s", g.ID, e.Unit)
				}
			case RetryCheck:
				if g := segmentOn(s, func(g *Segment) bool { return g.CheckRequest == a.CheckRequest }); g != nil && g.Entry == e.Sequence {
					return fmt.Errorf("a check retried for segment %d of held %s", g.ID, e.Unit)
				}
			case FastForward:
				g := segmentOn(s, func(g *Segment) bool { return g.Tip == a.To })
				if g != nil && g.Entry == e.Sequence && g.Landing == "" {
					return fmt.Errorf("a landing started for segment %d of held %s", g.ID, e.Unit)
				}
			case Restore:
			default:
				if loc, ok := stepLocation(a); ok && loc == e.Location {
					return fmt.Errorf("%T started on the location of held %s", a, e.Unit)
				}
			}
		}
		up, updated := t.label.input.(Update)
		for _, ev := range t.label.events {
			v, ok := ev.(Voided)
			if !ok || v.Unit != e.Unit || slices.Contains(heldVoids, v.Reason) ||
				v.Reason == VoidDependencyUnmet && updated && up.Unit == e.Unit {
				continue
			}
			return fmt.Errorf("segment %d of held %s voided, reason %s", v.Segment, e.Unit, v.Reason)
		}
	}
	return nil
}

// checkPausedNotAdvanced checks property 4 for pause: while the project is paused, a transition other than the
// resume starts no script step other than a restore, starts or retries no check, starts no landing, and voids
// segments only for a reason in pausedVoids.
func checkPausedNotAdvanced(_ *scenario, from *world, t *transition[world, step]) error {
	s := &from.State
	if _, resumed := t.label.input.(Resume); !s.Paused || resumed {
		return nil
	}
	for _, a := range t.label.actions {
		switch a := a.(type) {
		case StartCheck:
			return fmt.Errorf("a check started on %s while paused", a.Branch)
		case RetryCheck:
			return fmt.Errorf("a check of %s retried while paused", a.CheckRequest)
		case FastForward:
			if g := segmentOn(s, func(g *Segment) bool { return g.Tip == a.To }); g == nil || g.Landing == "" {
				return fmt.Errorf("a landing to %s started while paused", a.To)
			}
		case Restore:
		default:
			if loc, ok := stepLocation(a); ok {
				return fmt.Errorf("%T started on %s while paused", a, loc)
			}
		}
	}
	for _, ev := range t.label.events {
		if v, ok := ev.(Voided); ok && !slices.Contains(pausedVoids, v.Reason) {
			return fmt.Errorf("segment %d of %s voided while paused, reason %s", v.Segment, v.Unit, v.Reason)
		}
	}
	return nil
}

// pausedVoids are the reasons a segment may be voided for while the project is paused: a cascade, an alight, a
// change others made on the platform, and the protection rules refusing the landing of a waived segment.
var pausedVoids = []VoidReason{
	VoidCascaded, VoidAlight, VoidExternalChange, VoidBranchChanged, VoidTargetMissing, VoidDependencyUnmet,
	VoidCheckRequestClosed, VoidWaivedLandingRefused,
}

// checkBrokenStopsRegular checks property 5: while the target branch is broken, a transition starts or retries no
// check for a regular segment and starts no landing of a segment that had no landing intent and is still regular
// after the transition; a round may turn the head segment urgent before it starts the landing.
func checkBrokenStopsRegular(_ *scenario, from *world, t *transition[world, step]) error {
	s := &from.State
	if !s.Branch.Broken {
		return nil
	}
	for _, a := range t.label.actions {
		switch a := a.(type) {
		case StartCheck:
			if g := segmentOn(s, func(g *Segment) bool { return g.Branch == a.Branch }); g != nil && !g.Urgent {
				return fmt.Errorf("a check started for regular segment %d while the target branch is broken", g.ID)
			}
		case RetryCheck:
			if g := segmentOn(s, func(g *Segment) bool { return g.CheckRequest == a.CheckRequest }); g != nil && !g.Urgent {
				return fmt.Errorf("a check retried for regular segment %d while the target branch is broken", g.ID)
			}
		case FastForward:
			g := segmentOn(s, func(g *Segment) bool { return g.Tip == a.To })
			if g == nil || g.Urgent || g.Landing != "" {
				continue
			}
			if n := segmentByID(&t.to.State, g.ID); n == nil || !n.Urgent {
				return fmt.Errorf("a landing started for regular segment %d while the target branch is broken", g.ID)
			}
		}
	}
	return nil
}

// heldVoids are the reasons a held entry's segment may be voided for.
var heldVoids = []VoidReason{
	VoidCascaded, VoidYieldedToPriority, VoidCheckRequestClosed, VoidExternalChange, VoidBranchChanged,
	VoidTargetMissing, VoidDisplacedByUrgent, VoidWaivedLandingRefused,
}

func liftsHold(in Input, u UnitRef) bool {
	switch in := in.(type) {
	case Release:
		return in.Unit == u
	case Alight:
		return in.Unit == u
	}
	return false
}

// checkLandingNotVoided checks property 8: a segment with a landing intent is not voided before the outcome of its
// landing is known. An observation settles an unknown outcome, so the segment it finds not landed may be voided; the
// result that the protection rules refused the landing of a waived segment is its outcome, so it may void it.
func checkLandingNotVoided(_ *scenario, from *world, t *transition[world, step]) error {
	_, observed := t.label.input.(TipReadDone)
	ff, fastForward := t.label.input.(FastForwardDone)
	for i := range from.State.Segments {
		g := &from.State.Segments[i]
		if !onTrain(g.Status) || g.Landing == "" || observed && g.LandingUnknown {
			continue
		}
		n := segmentByID(&t.to.State, g.ID)
		if n == nil || n.Status != SegmentVoided || fastForward && ff.Key == g.Landing &&
			ff.Outcome == FastForwardProtected && g.Waiver != nil && n.VoidReason == VoidWaivedLandingRefused {
			continue
		}
		return fmt.Errorf("segment %d voided while the outcome of its landing is unknown", g.ID)
	}
	return nil
}

// checkNoOvertaking checks property 11: a decision starts or retries no check of a segment behind one it leaves
// waiting for capacity, in the order claimOrder recomputes from the state before. A claim left waiting still claims
// in the state after; claims the earlier steps of a round add are not compared.
func checkNoOvertaking(_ *scenario, from *world, t *transition[world, step]) error {
	s := &from.State
	var started []SegmentID
	for _, a := range t.label.actions {
		var g *Segment
		switch a := a.(type) {
		case StartCheck:
			g = segmentOn(s, func(g *Segment) bool { return g.Branch == a.Branch })
		case RetryCheck:
			g = segmentOn(s, func(g *Segment) bool { return g.CheckRequest == a.CheckRequest })
		}
		if g != nil {
			started = append(started, g.ID)
		}
	}
	if len(started) == 0 {
		return nil
	}
	var waiting *Segment
	for _, g := range claimOrder(s) {
		switch {
		case slices.Contains(started, g.ID):
			if waiting != nil {
				return fmt.Errorf("segment %d started its check ahead of segment %d, left waiting for capacity", g.ID, waiting.ID)
			}
		case waiting == nil && claims(&t.to.State, segmentByID(&t.to.State, g.ID)):
			waiting = g
		}
	}
	return nil
}

// claimOrder returns the segments of s that may start or retry a check, in the order capacity is given to them.
func claimOrder(s *State) []*Segment {
	var order []*Segment
	for i := range s.Segments {
		if g := &s.Segments[i]; claims(s, g) {
			order = append(order, g)
		}
	}
	rank := func(g *Segment) (urgent, priority int, seq SequenceNumber) {
		e := s.entryBySequence(g.Entry)
		if !g.Urgent {
			urgent = 1
		}
		if e.Priority != PriorityHigh {
			priority = 1
		}
		return urgent, priority, e.Sequence
	}
	slices.SortStableFunc(order, func(a, b *Segment) int {
		ua, pa, sa := rank(a)
		ub, pb, sb := rank(b)
		return cmp.Or(cmp.Compare(ua, ub), cmp.Compare(pa, pb), cmp.Compare(sa, sb))
	})
	return order
}

// claims tells whether segment g of s may start or retry its check now.
func claims(s *State, g *Segment) bool {
	if g == nil || g.Status != SegmentAwaitingCheck && (g.Status != SegmentFailed || !g.RetryDue) {
		return false
	}
	e := s.entryBySequence(g.Entry)
	return e != nil && !e.Held && !s.Paused && (!s.Branch.Broken || g.Urgent)
}

// checkGoneReported checks the state part of property 15: once no rollback walk is in progress and the recorded tip
// is the tip of the target branch on the platform, every landed entry whose landed tip is off it has been reported.
func checkGoneReported(_ *scenario, w *world) error {
	s := &w.State
	if w.Deleted || s.Branch.Missing || s.Branch.Walk != nil || s.Branch.RecordedTip != w.Tip {
		return nil
	}
	for i := range s.Entries {
		e := &s.Entries[i]
		if e.Status != EntryLanded || e.GoneReported {
			continue
		}
		if tip, _, _ := landedTip(s, e); !onBranch(tip, w.Tip) {
			return fmt.Errorf("landed entry %d of %s has its landed tip %s off the target branch at %s and was not reported",
				e.Sequence, e.Unit, tip, w.Tip)
		}
	}
	return nil
}

// checkGoneEvent checks the transition part of property 15: "已落地的内容不在了" names landed entries not reported
// before, each once, whose landed tips are off the tip it names as read.
func checkGoneEvent(_ *scenario, from *world, t *transition[world, step]) error {
	s := &from.State
	for _, ev := range t.label.events {
		gone, ok := ev.(LandedContentGone)
		if !ok {
			continue
		}
		var named []SequenceNumber
		for _, u := range gone.Units {
			e := s.entryBySequence(u.Entry)
			switch {
			case e == nil || e.Status != EntryLanded:
				return fmt.Errorf("the content of entry %d reported gone, which has not landed", u.Entry)
			case e.GoneReported || slices.Contains(named, u.Entry):
				return fmt.Errorf("the content of entry %d of %s reported gone again", e.Sequence, e.Unit)
			}
			if tip, _, _ := landedTip(s, e); onBranch(tip, gone.NewTip) {
				return fmt.Errorf("the content of entry %d of %s reported gone, its landed tip %s is on %s",
					e.Sequence, e.Unit, tip, gone.NewTip)
			}
			named = append(named, u.Entry)
		}
	}
	return nil
}

func isOperation(in Input) bool {
	switch in.(type) {
	case Submit, Update, Hold, Release, Alight, Pause, Resume:
		return true
	}
	_, _, answer := answerOf(in)
	return answer
}

// repliesUnchanged tells whether the reply to in says when it changed nothing.
func repliesUnchanged(in Input) bool {
	switch in.(type) {
	case Submit, Update, Alight:
		return true
	}
	return false
}

// checkReplies checks property 10 on the caller's operations: the reply is one the operations table defines for
// the state met; a rejected operation changes nothing; an accepted reply says it changed nothing exactly when it did
// not, for the operations whose replies say so, and never otherwise; an accepted operation, repeated, is accepted
// again with the same outcome, or with the outcome it brought about (an alight, an answer to end as landed that ended
// its entry, or a release that ended its entry by carrying out such an answer), and changes nothing. "Nothing" is
// judged by the canonical key, so times the key leaves out are not compared.
func checkReplies(sc *scenario, from *world, t *transition[world, step]) error {
	in, r := t.label.input, t.label.reply
	if !isOperation(in) {
		return nil
	}
	if r == nil {
		return fmt.Errorf("%T got no reply", in)
	}
	if err := definedReply(sc, from, t); err != nil {
		return err
	}
	unchanged := len(t.label.events) == 0 && len(t.label.actions) == 0 && sc.sameState(&from.State, &t.to.State, from)
	if r.Err != nil {
		if !unchanged {
			return fmt.Errorf("rejected %T changed the state", in)
		}
		return nil
	}
	switch {
	case r.Unchanged && !unchanged:
		return fmt.Errorf("%T replied unchanged and changed the state", in)
	case !r.Unchanged && unchanged && repliesUnchanged(in):
		return fmt.Errorf("%T changed nothing and did not reply unchanged", in)
	case unchanged:
		return nil
	}
	d := sc.applyIn(t.to.State, in, t.to.Now)
	outcome := r.Outcome
	switch in := in.(type) {
	case Alight:
		if outcome == "" {
			outcome = EntryAlighted
		}
	case LandAsLandedAnswer:
		if rep := t.to.State.reportByNumber(in.Report); outcome == "" && rep != nil {
			if e := t.to.State.entryBySequence(rep.Entry); e != nil && e.Status == EntryLanded {
				outcome = EntryLanded
			}
		}
	case Release:
		if e := t.to.State.latestEntry(in.Unit); outcome == "" && e != nil && e.Status == EntryLanded && e.LandAsLandedBase != "" {
			outcome = EntryLanded
		}
	}
	switch {
	case d.Reply == nil || d.Reply.Err != nil:
		return fmt.Errorf("%T accepted, then its repeat %s", in, replyText(d.Reply))
	case d.Reply.Outcome != r.Outcome && d.Reply.Outcome != outcome:
		return fmt.Errorf("%T replied outcome %q, then its repeat %q", in, r.Outcome, d.Reply.Outcome)
	case len(d.Events) > 0 || len(d.Actions) > 0 || !sc.sameState(&t.to.State, &d.State, &t.to):
		return fmt.Errorf("the repeat of accepted %T changed the state", in)
	case repliesUnchanged(in) && !d.Reply.Unchanged:
		return fmt.Errorf("the repeat of accepted %T did not reply unchanged", in)
	}
	return nil
}

var keyBuffers = sync.Pool{New: func() any { return new([2][]byte) }}

// sameState tells whether a and b have the same canonical key in sc with the actions in flight and the platform of
// w.
func (sc *scenario) sameState(a, b *State, w *world) bool {
	bufs := keyBuffers.Get().(*[2][]byte)
	defer keyBuffers.Put(bufs)
	ka, kb := sc.keyWriter(bufs[0][:0]), sc.keyWriter(bufs[1][:0])
	ka.state(a, w)
	kb.state(b, w)
	bufs[0], bufs[1] = ka.buf, kb.buf
	return bytes.Equal(ka.buf, kb.buf)
}

// definedReply checks the reply to an operation against the operations table: a rejection the operation has, the
// outcome exactly when the entry met has ended (for a submit, landed), "unit never submitted" exactly when it was
// not, "landing in progress" exactly when the entry's segment has a landing intent (for an update, one that changes
// the dependencies), "build location not yet yielded" exactly when the caller has not read the yield that a release
// or a submit after an alight waits for, the sequence number of the entry a submit meets or creates, an update's
// values on the entry once it is accepted, and for an answer what answerReply checks. A pause or a resume is
// accepted without an outcome.
func definedReply(sc *scenario, from *world, t *transition[world, step]) error {
	s, r := &from.State, t.label.reply
	switch in := t.label.input.(type) {
	case Submit:
		if err := checkRejection(in, r, ErrEmptyCommitRange, ErrOtherUnfinishedEntry, ErrLocationNotYielded); err != nil {
			return err
		}
		if err := submitReply(s, &t.to.State, in, r); err != nil {
			return err
		}
		if e := s.latestEntry(in.Unit); e != nil && e.Status == EntryAlighted {
			read := from.Views[sc.unitIndex(in.Unit)].AlightYielded
			if errors.Is(r.Err, ErrLocationNotYielded) == read {
				return fmt.Errorf("submit of %s after an alight, the caller having read its yield: %t, %s", in.Unit, read, replyText(r))
			}
			if read && len(t.to.State.Entries) != len(s.Entries)+1 {
				return fmt.Errorf("submit of %s after its alight created no boarding entry", in.Unit)
			}
		}
	case Update:
		return updateReply(s, &t.to.State, in, r)
	case Hold:
		return unitReply(s, in.Unit, in, r, ErrUnitNotSubmitted)
	case Release:
		if err := unitReply(s, in.Unit, in, r, ErrUnitNotSubmitted, ErrLocationNotYielded); err != nil {
			return err
		}
		if e := s.latestEntry(in.Unit); e != nil && e.Held {
			read := from.Views[sc.unitIndex(in.Unit)].HoldYielded
			if errors.Is(r.Err, ErrLocationNotYielded) == read {
				return fmt.Errorf("release of held %s, the caller having read the hold's yield: %t, %s", in.Unit, read, replyText(r))
			}
		}
	case Alight:
		if err := unitReply(s, in.Unit, in, r, ErrUnitNotSubmitted, ErrLandingInProgress); err != nil {
			return err
		}
		if e := s.latestEntry(in.Unit); e != nil && e.unfinished() {
			landing := segmentOn(s, func(g *Segment) bool { return g.Entry == e.Sequence && g.Landing != "" }) != nil
			if errors.Is(r.Err, ErrLandingInProgress) != landing {
				return fmt.Errorf("alight of %s, landing in progress: %t, %s", in.Unit, landing, replyText(r))
			}
		}
	case Pause, Resume:
		if err := checkRejection(in, r); err != nil {
			return err
		}
		return checkOutcome(in, nil, r)
	default:
		if n, a, ok := answerOf(in); ok {
			return answerReply(s, n, a, in, r)
		}
	}
	return nil
}

// replyText describes a reply for a violation.
func replyText(r *Reply) string {
	switch {
	case r == nil:
		return "got no reply"
	case r.Err != nil:
		return "was rejected: " + r.Err.Error()
	case r.Outcome != "":
		return "was accepted with outcome " + string(r.Outcome)
	}
	return "was accepted"
}

func checkRejection(in Input, r *Reply, allowed ...error) error {
	if r.Err == nil || slices.ContainsFunc(allowed, func(e error) bool { return errors.Is(r.Err, e) }) {
		return nil
	}
	return fmt.Errorf("%T %s, a reply it does not have", in, replyText(r))
}

func checkOutcome(in Input, e *BoardingEntry, r *Reply) error {
	switch {
	case e != nil && ended(e):
		if r.Err != nil || r.Outcome != e.Status {
			return fmt.Errorf("%T met %s entry %d and %s, not its outcome", in, e.Status, e.Sequence, replyText(r))
		}
	case r.Outcome != "":
		return fmt.Errorf("%T replied outcome %s without an ended entry", in, r.Outcome)
	}
	return nil
}

func unitReply(s *State, u UnitRef, in Input, r *Reply, allowed ...error) error {
	if err := checkRejection(in, r, allowed...); err != nil {
		return err
	}
	e := s.latestEntry(u)
	if (e == nil) != errors.Is(r.Err, ErrUnitNotSubmitted) {
		return fmt.Errorf("%T on %s, submitted: %t, %s", in, u, e != nil, replyText(r))
	}
	return checkOutcome(in, e, r)
}

// answerReply checks the reply to answer a to report n: a mismatch for a report the state does not hold and for a
// different answer to an answered report; not applicable, for a reason refusals gives, exactly when it gives one;
// a rebuild exactly when an accepted retry, waive or wait for ahead meets an entry with no segment on the train.
func answerReply(s *State, n ReportNumber, a Answer, in Input, r *Reply) error {
	if err := checkRejection(in, r, ErrReportMismatch, ErrAnswerNotApplicable); err != nil {
		return err
	}
	rep := s.reportByNumber(n)
	var e *BoardingEntry
	if rep != nil {
		e = s.entryBySequence(rep.Entry)
	}
	switch {
	case e == nil:
		if !errors.Is(r.Err, ErrReportMismatch) {
			return fmt.Errorf("%T to unknown report %d %s", in, n, replyText(r))
		}
		return nil
	case ended(e):
	case rep.Answer != nil:
		if same := sameAnswerGiven(*rep.Answer, a); same != (r.Err == nil) || !same && !errors.Is(r.Err, ErrReportMismatch) {
			return fmt.Errorf("%T to report %d answered %s, the same answer: %t, %s", in, n, rep.Answer.Kind, same, replyText(r))
		}
	default:
		refused, err := refusals(s, rep, e, a)
		if err != nil {
			return err
		}
		var na NotApplicableError
		switch {
		case len(refused) == 0 && r.Err != nil:
			return fmt.Errorf("%T to report %d (%s) %s, which no rule refuses", in, n, rep.Reason, replyText(r))
		case len(refused) > 0 && (!errors.Is(r.Err, ErrAnswerNotApplicable) || !errors.As(r.Err, &na) || !slices.Contains(refused, na.Reason)):
			return fmt.Errorf("%T to report %d (%s) %s, not as not applicable for %v", in, n, rep.Reason, replyText(r), refused)
		}
		rebuild := (a.Kind == AnswerRetry || a.Kind == AnswerWaive || a.Kind == AnswerWaitForAhead) &&
			segmentOn(s, func(g *Segment) bool { return g.Entry == e.Sequence }) == nil
		if r.Err == nil && r.AsRebuild != rebuild {
			return fmt.Errorf("%T to report %d replied as a rebuild: %t, the segment is off the train: %t", in, n, r.AsRebuild, rebuild)
		}
	}
	return checkOutcome(in, e, r)
}

// submitReply checks a submit's outcome and sequence number: a unit whose latest boarding entry landed gets the
// outcome landed and no new entry; any other accepted submit names the unfinished entry it met or created.
func submitReply(s, to *State, in Submit, r *Reply) error {
	if e := s.latestEntry(in.Unit); e != nil && e.Status == EntryLanded {
		if r.Err != nil || r.Outcome != EntryLanded || r.Sequence != 0 || len(to.Entries) != len(s.Entries) {
			return fmt.Errorf("submit of landed %s %s, sequence %d, %d entries then %d",
				in.Unit, replyText(r), r.Sequence, len(s.Entries), len(to.Entries))
		}
		return nil
	}
	if r.Outcome != "" {
		return fmt.Errorf("submit of %s replied outcome %s", in.Unit, r.Outcome)
	}
	var want SequenceNumber
	if r.Err == nil {
		e := to.unfinishedEntry(in.Unit)
		if e == nil {
			return fmt.Errorf("accepted submit of %s left it without an unfinished entry", in.Unit)
		}
		want = e.Sequence
	}
	if r.Sequence != want {
		return fmt.Errorf("submit of %s %s with sequence %d, not %d", in.Unit, replyText(r), r.Sequence, want)
	}
	return nil
}

// updateReply checks an update against the table of "更新单元": "landing in progress" exactly when the update
// changes the dependencies, as a set, while the entry's segment has a landing intent; once accepted on an unfinished
// entry, the entry has the update's values.
func updateReply(s, to *State, in Update, r *Reply) error {
	if err := unitReply(s, in.Unit, in, r, ErrUnitNotSubmitted, ErrLandingInProgress); err != nil {
		return err
	}
	e := s.latestEntry(in.Unit)
	if e == nil || ended(e) {
		return nil
	}
	changes := !slices.Equal(dependencySet(e.Dependencies), dependencySet(in.Dependencies))
	landing := changes && segmentOn(s, func(g *Segment) bool { return g.Entry == e.Sequence && g.Landing != "" }) != nil
	if errors.Is(r.Err, ErrLandingInProgress) != landing {
		return fmt.Errorf("update of %s changing its dependencies during a landing: %t, %s", in.Unit, landing, replyText(r))
	}
	if r.Err != nil {
		return nil
	}
	n := to.latestEntry(in.Unit)
	if n.Urgent != in.Urgent || n.Priority != in.Priority ||
		!slices.Equal(dependencySet(n.Dependencies), dependencySet(in.Dependencies)) {
		return fmt.Errorf("accepted update of %s left entry %d urgent %t, priority %s, dependencies %v",
			in.Unit, n.Sequence, n.Urgent, n.Priority, n.Dependencies)
	}
	return nil
}

// dependencySet returns ds sorted and without repeats.
func dependencySet(ds []Dependency) []Dependency {
	set := slices.Clone(ds)
	slices.SortFunc(set, func(a, b Dependency) int { return cmp.Or(cmp.Compare(a.Unit, b.Unit), cmp.Compare(a.Step, b.Step)) })
	return slices.Compact(set)
}

// sameAnswerGiven tells whether answer a, given to a report already answered with recorded, is the same answer:
// the same kind, fix and waiver.
func sameAnswerGiven(recorded, a Answer) bool {
	switch {
	case recorded.Kind != a.Kind || (recorded.Fix == nil) != (a.Fix == nil) || (recorded.Waiver == nil) != (a.Waiver == nil):
		return false
	case a.Fix != nil && (recorded.Fix.Base != a.Fix.Base || recorded.Fix.Tip != a.Fix.Tip || !slices.Equal(recorded.Fix.Fixes, a.Fix.Fixes)):
		return false
	}
	return a.Waiver == nil || recorded.Waiver.Reason == a.Waiver.Reason && recorded.Waiver.By == a.Waiver.By
}

// refusals returns the reasons "答复的规则" gives for unanswered report rep of unfinished entry e not to accept
// answer a; none when it accepts it. It fails for a report reason no rule names.
func refusals(s *State, rep *TrainReport, e *BoardingEntry, a Answer) ([]NotApplicableReason, error) {
	var refused []NotApplicableReason
	if e.Status != EntryAwaitingAnswer || e.Report != rep.Number {
		refused = append(refused, NotAcceptedForReason)
	}
	if a.Kind == AnswerWaive && (a.Waiver.Reason == "" || a.Waiver.By == "") {
		refused = append(refused, WaiveIncomplete)
	}
	switch rep.Reason {
	case ReasonCheckFailedInChange, ReasonCheckFailedUnclear, ReasonCheckNotRetryable, ReasonRetriesExhausted:
		switch {
		case a.Kind == AnswerLandAsLanded:
			refused = append(refused, NotAcceptedForReason)
		case (a.Kind == AnswerRetry || a.Kind == AnswerWaitForAhead) && !rep.Evidence.Retryable:
			refused = append(refused, NotRetryable)
		case a.Kind == AnswerWaive && (!rep.Evidence.Waivable || s.Branch.WaiveRefused):
			refused = append(refused, WaiveRefused)
		}
	case ReasonLandingRefused:
		if a.Kind == AnswerWaive || a.Kind == AnswerLandAsLanded {
			refused = append(refused, NotAcceptedForReason)
		}
	case ReasonReplayConflict, ReasonBasicCheckFailed, ReasonContentOnBase, ReasonStepsKeepFailing,
		ReasonCheckRequestClosed, ReasonTargetMissing:
		if a.Kind != AnswerFix && a.Kind != AnswerRebuild && (a.Kind != AnswerLandAsLanded || rep.Reason != ReasonContentOnBase) {
			refused = append(refused, NotAcceptedForReason)
		}
	default:
		return nil, fmt.Errorf("report %d has reason %s, which no answer rule names", rep.Number, rep.Reason)
	}
	return refused, nil
}

// propsFixture is a valid configuration: unit a on the train with passed segment 1 on T0, unit b building on its
// tip with its fetch in flight.
func propsFixture() (*scenario, world) {
	sc := &scenario{
		units:   []scenarioUnit{{unit: "a", priority: PriorityRegular}, {unit: "b", priority: PriorityRegular}},
		params:  quickParams(),
		ceiling: 100,
	}
	w := sc.initial()
	w.State.Entries = []BoardingEntry{
		{
			Sequence: 1, Unit: "a", Approval: "ap-a", Priority: PriorityRegular, Commits: CommitRange{From: "T0", To: "a"},
			Location: location("a"), Status: EntryOnTrain,
		},
		{
			Sequence: 2, Unit: "b", Approval: "ap-b", Priority: PriorityRegular, Commits: CommitRange{From: "T0", To: "b"},
			Location: location("b"), Status: EntryBuilding,
			Build: &Build{Segment: 2, Base: "T0+a", Step: StepFetch, StepKey: "fetch/2/2"},
		},
	}
	w.State.Segments = []Segment{{
		ID: 1, Entry: 1, Position: 1, Base: "T0", Tip: "T0+a", Branch: "train/1", Status: SegmentPassed,
		CheckRequest: "req/train/1",
	}}
	w.State.NextSequence, w.State.NextSegment = 3, 3
	w.Flights = []Action{Fetch{keyed: keyed{"fetch/2/2"}, Location: location("b"), Target: "main"}}
	w.Views = []unitView{{TrainOwns: true}, {TrainOwns: true}}
	return sc, w
}

// changed returns a deep copy of w with change applied.
func changed(w world, change func(*world)) world {
	w.State = w.State.Clone()
	w.Flights = slices.Clone(w.Flights)
	w.Views = slices.Clone(w.Views)
	w.Open = slices.Clone(w.Open)
	change(&w)
	return w
}

// worldGraph is a system over hand-built configurations, with edges between their indexes.
func worldGraph(sc *scenario, worlds []world, edges ...toyEdge) *system[world, step] {
	keys := make([]string, len(worlds))
	for i := range worlds {
		keys[i] = string(sc.key(worlds[i], nil))
	}
	return &system[world, step]{
		initial: worlds[0],
		next: func(w world, emit func(transition[world, step])) error {
			from := slices.Index(keys, string(sc.key(w, nil)))
			for _, e := range edges {
				if e.from == from {
					emit(transition[world, step]{kind: e.kind, label: step{kind: e.kind}, to: worlds[e.to]})
				}
			}
			return nil
		},
		key:     sc.key,
		marks:   sc.marks,
		ceiling: len(worlds),
	}
}

func wantProperty(t *testing.T, err error, property int) {
	t.Helper()
	var v *violation
	if errors.As(err, &v) {
		err = v.err
	}
	var got int
	if err == nil {
		t.Fatalf("property %d passed, want it violated", property)
	}
	if _, serr := fmt.Sscanf(err.Error(), "property %d", &got); serr != nil || got != property {
		t.Fatalf("want property %d violated, got: %v", property, err)
	}
}

// TestPropertyCheckersOnKnownBadStates checks that each property checker fails on a hand-built violation and
// passes on a valid case.
func TestPropertyCheckersOnKnownBadStates(t *testing.T) {
	sc, valid := propsFixture()
	if err := sc.invariant(valid); err != nil {
		t.Fatalf("the valid configuration fails: %v", err)
	}
	pushedOn := changed(valid, func(w *world) { w.Tip = "T0+a+X" })
	foreign := changed(valid, func(w *world) {
		w.State.Branch.RecordedTip, w.Tip = "T0+X", "T0+X"
		w.State.Segments[0].Base, w.State.Segments[0].Tip = "T0+X", "T0+X+a"
	})
	for name, w := range map[string]world{"a push not yet observed": pushedOn, "a foreign commit recorded": foreign} {
		if err := sc.invariant(w); err != nil {
			t.Fatalf("the valid configuration with %s fails: %v", name, err)
		}
	}
	t.Run("state invariants", func(t *testing.T) {
		for _, c := range []struct {
			name     string
			property int
			change   func(*world)
		}{
			{"segment off the recorded tip", 1, func(w *world) { w.State.Segments[0].Base, w.State.Segments[0].Tip = "T0+x", "T0+x+a" }},
			{"segment adds another unit", 1, func(w *world) { w.State.Segments[0].Tip = "T0+b" }},
			{"unit landed twice", 1, func(w *world) {
				w.State.Branch.RecordedTip, w.Tip = "T0+a+a", "T0+a+a"
				w.State.Entries = append(w.State.Entries, BoardingEntry{Sequence: 3, Unit: "a", Status: EntryLanded},
					BoardingEntry{Sequence: 4, Unit: "a", Status: EntryLanded})
				w.State.Segments[0].Base, w.State.Segments[0].Tip = "T0+a+a", "T0+a+a+a"
			}},
			{"recorded tip off the target branch", 1, func(w *world) { w.Tip = "T1" }},
			{"landed unit not on the recorded tip", 1, func(w *world) {
				w.State.Branch.RecordedTip, w.Tip = "T0+X", "T0+X"
				w.State.Segments = nil
				w.State.Entries[0].Status = EntryLanded
			}},
			{"two script steps", 6, func(w *world) {
				w.Flights = append(w.Flights, Replay{keyed: keyed{"replay/1/1"}, Location: location("a")})
			}},
			{"two builds", 6, func(w *world) {
				w.State.Entries[0].Build = &Build{Segment: 3, Base: "T0", Step: StepPush}
			}},
			{"two unanswered reports", 7, func(w *world) {
				w.State.Reports = []TrainReport{{Number: 1, Entry: 1}, {Number: 2, Entry: 1}}
			}},
			{"two reports read and unanswered", 7, func(w *world) {
				w.State.Reports = []TrainReport{{Number: 1, Entry: 1, Answer: &Answer{Kind: AnswerRebuild}}, {Number: 2, Entry: 1}}
				w.Open = []ReportNumber{1, 2}
			}},
			{"step on the caller's location", 9, func(w *world) { w.Views[1].TrainOwns = false }},
			{"a restore beside a script step", 6, func(w *world) {
				w.Flights = append(w.Flights, Restore{keyed: keyed{"restore/1/1"}, Location: location("a")})
			}},
			{"a restore on the caller's location", 9, func(w *world) {
				w.Flights = []Action{Restore{keyed: keyed{"restore/2/2"}, Location: location("b")}}
				w.Views[1].TrainOwns = false
			}},
		} {
			t.Run(c.name, func(t *testing.T) { wantProperty(t, sc.invariant(changed(valid, c.change)), c.property) })
		}
	})

	rewinding := *sc
	rewinding.budget[budgetRollback] = 1
	rolledBack := changed(valid, func(w *world) {
		w.State.Segments[0].Status, w.State.Entries[0].Status = SegmentLanded, EntryLanded
		w.State.Entries[0].LandedAt, w.State.Branch.Updates = 1, 2
	})
	t.Run("landed content off the branch", func(t *testing.T) {
		if err := rewinding.invariant(changed(rolledBack, func(w *world) { w.State.Entries[0].GoneReported = true })); err != nil {
			t.Fatalf("reported: %v", err)
		}
		walking := changed(rolledBack, func(w *world) {
			w.State.Branch.Walk = &RollbackWalk{From: "T0+a", Tip: "T0", First: 2, Start: 2, Below: 2}
		})
		if err := rewinding.invariant(walking); err != nil {
			t.Fatalf("while walking: %v", err)
		}
		wantProperty(t, rewinding.invariant(rolledBack), 15)
	})

	at := func(kind edgeKind, in Input, reply *Reply, events []Event, actions []Action, to world) transition[world, step] {
		label := step{kind: kind, input: in, reply: reply, events: events, actions: actions}
		return transition[world, step]{kind: kind, label: label, to: to}
	}
	applied := func(s *scenario, from world, kind edgeKind, in Input) transition[world, step] {
		d := s.applyIn(from.State, in, from.Now)
		return at(kind, in, d.Reply, d.Events, d.Actions, s.absorb(from, in, d, -1, nil))
	}
	landedA := changed(valid, func(w *world) {
		w.State.Branch.RecordedTip, w.Tip = "T0+a", "T0+a"
		w.State.Segments[0].Status, w.State.Entries[0].Status = SegmentLanded, EntryLanded
	})
	landing := []Event{Landed{Unit: "a", Approval: "ap-a", Segment: 1, Base: "T0", Tip: "T0+a"}}
	ffDone := FastForwardDone{Key: "ff/1", Outcome: FastForwardSucceeded}
	read := func(tip CommitRef) TipReadDone {
		return TipReadDone{Key: observeKey("main", "T0"), Tip: tip, Exists: true}
	}
	recordedX := changed(pushedOn, func(w *world) {
		w.State.Branch.RecordedTip = "T0+a+X"
		w.State.Segments[0].Status, w.State.Entries[0].Status = SegmentLanded, EntryLanded
	})
	checkingA := changed(valid, func(w *world) { w.State.Segments[0].Status = SegmentChecking })
	pushedA := changed(checkingA, func(w *world) { w.Tip = "T0+a" })
	unknownA := changed(valid, func(w *world) { w.State.Segments[0].Landing, w.State.Segments[0].LandingUnknown = "ff/1", true })
	voidedA := changed(valid, func(w *world) { w.State.Segments[0].Status = SegmentVoided })
	externalVoid := []Event{Voided{Unit: "a", Segment: 1, Reason: VoidExternalChange, Next: NextRequeue}}
	heldA := changed(valid, func(w *world) { w.State.Entries[0].Held = true })
	brokenA := changed(valid, func(w *world) { w.State.Branch.Broken, w.State.Branch.FailingCommit = true, "T0" })
	brokenAwaiting := changed(brokenA, func(w *world) { w.State.Segments[0].Status = SegmentAwaitingCheck })
	startA := []Action{StartCheck{keyed: keyed{"check/1"}, Branch: "train/1", Tip: "T0+a"}}
	landA := []Action{FastForward{keyed: keyed{"ff/1"}, Target: "main", From: "T0", To: "T0+a"}}
	pausedA := changed(valid, func(w *world) { w.State.Paused, w.State.PausedAt = true, epoch })
	pausedAwaiting := changed(pausedA, func(w *world) { w.State.Segments[0].Status = SegmentAwaitingCheck })
	replayB := []Action{Replay{keyed: keyed{"replay/2/2"}, Location: location("b"), Base: "T0+a"}}
	deadlineVoid := []Event{Voided{Unit: "a", Segment: 1, Reason: VoidDeadline, Next: NextAwaitAnswer}}
	holdPending := changed(valid, func(w *world) {
		w.State.Entries[1].Held, w.State.Entries[1].HoldYieldPending = true, true
	})
	page := LandedPageChecked{Key: "page/main/2/2"}
	goneUnitA := GoneUnit{Entry: 1, Unit: "a", Approval: "ap-a", LandedTip: "T0+a"}
	goneA := func(tip CommitRef) []Event {
		return []Event{LandedContentGone{OldTip: "T0+a", NewTip: tip, Units: []GoneUnit{goneUnitA}}}
	}
	everyHold := *sc
	everyHold.apply = func(s State, in Input, now time.Time) Decision {
		d := Apply(s, in, now)
		d.Events = append(d.Events, Yielded{Unit: "a", Approval: "ap-a", Cause: YieldHold})
		return d
	}
	landedSubmit := *sc
	landedSubmit.apply = submitLanded
	heldB := changed(valid, func(w *world) {
		e := &w.State.Entries[1]
		e.Held, e.HoldYieldPending, e.Build.Step, e.Build.StepKey = true, true, StepReplay, "replay/2/2"
		w.Flights = []Action{Replay{keyed: keyed{"replay/2/2"}, Location: location("b"), Base: "T0+a"}}
	})
	landingA := changed(valid, func(w *world) { w.State.Segments[0].Landing = "ff/1" })
	alightedB := changed(valid, func(w *world) {
		w.State.Entries[1].Status, w.State.Entries[1].Build, w.Flights = EntryAlighted, nil, nil
	})
	submitA := Submit{
		Unit: "a", Approval: "ap-a", Priority: PriorityRegular, Commits: CommitRange{From: "T0", To: "a"}, Location: location("a"),
	}
	submitB := Submit{
		Unit: "b", Approval: "ap-b", Priority: PriorityRegular, Commits: CommitRange{From: "T0", To: "b"}, Location: location("b"),
	}
	dependOnB := []Dependency{{Unit: "b", Step: DependencyBoarded}}
	waived := changed(valid, func(w *world) { w.State.Segments[0].Waiver = &Waiver{Reason: "flaky", By: "run-1", Report: 1} })
	heldRetry := changed(heldA, func(w *world) { w.State.Segments[0].Status, w.State.Segments[0].RetryDue = SegmentFailed, true })
	retryAction := []Action{RetryCheck{keyed: keyed{"retry/1/1"}, CheckRequest: "req/train/1"}}
	pausedRetry := changed(pausedA, func(w *world) { w.State.Segments[0].Status, w.State.Segments[0].RetryDue = SegmentFailed, true })
	brokenRetry := changed(brokenA, func(w *world) { w.State.Segments[0].Status, w.State.Segments[0].RetryDue = SegmentFailed, true })
	pausedB := changed(valid, func(w *world) {
		w.State.Paused, w.State.PausedAt = true, epoch
		e := &w.State.Entries[1]
		e.Build.Step, e.Build.StepKey = StepReplay, "replay/2/2"
		w.Flights = []Action{Replay{keyed: keyed{"replay/2/2"}, Location: location("b"), Base: "T0+a"}}
	})
	twoClaims := changed(valid, func(w *world) {
		w.State.Segments[0].Status, w.State.Segments[0].RetryDue = SegmentFailed, true
		b := &w.State.Entries[1]
		b.Priority, b.Status, b.Build = PriorityHigh, EntryOnTrain, nil
		w.State.Segments = append(w.State.Segments, Segment{
			ID: 2, Entry: 2, Position: 2, Base: "T0+a", Tip: "T0+a+b", Branch: "train/2", Status: SegmentAwaitingCheck,
		})
		w.Flights = nil
		w.State.Capacity = CapacityGrant{Provided: true, Grant: 1}
	})
	overtaking := *sc
	overtaking.round = overtake
	rounded := func(s *scenario, from world) transition[world, step] {
		d := s.roundIn(from.State, from.Now)
		return at(kindRound, nil, nil, d.Events, d.Actions, s.absorb(from, nil, d, -1, nil))
	}
	awaiting := changed(valid, func(w *world) {
		w.State.Segments[0].Status = SegmentFailed
		w.State.Entries[0].Status, w.State.Entries[0].Report = EntryAwaitingAnswer, 1
		w.State.Reports = []TrainReport{{
			Number: 1, Entry: 1, Reason: ReasonCheckFailedUnclear, Evidence: Evidence{Base: "T0", Retryable: true, Waivable: true},
		}}
		w.State.NextReport = 2
		w.Open, w.Views[0].TrainOwns = []ReportNumber{1}, false
	})
	voidedAwaiting := changed(awaiting, func(w *world) { w.State.Segments[0].Status = SegmentVoided })
	contentOnBase := func(from world, unlanded bool) world {
		return changed(from, func(w *world) {
			e := &w.State.Entries[1]
			e.Status, e.Build, e.Report = EntryAwaitingAnswer, nil, 1
			w.State.Reports = []TrainReport{{
				Number: 1, Entry: 2, Reason: ReasonContentOnBase, Evidence: Evidence{Base: "T0+a", UnlandedInBase: unlanded},
			}}
			w.State.NextReport = 2
			w.Flights, w.Open, w.Views[1].TrainOwns = nil, []ReportNumber{1}, false
		})
	}
	onLandedBase, onTrainBase := contentOnBase(landedA, false), contentOnBase(valid, true)
	offTipBase := changed(onLandedBase, func(w *world) { w.State.Reports[0].Evidence.Base = "T0+a+X" })
	asLanded := LandAsLandedAnswer{Report: 1}
	// endsAtOnce ends b as landed when the answer leaves it waiting for its base, as a core that does not wait for
	// an observation of a base it cannot place would.
	endsAtOnce := *sc
	endsAtOnce.apply = func(s State, in Input, now time.Time) Decision {
		d := Apply(s, in, now)
		x := &decider{state: d.State, now: now, events: d.Events, actions: d.Actions, reply: d.Reply}
		if e := x.state.latestEntry("b"); e != nil && e.Status == EntryQueued && e.LandAsLandedBase != "" {
			x.endAsLanded(e)
		}
		return x.decision()
	}
	landingUnchecked := *sc
	landingUnchecked.unchecked = 2
	landedOnRepeat := *sc
	landedOnRepeat.apply = func(s State, in Input, now time.Time) Decision {
		if r := s.reportByNumber(1); r != nil && r.Answer != nil && in == Input(asLanded) {
			return Decision{State: s, Reply: &Reply{Outcome: EntryLanded}}
		}
		return Apply(s, in, now)
	}
	releaseB := Release{Unit: "b"}
	holdB := func(w *world) { w.State.Entries[1].Held, w.Views[1].HoldYielded = true, true }
	heldAnswered := applied(sc, changed(onLandedBase, holdB), kindAnswer, asLanded).to
	heldWaiting := applied(sc, changed(onTrainBase, holdB), kindAnswer, asLanded).to
	releasedOnRepeat := *sc
	releasedOnRepeat.apply = func(s State, in Input, now time.Time) Decision {
		if e := s.latestEntry("b"); e != nil && !e.Held && in == Input(releaseB) {
			return Decision{State: s, Reply: &Reply{Outcome: EntryLanded}}
		}
		return Apply(s, in, now)
	}
	queuedB := changed(landedA, func(w *world) { w.State.Entries[1].Status, w.State.Entries[1].Build, w.Flights = EntryQueued, nil, nil })
	asLandedB := changed(queuedB, func(w *world) {
		w.State.Entries[1].Status, w.State.Entries[1].LandAsLandedBase = EntryLanded, "T0+a"
	})
	waivedLanding := changed(waived, func(w *world) { w.State.Segments[0].Landing = "ff/1" })
	heldWaived := changed(waivedLanding, func(w *world) { w.State.Entries[0].Held = true })
	pausedWaived := changed(waivedLanding, func(w *world) { w.State.Paused, w.State.PausedAt = true, epoch })
	refused := FastForwardDone{Key: "ff/1", Outcome: FastForwardProtected}
	waivedRefusedVoid := []Event{Voided{Unit: "a", Segment: 1, Reason: VoidWaivedLandingRefused, Next: NextRequeue}}
	voidedRefused := changed(voidedA, func(w *world) { w.State.Segments[0].VoidReason = VoidWaivedLandingRefused })
	t.Run("ended as landed", func(t *testing.T) {
		if err := sc.invariant(asLandedB); err != nil {
			t.Fatalf("an entry ended as landed on its base fails: %v", err)
		}
		wantProperty(t, sc.invariant(changed(asLandedB, func(w *world) { w.State.Entries[1].LandAsLandedBase = "" })), 1)
	})
	t.Run("transition properties", func(t *testing.T) {
		for _, c := range []struct {
			name     string
			property int // zero for a valid transition
			s        *scenario
			from     world
			t        transition[world, step]
		}{
			{"landing moves the recorded tip", 0, sc, valid, at(kindSuccess, ffDone, nil, landing, nil, landedA)},
			{"recorded tip moved without a landing", 1, sc, valid, at(kindSuccess, ffDone, nil, nil, nil, landedA)},
			{"target branch moved in a round", 1, sc, valid, at(kindRound, nil, nil, landing, nil, landedA)},
			{"external push moves the target branch", 0, sc, valid, at(kindExternalPush, nil, nil, nil, nil, pushedOn)},
			{
				"recorded tip moves to the tip an observation read", 0, sc, pushedOn,
				at(kindSuccess, read("T0+a+X"), nil, landing, nil, recordedX),
			},
			{
				"recorded tip moves to a tip no observation read", 1, sc, pushedOn,
				at(kindSuccess, read("T0+a"), nil, landing, nil, recordedX),
			},
			{
				"landing found on the branch while checking", 0, sc, pushedA,
				at(kindSuccess, read("T0+a"), nil, landing, nil, landedA),
			},
			{"landing found on the branch before its dependency", 0, sc, changed(pushedA, func(w *world) {
				w.State.Entries[0].Dependencies = []Dependency{{Unit: "c", Step: DependencyBoarded}}
			}), at(kindSuccess, read("T0+a"), nil, landing, nil, landedA)},
			{
				"held entry's segment voided by an external change", 0, sc, heldA,
				at(kindSuccess, read("T0+X"), nil, externalVoid, nil, heldA),
			},
			{
				"an observation settling an unknown landing voids its segment", 0, sc, unknownA,
				at(kindSuccess, read("T0+X"), nil, externalVoid, nil, voidedA),
			},
			{
				"a fast-forward result voids a segment whose landing is unknown", 8, sc, unknownA,
				at(kindSuccess, ffDone, nil, externalVoid, nil, voidedA),
			},
			{
				"landed while checking", 2, sc, changed(valid, func(w *world) { w.State.Segments[0].Status = SegmentChecking }),
				at(kindSuccess, ffDone, nil, landing, nil, landedA),
			},
			{"landed without its dependency", 3, sc, changed(valid, func(w *world) {
				w.State.Entries[0].Dependencies = []Dependency{{Unit: "c", Step: DependencyBoarded}}
			}), at(kindSuccess, ffDone, nil, landing, nil, landedA)},
			{"landed with its dependency landed elsewhere", 0, sc, changed(valid, func(w *world) {
				w.State.Entries[0].Dependencies = []Dependency{{Unit: "c", Step: DependencyLanded}}
				w.State.ForeignLanded = map[UnitRef]bool{"c": true}
			}), at(kindSuccess, ffDone, nil, landing, nil, landedA)},
			{"landing started for a held entry", 4, sc, heldA, at(kindRound, nil, nil, nil,
				[]Action{FastForward{keyed: keyed{"ff/1"}, Target: "main", From: "T0", To: "T0+a"}}, heldA)},
			{
				"a held entry's landing in progress goes on", 0, sc, changed(heldA, func(w *world) { w.State.Segments[0].Landing = "ff/1" }),
				at(kindSuccess, TipReadDone{Key: "tip/1", Tip: "T0"}, nil, nil,
					[]Action{FastForward{keyed: keyed{"ff/1"}, Target: "main", From: "T0", To: "T0+a"}}, heldA),
			},
			{"landing started for a regular segment while broken", 5, sc, brokenA, at(kindRound, nil, nil, nil, landA, brokenA)},
			{
				"a landing intent from before the breakage goes on", 0, sc,
				changed(brokenA, func(w *world) { w.State.Segments[0].Landing = "ff/1" }),
				at(kindSuccess, TipReadDone{Key: "tip/1", Tip: "T0"}, nil, nil, landA, brokenA),
			},
			{"check started for a regular segment while broken", 5, sc, brokenAwaiting, at(kindRound, nil, nil, nil, startA, brokenA)},
			{
				"check started for an urgent segment while broken", 0, sc,
				changed(brokenAwaiting, func(w *world) { w.State.Segments[0].Urgent = true }),
				at(kindRound, nil, nil, nil, startA, brokenA),
			},
			{"held entry's segment voided by an answer", 4, sc, heldA, at(kindAnswer, RebuildAnswer{Report: 1}, &Reply{},
				[]Event{Voided{Unit: "a", Segment: 1, Reason: VoidAnswer, Next: NextRequeue}}, nil, heldA)},
			{"landing started while paused", 4, sc, pausedA, at(kindRound, nil, nil, nil, landA, pausedA)},
			{
				"a landing intent from before the pause goes on", 0, sc,
				changed(pausedA, func(w *world) { w.State.Segments[0].Landing = "ff/1" }),
				at(kindSuccess, TipReadDone{Key: "tip/1", Tip: "T0"}, nil, nil, landA, pausedA),
			},
			{"check started while paused", 4, sc, pausedAwaiting, at(kindRound, nil, nil, nil, startA, pausedAwaiting)},
			{"script step started while paused", 4, sc, pausedA, at(kindRound, nil, nil, nil, replayB, pausedA)},
			{"segment voided by the deadline while paused", 4, sc, pausedA, at(kindTime, nil, nil, deadlineVoid, nil, pausedA)},
			{"segment voided by an external change while paused", 0, sc, pausedA, at(kindSuccess, read("T0+X"), nil, externalVoid, nil, pausedA)},
			{"the resume lifts the pause", 0, sc, pausedA, applied(sc, pausedA, kindResume, Resume{})},
			{"pause accepted", 0, sc, valid, applied(sc, valid, kindPause, Pause{})},
			{"pause rejected", 10, sc, valid, at(kindPause, Pause{}, &Reply{Err: ErrUnitNotSubmitted}, nil, nil, valid)},
			{"resume replied an outcome", 10, sc, pausedA, at(kindResume, Resume{}, &Reply{Outcome: EntryLanded}, nil, nil, valid)},
			{"repeated pause changes the state", 10, &everyHold, valid, applied(&everyHold, valid, kindPause, Pause{})},
			{
				"segment with a landing intent voided", 8, sc, changed(valid, func(w *world) { w.State.Segments[0].Landing = "ff/1" }),
				at(kindRound, nil, nil, nil, nil, changed(valid, func(w *world) { w.State.Segments[0].Status = SegmentVoided })),
			},
			{"hold accepted", 0, sc, valid, applied(sc, valid, kindHold, Hold{Unit: "a"})},
			{"hold rejected as landing in progress", 10, sc, valid, at(kindHold, Hold{Unit: "a"},
				&Reply{Err: ErrLandingInProgress}, nil, nil, valid)},
			{"rejected submit changed the state", 10, sc, valid, at(kindSubmit, Submit{Unit: "a", Approval: "ap-x"},
				&Reply{Err: ErrOtherUnfinishedEntry}, nil, nil, holdPending)},
			{"release accepted before the hold's yield", 10, sc, holdPending, at(kindRelease, Release{Unit: "b"},
				&Reply{}, nil, nil, valid)},
			{"repeated hold changes the state", 10, &everyHold, valid, applied(&everyHold, valid, kindHold, Hold{Unit: "b"})},
			{"held entry's segment voided by its update", 0, sc, heldA, at(kindUpdate,
				Update{Unit: "a", Priority: PriorityRegular, Dependencies: dependOnB}, &Reply{},
				[]Event{Voided{Unit: "a", Segment: 1, Reason: VoidDependencyUnmet, Next: NextRequeue}}, nil,
				changed(heldA, func(w *world) { w.State.Entries[0].Dependencies = dependOnB }))},
			{"held entry's segment voided for its dependencies in a round", 4, sc, heldA, at(kindRound, nil, nil,
				[]Event{Voided{Unit: "a", Segment: 1, Reason: VoidDependencyUnmet, Next: NextRequeue}}, nil, heldA)},
			{"a restore for a held entry", 0, sc, heldB, at(kindFailure, StepFailed{Key: "replay/2/2"}, nil, nil,
				[]Action{Restore{keyed: keyed{"restore/2/2"}, Location: location("b")}}, heldB)},
			{"a push for a held entry", 4, sc, heldB, at(kindSuccess, ReplayDone{Key: "replay/2/2"}, nil, nil,
				[]Action{Push{keyed: keyed{"push/2/2"}, Location: location("b")}}, heldB)},
			{"submit of a landed unit", 0, sc, landedA, applied(sc, landedA, kindSubmit, submitA)},
			{
				"submit of a landed unit creates an entry", 10, &landedSubmit, landedA,
				applied(&landedSubmit, landedA, kindSubmit, submitA),
			},
			{"repeated submit", 0, sc, valid, applied(sc, valid, kindSubmit, submitB)},
			{"repeated submit without its sequence number", 10, sc, valid, at(kindSubmit, submitB,
				&Reply{Unchanged: true}, nil, nil, valid)},
			{"hold replied unchanged", 10, sc, valid, at(kindHold, Hold{Unit: "a"}, &Reply{Unchanged: true},
				[]Event{Yielded{Unit: "a", Approval: "ap-a", Cause: YieldHold}}, nil, heldA)},
			{"alight of an alighted entry not replied unchanged", 10, sc, alightedB, at(kindAlight, Alight{Unit: "b"},
				&Reply{Outcome: EntryAlighted}, nil, nil, alightedB)},
			{"update accepted", 0, sc, valid, applied(sc, valid, kindUpdate, Update{Unit: "b", Priority: PriorityHigh})},
			{"update of a unit never submitted accepted", 10, sc, valid, at(kindUpdate, Update{Unit: "c"},
				&Reply{}, nil, nil, valid)},
			{"update not taking effect", 10, sc, valid, at(kindUpdate, Update{Unit: "b", Priority: PriorityHigh},
				&Reply{}, nil, nil, valid)},
			{"update of dependencies during a landing", 0, sc, landingA, applied(sc, landingA, kindUpdate,
				Update{Unit: "a", Priority: PriorityRegular, Dependencies: dependOnB})},
			{"update of priority rejected during a landing", 10, sc, landingA, at(kindUpdate,
				Update{Unit: "a", Priority: PriorityHigh}, &Reply{Err: ErrLandingInProgress}, nil, nil, landingA)},
			{"waived segment lands with its waiver", 0, sc, waived, at(kindSuccess, ffDone, nil, []Event{
				Landed{Unit: "a", Approval: "ap-a", Segment: 1, Base: "T0", Tip: "T0+a", Waiver: &Waiver{Reason: "flaky", By: "run-1", Report: 1}},
			}, nil, landedA)},
			{"waived segment lands without its waiver", 2, sc, waived, at(kindSuccess, ffDone, nil, landing, nil, landedA)},
			{"check retried for a held entry", 4, sc, heldRetry, at(kindRound, nil, nil, nil, retryAction, heldRetry)},
			{"check retried while paused", 4, sc, pausedRetry, at(kindRound, nil, nil, nil, retryAction, pausedRetry)},
			{"check retried for a regular segment while broken", 5, sc, brokenRetry, at(kindRound, nil, nil, nil, retryAction, brokenRetry)},
			{"a restore while paused", 0, sc, pausedB, at(kindFailure, StepFailed{Key: "replay/2/2"}, nil, nil,
				[]Action{Restore{keyed: keyed{"restore/2/2"}, Location: location("b")}}, pausedB)},
			{"waive accepted", 0, sc, awaiting, applied(sc, awaiting, kindAnswer, WaiveAnswer{Report: 1, Reason: "flaky", By: "run-1"})},
			{"waive without a reason accepted", 10, sc, awaiting, at(kindAnswer, WaiveAnswer{Report: 1}, &Reply{}, nil, nil, awaiting)},
			{"retry refused as not retryable", 10, sc, awaiting, at(kindAnswer, RetryAnswer{Report: 1},
				&Reply{Err: NotApplicableError{Reason: NotRetryable}}, nil, nil, awaiting)},
			{
				"retry after a void carried out as a rebuild", 0, sc, voidedAwaiting,
				applied(sc, voidedAwaiting, kindAnswer, RetryAnswer{Report: 1}),
			},
			{"retry after a void not said to be a rebuild", 10, sc, voidedAwaiting, at(kindAnswer, RetryAnswer{Report: 1},
				&Reply{}, nil, nil, awaiting)},
			{"checks start in the order of the claims", 0, sc, twoClaims, rounded(sc, twoClaims)},
			{"check started ahead of a waiting claim", 11, &overtaking, twoClaims, rounded(&overtaking, twoClaims)},
			{"content off the read tip reported gone", 0, sc, rolledBack, at(kindSuccess, page, nil, goneA("T0"), nil, rolledBack)},
			{"content on the read tip reported gone", 15, sc, rolledBack, at(kindSuccess, page, nil, goneA("T0+a"), nil, rolledBack)},
			{
				"content reported gone again", 15, sc, changed(rolledBack, func(w *world) { w.State.Entries[0].GoneReported = true }),
				at(kindSuccess, page, nil, goneA("T0"), nil, rolledBack),
			},
			{"content reported gone twice in one event", 15, sc, rolledBack, at(kindSuccess, page, nil, []Event{LandedContentGone{
				OldTip: "T0+a", NewTip: "T0", Units: []GoneUnit{goneUnitA, goneUnitA},
			}}, nil, rolledBack)},
			{"content of an entry not landed reported gone", 15, sc, valid, at(kindSuccess, page, nil, goneA("T0"), nil, valid)},
			{"an end-as-landed answer lands the entry on its base", 0, sc, onLandedBase, applied(sc, onLandedBase, kindAnswer, asLanded)},
			{
				"an end-as-landed answer repeated replies landed", 0, &landingUnchecked, onLandedBase,
				applied(&landingUnchecked, onLandedBase, kindAnswer, asLanded),
			},
			{
				"an end-as-landed answer waiting for its base repeated replies landed", 10, &landedOnRepeat, onTrainBase,
				applied(&landedOnRepeat, onTrainBase, kindAnswer, asLanded),
			},
			{
				"a release carrying out an end-as-landed answer recorded while held repeated replies landed", 0, sc,
				heldAnswered, applied(sc, heldAnswered, kindRelease, releaseB),
			},
			{
				"a release leaving an entry waiting for its base repeated replies landed", 10, &releasedOnRepeat,
				heldWaiting, applied(&releasedOnRepeat, heldWaiting, kindRelease, releaseB),
			},
			{"an entry ended as landed on a base off the target branch", 2, sc, offTipBase, applied(&endsAtOnce, offTipBase, kindAnswer, asLanded)},
			{"an entry waiting to find its base on the target branch", 0, sc, offTipBase, applied(sc, offTipBase, kindAnswer, asLanded)},
			{"an entry ended as landed without that answer", 2, sc, queuedB, at(kindRound, nil, nil, []Event{
				Landed{Unit: "b", Approval: "ap-b", Base: "T0+a", AsLanded: true},
			}, nil, asLandedB)},
			{"a waived segment voided when its landing is refused", 0, sc, waivedLanding, applied(sc, waivedLanding, kindFailure, refused)},
			{"a waived segment voided while its landing is unknown", 8, sc, waivedLanding, at(kindFailure,
				FastForwardDone{Key: "ff/1", Outcome: FastForwardUnknown}, nil, waivedRefusedVoid, nil, voidedRefused)},
			{"a segment not waived voided when its landing is refused", 8, sc, landingA, at(kindFailure, refused, nil,
				waivedRefusedVoid, nil, voidedRefused)},
			{
				"a held entry's waived segment voided when its landing is refused", 0, sc, heldWaived,
				applied(sc, heldWaived, kindFailure, refused),
			},
			{
				"a waived segment voided while paused when its landing is refused", 0, sc, pausedWaived,
				applied(sc, pausedWaived, kindFailure, refused),
			},
		} {
			t.Run(c.name, func(t *testing.T) {
				err := c.s.stepProperty(c.from, c.t)
				if c.property == 0 {
					if err != nil {
						t.Fatalf("valid transition fails: %v", err)
					}
					return
				}
				wantProperty(t, err, c.property)
			})
		}
	})

	t.Run("self-loops", func(t *testing.T) {
		pending := CheckConcluded{Key: "conclude/1", Conclusion: ConclusionPending}
		for _, c := range []struct {
			name     string
			property int // zero for a valid self-loop
			t        transition[world, step]
		}{
			{"a round that changes nothing emits nothing", 0, at(kindRound, nil, nil, nil, nil, valid)},
			{"a time advance that changes nothing", 0, at(kindTime, nil, nil, nil, nil, valid)},
			{"a round that changes nothing emits the fetch in flight again", 12, at(kindRound, nil, nil, nil, valid.Flights, valid)},
			{"a result that changes nothing emits an event", 12, at(kindSuccess, read("T0"), nil, landing, nil, valid)},
			{"a pending read that changes nothing emits an action", 12, at(kindPending, pending, nil, nil, startA, valid)},
			{"a failure that changes nothing emits an event", 12, at(kindFailure, ffDone, nil, externalVoid, nil, valid)},
			{"a hold that changes nothing emits an event", 0, at(kindHold, Hold{Unit: "a"}, &Reply{}, []Event{
				Yielded{Unit: "a", Approval: "ap-a", Cause: YieldHold},
			}, nil, valid)},
		} {
			t.Run(c.name, func(t *testing.T) {
				err := property12Loop(valid, c.t)
				if c.property == 0 {
					if err != nil {
						t.Fatalf("valid self-loop fails: %v", err)
					}
					return
				}
				wantProperty(t, err, c.property)
			})
		}
	})

	t.Run("reachability", func(t *testing.T) {
		empty := sc.initial()
		flipped := changed(empty, func(w *world) { w.State.Branch.WaiveRefused = true })
		queued := changed(empty, func(w *world) {
			w.State.Entries = []BoardingEntry{{Sequence: 1, Unit: "a", Priority: PriorityHigh, Status: EntryQueued}}
		})
		landed := changed(queued, func(w *world) {
			w.State.Entries[0].Status, w.State.Branch.RecordedTip, w.Tip = EntryLanded, "T0+a", "T0+a"
		})
		held := changed(queued, func(w *world) { w.State.Entries[0].Held = true })
		broken := changed(queued, func(w *world) { w.State.Branch.Broken = true })
		paused := changed(queued, func(w *world) { w.State.Paused, w.State.PausedAt = true, epoch })
		prio := &scenario{units: []scenarioUnit{{unit: "a", priority: PriorityHigh}}, params: quickParams()}
		updated := &scenario{units: []scenarioUnit{{unit: "a", priority: PriorityRegular}}, params: quickParams()}
		baseHeld := changed(empty, func(w *world) {
			w.State.Entries = []BoardingEntry{
				{Sequence: 1, Unit: "a", Priority: PriorityRegular, Status: EntryOnTrain, Held: true},
				{Sequence: 2, Unit: "b", Priority: PriorityHigh, Status: EntryQueued, LandAsLandedBase: "T0+a"},
			}
			w.State.Segments = []Segment{{ID: 1, Entry: 1, Position: 1, Base: "T0", Tip: "T0+a", Status: SegmentPassed}}
		})
		baseFree := changed(baseHeld, func(w *world) { w.State.Entries[0].Held = false })
		baseLanded := changed(baseFree, func(w *world) {
			w.State.Entries[0].Status, w.State.Entries[1].Status = EntryLanded, EntryLanded
			w.State.Segments[0].Status, w.State.Branch.RecordedTip, w.Tip = SegmentLanded, "T0+a", "T0+a"
		})
		inBase := &scenario{units: []scenarioUnit{regularUnit("a"), priorityUnit("b")}, params: quickParams()}
		onBase := changed(queued, func(w *world) {
			w.State.Entries[0].Status = EntryBuilding
			w.State.Entries[0].Build = &Build{Segment: 1, Base: "T0", Tip: "T0+a", Step: StepBaseCheck}
		})
		onTip := changed(onBase, func(w *world) { w.State.Entries[0].Build.Step = StepBasicCheck })
		containing := changed(onBase, func(w *world) {
			w.State.Entries[0].Build.Step, w.State.Entries[0].Build.ContainsKey = StepReplay, "contains/1/1"
		})
		for _, c := range []struct {
			name     string
			property int
			valid    bool
			check    func(*exploration[world, step]) error
			sys      *system[world, step]
		}{
			{"rounds go back and forth", 12, false, property12, worldGraph(sc, []world{empty, flipped},
				toyEdge{0, 1, kindRound}, toyEdge{1, 0, kindSuccess})},
			{"a round stays put", 12, true, property12, worldGraph(sc, []world{empty, flipped},
				toyEdge{0, 1, kindRound}, toyEdge{1, 1, kindRound}, toyEdge{1, 0, kindHold})},
			{"only a hold leads on", 13, false, property13, worldGraph(sc, []world{queued, landed}, toyEdge{0, 1, kindHold})},
			{"a release leads on", 13, true, property13, worldGraph(sc, []world{queued, landed}, toyEdge{0, 1, kindRelease})},
			{"only a pause leads on", 13, false, property13, worldGraph(sc, []world{queued, landed}, toyEdge{0, 1, kindPause})},
			{"a resume leads on", 13, true, property13, worldGraph(sc, []world{queued, landed}, toyEdge{0, 1, kindResume})},
			{"an untangling update leads on", 13, true, property13, worldGraph(sc, []world{queued, landed}, toyEdge{0, 1, kindUntangle})},
			{"only a priority flip leads on", 13, false, property13, worldGraph(sc, []world{queued, landed}, toyEdge{0, 1, kindUpdate})},
			{"a priority entry waits for a held segment in its base", 14, true, inBase.property14, worldGraph(inBase,
				[]world{baseHeld, baseLanded}, toyEdge{0, 1, kindRelease})},
			{
				"a priority entry waits for a release of a segment in its base not held", 14, false, inBase.property14,
				worldGraph(inBase, []world{baseFree, baseLanded}, toyEdge{0, 1, kindRelease}),
			},
			{"a priority entry waits while the project is paused", 14, true, prio.property14, worldGraph(prio,
				[]world{paused, landed}, toyEdge{0, 1, kindResume})},
			{"a priority entry waits for a release", 14, false, prio.property14, worldGraph(prio, []world{queued, landed},
				toyEdge{0, 1, kindRelease})},
			{"a held priority entry waits for a release", 14, true, prio.property14, worldGraph(prio, []world{held, landed},
				toyEdge{0, 1, kindRelease})},
			{"a priority entry waits while the target branch is broken", 14, true, prio.property14, worldGraph(prio,
				[]world{broken, landed}, toyEdge{0, 1, kindRelease})},
			{"a priority entry lands in rounds", 14, true, prio.property14, worldGraph(prio, []world{queued, landed},
				toyEdge{0, 1, kindRound})},
			{
				"a priority entry whose basic check failed on the tip waits for an answer", 14, true, prio.property14,
				worldGraph(prio, []world{onBase, landed}, toyEdge{0, 1, kindAnswer}),
			},
			{
				"a priority entry whose voided segments are looked for waits for an answer", 14, true, prio.property14,
				worldGraph(prio, []world{containing, landed}, toyEdge{0, 1, kindAnswer}),
			},
			{
				"a priority entry running its basic check waits for an answer", 14, false, prio.property14,
				worldGraph(prio, []world{onTip, landed}, toyEdge{0, 1, kindAnswer}),
			},
			{
				"an entry updated to priority waits for a release", 14, false, updated.property14,
				worldGraph(updated, []world{queued, landed}, toyEdge{0, 1, kindRelease}),
			},
		} {
			t.Run(c.name, func(t *testing.T) {
				g := mustExplore(t, c.sys)
				err := c.check(g)
				if c.valid {
					if err != nil {
						t.Fatalf("valid graph fails: %v", err)
					}
					return
				}
				wantProperty(t, err, c.property)
				var v *violation
				if !errors.As(err, &v) {
					t.Fatalf("no trace: %v", err)
				}
			})
		}
	})
}

// Faults seeded around Apply and Round for TestExplorerFindsSeededFaults.

// landHeld lets the head segment of a held entry land.
func landHeld(s State, now time.Time) Decision {
	h := s.headSegment()
	if h == nil || h.Status != SegmentPassed || h.Landing != "" {
		return Round(s, now)
	}
	e := s.entryBySequence(h.Entry)
	if e == nil || !e.Held {
		return Round(s, now)
	}
	t := s.Clone()
	t.entryBySequence(h.Entry).Held = false
	d := Round(t, now)
	de := d.State.entryBySequence(h.Entry)
	de.Held, de.BlockingSince = true, e.BlockingSince
	return d
}

// voidWithoutCascade leaves the segments behind a voided one on the train.
func voidWithoutCascade(s State, in Input, now time.Time) Decision {
	return unvoid(s, Apply(s, in, now), VoidCascaded, func(*Segment) bool { return true })
}

// unvoid puts back on the train the segments of s that decision d voided for reason and keep selects, with their
// entries' statuses, and drops their Voided events and cleanups.
func unvoid(s State, d Decision, reason VoidReason, keep func(*Segment) bool) Decision {
	for i := range d.State.Segments {
		g := &d.State.Segments[i]
		old := segmentByID(&s, g.ID)
		if g.Status != SegmentVoided || g.VoidReason != reason || old == nil || !onTrain(old.Status) || !keep(old) {
			continue
		}
		*g = old.clone()
		d.State.entryBySequence(g.Entry).Status = s.entryBySequence(g.Entry).Status
		d.Events = slices.DeleteFunc(d.Events, func(ev Event) bool {
			v, ok := ev.(Voided)
			return ok && v.Segment == g.ID
		})
		d.Actions = slices.DeleteFunc(d.Actions, func(a Action) bool {
			c, ok := a.(Cleanup)
			return ok && c.Branch == g.Branch
		})
	}
	return d
}

// urgentBesideRegular leaves on the train the regular segments an urgent segment's boarding voids.
func urgentBesideRegular(s State, now time.Time) Decision {
	return unvoid(s, Round(s, now), VoidDisplacedByUrgent, func(g *Segment) bool { return !g.Urgent })
}

// urgentAnywhere turns the regular segment of an urgent entry on the train into an urgent segment in place during a
// breakage wherever it is, not only at the head: the round runs with such an entry behind the head not urgent, and
// its segment is marked urgent after it.
func urgentAnywhere(s State, now time.Time) Decision {
	if !s.Branch.Broken || s.Paused {
		return Round(s, now)
	}
	t := s.Clone()
	var behind []SegmentID
	for n, i := range t.trainOrder() {
		g := &t.Segments[i]
		if e := t.entryBySequence(g.Entry); n > 0 && !g.Urgent && e != nil && e.Urgent && !e.Held &&
			e.Status != EntryAwaitingAnswer && g.Landing == "" {
			e.Urgent = false
			behind = append(behind, g.ID)
		}
	}
	d := Round(t, now)
	for _, id := range behind {
		g := segmentByID(&d.State, id)
		d.State.entryBySequence(g.Entry).Urgent = true
		g.Urgent = onTrain(g.Status)
	}
	return d
}

// buildBesideAlighted starts a build while an alighted entry's script step still runs.
func buildBesideAlighted(s State, now time.Time) Decision {
	for i := range s.Entries {
		if s.Entries[i].Status != EntryAlighted || s.Entries[i].Build == nil {
			continue
		}
		t := s.Clone()
		t.Entries[i].Build = nil
		d := Round(t, now)
		d.State.Entries[i].Build = clonePtr(s.Entries[i].Build, identity[Build])
		return d
	}
	return Round(s, now)
}

// yieldEarly appends the alight's yield while the script step still runs.
func yieldEarly(s State, in Input, now time.Time) Decision {
	d := Apply(s, in, now)
	al, ok := in.(Alight)
	if before := s.latestEntry(al.Unit); !ok || before == nil || !before.unfinished() {
		return d
	}
	if e := d.State.latestEntry(al.Unit); e.Build != nil && e.Build.StepKey != "" && !yieldedIn(d.Events, YieldAlight) {
		d.Events = append(d.Events, Yielded{Unit: e.Unit, Approval: e.Approval, Cause: YieldAlight})
	}
	return d
}

// releaseEarly accepts a release before the hold's yield.
func releaseEarly(s State, in Input, now time.Time) Decision {
	if r, ok := in.(Release); ok {
		if e := s.latestEntry(r.Unit); e != nil && e.HoldYieldPending {
			t := s.Clone()
			t.latestEntry(r.Unit).HoldYieldPending = false
			return Apply(t, in, now)
		}
	}
	return Apply(s, in, now)
}

// noRebuild keeps an answered entry that is not held waiting instead of queueing it.
func noRebuild(s State, in Input, now time.Time) Decision {
	d := Apply(s, in, now)
	var n ReportNumber
	switch in := in.(type) {
	case FixAnswer:
		n = in.Report
	case RebuildAnswer:
		n = in.Report
	default:
		return d
	}
	if r := d.State.reportByNumber(n); r != nil {
		if e := d.State.entryBySequence(r.Entry); e != nil && e.Status == EntryQueued && !e.Held {
			e.Status = EntryAwaitingAnswer
		}
	}
	return d
}

// noYield hides the priority of the entries that are not held while any entry is held, so no held entry yields.
func noYield(s State, now time.Time) Decision {
	if !slices.ContainsFunc(s.Entries, func(e BoardingEntry) bool { return e.Held }) {
		return Round(s, now)
	}
	t := s.Clone()
	var hidden []SequenceNumber
	for i := range t.Entries {
		if e := &t.Entries[i]; e.Priority == PriorityHigh && !e.Held {
			e.Priority = PriorityRegular
			hidden = append(hidden, e.Sequence)
		}
	}
	d := Round(t, now)
	for _, seq := range hidden {
		d.State.entryBySequence(seq).Priority = PriorityHigh
	}
	return d
}

// redoHeldPush emits a failed push again at once, also for a held entry, and appends no yield.
func redoHeldPush(s State, in Input, now time.Time) Decision {
	f, ok := in.(StepFailed)
	e := s.entryByStepKey(f.Key)
	if !ok || e == nil || f.Key != stepKey(StepPush, e, e.Build) {
		return Apply(s, in, now)
	}
	d := Apply(s, in, now)
	n := d.State.entryBySequence(e.Sequence)
	n.Build.StepKey, n.Build.Redo, n.HoldYieldPending = f.Key, false, e.HoldYieldPending
	d.Events = slices.DeleteFunc(d.Events, func(ev Event) bool {
		_, y := ev.(Yielded)
		return y
	})
	d.Actions = append(d.Actions, Push{
		keyed: keyed{f.Key}, Location: e.Location, Tip: e.Build.Tip, Branch: segmentBranch(e.Build.Segment),
	})
	return d
}

// yieldBeforeRestore appends the alight's yield when the lost step ends, while the restore of the location runs.
func yieldBeforeRestore(s State, in Input, now time.Time) Decision {
	d := Apply(s, in, now)
	f, ok := in.(StepFailed)
	e := s.entryByStepKey(f.Key)
	if !ok || e == nil || e.Status != EntryAlighted {
		return d
	}
	if n := d.State.entryBySequence(e.Sequence); n.Build != nil && n.Build.StepKey != "" && !yieldedIn(d.Events, YieldAlight) {
		d.Events = append(d.Events, Yielded{Unit: e.Unit, Approval: e.Approval, Cause: YieldAlight})
	}
	return d
}

// submitLanded creates a boarding entry for a submit of a unit whose latest entry landed.
func submitLanded(s State, in Input, now time.Time) Decision {
	sub, ok := in.(Submit)
	e := s.latestEntry(sub.Unit)
	if !ok || e == nil || e.Status != EntryLanded {
		return Apply(s, in, now)
	}
	t := s.Clone()
	t.entryBySequence(e.Sequence).Status = EntryAlighted
	d := Apply(t, in, now)
	d.State.entryBySequence(e.Sequence).Status = EntryLanded
	return d
}

// updateWithoutVoid takes an update's values without voiding the segment whose dependencies it leaves unmet.
func updateWithoutVoid(s State, in Input, now time.Time) Decision {
	d := Apply(s, in, now)
	up, ok := in.(Update)
	if !ok || !slices.ContainsFunc(d.Events, func(ev Event) bool {
		v, ok := ev.(Voided)
		return ok && v.Reason == VoidDependencyUnmet
	}) {
		return d
	}
	t := s.Clone()
	e := t.latestEntry(up.Unit)
	e.Urgent, e.Priority, e.Dependencies = up.Urgent, up.Priority, slices.Clone(up.Dependencies)
	return Decision{State: t, Reply: &Reply{}}
}

// overtake starts the last claim first: it runs the round with the segment of the last claim urgent.
func overtake(s State, now time.Time) Decision {
	claims := CapacityClaims(s)
	if len(claims) < 2 {
		return Round(s, now)
	}
	t := s.Clone()
	last := claims[len(claims)-1].Segment
	t.segmentByID(last).Urgent = true
	d := Round(t, now)
	d.State.segmentByID(last).Urgent = false
	return d
}

// reportAgain gives a boarding entry that awaits an answer a second report when the failure deadline voids its
// segment.
func reportAgain(s State, now time.Time) Decision {
	d := Round(s, now)
	for _, ev := range d.Events {
		if v, ok := ev.(Voided); ok && v.Reason == VoidDeadline {
			x := &decider{state: d.State, now: now, events: d.Events, actions: d.Actions}
			e := x.state.latestEntry(v.Unit)
			x.issueReport(e, ReasonCheckFailedUnclear, Evidence{Basis: "voided by the deadline"})
			return x.decision()
		}
	}
	return d
}

// retryAgain leaves a segment failed with its retry due again once the retry is done, the retry not counted.
func retryAgain(s State, in Input, now time.Time) Decision {
	d := Apply(s, in, now)
	r, ok := in.(CheckRetried)
	if !ok {
		return d
	}
	for i := range s.Segments {
		if old := &s.Segments[i]; old.CheckKey == r.Key && old.Status == SegmentFailed {
			g := d.State.segmentByID(old.ID)
			g.Status, g.RetryDue, g.Retries = SegmentFailed, true, old.Retries-1
		}
	}
	return d
}

// flipFlop flips a field no rule reads in every round.
func flipFlop(s State, now time.Time) Decision {
	d := Round(s, now)
	d.State.Branch.WaiveRefused = !s.Branch.WaiveRefused
	return d
}

// retryTipAgain emits the retry of the recorded tip's checks again, while that retry is in flight (its conclusion
// not yet read), in every round that changes nothing.
func retryTipAgain(s State, now time.Time) Decision {
	d := Round(s, now)
	b := &s.Branch
	if b.TipRetries == 0 || b.Broken || len(d.Events)+len(d.Actions) > 0 || !reflect.DeepEqual(d.State, s) {
		return d
	}
	d.Actions = append(d.Actions, RetryTipCheck{
		keyed: keyed{ActionKey(fmt.Sprintf("retry-tip/%s/%d", b.RecordedTip, b.TipRetries))}, Target: b.Name, Tip: b.RecordedTip,
	})
	return d
}

// seededFault is a fault seeded around Apply or Round, the property it breaks and the scenario it shows in.
type seededFault struct {
	name     string
	property int
	sc       scenario
}

// findSeededFaults checks that the explorer finds each fault, with a trace, as a violation of the property it
// breaks, and finds nothing in the same scenario without the fault, within the scenario's ceiling or else 100,000
// states. A scenario of the quick tier is explored without the fault by TestExploreQuick.
func findSeededFaults(t *testing.T, faults []seededFault) {
	for _, f := range faults {
		t.Run(f.name, func(t *testing.T) {
			t.Parallel()
			f.sc.params = quickParams()
			if f.sc.ceiling == 0 {
				f.sc.ceiling = 100_000
			}
			clean := f.sc
			clean.apply, clean.round = nil, nil
			quick := slices.ContainsFunc(quickScenarios(), func(q namedScenario) bool {
				return q.budget == clean.budget && reflect.DeepEqual(q.units, clean.units)
			})
			if !quick {
				if _, err := clean.check(nil); err != nil {
					t.Fatalf("without the fault: %v", err)
				}
			}
			_, err := f.sc.check(nil)
			var v *violation
			if !errors.As(err, &v) || len(v.trace) == 0 {
				t.Fatalf("want a violation with a trace, got %v", err)
			}
			wantProperty(t, err, f.property)
			t.Logf("found with a %d-step trace: %v", len(v.trace), v.err)
		})
	}
}

// TestExplorerFindsSeededFaults runs findSeededFaults on the faults of the gate.
func TestExplorerFindsSeededFaults(t *testing.T) {
	a, b := scenarioUnit{unit: "a", priority: PriorityRegular}, scenarioUnit{unit: "b", priority: PriorityRegular}
	pb := scenarioUnit{unit: "b", priority: PriorityHigh}
	findSeededFaults(t, []seededFault{
		{"landing a held entry's segment", 4, scenario{units: []scenarioUnit{a}, budget: budget{budgetHold: 1}, round: landHeld}},
		{"a void without cascade", 1, scenario{units: []scenarioUnit{a, b}, budget: budget{budgetAlight: 1}, apply: voidWithoutCascade}},
		{"a build while an alighted entry's step runs", 6, scenario{
			units: []scenarioUnit{a, b}, budget: budget{budgetAlight: 1},
			round: buildBesideAlighted,
		}},
		{"the alight's yield before the step ends", 9, scenario{
			units: []scenarioUnit{a}, budget: budget{budgetAlight: 1},
			apply: yieldEarly,
		}},
		{"a release before the hold's yield", 10, scenario{units: []scenarioUnit{a}, budget: budget{budgetHold: 1}, apply: releaseEarly}},
		{"no rebuild after an answer", 13, scenario{units: []scenarioUnit{a}, budget: budget{budgetCheckFailure: 1}, apply: noRebuild}},
		{"no yield to priority", 14, scenario{units: []scenarioUnit{a, pb}, budget: budget{budgetHold: 1}, round: noYield}},
		{"a round that flips a field", 12, scenario{units: []scenarioUnit{a}, round: flipFlop}},
		{"a round that changes nothing emitting the tip's retry in flight again", 12, scenario{
			units: []scenarioUnit{a}, budget: budget{budgetTipInfra: 1}, round: retryTipAgain, ceiling: 2000,
		}},
		{"a failed push redone while held", 4, scenario{
			units: []scenarioUnit{a}, budget: budget{budgetHold: 1, budgetRemoteFailure: 1}, apply: redoHeldPush,
		}},
		{"the alight's yield before the restore ends", 9, scenario{
			units: []scenarioUnit{a}, budget: budget{budgetAlight: 1, budgetLocalLoss: 1}, apply: yieldBeforeRestore,
		}},
		{"a landed unit's submit creating an entry", 10, scenario{
			units: []scenarioUnit{a}, budget: budget{budgetResubmit: 1}, apply: submitLanded,
		}},
		{"a landed unit's submit creating an entry, replies unchecked", 1, scenario{
			units: []scenarioUnit{a}, budget: budget{budgetResubmit: 1}, apply: submitLanded, unchecked: 10,
		}},
		{"an update leaving an unmet dependency's segment on the train", 3, scenario{
			units:  []scenarioUnit{a, regularUnit("b", Dependency{Unit: "a", Step: DependencyBoarded})},
			budget: budget{budgetUpdate: 2}, apply: updateWithoutVoid,
		}},
		{"a check started ahead of a waiting claim", 11, scenario{
			units:    []scenarioUnit{a, priorityUnit("b", Dependency{Unit: "a", Step: DependencyBoarded})},
			capacity: &platformCapacity{total: 1, usage: 1}, budget: budget{budgetInfrastructure: 1}, round: overtake,
		}},
		{"a second report to an entry awaiting an answer", 7, scenario{
			units: []scenarioUnit{a}, budget: budget{budgetCheckFailure: 1},
			round: reportAgain,
		}},
		{"a retry loop past the limit", 12, scenario{units: []scenarioUnit{a}, budget: budget{budgetInfrastructure: 1}, apply: retryAgain}},
		{"an urgent boarding that leaves a regular segment on the train", 1, scenario{
			units: []scenarioUnit{a, urgentUnit("b", PriorityHigh)}, budget: budget{budgetBreakage: 1}, round: urgentBesideRegular,
		}},
		{"two urgent segments on the train", 6, scenario{
			units:  []scenarioUnit{urgentUnit("a", PriorityRegular), urgentUnit("b", PriorityRegular)},
			budget: budget{budgetBreakage: 1}, round: urgentAnywhere,
		}},
	})
}
