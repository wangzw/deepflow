package core

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Edge kinds of the core's exploration.
const (
	kindSubmit edgeKind = iota
	// kindSubmitDependency submits a unit that an unfinished boarding entry depends on and that has none itself.
	kindSubmitDependency
	kindHold
	kindRelease
	kindAlight
	kindAlightHeld
	// kindUpdate flips a unit's priority.
	kindUpdate
	// kindUntangle updates a unit's dependencies or urgent flag, the updates that can untangle an urgent entry from a
	// regular one it depends on.
	kindUntangle
	kindAnswer
	kindSuccess
	kindFailure
	kindRound
	kindTime
	// kindPending is a conclusion read that finds the check still running.
	kindPending
	// kindExternalPush pushes a commit of no scenario unit onto the target branch.
	kindExternalPush
	// kindTipPush pushes a segment's tip onto the target branch.
	kindTipPush
	// kindBranchDeleted deletes the branch of a segment on the train.
	kindBranchDeleted
	// kindRollback forces the target branch back to an earlier commit of its history.
	kindRollback
	// kindTargetDeleted deletes the target branch.
	kindTargetDeleted
	// kindTargetRecreated creates the deleted target branch again at a commit of its former history; the caller
	// does it.
	kindTargetRecreated
	kindPause
	kindResume
)

var kindNames = [...]string{
	kindSubmit: "submit", kindSubmitDependency: "submit dependency", kindHold: "hold", kindRelease: "release",
	kindAlight: "alight", kindAlightHeld: "alight held", kindUpdate: "update", kindUntangle: "untangling update",
	kindAnswer:  "answer",
	kindSuccess: "result", kindFailure: "failure", kindRound: "round", kindTime: "time", kindPending: "pending",
	kindExternalPush: "external push", kindTipPush: "segment tip push", kindBranchDeleted: "branch deleted",
	kindRollback: "rollback", kindTargetDeleted: "target deleted", kindTargetRecreated: "target recreated",
	kindPause: "pause", kindResume: "resume",
}

// budgetClass is a class of events a scenario limits.
type budgetClass int

const (
	budgetResubmit budgetClass = iota
	budgetHold
	budgetAlight
	budgetConflict
	budgetCheckFailure
	budgetUnknownLanding
	// budgetUpdate counts the updates that change a boarding entry.
	budgetUpdate
	// budgetRemoteFailure counts fetches and pushes that end without a result.
	budgetRemoteFailure
	// budgetLocalLoss counts replays, basic checks and restores that end without a result or fail to restore, and
	// basic checks that leave the build location mid-way.
	budgetLocalLoss
	// budgetNeverStarted counts local steps that end without having started.
	budgetNeverStarted
	budgetBasicCheckFailure
	budgetNoChange
	budgetMountRefused
	budgetCredentialsMissing
	// budgetInfrastructure limits the check failures of no test or code: a failed item cancelled, timed out or not
	// started, and the check request closed outside the train.
	budgetInfrastructure
	// budgetPending limits the conclusion reads that find the check still running.
	budgetPending
	budgetExternalPush
	budgetTipPush
	budgetBranchDeleted
	budgetRollback
	budgetTargetDeleted
	// budgetBreakage limits the failures of the recorded tip's checks in the tests or code.
	budgetBreakage
	// budgetTipInfra limits the failures of the recorded tip's checks in the infrastructure alone.
	budgetTipInfra
	// budgetLandingRefused limits the fast-forwards the protection rules refuse.
	budgetLandingRefused
	budgetPause
	budgetClasses
	noBudget budgetClass = -1
)

// foreignUnit names the content of a commit an external push adds: it belongs to no scenario unit.
const foreignUnit = "X"

// budget is how many events of each class remain.
type budget [budgetClasses]int

// scenario is one exploration of the core: the units the caller submits, the event budgets, the train params and
// the state ceiling. capacity, when set, is the platform's check capacity; otherwise the platform gives none.
// allAnswers offers all six answers to each open report instead of fix and rebuild; waives offers a waive with a
// reason and who waived besides them, and landAsLanded land as landed to a report that the content is on the base.
// urgentUpdates adds updates of the urgent flag to those of a scenario with an update budget. pollStep adds a time
// advance past the poll interval alone. failBehind gives a check request only the failures row 3 of the table of
// "合并段失败" needs: in the infrastructure alone, each retryable, and in the tests or code only behind a segment
// that failed the same check. apply and round are the entry points explored, so a test can wrap them;
// nil means Apply and Round. unchecked is a property the search leaves unchecked, so a seeded fault can show that
// another one finds it; zero checks every property.
type scenario struct {
	units         []scenarioUnit
	budget        budget
	params        TrainParams
	capacity      *platformCapacity
	allAnswers    bool
	waives        bool
	landAsLanded  bool
	urgentUpdates bool
	pollStep      bool
	failBehind    bool
	ceiling       int
	apply         func(State, Input, time.Time) Decision
	round         func(State, time.Time) Decision
	unchecked     int
}

// platformCapacity is how many checks the platform runs at once, and how many checks each check request runs.
type platformCapacity struct {
	total, usage int
}

// scenarioUnit is a unit the caller submits. usage, when set, is how many checks each check request of the unit
// runs on a platform that gives a capacity; otherwise the platform's usage.
type scenarioUnit struct {
	unit     UnitRef
	priority Priority
	urgent   bool
	deps     []Dependency
	usage    int
}

// world is a configuration of the exploration: the core state and its environment. A commit is named by the
// units it holds on top of T0, in order, so its name is its content; "a!" is unit a with its fix.
type world struct {
	State State
	// Now is the logical clock.
	Now time.Time
	// Tip is the tip of the target branch on the platform; while the branch is deleted, the tip it had.
	Tip CommitRef
	// Deleted tells that the target branch is deleted on the platform.
	Deleted bool
	// Pushed are the segment branches on the platform, in push order.
	Pushed []pushedBranch
	// Flights are the actions emitted and not answered, in emission order.
	Flights []Action
	// Open are the reports the caller has read in the events and not answered.
	Open []ReportNumber
	// Views holds what the caller has read in the events about each scenario unit.
	Views []unitView
	// Budget is what remains of the scenario's budget.
	Budget budget
}

type pushedBranch struct {
	Branch BranchRef
	Tip    CommitRef
}

// unitView tells whether the caller has read that the train yielded the unit's build location after the current
// hold and after the last alight, and who holds the location by what the caller has read.
type unitView struct {
	HoldYielded   bool
	AlightYielded bool
	// TrainOwns tells that the location is the train's by the replies and events of "构建位置的归属"; the caller's
	// otherwise.
	TrainOwns bool
}

// step labels a transition of the exploration: the input (none for a round, a time advance or a change on the
// platform) and the decision; detail describes a change on the platform.
type step struct {
	kind    edgeKind
	input   Input
	reply   *Reply
	events  []Event
	actions []Action
	detail  string
}

func (s step) String() string {
	var b strings.Builder
	b.WriteString(kindNames[s.kind])
	if s.detail != "" {
		b.WriteString(" " + s.detail)
	}
	if s.input != nil {
		fmt.Fprintf(&b, " %T%+v", s.input, s.input)
	}
	if s.reply != nil {
		switch {
		case s.reply.Err != nil:
			fmt.Fprintf(&b, " -> rejected: %v", s.reply.Err)
		case s.reply.Outcome != "":
			fmt.Fprintf(&b, " -> ok, outcome %s", s.reply.Outcome)
		default:
			b.WriteString(" -> ok")
		}
	}
	for _, ev := range s.events {
		fmt.Fprintf(&b, "\n        event %T%+v", ev, ev)
	}
	for _, a := range s.actions {
		fmt.Fprintf(&b, "\n        action %T%+v", a, a)
	}
	return b.String()
}

func (sc *scenario) system() *system[world, step] {
	return &system[world, step]{initial: sc.initial(), next: sc.next, key: sc.key, ceiling: sc.ceiling}
}

func (sc *scenario) initial() world {
	w := world{
		State: State{
			Branch: TargetBranch{Name: "main", RecordedTip: "T0"}, Params: sc.params, NextSequence: 1, NextSegment: 1,
		},
		Now:    epoch,
		Tip:    "T0",
		Views:  make([]unitView, len(sc.units)),
		Budget: sc.budget,
	}
	sc.setCapacity(&w)
	return w
}

// setCapacity sets the check capacity the target branch may use in its next round, as the runtime would: the usage
// of the claims AllocateCapacity starts within what the running checks leave of the platform's capacity. A check
// runs from its start until its conclusion is taken over, and a retry from its start until it is done.
func (sc *scenario) setCapacity(w *world) {
	if sc.capacity == nil {
		return
	}
	s := &w.State
	running, used := 0, 0
	for i := range s.Segments {
		g := &s.Segments[i]
		if g.Status == SegmentChecking || g.Status == SegmentFailed && strings.HasPrefix(string(g.CheckKey), "retry/") {
			running++
			used += sc.usage(s, g)
		}
	}
	claims := CapacityClaims(*s)
	grant := 0
	for i, start := range AllocateCapacity(claims, sc.capacity.total-used, running > 0) {
		if start {
			grant += claims[i].Usage
		}
	}
	s.Capacity = CapacityGrant{Provided: true, Grant: grant}
}

// usage is how many checks a check request of segment g runs on a platform that gives a capacity: the usage of its
// unit, or the platform's.
func (sc *scenario) usage(s *State, g *Segment) int {
	if e := s.entryBySequence(g.Entry); e != nil {
		if i := sc.unitIndex(e.Unit); i >= 0 && sc.units[i].usage > 0 {
			return sc.units[i].usage
		}
	}
	return sc.capacity.usage
}

// requestChecks are the checks the check request whose conclusion a reads runs: one, or as many as the usage of its
// segment on a platform that gives a capacity.
func (sc *scenario) requestChecks(w *world, a ReadConclusion) []Check {
	n := 1
	if sc.capacity != nil {
		n = sc.capacity.usage
		if g := w.State.segmentByKey(a.Key(), func(g *Segment) ActionKey { return g.CheckKey }); g != nil {
			n = sc.usage(&w.State, g)
		}
	}
	if n <= 1 {
		return []Check{{Ref: "ci"}}
	}
	checks := make([]Check, n)
	for i := range checks {
		checks[i] = Check{Ref: CheckRef(fmt.Sprintf("ci-%d", i))}
	}
	return checks
}

// pollDetail describes the time advance of a scenario with pollStep.
const pollDetail = "past the poll interval alone"

// tick is how far a time advance moves the clock: past every timeout of the params.
func (sc *scenario) tick() time.Duration {
	p := sc.params
	return max(p.FailureDeadline, p.StepTimeout, p.PollInterval) + time.Second
}

func (sc *scenario) applyIn(s State, in Input, now time.Time) Decision {
	if sc.apply != nil {
		return sc.apply(s, in, now)
	}
	return Apply(s, in, now)
}

func (sc *scenario) roundIn(s State, now time.Time) Decision {
	if sc.round != nil {
		return sc.round(s, now)
	}
	return Round(s, now)
}

func (sc *scenario) unitIndex(u UnitRef) int {
	return slices.IndexFunc(sc.units, func(x scenarioUnit) bool { return x.unit == u })
}

// location is the build location the caller gives with each submit of unit u.
func location(u UnitRef) BuildLocationRef { return BuildLocationRef("loc-" + u) }

// next emits, in this order: the caller's operations on each unit, the pause and the resume of the project, the
// answers to each open report, the results of each action in flight, a round, a time advance, with pollStep a time
// advance past the poll interval alone, and the changes others make on the platform.
func (sc *scenario) next(w world, emit func(transition[world, step])) error {
	for i := range sc.units {
		sc.operate(w, i, emit)
	}
	sc.pauseOrResume(w, emit)
	for _, n := range w.Open {
		if err := sc.answer(w, n, emit); err != nil {
			return err
		}
	}
	for i, a := range w.Flights {
		if err := sc.results(w, i, a, emit); err != nil {
			return err
		}
	}
	d := sc.roundIn(w.State, w.Now)
	emit(transition[world, step]{
		kind: kindRound, label: step{kind: kindRound, events: d.Events, actions: d.Actions}, to: sc.absorb(w, nil, d, -1, nil),
	})
	later := w
	later.Now = w.Now.Add(sc.tick())
	emit(transition[world, step]{kind: kindTime, label: step{kind: kindTime}, to: later})
	if sc.pollStep {
		p := &sc.params
		poll := p.PollInterval + time.Second
		if poll >= min(p.FailureDeadline, p.StepTimeout) {
			return fmt.Errorf("a time advance of %v past the poll interval reaches another timeout", poll)
		}
		sooner := w
		sooner.Now = w.Now.Add(poll)
		emit(transition[world, step]{kind: kindTime, label: step{kind: kindTime, detail: pollDetail}, to: sooner})
	}
	sc.external(w, emit)
	return nil
}

// decided labels the transition of decision d on input in.
func decided(kind edgeKind, in Input, d Decision) step {
	return step{kind: kind, input: in, reply: d.Reply, events: d.Events, actions: d.Actions}
}

// external emits the changes others make on the platform, each within the budget of its class: a commit of no
// scenario unit pushed onto the target branch; the tip of a segment the key holds, on the train or voided, pushed
// onto it when the tip extends it; the branch of a segment on the train deleted; the target branch forced back to
// an earlier commit of its history; the target branch deleted. The caller creates a deleted target branch again at
// any commit of its former history, without a budget. Nothing is pushed onto a deleted target branch.
func (sc *scenario) external(w world, emit func(transition[world, step])) {
	change := func(kind edgeKind, c budgetClass, detail string, effect func(*world)) {
		if c != noBudget && w.Budget[c] == 0 {
			return
		}
		n := w
		if c != noBudget {
			n.Budget[c]--
		}
		effect(&n)
		emit(transition[world, step]{kind: kind, label: step{kind: kind, detail: detail}, to: n})
	}
	if w.Deleted {
		for _, c := range history(w.Tip) {
			change(kindTargetRecreated, noBudget, "at "+string(c), func(n *world) { n.Tip, n.Deleted = c, false })
		}
	}
	if w.Deleted || w.Budget[budgetExternalPush]+w.Budget[budgetTipPush]+w.Budget[budgetBranchDeleted]+
		w.Budget[budgetRollback]+w.Budget[budgetTargetDeleted] == 0 {
		return
	}
	for _, c := range history(w.Tip) {
		if c != w.Tip {
			change(kindRollback, budgetRollback, "to "+string(c), func(n *world) { n.Tip = c })
		}
	}
	change(kindTargetDeleted, budgetTargetDeleted, "", func(n *world) { n.Deleted = true })
	pushed := w.Tip + "+" + foreignUnit
	change(kindExternalPush, budgetExternalPush, "to "+string(pushed), func(n *world) { n.Tip = pushed })
	var tips []CommitRef
	for i := range w.State.Segments {
		g := &w.State.Segments[i]
		if (onTrain(g.Status) || isVoidedOfUnfinished(&w.State, g)) && extends(g.Tip, w.Tip) && !slices.Contains(tips, g.Tip) {
			tips = append(tips, g.Tip)
		}
	}
	for _, tip := range tips {
		change(kindTipPush, budgetTipPush, "to "+string(tip), func(n *world) { n.Tip = tip })
	}
	for _, i := range w.State.trainOrder() {
		branch := w.State.Segments[i].Branch
		if !slices.ContainsFunc(w.Pushed, func(p pushedBranch) bool { return p.Branch == branch }) {
			continue
		}
		change(kindBranchDeleted, budgetBranchDeleted, string(branch), func(n *world) {
			n.Pushed = slices.DeleteFunc(slices.Clone(n.Pushed), func(p pushedBranch) bool { return p.Branch == branch })
		})
	}
}

// isVoidedOfUnfinished tells whether g is a voided segment of an unfinished boarding entry.
func isVoidedOfUnfinished(s *State, g *Segment) bool {
	e := s.entryBySequence(g.Entry)
	return g.Status == SegmentVoided && e != nil && e.unfinished()
}

// onBranch tells whether commit c is on a branch whose tip is tip: a commit is named by its content, so c is on
// it when it is tip or a commit tip was made on.
func onBranch(c, tip CommitRef) bool {
	return c == tip || strings.HasPrefix(string(tip), string(c)+"+")
}

// extends tells whether commit c was made on tip.
func extends(c, tip CommitRef) bool { return strings.HasPrefix(string(c), string(tip)+"+") }

// history returns the commits of a branch whose tip is tip, oldest first, tip included.
func history(tip CommitRef) []CommitRef {
	var h []CommitRef
	for i, r := range string(tip) {
		if r == '+' {
			h = append(h, tip[:i])
		}
	}
	return append(h, tip)
}

// landedTip returns what a landed boarding entry's content is checked by after a rollback: its landed segment's
// tip, or the base it ended as landed on; fromTrain tells that the segment was on the train when it landed, that is,
// it was never voided.
func landedTip(s *State, e *BoardingEntry) (tip CommitRef, fromTrain, asLanded bool) {
	for i := range s.Segments {
		if g := &s.Segments[i]; g.Entry == e.Sequence && g.Status == SegmentLanded {
			return g.Tip, g.StatusTimes[SegmentVoided].IsZero(), false
		}
	}
	return e.LandAsLandedBase, false, true
}

// landedPage is the page the platform gives to read a: the landed entries of the newest update below a.Below that
// has any, the higher sequence number first.
func landedPage(w world, a CheckLandedPage) LandedPageChecked {
	s := &w.State
	top, found := TipUpdate(0), false
	for i := range s.Entries {
		if e := &s.Entries[i]; e.Status == EntryLanded && e.LandedAt < a.Below {
			top, found = max(top, e.LandedAt), true
		}
	}
	in := LandedPageChecked{Key: a.Key()}
	for i := len(s.Entries) - 1; i >= 0 && found; i-- {
		e := &s.Entries[i]
		if e.Status != EntryLanded || e.LandedAt != top {
			continue
		}
		tip, fromTrain, asLanded := landedTip(s, e)
		in.Entries = append(in.Entries, LandedCheck{
			GoneUnit: GoneUnit{Entry: e.Sequence, Unit: e.Unit, Approval: e.Approval, LandedTip: tip, AsLanded: asLanded},
			Update:   top, FromTrain: fromTrain, Reported: e.GoneReported, On: onBranch(tip, a.Tip),
		})
	}
	return in
}

// observed is the result the platform of w gives to observation a; a deleted target branch is missing. It answers
// for the candidates and segment branches the state asks for now, not for those a carries: a result that missed
// one would be dropped and the observation issued again, which is the same as the result arriving later.
func observed(w world, a ReadTip) TipReadDone {
	if w.Deleted {
		return TipReadDone{Key: a.Key()}
	}
	ask := w.State.observation()
	in := TipReadDone{Key: a.Key(), Tip: w.Tip, Exists: true}
	for _, c := range ask.Candidates {
		in.Commits = append(in.Commits, CommitOnBranch{Commit: c, On: onBranch(c, w.Tip)})
	}
	for _, b := range ask.Branches {
		var tip CommitRef
		if i := slices.IndexFunc(w.Pushed, func(p pushedBranch) bool { return p.Branch == b.Branch }); i >= 0 {
			tip = w.Pushed[i].Tip
		}
		if tip != b.Tip {
			in.Branches = append(in.Branches, BranchTip{Branch: b.Branch, Tip: tip})
		}
	}
	return in
}

// operate emits the caller's operations on unit i. Each is attempted in every configuration, those the core
// rejects included; one that changes the state beyond the budget of its class is left out. Updates are attempted
// only in a scenario with an update budget.
func (sc *scenario) operate(w world, i int, emit func(transition[world, step])) {
	u := sc.units[i]
	latest := w.State.latestEntry(u.unit)
	submit := Submit{
		Unit: u.unit, Approval: ApprovalRef("ap-" + u.unit), Urgent: u.urgent, Priority: u.priority,
		Commits: CommitRange{From: "T0", To: CommitRef(u.unit)}, Dependencies: u.deps, Location: location(u.unit),
	}
	kind := kindSubmit
	if dependedOn(&w.State, u.unit) {
		kind = kindSubmitDependency
	}
	sc.operation(w, kind, submit, emit, func(d Decision, n *world) budgetClass {
		if latest == nil || len(d.State.Entries) == len(w.State.Entries) {
			return noBudget
		}
		n.setView(i, func(v *unitView) { v.AlightYielded = false })
		return budgetResubmit
	})
	if sc.budget[budgetUpdate] > 0 {
		for _, up := range sc.updates(w, i) {
			sc.operation(w, up.kind, up.in, emit, func(d Decision, _ *world) budgetClass {
				e := d.State.latestEntry(u.unit)
				if latest == nil || e.Priority == latest.Priority && e.Urgent == latest.Urgent &&
					slices.Equal(e.Dependencies, latest.Dependencies) {
					return noBudget
				}
				return budgetUpdate
			})
		}
	}
	sc.operation(w, kindHold, Hold{Unit: u.unit}, emit, func(d Decision, n *world) budgetClass {
		if latest == nil || latest.Held || !d.State.latestEntry(u.unit).Held {
			return noBudget
		}
		n.setView(i, func(v *unitView) { v.HoldYielded = yieldedIn(d.Events, YieldHold) })
		return budgetHold
	})
	sc.operation(w, kindRelease, Release{Unit: u.unit}, emit, func(d Decision, n *world) budgetClass {
		if latest != nil && latest.Held && !d.State.latestEntry(u.unit).Held {
			n.setView(i, func(v *unitView) { v.HoldYielded = false })
		}
		return noBudget
	})
	kind = kindAlight
	if latest != nil && latest.Held {
		kind = kindAlightHeld
	}
	sc.operation(w, kind, Alight{Unit: u.unit}, emit, func(d Decision, _ *world) budgetClass {
		if latest == nil || !latest.unfinished() || d.Reply == nil || d.Reply.Err != nil {
			return noBudget
		}
		return budgetAlight
	})
}

// callerUpdate is an update the caller makes and the kind of its transition.
type callerUpdate struct {
	kind edgeKind
	in   Update
}

// updates returns the updates the caller makes to unit i: its priority flipped; for a unit submitted with
// dependencies, its dependencies switched between those and none; in a scenario with urgentUpdates, its urgent flag
// set or cancelled. Each starts from the values of the unit's latest boarding entry, or those it is submitted with.
func (sc *scenario) updates(w world, i int) []callerUpdate {
	u := sc.units[i]
	now := Update{Unit: u.unit, Priority: u.priority, Dependencies: u.deps}
	if e := w.State.latestEntry(u.unit); e != nil {
		now = Update{Unit: u.unit, Urgent: e.Urgent, Priority: e.Priority, Dependencies: e.Dependencies}
	}
	flipped := now
	flipped.Priority = PriorityHigh
	if now.Priority == PriorityHigh {
		flipped.Priority = PriorityRegular
	}
	ups := []callerUpdate{{kindUpdate, flipped}}
	if len(u.deps) > 0 {
		switched := now
		switched.Dependencies = nil
		if len(now.Dependencies) == 0 {
			switched.Dependencies = u.deps
		}
		ups = append(ups, callerUpdate{kindUntangle, switched})
	}
	if sc.urgentUpdates {
		toggled := now
		toggled.Urgent = !now.Urgent
		ups = append(ups, callerUpdate{kindUntangle, toggled})
	}
	return ups
}

// pauseOrResume emits the caller's pause and resume of the project in every configuration of a scenario with a pause
// budget; a pause that pauses spends it. A scenario without one leaves both out: the resume could only repeat.
func (sc *scenario) pauseOrResume(w world, emit func(transition[world, step])) {
	if sc.budget[budgetPause] == 0 {
		return
	}
	sc.operation(w, kindPause, Pause{}, emit, func(Decision, *world) budgetClass {
		if w.State.Paused {
			return noBudget
		}
		return budgetPause
	})
	sc.operation(w, kindResume, Resume{}, emit, func(Decision, *world) budgetClass { return noBudget })
}

// operation emits one operation. spend updates what the caller read and names the budget class the operation
// spends; noBudget spends none.
func (sc *scenario) operation(w world, kind edgeKind, in Input, emit func(transition[world, step]),
	spend func(Decision, *world) budgetClass,
) {
	d := sc.applyIn(w.State, in, w.Now)
	n := sc.absorb(w, in, d, -1, nil)
	if c := spend(d, &n); c != noBudget {
		if n.Budget[c] == 0 {
			return
		}
		n.Budget[c]--
	}
	emit(transition[world, step]{kind: kind, label: decided(kind, in, d), to: n})
}

// answer emits the answers the caller gives to open report n: a fix on the report's base, and rebuild; with
// allAnswers also retry, waive with a reason and who waived, waive with neither, wait for ahead and land as landed;
// otherwise with waives a waive with a reason and who waived, and with landAsLanded land as landed to a report that
// the content is on the base. The caller answers a report that the target branch is missing only once the
// read-only state shows the branch exists: every earlier answer would bring the same report again.
func (sc *scenario) answer(w world, n ReportNumber, emit func(transition[world, step])) error {
	r := w.State.reportByNumber(n)
	if r == nil {
		return fmt.Errorf("the caller read report %d, which the state does not hold", n)
	}
	if r.Reason == ReasonTargetMissing && w.State.Branch.Missing {
		return nil
	}
	e := w.State.entryBySequence(r.Entry)
	if e == nil {
		return fmt.Errorf("report %d names entry %d, which the state does not hold", n, r.Entry)
	}
	fixed := CommitRef(e.Unit + "!")
	fix := FixedSegment{Base: r.Evidence.Base, Tip: r.Evidence.Base + "+" + fixed, Fixes: []CommitRef{fixed}}
	answers := []Input{FixAnswer{Report: n, Fix: fix}, RebuildAnswer{Report: n}}
	if sc.allAnswers {
		answers = append(answers, RetryAnswer{Report: n}, WaiveAnswer{Report: n, Reason: "flaky", By: "run-1"},
			WaiveAnswer{Report: n}, WaitForAheadAnswer{Report: n}, LandAsLandedAnswer{Report: n})
	} else {
		if sc.waives {
			answers = append(answers, WaiveAnswer{Report: n, Reason: "flaky", By: "run-1"})
		}
		if sc.landAsLanded && r.Reason == ReasonContentOnBase {
			answers = append(answers, LandAsLandedAnswer{Report: n})
		}
	}
	for _, in := range answers {
		d := sc.applyIn(w.State, in, w.Now)
		next := sc.absorb(w, in, d, -1, nil)
		if d.Reply != nil && d.Reply.Err == nil {
			next.Open = slices.DeleteFunc(slices.Clone(next.Open), func(m ReportNumber) bool { return m == n })
		}
		emit(transition[world, step]{kind: kindAnswer, label: decided(kindAnswer, in, d), to: next})
	}
	return nil
}

// infrastructureFailures are the failed items of the environment's infrastructure failures: one item of each class,
// all of which can be retried, or one item that cannot.
var infrastructureFailures = [][]CheckFailure{
	{
		{Check: "ci", Class: FailureCancelled, Retryable: true},
		{Check: "lint", Class: FailureTimeout, Retryable: true},
		{Check: "e2e", Class: FailureNotStarted, Retryable: true},
	},
	{{Check: "ci", Class: FailureTimeout}},
}

// results emits every result the environment may give to flight i, with its effect on the platform. Failures and
// pending reads spend the budget of their class; the result of the basic check on a build's base spends none,
// since it runs at most once for each base; failBehind narrows the check failures. An observation of an existing
// target branch reads the recorded tip's checks as not yet concluded, passed, failed in the tests or code, or failed
// in the infrastructure alone.
func (sc *scenario) results(w world, i int, a Action, emit func(transition[world, step])) error {
	success := func(in Input, effect func(*world)) { sc.result(w, i, kindSuccess, noBudget, in, effect, emit) }
	failure := func(c budgetClass, in Input, effect func(*world)) { sc.result(w, i, kindFailure, c, in, effect, emit) }
	k := a.Key()
	mountRefused := func() {
		failure(budgetMountRefused, ActionBlocked{Key: k, Cause: BlockMountRefused, Directory: "cache"}, nil)
	}
	credentialsMissing := func(names []string) {
		if len(names) > 0 {
			failure(budgetCredentialsMissing, ActionBlocked{Key: k, Cause: BlockCredentialsMissing, Credentials: names}, nil)
		}
	}
	remoteStepFails := func() {
		failure(budgetRemoteFailure, StepFailed{Key: k}, nil)
		mountRefused()
	}
	localStepFails := func() {
		failure(budgetLocalLoss, StepFailed{Key: k}, nil)
		failure(budgetNeverStarted, StepFailed{Key: k, NeverStarted: true}, nil)
		mountRefused()
	}
	switch a := a.(type) {
	case Fetch:
		success(FetchDone{Key: k, Tip: w.Tip}, nil)
		remoteStepFails()
	case Replay:
		unit := a.Commits.To
		if a.Fix != nil {
			unit += "!"
		}
		success(ReplayDone{Key: k, Tip: a.Base + "+" + unit, ChangedFiles: []string{"changed"}}, nil)
		failure(budgetConflict, ReplayConflict{Key: k, Commits: []CommitRef{a.Commits.To}, Files: []string{"conflicted"}}, nil)
		failure(budgetNoChange, NoChange{Key: k}, nil)
		localStepFails()
	case RunBasicCheck:
		success(BasicCheckDone{Key: k}, nil)
		if a.Base {
			sc.result(w, i, kindFailure, noBudget, BasicCheckFailed{Key: k, Output: "fails on the base"}, nil, emit)
		} else {
			for _, file := range []string{"changed", "elsewhere"} {
				failure(budgetBasicCheckFailure, BasicCheckFailed{Key: k, Output: "fails in " + file}, nil)
			}
		}
		failure(budgetLocalLoss, BasicCheckDone{Key: k, NotSwitchedBack: true}, nil)
		credentialsMissing(a.Credentials)
		localStepFails()
	case Push:
		success(PushDone{Key: k, Branch: a.Branch}, func(n *world) {
			n.Pushed = append(slices.Clip(n.Pushed), pushedBranch{Branch: a.Branch, Tip: a.Tip})
		})
		remoteStepFails()
	case StartCheck:
		success(CheckStartDone{Key: a.Key(), Request: CheckRequestRef("req/" + a.Branch)}, nil)
	case RetryCheck:
		success(CheckRetried{Key: a.Key()}, nil)
	case ReadConclusion:
		checks := sc.requestChecks(&w, a)
		success(CheckConcluded{Key: a.Key(), Conclusion: ConclusionPassed, Checks: checks}, nil)
		sc.result(w, i, kindPending, budgetPending, CheckConcluded{Key: a.Key(), Conclusion: ConclusionPending}, nil, emit)
		var runs []Check
		if sc.capacity != nil {
			runs = checks
		}
		for _, file := range []string{"changed", "elsewhere"} {
			if sc.failBehind && !failedAhead(&w.State, a.Key(), "ci") {
				continue
			}
			failure(budgetCheckFailure, CheckFailed{
				Key: a.Key(), ChangedFiles: []string{"changed"}, Checks: runs,
				Failures: []CheckFailure{{Check: "ci", Class: FailureTestOrCode, Retryable: true, Files: []string{file}, FilesKnown: true}},
			}, nil)
		}
		infrastructure := infrastructureFailures
		if sc.failBehind {
			infrastructure = infrastructure[:1]
		}
		for _, fs := range infrastructure {
			failure(budgetInfrastructure, CheckFailed{Key: a.Key(), ChangedFiles: []string{"changed"}, Checks: runs, Failures: fs}, nil)
		}
		if !sc.failBehind {
			failure(budgetInfrastructure, CheckFailed{Key: a.Key(), ChangedFiles: []string{"changed"}, RequestClosed: true}, nil)
		}
	case FastForward:
		if w.Deleted || w.Tip != a.From {
			success(FastForwardDone{Key: a.Key(), Outcome: FastForwardTipMoved}, nil)
			return nil
		}
		moved := func(n *world) { n.Tip = a.To }
		success(FastForwardDone{Key: a.Key(), Outcome: FastForwardSucceeded}, moved)
		failure(budgetUnknownLanding, FastForwardDone{Key: a.Key(), Outcome: FastForwardUnknown}, moved)
		failure(budgetUnknownLanding, FastForwardDone{Key: a.Key(), Outcome: FastForwardUnknown}, nil)
		failure(budgetLandingRefused, FastForwardDone{Key: a.Key(), Outcome: FastForwardProtected}, nil)
	case ReadTip:
		in := observed(w, a)
		sc.observation(w, i, a, kindSuccess, noBudget, in, emit)
		if w.Deleted {
			return nil
		}
		passed := in
		passed.TipPassed = true
		sc.observation(w, i, a, kindSuccess, noBudget, passed, emit)
		for _, f := range tipFailures {
			failed := in
			failed.TipFailures = []CheckFailure{{Check: "ci", Class: f.class}}
			sc.observation(w, i, a, kindFailure, f.budget, failed, emit)
		}
	case Restore:
		success(RestoreDone{Key: k, Restored: true}, nil)
		failure(budgetLocalLoss, RestoreDone{Key: k}, nil)
		failure(budgetNeverStarted, StepFailed{Key: k, NeverStarted: true}, nil)
		mountRefused()
	case ResumeSandbox:
		success(SandboxResumed{Key: k}, nil)
		mountRefused()
	case CheckCredentials:
		success(CredentialsPresent{Key: k}, nil)
		credentialsMissing(a.Names)
	case CheckContains:
		var on []CommitRef
		for _, c := range a.Commits {
			if w.Tip == c || strings.HasPrefix(string(w.Tip), string(c)+"+") {
				on = append(on, c)
			}
		}
		success(ContainsChecked{Key: k, On: on, Tip: w.Tip}, nil)
	case CheckLandedPage:
		success(landedPage(w, a), nil)
	default:
		return fmt.Errorf("the environment has no result for %T", a)
	}
	return nil
}

// failedAhead tells whether check failed on a segment on the train ahead of the one whose check key is key.
func failedAhead(s *State, key ActionKey, check string) bool {
	g := s.segmentByKey(key, func(g *Segment) ActionKey { return g.CheckKey })
	return g != nil && slices.ContainsFunc(s.Segments, func(a Segment) bool {
		return onTrain(a.Status) && a.Position < g.Position && slices.Contains(a.FailedChecks, check)
	})
}

// tipFailures are the failures of the recorded tip's checks an observation may read, each with its budget class.
var tipFailures = []struct {
	budget budgetClass
	class  FailureClass
}{{budgetBreakage, FailureTestOrCode}, {budgetTipInfra, FailureCancelled}}

// observation emits result in of observation a, flight i, within the budget of class c, unless it changes nothing.
func (sc *scenario) observation(w world, i int, a ReadTip, kind edgeKind, c budgetClass, in TipReadDone,
	emit func(transition[world, step]),
) {
	if c != noBudget && w.Budget[c] == 0 {
		return
	}
	d := sc.applyIn(w.State, in, w.Now)
	if !sc.changesNothing(w, a, d) {
		sc.emitResult(w, i, kind, c, in, d, nil, emit)
	}
}

// changesNothing tells whether decision d on the result of observation a leaves the canonical key of w unchanged:
// it only issues the same observation again. The environment leaves such a result out, which is the same as the
// observation staying in flight.
func (sc *scenario) changesNothing(w world, a ReadTip, d Decision) bool {
	if len(d.Events) > 0 || len(d.Actions) != 1 || d.Actions[0].Key() != a.Key() {
		return false
	}
	_, again := d.Actions[0].(ReadTip)
	return again && sc.sameState(&w.State, &d.State, &w)
}

func (sc *scenario) result(w world, i int, kind edgeKind, c budgetClass, in Input, effect func(*world),
	emit func(transition[world, step]),
) {
	if c != noBudget && w.Budget[c] == 0 {
		return
	}
	sc.emitResult(w, i, kind, c, in, sc.applyIn(w.State, in, w.Now), effect, emit)
}

// emitResult emits decision d on result in of flight i.
func (sc *scenario) emitResult(w world, i int, kind edgeKind, c budgetClass, in Input, d Decision, effect func(*world),
	emit func(transition[world, step]),
) {
	n := sc.absorb(w, in, d, i, effect)
	if c != noBudget {
		n.Budget[c]--
	}
	emit(transition[world, step]{kind: kind, label: decided(kind, in, d), to: n})
}

// absorb returns the configuration after decision d on input in (nil for a round): flight done answered (none
// when negative), the platform changed by effect, the new actions in flight, and what the caller read in the reply
// and the events. Cleanup, CancelCheck and RetryTipCheck take effect at once: no input answers them, so when they
// run does not reach the core. An observation or a page of a rollback walk the state no longer waits for is
// dropped: its result would change nothing. Configurations share slices; a slice is copied before it changes.
func (sc *scenario) absorb(w world, in Input, d Decision, done int, effect func(*world)) world {
	n := w
	n.State = d.State
	if done >= 0 || len(d.Actions) > 0 {
		n.Flights = make([]Action, 0, len(w.Flights)+len(d.Actions))
		for j, a := range w.Flights {
			if j != done {
				n.Flights = append(n.Flights, a)
			}
		}
	}
	if effect != nil {
		effect(&n)
	}
	for _, a := range d.Actions {
		switch a := a.(type) {
		case Cleanup:
			n.Pushed = slices.DeleteFunc(slices.Clone(n.Pushed), func(p pushedBranch) bool { return p.Branch == a.Branch })
		case CancelCheck, RetryTipCheck:
		default:
			n.Flights = append(n.Flights, a)
		}
	}
	outdated := func(a Action) bool {
		switch a.(type) {
		case ReadTip:
			return a.Key() != n.State.Branch.TipRead
		case CheckLandedPage:
			return n.State.Branch.Walk == nil || a.Key() != n.State.Branch.Walk.key(n.State.Branch.Name)
		}
		return false
	}
	if slices.ContainsFunc(n.Flights, outdated) {
		n.Flights = slices.DeleteFunc(slices.Clone(n.Flights), outdated)
	}
	sc.ownByReply(w, in, d, &n)
	for _, ev := range d.Events {
		switch ev := ev.(type) {
		case AuthorNeeded:
			n.Open = append(slices.Clip(n.Open), ev.Number)
			n.setView(sc.unitIndex(ev.Unit), func(v *unitView) { v.TrainOwns = false })
		case JudgementNeeded:
			n.Open = append(slices.Clip(n.Open), ev.Number)
			n.setView(sc.unitIndex(ev.Unit), func(v *unitView) { v.TrainOwns = false })
		case Yielded:
			n.setView(sc.unitIndex(ev.Unit), func(v *unitView) {
				if ev.Cause == YieldHold {
					v.HoldYielded = true
				} else {
					v.AlightYielded = true
				}
				v.TrainOwns = false
			})
		case Landed:
			n.setView(sc.unitIndex(ev.Unit), func(v *unitView) { v.TrainOwns = false })
		}
	}
	sc.setCapacity(&n)
	return n
}

// ownByReply hands a unit's build location to the train when the reply to in accepts what "构建位置的归属" lists:
// a submit that creates a boarding entry; an answer, unless the entry is held; a release, unless the caller still
// has to answer a report of the entry.
func (sc *scenario) ownByReply(w world, in Input, d Decision, n *world) {
	if d.Reply == nil || d.Reply.Err != nil {
		return
	}
	var report ReportNumber
	switch in := in.(type) {
	case Submit:
		if len(d.State.Entries) > len(w.State.Entries) {
			n.setView(sc.unitIndex(in.Unit), func(v *unitView) { v.TrainOwns = true })
		}
		return
	case Release:
		e := w.State.latestEntry(in.Unit)
		if e == nil || !e.Held || d.State.latestEntry(in.Unit).Held {
			return
		}
		answering := slices.ContainsFunc(w.Open, func(m ReportNumber) bool {
			r := w.State.reportByNumber(m)
			return r != nil && r.Entry == e.Sequence
		})
		n.setView(sc.unitIndex(in.Unit), func(v *unitView) { v.TrainOwns = !answering })
		return
	default:
		var ok bool
		if report, _, ok = answerOf(in); !ok {
			return
		}
	}
	before, after := w.State.reportByNumber(report), d.State.reportByNumber(report)
	if before == nil || before.Answer != nil || after == nil || after.Answer == nil {
		return
	}
	if e := w.State.entryBySequence(before.Entry); e != nil {
		n.setView(sc.unitIndex(e.Unit), func(v *unitView) { v.TrainOwns = !e.Held })
	}
}

// answerOf returns the report an answer operation answers and the answer it gives; false for any other input.
func answerOf(in Input) (ReportNumber, Answer, bool) {
	switch in := in.(type) {
	case FixAnswer:
		return in.Report, Answer{Kind: AnswerFix, Fix: &in.Fix}, true
	case RebuildAnswer:
		return in.Report, Answer{Kind: AnswerRebuild}, true
	case RetryAnswer:
		return in.Report, Answer{Kind: AnswerRetry}, true
	case WaiveAnswer:
		return in.Report, Answer{Kind: AnswerWaive, Waiver: &Waiver{Reason: in.Reason, By: in.By, Report: in.Report}}, true
	case WaitForAheadAnswer:
		return in.Report, Answer{Kind: AnswerWaitForAhead}, true
	case LandAsLandedAnswer:
		return in.Report, Answer{Kind: AnswerLandAsLanded}, true
	}
	return 0, Answer{}, false
}

// setView changes what the caller read about unit i; an event for a unit outside the scenario changes nothing.
func (n *world) setView(i int, change func(*unitView)) {
	if i < 0 {
		return
	}
	n.Views = slices.Clone(n.Views)
	change(&n.Views[i])
}

// dependedOn tells whether an unfinished boarding entry depends on unit u while u has no unfinished entry.
func dependedOn(s *State, u UnitRef) bool {
	if s.unfinishedEntry(u) != nil {
		return false
	}
	return slices.ContainsFunc(s.Entries, func(e BoardingEntry) bool {
		return e.unfinished() && slices.ContainsFunc(e.Dependencies, func(d Dependency) bool { return d.Unit == u })
	})
}

func yieldedIn(events []Event, cause YieldCause) bool {
	return slices.ContainsFunc(events, func(ev Event) bool {
		y, ok := ev.(Yielded)
		return ok && y.Cause == cause
	})
}

// key appends the canonical key of w. Segment identifiers are replaced by labels in order of appearance, in the
// fields that hold them and in the action keys and names that embed them; the counter of segment identifiers is
// left out, since it only ever hands out one not in use. Ended segments are written only while a result in flight
// can still reach them (keptSegments); of the voided segments of unfinished entries, only the tips that can still
// be on the target branch (voidedTips), and, in a scenario that gives NoChange, what NoChange reads of them
// (noChangeTips). The actions in flight and the pushed branches are written as multisets.
// keyRules lists the fields left out or reduced; a report's times are reduced to its expiry and whether its failure
// deadline stands still, a segment's poll time
// to whether a read is due, and the branch's check usage to the usage a claim gets from it. Updates of the
// recorded tip are written as ranks among those the configuration holds, since the rules only compare them and
// count up from the largest; they, and the landed tips, are written only while a rollback walk can still start
// or is in progress (keyWriter.rewinds, landedTips).
func (sc *scenario) key(w world, buf []byte) []byte {
	k := sc.keyWriter(buf)
	k.world(&w)
	return k.buf
}

// keyWriter returns a writer of sc's canonical key that appends to buf.
func (sc *scenario) keyWriter(buf []byte) keyWriter {
	return keyWriter{buf: buf, voided: sc.budget[budgetNoChange] > 0}
}

// expiry abstracts the times of report r to what the failure deadline reads of them: 0 when the deadline no
// longer applies (the report is answered or its entry ended), 1 before the deadline, 2 once past it. The clock only
// moves forward, so a report past the deadline stays past it. A time advance moves a running clock past the
// deadline; one past the poll interval alone keeps it before the deadline, and where it would pass the deadline it
// reaches what the full advance reaches, since both also pass the poll interval. So two running times before the
// deadline behave alike.
func expiry(w *world, r *TrainReport) byte {
	e := w.State.entryBySequence(r.Entry)
	if r.Answer != nil || e == nil || !e.unfinished() {
		return 0
	}
	if r.runningFor(w.Now) >= w.State.Params.FailureDeadline {
		return 2
	}
	return 1
}

type keyRule int

const (
	keyPlain keyRule = iota
	// keySkip leaves the field out of the key.
	keySkip
	// keyPresence writes only whether a time is set.
	keyPresence
	// keyRank writes a position's rank among the segments the key writes.
	keyRank
	// keyAtLeastOne writes the larger of an integer and 1.
	keyAtLeastOne
)

type keyField struct {
	owner reflect.Type
	name  string
}

func fieldOf[T any](name string) keyField { return keyField{reflect.TypeFor[T](), name} }

// keyRules are the fields the canonical key leaves out or reduces; checkKeyCovers holds every other field to
// changing the key.
var keyRules = map[keyField]keyRule{
	fieldOf[world]("Now"):                   keySkip,
	fieldOf[State]("NextSegment"):           keySkip,
	fieldOf[State]("PausedAt"):              keyPresence,
	fieldOf[TargetBranch]("CheckUsage"):     keyAtLeastOne,
	fieldOf[BoardingEntry]("Since"):         keySkip,
	fieldOf[BoardingEntry]("HeldAt"):        keySkip,
	fieldOf[BoardingEntry]("BlockingSince"): keyPresence,
	fieldOf[Segment]("StatusTimes"):         keySkip,
	fieldOf[Segment]("Position"):            keyRank,
	fieldOf[Segment]("PolledAt"):            keySkip,
	fieldOf[Check]("Started"):               keySkip,
	fieldOf[Check]("Finished"):              keySkip,
	fieldOf[TrainReport]("IssuedAt"):        keySkip,
	fieldOf[TrainReport]("Stopped"):         keySkip,
	fieldOf[TrainReport]("StoppedSince"):    keyPresence,
	// The last passing commit and the units landed since it reach only the contents of TargetBroken and
	// TargetRecovered, which no rule and no checker reads.
	fieldOf[TargetBranch]("LastPassingCommit"): keySkip,
	fieldOf[TargetBranch]("LandedSincePass"):   keySkip,
	fieldOf[TargetBranch]("LandedWhileBroken"): keySkip,
	// The environment answers an observation for what the state asks now (observed), not for what it carries.
	fieldOf[ReadTip]("Candidates"): keySkip,
	fieldOf[ReadTip]("Branches"):   keySkip,
}

// keyWriter appends a canonical key; labels holds the segment identifiers met so far, in order of appearance.
// voided tells that the environment gives NoChange, so the key writes what it reads of the voided segments.
// rewinds tells that a rollback walk can still start or is in progress: the target branch can still be rolled back
// or deleted, is deleted or found missing, is being walked, or no longer holds the recorded tip. updates then holds
// the update numbers of the configuration, sorted, whose indexes the key writes.
type keyWriter struct {
	buf     []byte
	labels  []SegmentID
	voided  bool
	rewinds bool
	updates []TipUpdate
}

func (k *keyWriter) int(v int64) { k.buf = binary.AppendVarint(k.buf, v) }

func (k *keyWriter) bool(b bool) {
	if b {
		k.buf = append(k.buf, 1)
	} else {
		k.buf = append(k.buf, 0)
	}
}

func (k *keyWriter) str(s string) {
	k.int(int64(len(s)))
	k.buf = append(k.buf, s...)
}

func (k *keyWriter) strs(s []string) {
	k.int(int64(len(s)))
	for _, v := range s {
		k.str(v)
	}
}

func (k *keyWriter) commits(s []CommitRef) {
	k.int(int64(len(s)))
	for _, v := range s {
		k.str(string(v))
	}
}

func (k *keyWriter) time(t time.Time) { k.bool(!t.IsZero()) }

// update writes update number u as its rank.
func (k *keyWriter) update(u TipUpdate) {
	i, found := slices.BinarySearch(k.updates, u)
	if !found {
		panic(fmt.Sprintf("canonical key: update %d is not ranked", u))
	}
	k.int(int64(i))
}

// rankUpdates collects the update numbers of s and of the pages in flight, with zero.
func (k *keyWriter) rankUpdates(s *State, flights []Action) {
	u := append(k.updates[:0], 0, s.Branch.Updates)
	if w := s.Branch.Walk; w != nil {
		u = append(u, w.First, w.Start, w.Below)
	}
	for i := range s.Entries {
		u = append(u, s.Entries[i].LandedAt)
	}
	for _, a := range flights {
		if p, ok := a.(CheckLandedPage); ok {
			start, below := pageKey(p.Key())
			u = append(u, p.Below, start, below)
		}
	}
	slices.Sort(u)
	k.updates = slices.Compact(u)
}

// pageKey returns the numbers a page's action key embeds, its last two fields.
func pageKey(a ActionKey) (start, below TipUpdate) {
	f := strings.Split(string(a), "/")
	if len(f) < 4 || f[0] != "page" {
		panic(fmt.Sprintf("canonical key: %q is not a page key", a))
	}
	if _, err := fmt.Sscanf(f[len(f)-2]+" "+f[len(f)-1], "%d %d", &start, &below); err != nil {
		panic(fmt.Sprintf("canonical key: %q is not a page key: %v", a, err))
	}
	return start, below
}

func (k *keyWriter) segment(id SegmentID) {
	i := slices.Index(k.labels, id)
	if i < 0 {
		i = len(k.labels)
		k.labels = append(k.labels, id)
	}
	k.int(int64(i))
}

// actionKeyForms are the first fields of the action keys the core stores and waits for; each such key ends in a
// segment identifier. plainKeyForms are those of keys that name no segment, written as they are; a page key names
// two updates, written as ranks. Keys of actions no input answers never reach the key.
var (
	actionKeyForms = []string{
		string(StepFetch), string(StepReplay), string(StepBasicCheck), string(StepBaseCheck), string(StepPush), "check",
		"conclude", "retry", "ff", "restore", "contains", string(StepCredentials), "yield_resume", "yield_credentials",
	}
	plainKeyForms = []string{"tip"}
)

func (k *keyWriter) actionKey(a ActionKey) {
	s := string(a)
	if s == "" {
		k.bool(false)
		return
	}
	form, _, _ := strings.Cut(s, "/")
	if form == "page" {
		start, below := pageKey(a)
		k.bool(true)
		k.str(form)
		k.update(start)
		k.update(below)
		return
	}
	if slices.Contains(plainKeyForms, form) {
		k.bool(true)
		k.str(s)
		return
	}
	if !slices.Contains(actionKeyForms, form) {
		panic(fmt.Sprintf("canonical key: action key %q has no known form", s))
	}
	k.bool(true)
	k.withSegment(s)
}

// name writes a branch or check request name; the name of a segment branch, or one made from it, has its
// identifier labelled.
func (k *keyWriter) name(s string) {
	if !strings.Contains(s, "train/") {
		k.bool(false)
		k.str(s)
		return
	}
	k.bool(true)
	k.withSegment(s)
}

// withSegment writes s with its last slash-separated field, a segment identifier, replaced by its label.
func (k *keyWriter) withSegment(s string) {
	i := strings.LastIndexByte(s, '/')
	id, err := strconv.ParseInt(s[i+1:], 10, 64)
	if i < 0 || err != nil {
		panic(fmt.Sprintf("canonical key: %q does not end in a segment identifier", s))
	}
	k.str(s[:i+1])
	k.segment(SegmentID(id))
}

// sorted writes n elements as a multiset: the elements' encodings in byte order.
func (k *keyWriter) sorted(n int, each func(i int)) {
	k.int(int64(n))
	if n < 2 {
		for i := range n {
			each(i)
		}
		return
	}
	start := len(k.buf)
	var endsArray [16]int
	ends := endsArray[:0]
	for i := range n {
		each(i)
		ends = append(ends, len(k.buf)-start)
	}
	all := slices.Clone(k.buf[start:])
	var spansArray [16][]byte
	spans := spansArray[:0]
	from := 0
	for _, end := range ends {
		spans = append(spans, all[from:end])
		from = end
	}
	slices.SortFunc(spans, bytes.Compare)
	k.buf = k.buf[:start]
	for _, s := range spans {
		k.buf = append(k.buf, s...)
	}
}

func (k *keyWriter) world(w *world) {
	k.state(&w.State, w)
	k.str(string(w.Tip))
	k.bool(w.Deleted)
	k.sorted(len(w.Pushed), func(i int) {
		k.name(string(w.Pushed[i].Branch))
		k.str(string(w.Pushed[i].Tip))
	})
	k.sorted(len(w.Flights), func(i int) { k.action(w.Flights[i]) })
	k.int(int64(len(w.Open)))
	for _, n := range w.Open {
		k.int(int64(n))
	}
	k.int(int64(len(w.Views)))
	for _, v := range w.Views {
		k.bool(v.HoldYielded)
		k.bool(v.AlightYielded)
		k.bool(v.TrainOwns)
	}
	for _, n := range w.Budget {
		k.int(int64(n))
	}
	for i := range w.State.Reports {
		k.buf = append(k.buf, expiry(w, &w.State.Reports[i]))
	}
	for _, i := range keptSegments(&w.State, w.Flights) {
		k.bool(w.State.pollDue(&w.State.Segments[i], w.Now))
	}
}

// state writes s; the actions in flight and the platform of w decide which ended segments it writes.
func (k *keyWriter) state(s *State, w *world) {
	b := &s.Branch
	k.rewinds = w.Budget[budgetRollback]+w.Budget[budgetTargetDeleted] > 0 || w.Deleted || b.Missing || b.Walk != nil ||
		!onBranch(b.RecordedTip, w.Tip)
	if k.rewinds {
		k.rankUpdates(s, w.Flights)
	}
	k.name(string(b.Name))
	k.str(string(b.RecordedTip))
	k.bool(b.Broken)
	k.str(string(b.FailingCommit))
	k.bool(b.WaiveRefused)
	k.int(int64(max(b.CheckUsage, 1)))
	k.strs(b.TipFailedChecks)
	k.int(int64(b.TipRetries))
	k.actionKey(b.TipRead)
	k.str(string(b.FetchedTip))
	k.str(string(b.FetchedAgainst))
	k.bool(b.Missing)
	if k.rewinds {
		k.update(b.Updates)
	}
	k.walk(b.Walk)
	k.int(int64(len(s.Entries)))
	for i := range s.Entries {
		k.entry(&s.Entries[i])
	}
	k.landedTips(s, w)
	kept := keptSegments(s, w.Flights)
	k.int(int64(len(kept)))
	for _, i := range kept {
		g := &s.Segments[i]
		rank := 0
		for _, j := range kept {
			if s.Segments[j].Position < g.Position {
				rank++
			}
		}
		k.segmentRecord(g, rank)
	}
	k.voidedTips(s, w)
	if k.voided {
		k.noChangeTips(s)
	}
	k.int(int64(len(s.Reports)))
	for i := range s.Reports {
		k.report(&s.Reports[i])
	}
	p := &s.Params
	k.str(p.BasicCheckCommand)
	k.strs(p.BuildCredentials)
	k.int(int64(p.MaxSegments))
	k.int(int64(p.PollInterval))
	k.int(int64(p.MaxCheckRetries))
	k.int(int64(p.MaxStepFailures))
	k.int(int64(p.StepTimeout))
	k.int(int64(p.FailureDeadline))
	k.bool(s.Paused)
	k.time(s.PausedAt)
	k.str(s.Sandbox.RefusedMount)
	k.strs(s.Sandbox.MissingCredentials)
	k.int(int64(len(s.BaseChecks)))
	for _, c := range s.BaseChecks {
		k.str(string(c.Base))
		k.bool(c.Passed)
	}
	k.bool(s.YieldPreparation != nil)
	if p := s.YieldPreparation; p != nil {
		k.int(int64(p.Entry))
		k.segment(p.Segment)
		k.actionKey(p.ResumeKey)
		k.bool(p.Resumed)
		k.actionKey(p.CredentialsKey)
		k.bool(p.CredentialsChecked)
	}
	k.bool(s.Capacity.Provided)
	k.int(int64(s.Capacity.Grant))
	k.int(int64(s.NextSequence))
	k.int(int64(s.NextReport))
	units := slices.Sorted(maps.Keys(s.ForeignLanded))
	k.int(int64(len(units)))
	for _, u := range units {
		k.str(string(u))
		k.bool(s.ForeignLanded[u])
	}
}

func (k *keyWriter) entry(e *BoardingEntry) {
	k.int(int64(e.Sequence))
	k.str(string(e.Unit))
	k.str(string(e.Approval))
	k.bool(e.Urgent)
	k.str(string(e.Priority))
	k.str(string(e.Commits.From))
	k.str(string(e.Commits.To))
	k.int(int64(len(e.Dependencies)))
	for _, d := range e.Dependencies {
		k.str(string(d.Unit))
		k.str(string(d.Step))
	}
	k.str(string(e.Location))
	k.str(string(e.Status))
	k.bool(e.Held)
	k.bool(e.HoldYieldPending)
	k.time(e.BlockingSince)
	k.fixed(e.Fix)
	k.int(int64(e.Report))
	k.str(string(e.LandAsLandedBase))
	k.bool(e.Build != nil)
	if b := e.Build; b != nil {
		k.segment(b.Segment)
		k.str(string(b.Base))
		k.bool(b.CompareFetchedTip)
		k.str(string(b.Step))
		k.actionKey(b.StepKey)
		k.str(string(b.Tip))
		k.strs(b.ChangedFiles)
		k.str(b.BasicCheckOutput)
		k.actionKey(b.ContainsKey)
		k.actionKey(b.CredentialsKey)
		k.name(string(b.Branch))
		k.bool(b.Redo)
		k.bool(b.Urgent)
	}
	k.int(int64(e.StepFailures))
	k.bool(e.RestorePending)
	k.bool(e.GoneReported)
	if k.rewinds {
		k.update(e.LandedAt)
	}
}

func (k *keyWriter) walk(w *RollbackWalk) {
	k.bool(w != nil)
	if w == nil {
		return
	}
	k.str(string(w.From))
	k.str(string(w.Tip))
	k.update(w.First)
	k.update(w.Start)
	k.update(w.Below)
	k.int(int64(len(w.Gone)))
	for _, g := range w.Gone {
		k.goneUnit(g)
	}
}

func (k *keyWriter) goneUnit(g GoneUnit) {
	k.int(int64(g.Entry))
	k.str(string(g.Unit))
	k.str(string(g.Approval))
	k.str(string(g.LandedTip))
	k.bool(g.AsLanded)
}

// landedTips writes, for each landed entry, whether its landed tip is on the platform's target branch, which
// property 15 reads. While a walk can still start or is in progress (rewinds), it also writes what a walk reads of
// the entry: the landed tip and whether the segment was on the train when it landed. Otherwise no rule reads them
// again: the branch only moves onto commits made on its tip.
func (k *keyWriter) landedTips(s *State, w *world) {
	for i := range s.Entries {
		e := &s.Entries[i]
		if e.Status != EntryLanded {
			continue
		}
		tip, fromTrain, _ := landedTip(s, e)
		k.bool(onBranch(tip, w.Tip))
		if k.rewinds {
			k.str(string(tip))
			k.bool(fromTrain)
		}
	}
}

func (k *keyWriter) fixed(f *FixedSegment) {
	k.bool(f != nil)
	if f != nil {
		k.str(string(f.Base))
		k.str(string(f.Tip))
		k.commits(f.Fixes)
	}
}

func (k *keyWriter) waiver(w *Waiver) {
	k.bool(w != nil)
	if w != nil {
		k.str(w.Reason)
		k.str(string(w.By))
		k.int(int64(w.Report))
	}
}

// keptSegments returns the indexes of the segments the key writes in full: those on the train, and ended ones whose
// check or landing key an action in flight carries, since its result still finds them. The rules read no other
// ended segment except for the largest position and the voided segments of unfinished entries (voidedTips), and
// they compare positions only among segments on the train, where the key writes each position's rank. NoChange
// also reads voided segments; noChangeTips writes what it reads of them.
func keptSegments(s *State, flights []Action) []int {
	var kept []int
	for i := range s.Segments {
		g := &s.Segments[i]
		if onTrain(g.Status) || slices.ContainsFunc(flights, func(a Action) bool {
			return a.Key() != "" && (a.Key() == g.CheckKey || a.Key() == g.Landing)
		}) {
			kept = append(kept, i)
		}
	}
	return kept
}

// noChangeTips writes what NoChange reads of the voided segments: the tips of each unfinished entry's, in order, which it
// checks on the target branch. The rules read nothing else of them: the environment never finds such a tip on the target
// branch, since the branch holds a unit's content only after one of the unit's entries landed, and a unit with an
// unfinished entry has none that landed.
func (k *keyWriter) noChangeTips(s *State) {
	for i := range s.Entries {
		e := &s.Entries[i]
		if !e.unfinished() {
			continue
		}
		var tips []CommitRef
		for j := range s.Segments {
			if g := &s.Segments[j]; g.Entry == e.Sequence && g.Status == SegmentVoided {
				tips = append(tips, g.Tip)
			}
		}
		k.commits(tips)
	}
}

func (k *keyWriter) segmentRecord(g *Segment, rank int) {
	k.segment(g.ID)
	k.int(int64(g.Entry))
	k.int(int64(rank))
	k.str(string(g.Base))
	k.str(string(g.Tip))
	k.name(string(g.Branch))
	k.strs(g.ChangedFiles)
	k.str(string(g.Status))
	k.bool(g.Urgent)
	k.name(string(g.CheckRequest))
	k.name(g.CheckRequestLink)
	k.int(int64(len(g.Checks)))
	for _, c := range g.Checks {
		k.str(string(c.Ref))
		k.str(c.Link)
	}
	k.strs(g.FailedChecks)
	k.int(int64(g.Retries))
	k.bool(g.RetryDue)
	k.waiver(g.Waiver)
	k.bool(g.WaitingForAhead)
	k.str(string(g.VoidReason))
	k.actionKey(g.CheckKey)
	k.actionKey(g.Landing)
	k.bool(g.LandingUnknown)
}

// voidedTips writes the distinct pairs of an unfinished entry and the tip of one of its voided segments, sorted,
// for the tips that are on the platform's target branch or can still be pushed onto it: made on its tip while a
// segment tip push remains. The rules read of such a segment its entry and whether its tip is on the branch; its
// other fields reach only the events of its landing. The branch only moves onto commits made on its tip here, so
// no other voided tip can be on it later.
func (k *keyWriter) voidedTips(s *State, w *world) {
	var pairs []string
	for i := range s.Segments {
		g := &s.Segments[i]
		if isVoidedOfUnfinished(s, g) && (onBranch(g.Tip, w.Tip) || w.Budget[budgetTipPush] > 0 && extends(g.Tip, w.Tip)) {
			pairs = append(pairs, strconv.FormatInt(int64(g.Entry), 10)+" "+string(g.Tip))
		}
	}
	slices.Sort(pairs)
	k.strs(slices.Compact(pairs))
}

func (k *keyWriter) report(r *TrainReport) {
	k.int(int64(r.Number))
	k.int(int64(r.Entry))
	k.str(string(r.Reason))
	ev := &r.Evidence
	k.str(string(ev.Base))
	k.commits(ev.ConflictCommits)
	k.strs(ev.ConflictFiles)
	k.str(ev.Output)
	k.int(int64(len(ev.Failures)))
	for _, f := range ev.Failures {
		k.str(f.Check)
		k.str(f.Test)
		k.str(f.Link)
		k.str(string(f.Class))
		k.bool(f.Retryable)
		k.strs(f.Files)
		k.bool(f.FilesKnown)
	}
	k.strs(ev.ChangedFiles)
	k.str(ev.Basis)
	k.bool(ev.Retryable)
	k.bool(ev.Waivable)
	k.bool(ev.UnlandedInBase)
	k.bool(ev.NotRestored)
	k.bool(r.Answer != nil)
	if a := r.Answer; a != nil {
		k.str(string(a.Kind))
		k.fixed(a.Fix)
		k.waiver(a.Waiver)
	}
	k.time(r.StoppedSince)
}

// action writes an action in flight: its key, its kind and its fields.
func (k *keyWriter) action(a Action) {
	k.actionKey(a.Key())
	switch a := a.(type) {
	case Fetch:
		k.buf = append(k.buf, 1)
		k.str(string(a.Location))
		k.name(string(a.Target))
	case Replay:
		k.buf = append(k.buf, 2)
		k.str(string(a.Location))
		k.str(string(a.Base))
		k.str(string(a.Commits.From))
		k.str(string(a.Commits.To))
		k.fixed(a.Fix)
	case RunBasicCheck:
		k.buf = append(k.buf, 3)
		k.str(string(a.Location))
		k.str(string(a.Tip))
		k.str(a.Command)
		k.strs(a.Credentials)
		k.bool(a.Base)
	case Push:
		k.buf = append(k.buf, 4)
		k.str(string(a.Location))
		k.str(string(a.Tip))
		k.name(string(a.Branch))
	case StartCheck:
		k.buf = append(k.buf, 5)
		k.name(string(a.Branch))
		k.str(string(a.Tip))
	case ReadConclusion:
		k.buf = append(k.buf, 6)
		k.name(string(a.Request))
	case FastForward:
		k.buf = append(k.buf, 7)
		k.name(string(a.Target))
		k.str(string(a.From))
		k.str(string(a.To))
	case ReadTip:
		k.buf = append(k.buf, 8)
		k.name(string(a.Target))
		k.str(string(a.Recorded))
		k.str(string(a.ChecksOf))
	case Restore:
		k.buf = append(k.buf, 9)
		k.str(string(a.Location))
	case CheckContains:
		k.buf = append(k.buf, 10)
		k.name(string(a.Target))
		k.commits(a.Commits)
	case ResumeSandbox:
		k.buf = append(k.buf, 11)
	case CheckCredentials:
		k.buf = append(k.buf, 12)
		k.strs(a.Names)
	case RetryCheck:
		k.buf = append(k.buf, 13)
		k.name(string(a.CheckRequest))
	case CheckLandedPage:
		k.buf = append(k.buf, 14)
		k.name(string(a.Target))
		k.str(string(a.Tip))
		k.update(a.Below)
	default:
		panic(fmt.Sprintf("canonical key: no encoding for action %T", a))
	}
}

// keyFixture is a configuration with every field set: segment identifiers 7, the keys and names that embed them
// in the forms the core uses, and one action of each kind in flight.
func keyFixture(t *testing.T) world {
	t.Helper()
	var w world
	fillKeyed(t, reflect.ValueOf(&w).Elem(), "world")
	fix := &FixedSegment{Base: "T0", Tip: "T0+a!", Fixes: []CommitRef{"a!"}}
	w.Flights = []Action{
		Fetch{keyed: keyed{"fetch/1/7"}, Location: "loc", Target: "main"},
		Replay{keyed: keyed{"replay/1/7"}, Location: "loc", Base: "T0", Commits: CommitRange{From: "T0", To: "a"}, Fix: fix},
		RunBasicCheck{keyed: keyed{"basic_check/1/7"}, Location: "loc", Tip: "T0+a", Command: "c", Credentials: []string{"k"}},
		Push{keyed: keyed{"push/1/7"}, Location: "loc", Tip: "T0+a", Branch: "train/7"},
		StartCheck{keyed: keyed{"check/7"}, Branch: "train/7", Tip: "T0+a"},
		ReadConclusion{keyed: keyed{"conclude/7"}, Request: "req/train/7"},
		FastForward{keyed: keyed{"ff/7"}, Target: "main", From: "T0", To: "T0+a"},
		ReadTip{
			keyed: keyed{"tip/main/T0"}, Target: "main", Candidates: []CommitRef{"T0+a", "T0"},
			Branches: []BranchTip{{Branch: "train/7", Tip: "T0+a"}}, Recorded: "T0", ChecksOf: "T0",
		},
		Restore{keyed: keyed{"restore/1/7"}, Location: "loc"},
		CheckContains{keyed: keyed{"contains/1/7"}, Target: "main", Commits: []CommitRef{"T0+a"}},
		ResumeSandbox{keyed: keyed{"yield_resume/1/7"}},
		CheckCredentials{keyed: keyed{"credentials/1/7"}, Names: []string{"k"}},
		RetryCheck{keyed: keyed{"retry/1/7"}, CheckRequest: "req/train/7"},
		CheckLandedPage{keyed: keyed{"page/main/1/1"}, Target: "main", Tip: "T0", Below: 1},
	}
	return w
}

// fillKeyed sets every exported field reachable from v, as fill does, with segment identifiers and the strings
// that embed them in the core's forms; interface values stay nil.
func fillKeyed(t *testing.T, v reflect.Value, path string) {
	t.Helper()
	switch v.Type() {
	case timeType:
		v.Set(reflect.ValueOf(epoch))
		return
	case reflect.TypeFor[SegmentID]():
		v.SetInt(7)
		return
	case reflect.TypeFor[ActionKey]():
		v.SetString("check/7")
		return
	case reflect.TypeFor[BranchRef]():
		v.SetString("train/7")
		return
	case reflect.TypeFor[CheckRequestRef]():
		v.SetString("req/train/7")
		return
	}
	switch v.Kind() {
	case reflect.String:
		v.SetString("s")
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(1)
	case reflect.Struct:
		for i := range v.NumField() {
			if f := v.Type().Field(i); f.IsExported() {
				fillKeyed(t, v.Field(i), path+"."+f.Name)
			}
		}
	case reflect.Array:
		for i := range v.Len() {
			fillKeyed(t, v.Index(i), fmt.Sprintf("%s[%d]", path, i))
		}
	case reflect.Slice:
		s := reflect.MakeSlice(v.Type(), 1, 1)
		fillKeyed(t, s.Index(0), path+"[0]")
		v.Set(s)
	case reflect.Map:
		m := reflect.MakeMap(v.Type())
		key, val := reflect.New(v.Type().Key()).Elem(), reflect.New(v.Type().Elem()).Elem()
		fillKeyed(t, key, path+"{key}")
		fillKeyed(t, val, path+"{value}")
		m.SetMapIndex(key, val)
		v.Set(m)
	case reflect.Pointer:
		p := reflect.New(v.Type().Elem())
		fillKeyed(t, p.Elem(), "(*"+path+")")
		v.Set(p)
	case reflect.Interface:
	default:
		t.Fatalf("%s: kind %s is not handled", path, v.Kind())
	}
}

// keyChange walks a configuration and makes the change numbered target, counting changes in a fixed order: each
// exported leaf value, each slice and map emptied and each pointer set to nil, outside the fields keyRules skips.
type keyChange struct {
	target, count int
	path          string
}

func (c *keyChange) point(path string, change func()) {
	if c.count == c.target {
		change()
		c.path = path
	}
	c.count++
}

// walk visits v; commit stores v back where it came from, for values copied out of an interface or a map.
func (c *keyChange) walk(v reflect.Value, path string, rule keyRule, commit func()) {
	done := func(change func()) func() { return func() { change(); commit() } }
	switch v.Type() {
	case timeType:
		if rule == keyPresence {
			c.point(path+" zeroed", done(func() { v.Set(reflect.Zero(timeType)) }))
		} else {
			c.point(path, done(func() { v.Set(reflect.ValueOf(v.Interface().(time.Time).Add(time.Hour))) }))
		}
		return
	case reflect.TypeFor[ActionKey](), reflect.TypeFor[BranchRef](), reflect.TypeFor[CheckRequestRef]():
		c.point(path, done(func() {
			if s := v.String(); strings.Contains(s, "/7") {
				v.SetString(strings.Replace(s, "/7", "/8", 1))
			} else {
				v.SetString(s + "x")
			}
		}))
		return
	}
	switch v.Kind() {
	case reflect.String:
		c.point(path, done(func() { v.SetString(v.String() + "'") }))
	case reflect.Bool:
		c.point(path, done(func() { v.SetBool(!v.Bool()) }))
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		c.point(path, done(func() { v.SetInt(v.Int() + 1) }))
	case reflect.Struct:
		for i := range v.NumField() {
			f := v.Type().Field(i)
			r := keyRules[keyField{v.Type(), f.Name}]
			if f.IsExported() && r != keySkip && r != keyRank {
				c.walk(v.Field(i), path+"."+f.Name, r, commit)
			}
		}
	case reflect.Array:
		for i := range v.Len() {
			c.walk(v.Index(i), fmt.Sprintf("%s[%d]", path, i), rule, commit)
		}
	case reflect.Slice:
		c.point(path+" emptied", done(func() { v.Set(reflect.Zero(v.Type())) }))
		for i := range v.Len() {
			c.walk(v.Index(i), fmt.Sprintf("%s[%d]", path, i), rule, commit)
		}
	case reflect.Map:
		c.point(path+" emptied", done(func() { v.Set(reflect.Zero(v.Type())) }))
		for _, key := range v.MapKeys() {
			val := reflect.New(v.Type().Elem()).Elem()
			val.Set(v.MapIndex(key))
			c.walk(val, fmt.Sprintf("%s[%v]", path, key), rule, func() { v.SetMapIndex(key, val); commit() })
		}
	case reflect.Pointer:
		c.point(path+" set to nil", done(func() { v.Set(reflect.Zero(v.Type())) }))
		if !v.IsNil() {
			c.walk(v.Elem(), "(*"+path+")", rule, commit)
		}
	case reflect.Interface:
		if v.IsNil() {
			return
		}
		inner := reflect.New(v.Elem().Type()).Elem()
		inner.Set(v.Elem())
		c.walk(inner, fmt.Sprintf("%s.(%s)", path, inner.Type().Name()), rule, func() { v.Set(inner); commit() })
	}
}

// checkKeyCovers fails when a change to a field of a configuration leaves the canonical key unchanged, unless
// keyRules leaves that field out: a field added to the state later is written by the key or abstracted on
// purpose. It also fails unless the branch's check usage is reduced to at least 1: usage 0 and 1 give the same key,
// 1 and 2 different ones.
func checkKeyCovers(t *testing.T) {
	t.Helper()
	var sc scenario
	fixture := keyFixture(t)
	base := string(sc.key(fixture, nil))
	counter := keyChange{target: -1}
	counter.walk(reflect.ValueOf(&fixture).Elem(), "world", keyPlain, func() {})
	for i := range counter.count {
		w := keyFixture(t)
		c := keyChange{target: i}
		c.walk(reflect.ValueOf(&w).Elem(), "world", keyPlain, func() {})
		if string(sc.key(w, nil)) == base {
			t.Errorf("changing %s leaves the canonical key unchanged", c.path)
		}
	}
	usage := func(n int) string {
		w := keyFixture(t)
		w.State.Branch.CheckUsage = n
		return string(sc.key(w, nil))
	}
	if usage(0) != usage(1) || usage(1) == usage(2) {
		t.Error("the canonical key does not reduce the check usage to at least 1")
	}
}

// envVariant is a variant of the environment that a scenario enables, and how a transition out of a configuration
// shows it.
type envVariant struct {
	name     string
	produced func(sc *scenario, from *world, t *transition[world, step]) bool
}

// urgentFlagUpdated shows an accepted update that sets the urgent flag of a boarding entry, or cancels it.
func urgentFlagUpdated(set bool) envVariant {
	name := "urgent flag cancelled"
	if set {
		name = "urgent flag set"
	}
	return envVariant{name, func(_ *scenario, from *world, t *transition[world, step]) bool {
		up, ok := t.label.input.(Update)
		if !ok || t.kind != kindUntangle || t.label.reply == nil || t.label.reply.Err != nil {
			return false
		}
		was, now := from.State.latestEntry(up.Unit), t.to.State.latestEntry(up.Unit)
		return was != nil && was.Urgent != set && now.Urgent == set
	}}
}

// landsAsLanded shows a boarding entry ending as landed on its base, at the answer to end as landed or later.
func landsAsLanded(name string, atAnswer bool) envVariant {
	return envVariant{name, func(_ *scenario, _ *world, t *transition[world, step]) bool {
		_, answer := t.label.input.(LandAsLandedAnswer)
		return answer == atAnswer && slices.ContainsFunc(t.label.events, func(ev Event) bool {
			l, ok := ev.(Landed)
			return ok && l.AsLanded
		})
	}}
}

// pollDueAlone shows a time advance that makes a conclusion read due and leaves every failure deadline as it was.
func pollDueAlone(_ *scenario, from *world, t *transition[world, step]) bool {
	if t.kind != kindTime || t.label.detail != pollDetail {
		return false
	}
	for i := range from.State.Reports {
		if expiry(from, &from.State.Reports[i]) != expiry(&t.to, &t.to.State.Reports[i]) {
			return false
		}
	}
	return slices.ContainsFunc(keptSegments(&from.State, from.Flights), func(i int) bool {
		g := &from.State.Segments[i]
		return !from.State.pollDue(g, from.Now) && t.to.State.pollDue(g, t.to.Now)
	})
}

// usageChanges shows a passed conclusion whose request ran another number of checks than the last one concluded.
func usageChanges(_ *scenario, from *world, t *transition[world, step]) bool {
	in, ok := t.label.input.(CheckConcluded)
	return ok && in.Conclusion == ConclusionPassed && from.State.Branch.CheckUsage > 0 &&
		len(in.Checks) != from.State.Branch.CheckUsage
}

// startsAboveCapacity shows a check started for a claim whose usage is above the platform's whole capacity.
func startsAboveCapacity(sc *scenario, from *world, t *transition[world, step]) bool {
	return max(from.State.Branch.CheckUsage, 1) > sc.capacity.total && slices.ContainsFunc(t.label.actions, func(a Action) bool {
		_, start := a.(StartCheck)
		return start
	})
}

// failsBehindSame shows a check failing in a file the segment changes while the same check failed on a segment ahead
// of it, reported as unclear rather than as a failure in the change.
func failsBehindSame(_ *scenario, from *world, t *transition[world, step]) bool {
	in, ok := t.label.input.(CheckFailed)
	s := &from.State
	if !ok || in.RequestClosed || len(t.to.State.Reports) == len(s.Reports) {
		return false
	}
	g := s.segmentByKey(in.Key, func(g *Segment) ActionKey { return g.CheckKey })
	if g == nil || t.to.State.Reports[len(s.Reports)].Reason != ReasonCheckFailedUnclear {
		return false
	}
	return slices.ContainsFunc(in.Failures, func(f CheckFailure) bool {
		return f.Class == FailureTestOrCode && slices.Contains(f.Files, "changed") &&
			slices.ContainsFunc(s.Segments, func(a Segment) bool {
				return onTrain(a.Status) && a.Position < g.Position && slices.Contains(a.FailedChecks, f.Check)
			})
	})
}

// voids shows a segment voided for reason.
func voids(reason VoidReason) envVariant {
	return envVariant{"Voided " + string(reason), func(_ *scenario, _ *world, t *transition[world, step]) bool {
		return slices.ContainsFunc(t.label.events, func(ev Event) bool {
			v, ok := ev.(Voided)
			return ok && v.Reason == reason
		})
	}}
}

// TestEnvironmentVariants checks that each variant a scenario enables in the environment is explored in a small
// scenario of one or two units that passes every checker, the explanation of every round included. Each ceiling is
// at most 1.2 times the states the scenario reached when its bounds were chosen.
func TestEnvironmentVariants(t *testing.T) {
	one, two := []scenarioUnit{regularUnit("a")}, []scenarioUnit{regularUnit("a"), regularUnit("b")}
	for _, c := range []struct {
		name     string
		sc       scenario
		variants []envVariant
	}{
		{
			"urgent-updates",
			scenario{units: one, budget: budget{budgetUpdate: 2}, urgentUpdates: true, ceiling: 104},
			[]envVariant{urgentFlagUpdated(true), urgentFlagUpdated(false)},
		},
		{"land-as-landed", scenario{
			units:  []scenarioUnit{regularUnit("a"), regularUnit("b", Dependency{Unit: "a", Step: DependencyBoarded})},
			budget: budget{budgetNoChange: 1}, landAsLanded: true, ceiling: 1344,
		}, []envVariant{
			landsAsLanded("end as landed on a landed base", true), landsAsLanded("end as landed once the base lands", false),
		}},
		{"waived-landing-refused", scenario{
			units: one, budget: budget{budgetCheckFailure: 1, budgetLandingRefused: 1}, waives: true, ceiling: 736,
		}, []envVariant{voids(VoidWaivedLandingRefused)}},
		{
			"poll-step",
			scenario{units: one, budget: budget{budgetPending: 1}, pollStep: true, ceiling: 30},
			[]envVariant{{"poll interval passed alone", pollDueAlone}},
		},
		{"usages", scenario{
			units:    []scenarioUnit{regularUnit("a"), {unit: "b", priority: PriorityRegular, usage: 3}},
			capacity: &platformCapacity{total: 2, usage: 1}, ceiling: 270,
		}, []envVariant{
			{"usages differing by unit", usageChanges}, {"a claim above the whole capacity starting", startsAboveCapacity},
		}},
		{"failure-behind", scenario{
			units: two, budget: budget{budgetInfrastructure: 1, budgetCheckFailure: 1}, failBehind: true, ceiling: 1308,
		}, []envVariant{{"a check failing behind a segment it failed on", failsBehindSame}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			c.sc.params = quickParams()
			plain := c.sc
			explained := explainRounds(&c.sc)
			seen := make([]bool, len(c.variants))
			g, err := c.sc.checkObserved(func(from *world, tr *transition[world, step]) {
				for i, v := range c.variants {
					seen[i] = seen[i] || v.produced(&c.sc, from, tr)
				}
			})
			t.Logf("%s: %v", c.name, g.stats)
			if err != nil {
				t.Fatal(err)
			}
			if err := explained(); err != nil {
				t.Fatal(explainViolation(plain, err))
			}
			for i, v := range c.variants {
				if !seen[i] {
					t.Errorf("no transition shows %s", v.name)
				}
			}
		})
	}
}
