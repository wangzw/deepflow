package core

import (
	"cmp"
	"slices"
	"time"
)

// WaitOn names what a boarding entry or a segment on the train directly waits for.
type WaitOn string

// The things waited for. Each names the Wait fields it sets besides On and Since.
const (
	// WaitOnUnitAhead sets Unit, the unit of the entry taken just before in the queue; the entry in the build slot
	// counts, and an urgent entry during a breakage waits for the previous urgent one.
	WaitOnUnitAhead WaitOn = "unit_ahead"
	// WaitOnDependency sets Unit and Until of a dependency not yet met.
	WaitOnDependency WaitOn = "dependency"
	// WaitOnHeldInBase sets Unit, a held unit whose segment is in the base a land-as-landed answer waits for.
	WaitOnHeldInBase WaitOn = "held_in_base"
	// WaitOnOwnUnit sets Unit, the entry's own unit, while the entry is held or awaits an answer.
	WaitOnOwnUnit WaitOn = "own_unit"
	// WaitOnSegment sets Segment, a segment on the train.
	WaitOnSegment WaitOn = "segment"
	// WaitOnAction sets Action, the key of an action the state waits for the result of.
	WaitOnAction WaitOn = "action"
	// WaitOnBuild is the entry's own build.
	WaitOnBuild WaitOn = "build"
	// WaitOnCheck is the segment's own check.
	WaitOnCheck WaitOn = "check"
	// WaitOnTargetBroken is the target branch's breakage.
	WaitOnTargetBroken WaitOn = "target_broken"
	// WaitOnTargetMissing is the target branch that does not exist, for the queued entry whose turn to build has
	// come: it is reported unless the branch appears first.
	WaitOnTargetMissing WaitOn = "target_missing"
	// WaitOnPaused is the project's pause.
	WaitOnPaused WaitOn = "paused"
	// WaitOnProjectSandbox is the project sandbox reported unusable.
	WaitOnProjectSandbox WaitOn = "project_sandbox"
)

// Wait is one thing a boarding entry or a segment on the train directly waits for. Which fields are set follows
// On. Since is when the wait began as far as the state tells; zero when it does not.
type Wait struct {
	On      WaitOn
	Unit    UnitRef
	Until   DependencyStep
	Segment SegmentID
	Action  ActionKey
	Since   time.Time
}

// WaitReason summarises for display why a boarding entry does not progress.
type WaitReason string

// The display reasons.
const (
	// WaitingHead means the entry is behind the unit in EntryExplanation.Behind.
	WaitingHead           WaitReason = "head"
	WaitingTrainFull      WaitReason = "train_full"
	WaitingFailedSegment  WaitReason = "failed_segment"
	WaitingTargetBroken   WaitReason = "target_broken"
	WaitingTargetMissing  WaitReason = "target_missing"
	WaitingHeld           WaitReason = "held"
	WaitingPaused         WaitReason = "paused"
	WaitingDependency     WaitReason = "dependency"
	WaitingAnswer         WaitReason = "answer"
	WaitingBaseLanding    WaitReason = "base_landing"
	WaitingProjectSandbox WaitReason = "project_sandbox"
)

// BlockPlace is where a held entry that blocks others stands.
type BlockPlace string

// The places a blocking entry stands.
const (
	BlockQueueHead BlockPlace = "queue_head"
	BlockBuildSlot BlockPlace = "build_slot"
	BlockOnTrain   BlockPlace = "on_train"
)

// Blocking describes a held entry that occupies a place others wait for. Since is the entry's BlockingSince.
// SegmentsBehind counts the segments on the train behind its segment; EntriesBehind counts the queued entries
// behind it, the entries waiting for a land-as-landed base that holds its segment included.
type Blocking struct {
	Place          BlockPlace
	Since          time.Time
	SegmentsBehind int
	EntriesBehind  int
}

// EntryExplanation is what one boarding entry waits for. Waits holds each thing it directly waits for. Reason and
// Behind summarise them for display: Reason follows the first of held, paused, awaiting an answer (target missing
// when the open report's reason is ReasonTargetMissing), waiting for a land-as-landed base, a dependency, the unit
// ahead (with Behind), the breakage, the missing target branch, a segment of a queued entry (failed segment when
// that segment failed, train full otherwise) and the project sandbox that applies, and is empty when none does. Blocking is nil unless the
// entry blocks others. Unmet lists the dependencies not met under the rule that applies to the entry, nil for an
// entry waiting for a land-as-landed base; HeldInBase lists the held units whose segments are in that base.
type EntryExplanation struct {
	Reason     WaitReason
	Behind     UnitRef
	Waits      []Wait
	Blocking   *Blocking
	Unmet      []Dependency
	HeldInBase []UnitRef
}

// Explanation is what the boarding entries and segments of one target branch wait for. Queue holds the queued
// entries in queue order: priority entries not held, then held priority entries, then regular ones, each by
// sequence number. Entries has the unfinished entries and the alighted ones whose script step still runs;
// Segments has the segments on the train. A segment that claims capacity and waits for nothing else has no wait:
// its place in the capacity order comes from merging the Claims of every target branch with CompareClaims.
// UrgentWaits has, during a breakage, each queued urgent entry whose dependencies have not all landed, with the
// units it waits for.
type Explanation struct {
	NextBase    CommitRef
	Queue       []SequenceNumber
	Entries     map[SequenceNumber]EntryExplanation
	Segments    map[SegmentID][]Wait
	Claims      []CapacityClaim
	UrgentWaits map[SequenceNumber][]UnitRef
}

// Explain derives what each boarding entry and each segment on the train of s waits for, from the rules Round
// applies. It does not modify s.
func Explain(s State) Explanation {
	x := &explainer{s: &s, train: s.trainOrder(), queue: s.queueOrder()}
	x.out = Explanation{
		NextBase:    s.nextBase(),
		Entries:     map[SequenceNumber]EntryExplanation{},
		Segments:    map[SegmentID][]Wait{},
		Claims:      CapacityClaims(s),
		UrgentWaits: map[SequenceNumber][]UnitRef{},
	}
	for _, e := range x.queue {
		x.out.Queue = append(x.out.Queue, e.Sequence)
	}
	for i := range s.Entries {
		if e := &s.Entries[i]; e.unfinished() || e.Status == EntryAlighted && e.Build != nil {
			x.out.Entries[e.Sequence] = x.entry(e)
		}
	}
	for n, i := range x.train {
		x.out.Segments[s.Segments[i].ID] = x.segment(n)
	}
	return x.out
}

type explainer struct {
	s *State
	// train holds the indexes of the segments on the train, front first.
	train []int
	// queue holds the queued entries in queue order.
	queue []*BoardingEntry
	out   Explanation
}

// queueOrder returns the queued entries in the order queueHead picks its candidates.
func (s *State) queueOrder() []*BoardingEntry {
	var q []*BoardingEntry
	for i := range s.Entries {
		if s.Entries[i].Status == EntryQueued {
			q = append(q, &s.Entries[i])
		}
	}
	slices.SortStableFunc(q, func(a, b *BoardingEntry) int {
		return cmp.Or(cmp.Compare(headRank(a), headRank(b)), cmp.Compare(a.Sequence, b.Sequence))
	})
	return q
}

func (x *explainer) entry(e *BoardingEntry) EntryExplanation {
	s := x.s
	var ex EntryExplanation
	if e.Status == EntryAlighted {
		ex.Waits = buildActions(e)
		return ex
	}
	if w, ok := x.ownUnit(e); ok {
		ex.Waits = append(ex.Waits, w)
	}
	if s.Paused {
		ex.Waits = append(ex.Waits, Wait{On: WaitOnPaused, Since: s.PausedAt})
	}
	if e.LandAsLandedBase == "" {
		ex.Unmet = x.unmet(e)
	}
	switch e.Status {
	case EntryQueued:
		ex.Waits = append(ex.Waits, x.queued(e, &ex)...)
	case EntryBuilding:
		if e.Held || s.Paused {
			ex.Waits = append(ex.Waits, buildActions(e)...)
		} else {
			ex.Waits = append(ex.Waits, Wait{On: WaitOnBuild, Since: e.Since})
		}
	case EntryOnTrain:
		if g := s.firstSegment(e.Sequence); g != nil {
			ex.Waits = append(ex.Waits, Wait{On: WaitOnSegment, Segment: g.ID, Since: e.Since})
		}
	}
	ex.Reason, ex.Behind = x.reason(e, ex.Waits)
	ex.Blocking = x.blocking(e)
	return ex
}

// ownUnit is the wait of e, or of its segment, on e's unit: while e is held, since the hold; while it awaits an
// answer, since the report.
func (x *explainer) ownUnit(e *BoardingEntry) (Wait, bool) {
	switch {
	case e.Held:
		return Wait{On: WaitOnOwnUnit, Unit: e.Unit, Since: e.HeldAt}, true
	case e.Status == EntryAwaitingAnswer:
		since := e.Since
		if r := x.s.reportByNumber(e.Report); r != nil {
			since = r.IssuedAt
		}
		return Wait{On: WaitOnOwnUnit, Unit: e.Unit, Since: since}, true
	}
	return Wait{}, false
}

// buildActions are the waits on the actions in flight on e's build.
func buildActions(e *BoardingEntry) []Wait {
	var ws []Wait
	if b := e.Build; b != nil {
		for _, k := range []ActionKey{b.StepKey, b.ContainsKey, b.CredentialsKey} {
			if k != "" {
				ws = append(ws, Wait{On: WaitOnAction, Action: k})
			}
		}
	}
	return ws
}

// unmet returns e's dependencies that are not met: during a breakage an urgent entry needs every dependency landed.
func (x *explainer) unmet(e *BoardingEntry) []Dependency {
	s := x.s
	var out []Dependency
	for _, dep := range e.Dependencies {
		if s.Branch.Broken && e.Urgent {
			dep.Step = DependencyLanded
		}
		if !s.dependencyMet(dep) {
			out = append(out, dep)
		}
	}
	return out
}

func (x *explainer) queued(e *BoardingEntry, ex *EntryExplanation) []Wait {
	s := x.s
	urgent := s.Branch.Broken && e.Urgent
	switch {
	case s.awaitingBase(e):
		return x.baseWaits(e, ex)
	case len(ex.Unmet) > 0:
		var ws []Wait
		for _, dep := range ex.Unmet {
			ws = append(ws, Wait{On: WaitOnDependency, Unit: dep.Unit, Until: dep.Step, Since: e.Since})
			if urgent {
				x.out.UrgentWaits[e.Sequence] = append(x.out.UrgentWaits[e.Sequence], dep.Unit)
			}
		}
		return ws
	case urgent && e.Held:
		return nil
	case s.Branch.Missing && e == s.nextToBuild():
		return []Wait{{On: WaitOnTargetMissing}}
	case urgent:
		return x.urgentTurn(e)
	}
	return x.turn(e)
}

// baseWaits are the waits of e on the segments of its land-as-landed base that have not landed and on the held
// units among them, or, for a base the state cannot place, on the observation of the target branch.
func (x *explainer) baseWaits(e *BoardingEntry, ex *EntryExplanation) []Wait {
	var ws []Wait
	for _, g := range x.baseSegments(e.LandAsLandedBase) {
		ws = append(ws, Wait{On: WaitOnSegment, Segment: g.ID, Since: e.Since})
		if o := x.s.entryBySequence(g.Entry); o != nil && o.Held && !slices.Contains(ex.HeldInBase, o.Unit) {
			ex.HeldInBase = append(ex.HeldInBase, o.Unit)
		}
	}
	for _, u := range ex.HeldInBase {
		ws = append(ws, Wait{On: WaitOnHeldInBase, Unit: u, Since: e.Since})
	}
	if _, known := x.s.baseOnTarget(e.LandAsLandedBase); !known && x.s.Branch.TipRead != "" {
		ws = append(ws, Wait{On: WaitOnAction, Action: x.s.Branch.TipRead})
	}
	return ws
}

// baseSegments returns the segments on the train from the head up to the one whose tip is base; nil when no
// segment on the train has that tip.
func (x *explainer) baseSegments(base CommitRef) []*Segment {
	for n, i := range x.train {
		if x.s.Segments[i].Tip != base {
			continue
		}
		out := make([]*Segment, 0, n+1)
		for _, j := range x.train[:n+1] {
			out = append(out, &x.s.Segments[j])
		}
		return out
	}
	return nil
}

// turn is what a queued entry whose dependencies are met waits for in the queue of entries that are not urgent
// during a breakage: the candidate before it, or what keeps the head from starting.
func (x *explainer) turn(e *BoardingEntry) []Wait {
	s := x.s
	var ahead *BoardingEntry
	for _, q := range x.queue {
		if q == e {
			break
		}
		if !s.awaitingBase(q) && s.dependenciesMet(q) && (!s.Branch.Broken || !q.Urgent) {
			ahead = q
		}
	}
	if ahead != nil {
		return []Wait{{On: WaitOnUnitAhead, Unit: ahead.Unit, Since: e.Since}}
	}
	if s.Branch.Broken {
		return []Wait{{On: WaitOnTargetBroken}}
	}
	var ws []Wait
	if b := x.activeBuild(); b != nil {
		ws = append(ws, behindBuild(b, e)...)
	}
	count, _ := s.segmentCount()
	if head := s.headSegment(); head != nil && count >= s.Params.MaxSegments {
		ws = append(ws, Wait{On: WaitOnSegment, Segment: head.ID, Since: e.Since})
	}
	for _, i := range x.train {
		g := &s.Segments[i]
		if g.Status == SegmentFailed && !slices.ContainsFunc(ws, func(w Wait) bool { return w.On == WaitOnSegment && w.Segment == g.ID }) {
			ws = append(ws, Wait{On: WaitOnSegment, Segment: g.ID, Since: e.Since})
			break
		}
	}
	if count == 0 && s.fetchedTipDiffers() && s.Branch.TipRead != "" {
		ws = append(ws, Wait{On: WaitOnAction, Action: s.Branch.TipRead})
	}
	if p := s.YieldPreparation; p != nil {
		for _, k := range []ActionKey{p.ResumeKey, p.CredentialsKey} {
			if k != "" {
				ws = append(ws, Wait{On: WaitOnAction, Action: k})
			}
		}
		if s.Sandbox.RefusedMount != "" || len(s.Sandbox.MissingCredentials) > 0 {
			ws = append(ws, Wait{On: WaitOnProjectSandbox})
		}
	}
	return ws
}

// urgentTurn is what a queued urgent entry that is not passed over waits for during a breakage: the urgent entry
// before it, or what keeps the first from starting.
func (x *explainer) urgentTurn(e *BoardingEntry) []Wait {
	s := x.s
	var ahead *BoardingEntry
	for _, q := range x.queue {
		if q == e {
			break
		}
		if q.Urgent && !s.passedOver(q) {
			ahead = q
		}
	}
	if ahead != nil {
		return []Wait{{On: WaitOnUnitAhead, Unit: ahead.Unit, Since: e.Since}}
	}
	var ws []Wait
	var first *BoardingEntry
	for i := range s.Entries {
		o := &s.Entries[i]
		if o.Urgent && o.unfinished() && !s.passedOver(o) && (o.Status != EntryQueued || s.hasSegmentOnTrain(o.Sequence)) {
			first = o
			ws = append(ws, Wait{On: WaitOnUnitAhead, Unit: o.Unit, Since: e.Since})
			break
		}
	}
	if b := x.activeBuild(); b != nil && b != first {
		ws = append(ws, behindBuild(b, e)...)
	}
	if s.fetchedTipDiffers() && s.Branch.TipRead != "" {
		ws = append(ws, Wait{On: WaitOnAction, Action: s.Branch.TipRead})
	}
	return ws
}

// activeBuild returns the entry whose build holds the build slot: a building entry, or an alighted one whose step
// still runs; nil when none.
func (x *explainer) activeBuild() *BoardingEntry {
	for i := range x.s.Entries {
		if x.s.Entries[i].Build != nil {
			return &x.s.Entries[i]
		}
	}
	return nil
}

// behindBuild is the wait of e on the build b that holds the build slot: on b's unit while b builds, on its step
// once b alighted.
func behindBuild(b, e *BoardingEntry) []Wait {
	if b.Status == EntryAlighted {
		return buildActions(b)
	}
	return []Wait{{On: WaitOnUnitAhead, Unit: b.Unit, Since: e.Since}}
}

func (x *explainer) segment(n int) []Wait {
	s := x.s
	g := &s.Segments[x.train[n]]
	e := s.entryBySequence(g.Entry)
	var ws []Wait
	if e != nil {
		if w, ok := x.ownUnit(e); ok {
			ws = append(ws, w)
		}
	}
	if s.Paused {
		ws = append(ws, Wait{On: WaitOnPaused, Since: s.PausedAt})
	}
	var ahead *Segment
	if n > 0 {
		ahead = &s.Segments[x.train[n-1]]
	}
	since := g.StatusTimes[g.Status]
	if e != nil && e.Since.After(since) {
		since = e.Since
	}
	switch g.Status {
	case SegmentChecking:
		ws = append(ws, Wait{On: WaitOnCheck, Since: g.StatusTimes[SegmentChecking]})
	case SegmentPassed:
		switch {
		case ahead != nil:
			ws = append(ws, Wait{On: WaitOnSegment, Segment: ahead.ID, Since: since})
		case g.Landing != "" && g.LandingUnknown && s.Branch.TipRead != "":
			ws = append(ws, Wait{On: WaitOnAction, Action: s.Branch.TipRead})
		case g.Landing != "":
			ws = append(ws, Wait{On: WaitOnAction, Action: g.Landing})
		}
	case SegmentFailed:
		switch {
		case g.CheckKey != "":
			ws = append(ws, Wait{On: WaitOnAction, Action: g.CheckKey})
		case g.WaitingForAhead && ahead != nil:
			ws = append(ws, Wait{On: WaitOnSegment, Segment: ahead.ID, Since: since})
		}
	}
	if s.Branch.Broken && !g.Urgent && g.Status != SegmentChecking {
		ws = append(ws, Wait{On: WaitOnTargetBroken})
	}
	return ws
}

// reason summarises the waits ws of e for display, with the unit it is behind.
func (x *explainer) reason(e *BoardingEntry, ws []Wait) (WaitReason, UnitRef) {
	s := x.s
	find := func(on WaitOn) *Wait {
		if i := slices.IndexFunc(ws, func(w Wait) bool { return w.On == on }); i >= 0 {
			return &ws[i]
		}
		return nil
	}
	switch {
	case e.Held && find(WaitOnOwnUnit) != nil:
		return WaitingHeld, ""
	case find(WaitOnPaused) != nil:
		return WaitingPaused, ""
	case e.Status == EntryAwaitingAnswer && find(WaitOnOwnUnit) != nil:
		if r := s.reportByNumber(e.Report); r != nil && r.Reason == ReasonTargetMissing {
			return WaitingTargetMissing, ""
		}
		return WaitingAnswer, ""
	case s.awaitingBase(e) && (find(WaitOnSegment) != nil || find(WaitOnHeldInBase) != nil):
		return WaitingBaseLanding, ""
	case find(WaitOnDependency) != nil:
		return WaitingDependency, ""
	case find(WaitOnUnitAhead) != nil:
		return WaitingHead, find(WaitOnUnitAhead).Unit
	case find(WaitOnTargetBroken) != nil:
		return WaitingTargetBroken, ""
	case find(WaitOnTargetMissing) != nil:
		return WaitingTargetMissing, ""
	case e.Status == EntryQueued && find(WaitOnSegment) != nil:
		if g := s.segmentByID(find(WaitOnSegment).Segment); g != nil && g.Status == SegmentFailed {
			return WaitingFailedSegment, ""
		}
		return WaitingTrainFull, ""
	case find(WaitOnProjectSandbox) != nil:
		return WaitingProjectSandbox, ""
	}
	return "", ""
}

// blocking describes e when it blocks others, nil otherwise.
func (x *explainer) blocking(e *BoardingEntry) *Blocking {
	if e.BlockingSince.IsZero() {
		return nil
	}
	s := x.s
	b := &Blocking{Place: BlockQueueHead, Since: e.BlockingSince}
	g := s.firstSegment(e.Sequence)
	switch {
	case g != nil:
		b.Place = BlockOnTrain
		for _, i := range x.train {
			if s.Segments[i].Position > g.Position {
				b.SegmentsBehind++
			}
		}
	case e.Status == EntryBuilding:
		b.Place = BlockBuildSlot
	}
	behind := b.Place != BlockQueueHead
	for _, q := range x.queue {
		switch {
		case q == e:
			behind = true
		case s.awaitingBase(q):
			if g != nil && slices.Contains(x.baseSegments(q.LandAsLandedBase), g) {
				b.EntriesBehind++
			}
		case behind:
			b.EntriesBehind++
		}
	}
	return b
}
