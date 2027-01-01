package derive

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// propertySeeds is the number of fixed seeds, 1 to propertySeeds, each
// property runs on.
const propertySeeds = 300

// generator builds random ledgers and writes. Each action changes book in
// place and records its rows in w; the records it deletes, removes or
// releases are taken from base, which is book itself while a ledger is built.
type generator struct {
	rng        *rand.Rand
	book, base *model.Book
	w          model.Writes
	now        time.Time
	last       int
	events     int
	// density adds to the chance of an action adding a constraint, so that
	// ledgers range from few constraints to many.
	density int
}

// randomLedger returns a generator whose book is a random ledger in projects P
// and Q: one or two tasks, up to five units and four work items, up to 40
// events, with constraints, holds, decisions, deletions and corrections, each
// action a minute after the one before.
func randomLedger(rng *rand.Rand) *generator {
	b := &model.Book{
		Items:        map[ids.ItemID]ledger.ItemRecord{},
		Events:       map[ids.ItemID][]ledger.EventRecord{},
		Holds:        map[ids.HoldID]ledger.HoldRecord{},
		PlanVersions: map[ids.ItemID][]ledger.PlanVersionRecord{},
		Submissions:  map[ids.SubmissionID]ledger.SubmissionRecord{},
		Decisions:    map[ids.DecisionID]ledger.DecisionRecord{},
		Pendings:     map[ids.PendingID]ledger.PendingRecord{},
		Projects:     map[ids.ProjectID]bool{fixtureProject: true, otherProject: true},
	}
	g := &generator{rng: rng, book: b, base: b, now: fixtureBase, density: rng.IntN(5)}
	g.item(ledger.ItemTask, "")
	if rng.IntN(2) == 0 {
		g.tick()
		g.item(ledger.ItemTask, "")
	}
	g.tick()
	g.item(ledger.ItemUnit, g.pick(ledger.ItemTask))
	for budget, steps := 25+rng.IntN(16), 0; g.events < budget && steps < 200; steps++ {
		g.tick()
		g.action()
	}
	return g
}

func (g *generator) action() {
	switch n := g.rng.IntN(20 + g.density); {
	case n >= 20:
		g.addConstraint()
	case n == 0 && g.rng.IntN(2) == 0 && len(g.items(ledger.ItemUnit)) < 5:
		g.item(ledger.ItemUnit, g.pick(ledger.ItemTask))
	case n == 1 && len(g.items(ledger.ItemWorkItem)) < 4:
		g.item(ledger.ItemWorkItem, g.pick(ledger.ItemUnit))
	case n < 6:
		g.randomEvent(g.pick(ledger.ItemUnit), g.rng.IntN(3) == 0)
	case n < 8:
		g.randomEvent(g.pick(ledger.ItemTask), g.rng.IntN(3) == 0)
	case n < 12:
		g.randomEvent(g.pick(ledger.ItemTask, ledger.ItemUnit, ledger.ItemWorkItem), g.rng.IntN(3) == 0)
	case n == 12:
		g.addConstraint()
	case n == 13:
		g.removeConstraint()
	case n == 14:
		g.placeHold()
	case n == 15:
		g.releaseHold()
	case n == 16:
		g.decide()
	case n < 19:
		g.deleteEvent("")
	default:
		g.correct()
	}
}

// randomWrite returns the ledger and one random write on it: two to six
// actions among new events, an ending of an open unit among them, deletions,
// added and removed constraints, placed and released holds and a new unit
// under a task, all at the same time.
func (g *generator) randomWrite() (*model.Book, model.Writes) {
	before := g.book
	g.book, g.base, g.w = copyBook(before), before, model.Writes{}
	g.tick()
	for range 2 + g.rng.IntN(5) {
		switch g.rng.IntN(10) {
		case 0, 1, 2:
			g.randomEvent(g.counterpart(), true)
		case 3:
			g.deleteEvent(g.counterpart())
		case 4:
			g.addConstraint()
		case 5:
			g.removeConstraint()
		case 6:
			g.placeHold()
		case 7:
			g.releaseHold()
		case 8:
			g.item(ledger.ItemUnit, g.pick(ledger.ItemTask))
		default:
			g.endUnit()
		}
	}
	return before, g.w
}

// endUnit registers an event that ends a random unit that has not ended.
func (g *generator) endUnit() {
	open := slices.DeleteFunc(g.items(ledger.ItemUnit), func(id ids.ItemID) bool {
		return oracleStatus(g.book, id).Ended()
	})
	if len(open) > 0 {
		endings := []ledger.Payload{ledger.Landed{Base: "b", Tip: "t"}, ledger.Completed{}, ledger.Cancelled{}}
		g.event(open[g.rng.IntN(len(open))], endings[g.rng.IntN(len(endings))])
	}
}

// counterpart returns the counterpart of a random live constraint that is
// met, or of a random live constraint or hold not released, or a random item,
// each with about the same chance; for a work item, half the time its unit.
func (g *generator) counterpart() ids.ItemID {
	id := g.named()
	if rec := g.book.Items[id]; rec.Kind == ledger.ItemWorkItem && g.rng.IntN(2) == 0 {
		return rec.Parent
	}
	return id
}

func (g *generator) named() ids.ItemID {
	var named, met []ids.ItemID
	for _, c := range g.book.Constraints {
		if c.Removed == nil {
			named = append(named, c.Key.Counterpart)
			if v, _ := oracleValue(g.book, c.Key, time.Time{}); v == ledger.Met {
				met = append(met, c.Key.Counterpart)
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(g.book.Holds)) {
		if h := g.book.Holds[id]; h.Released == nil && h.Counterpart != "" {
			named = append(named, h.Counterpart)
		}
	}
	switch n := g.rng.IntN(3); {
	case n == 0 && len(met) > 0:
		return met[g.rng.IntN(len(met))]
	case n < 2 && len(named) > 0:
		return named[g.rng.IntN(len(named))]
	}
	return g.pick(ledger.ItemTask, ledger.ItemUnit, ledger.ItemWorkItem)
}

// copyBook copies b deeply enough for the generator's in-place actions to
// leave b unchanged.
func copyBook(b *model.Book) *model.Book {
	c := *b
	c.Items, c.Holds = maps.Clone(b.Items), maps.Clone(b.Holds)
	c.Submissions, c.Decisions = maps.Clone(b.Submissions), maps.Clone(b.Decisions)
	c.Events, c.PlanVersions = map[ids.ItemID][]ledger.EventRecord{}, map[ids.ItemID][]ledger.PlanVersionRecord{}
	for id, events := range b.Events {
		c.Events[id] = slices.Clone(events)
	}
	for id, versions := range b.PlanVersions {
		c.PlanVersions[id] = slices.Clone(versions)
	}
	c.Constraints = slices.Clone(b.Constraints)
	return &c
}

func (g *generator) tick() { g.now = g.now.Add(time.Minute) }

func (g *generator) id(prefix string) string {
	g.last++
	return fmt.Sprintf("%s-%d", prefix, g.last)
}

func (g *generator) items(kinds ...ledger.ItemKind) []ids.ItemID {
	var out []ids.ItemID
	for _, id := range slices.Sorted(maps.Keys(g.book.Items)) {
		if slices.Contains(kinds, g.book.Items[id].Kind) {
			out = append(out, id)
		}
	}
	return out
}

// pick returns a random item of one of the kinds.
func (g *generator) pick(kind ledger.ItemKind, more ...ledger.ItemKind) ids.ItemID {
	return g.pickOther("", append(more, kind)...)
}

// pickOther returns a random item of one of the kinds other than not, zero
// when there is none.
func (g *generator) pickOther(not ids.ItemID, kinds ...ledger.ItemKind) ids.ItemID {
	items := slices.DeleteFunc(g.items(kinds...), func(id ids.ItemID) bool { return id == not })
	if len(items) == 0 {
		return ""
	}
	return items[g.rng.IntN(len(items))]
}

func (g *generator) liveEvents() []ledger.EventRecord {
	var out []ledger.EventRecord
	for _, id := range slices.Sorted(maps.Keys(g.book.Events)) {
		for _, e := range g.book.Events[id] {
			if e.Deleted == nil {
				out = append(out, e)
			}
		}
	}
	return out
}

func (g *generator) item(kind ledger.ItemKind, parent ids.ItemID) {
	rec := ledger.ItemRecord{
		ID: ids.ItemID(g.id(string(kind))), Kind: kind, Project: fixtureProject, Parent: parent, Title: "title",
		CreatedAt: g.now, CreatedBy: fixtureEngine,
	}
	switch kind {
	case ledger.ItemTask:
		rec.Task = &ledger.TaskFields{TargetBranch: "main"}
		if len(g.items(ledger.ItemTask)) > 0 {
			rec.Project = otherProject
		}
	case ledger.ItemUnit:
		rec.Unit = &ledger.UnitFields{Priority: ledger.PriorityNormal}
	case ledger.ItemWorkItem:
		rec.WorkItem = &ledger.WorkItemFields{Number: "W1"}
	}
	if parent != "" {
		rec.Project = g.book.Items[parent].Project
	}
	g.book.Items[rec.ID] = rec
	g.w.Items = append(g.w.Items, rec)
	g.event(rec.ID, ledger.Created{})
}

// randomEvent registers on the item an event its current state makes
// plausible, among them an event that ends a task or unit only when ending is
// set, so that a ledger's units mostly get through plans, reviews and the
// train first.
func (g *generator) randomEvent(id ids.ItemID, ending bool) {
	kind := g.book.Items[id].Kind
	o := replayOracle(g.book, id, time.Time{})
	issue := ledger.IssueLinked{Issue: ledger.IssueRef{Ref: g.id("issue"), Link: "https://example.com/issue"}}
	var options, endings []ledger.Payload
	switch {
	case kind == ledger.ItemWorkItem:
		options = []ledger.Payload{ledger.Started{}, ledger.Completed{}, ledger.Cancelled{}}
	case o.status.Ended() && kind == ledger.ItemTask:
		options = []ledger.Payload{issue, ledger.Reopened{}}
	case o.status.Ended():
		options = []ledger.Payload{issue}
	case kind == ledger.ItemTask:
		options = []ledger.Payload{
			issue,
			ledger.NoMoreUnits{},
			ledger.VerificationPassed{Grounds: "checked"},
			ledger.VerificationFailed{Grounds: "broken"},
		}
		endings = []ledger.Payload{ledger.Completed{}, ledger.Cancelled{}}
	case o.status == ledger.StatusRegistered:
		options = []ledger.Payload{issue, ledger.Started{}, ledger.Started{}}
		endings = []ledger.Payload{ledger.Cancelled{}}
	default:
		options = []ledger.Payload{
			ledger.Submitted{Submission: ids.SubmissionID(g.id("submission"))},
			ledger.Reworked{},
			ledger.Boarded{TargetBranch: "main", Segment: "segment", Base: "b", Tip: "t"},
			ledger.Voided{Segment: "segment", Reason: "failed"},
			ledger.Unboarded{Reason: ledger.UnboardReasonWait},
		}
		if o.latest != "" {
			approved := ledger.Approved{Submission: o.latest, Approval: ids.ApprovalID(g.id("approval"))}
			options = append(options, approved, approved, ledger.Returned{
				Submission: o.latest, ReturnKind: ledger.ReturnKindReview.Values()[g.rng.IntN(2)], Issues: g.issues(),
			})
		}
		endings = []ledger.Payload{ledger.Landed{Base: "b", Tip: "t"}, ledger.Completed{}, ledger.Cancelled{}}
	}
	if ending {
		options = append(options, endings...)
	}
	if kind != ledger.ItemWorkItem && !o.status.Ended() {
		plans := g.planEvents(id, o)
		if o.current == 0 && g.rng.IntN(3) == 0 {
			options = nil
		}
		options = append(options, plans...)
	}
	g.event(id, options[g.rng.IntN(len(options))])
}

// planEvents are the plan events the item's versions make plausible: a new
// version, and the activation, three times as likely, failure or invalidation
// of the newest.
func (g *generator) planEvents(id ids.ItemID, o *oracleItem) []ledger.Payload {
	next := 1
	for _, r := range g.book.PlanVersions[id] {
		next = max(next, r.Version+1)
	}
	out := []ledger.Payload{ledger.PlanRegistered{Version: next}}
	if len(o.registered) == 0 {
		return out
	}
	newest := slices.Max(o.registered)
	if o.invalid[newest] {
		return out
	}
	out = append(out, ledger.PlanInvalidated{Version: newest, Invalidation: ledger.PlanInvalidationWithdrawn})
	if newest != o.current {
		activated := ledger.PlanActivated{Version: newest}
		out = append(out, activated, activated, activated,
			ledger.PlanFailed{Version: newest, Failure: ledger.PlanFailureValidation, Reason: "invalid"})
	}
	return out
}

func (g *generator) issues() []ledger.ReviewIssue {
	var out []ledger.ReviewIssue
	for _, id := range []string{"i1", "i2", "i3"} {
		if len(out) == 0 && id == "i3" || g.rng.IntN(2) == 0 {
			out = append(out, ledger.ReviewIssue{ID: id, Owner: ledger.IssueOwnerImplementation, Text: "fix " + id})
		}
	}
	return out
}

// event registers the event with the next Seq of its item, and the plan
// version or submission a plan-registered or submitted event registers.
func (g *generator) event(item ids.ItemID, p ledger.Payload) {
	seq := 0
	for _, e := range g.book.Events[item] {
		seq = max(seq, e.Seq)
	}
	e := ledger.EventRecord{
		ID: ids.EventID(g.id("event")), Item: item, Seq: seq + 1, Kind: p.Kind(), Payload: p,
		By: ledger.By{Registrant: fixtureEngine, Reason: "reason"}, At: g.now,
	}
	// A created event is never deleted, so a Book with events has live ones.
	if len(g.book.Events) > 0 && g.rng.IntN(3) == 0 {
		live := g.liveEvents()
		e.By.Cause = ledger.Cause{Kind: ledger.CauseKindEvent, Event: live[g.rng.IntN(len(live))].ID}
	}
	switch p := p.(type) {
	case ledger.PlanRegistered:
		v := ledger.PlanVersionRecord{
			Item: item, Version: p.Version, CopyPath: "plan.md", Digest: "digest", RegisteredAt: g.now,
			RegisteredBy: fixtureEngine,
		}
		g.book.PlanVersions[item] = append(g.book.PlanVersions[item], v)
		g.w.PlanVersions = append(g.w.PlanVersions, v)
	case ledger.Submitted:
		s := ledger.SubmissionRecord{
			ID: p.Submission, Unit: item, PlanVersion: 1, RegisteredAt: g.now, RegisteredBy: fixtureEngine,
		}
		g.book.Submissions[s.ID] = s
		g.w.Submissions = append(g.w.Submissions, s)
	}
	g.book.Events[item] = append(g.book.Events[item], e)
	g.w.Events = append(g.w.Events, e)
	g.events++
}

// unremoved returns the index in b of the unremoved constraint with key k, -1
// when there is none.
func unremoved(b *model.Book, k ledger.ConstraintKey) int {
	return slices.IndexFunc(b.Constraints, func(c ledger.ConstraintRecord) bool { return c.Key == k && c.Removed == nil })
}

func (g *generator) addConstraint() {
	waiting := g.pick(ledger.ItemUnit, ledger.ItemWorkItem)
	var k ledger.ConstraintKey
	if kind := g.book.Items[waiting].Kind; kind == ledger.ItemUnit && g.rng.IntN(3) == 0 {
		k = wait(waiting, g.pickOther(waiting, ledger.ItemUnit))
	} else {
		on := g.pickOther(waiting, ledger.ItemTask, ledger.ItemUnit, ledger.ItemWorkItem)
		untils := slices.Sorted(maps.Keys(oracleSteps[g.book.Items[on].Kind]))
		blocks := ledger.BlocksStart
		if kind == ledger.ItemUnit {
			blocks = blocks.Values()[g.rng.IntN(3)]
		}
		k = dependency(waiting, on, untils[g.rng.IntN(len(untils))], blocks)
	}
	if k.Counterpart == "" || unremoved(g.book, k) >= 0 || unremoved(g.base, k) >= 0 {
		return
	}
	c := ledger.ConstraintRecord{Key: k, Reason: "needs it", RegisteredAt: g.now, RegisteredBy: fixtureEngine}
	g.book.Constraints = append(g.book.Constraints, c)
	g.w.Constraints = append(g.w.Constraints, c)
}

// removeConstraint removes a random live constraint, two times in three one
// that limits its waiting item's start when there is one.
func (g *generator) removeConstraint() {
	var keys, start []ledger.ConstraintKey
	for _, c := range g.book.Constraints {
		if c.Removed == nil && unremoved(g.base, c.Key) >= 0 {
			keys = append(keys, c.Key)
			if c.Key.Kind == ledger.ConstraintWait || c.Key.Blocks == ledger.BlocksStart {
				start = append(start, c.Key)
			}
		}
	}
	if len(start) > 0 && g.rng.IntN(3) > 0 {
		keys = start
	}
	if len(keys) == 0 {
		return
	}
	k := keys[g.rng.IntN(len(keys))]
	r := ledger.Removal{At: g.now, By: fixtureEngine, Reason: "not needed"}
	g.book.Constraints[unremoved(g.book, k)].Removed = &r
	g.w.ConstraintRemovals = append(g.w.ConstraintRemovals, model.ConstraintRemoval{Key: k, Removal: r})
}

func (g *generator) placeHold() {
	h := ledger.HoldRecord{
		ID: ids.HoldID(g.id("hold")), Item: g.pick(ledger.ItemTask, ledger.ItemUnit), Reason: "waiting",
		Awaiting: ledger.HoldAwaiting{Change: "a change"}, PlacedAt: g.now, PlacedBy: fixtureEngine,
	}
	if g.rng.IntN(3) > 0 {
		h.Counterpart = g.pickOther(h.Item, ledger.ItemTask, ledger.ItemUnit, ledger.ItemWorkItem)
	}
	g.book.Holds[h.ID] = h
	g.w.Holds = append(g.w.Holds, h)
}

func (g *generator) releaseHold() {
	var open []ids.HoldID
	for _, id := range slices.Sorted(maps.Keys(g.book.Holds)) {
		if h, ok := g.base.Holds[id]; ok && h.Released == nil && g.book.Holds[id].Released == nil {
			open = append(open, id)
		}
	}
	if len(open) == 0 {
		return
	}
	h := g.book.Holds[open[g.rng.IntN(len(open))]]
	r := ledger.Removal{At: g.now, By: fixtureEngine, Reason: "resolved"}
	h.Released = &r
	g.book.Holds[h.ID] = h
	g.w.HoldReleases = append(g.w.HoldReleases, model.HoldRelease{Hold: h.ID, Removal: r})
}

// decide registers a decision of the project or, rejecting review issues, of
// a unit.
func (g *generator) decide() {
	d := ledger.DecisionRecord{
		ID: ids.DecisionID(g.id("decision")), Project: fixtureProject, Source: ledger.DecisionSourceSession,
		Question: "question", Choice: "choice", RegisteredAt: g.now, By: ledger.By{Registrant: fixtureEngine},
	}
	if g.rng.IntN(4) > 0 {
		d.Item = g.pick(ledger.ItemUnit)
		d.Project = g.book.Items[d.Item].Project
		for _, issue := range g.issues() {
			d.RejectedIssues = append(d.RejectedIssues, issue.ID)
		}
	}
	g.book.Decisions[d.ID] = d
}

// deleteEvent deletes a random live event of the item, of any item when item
// is zero, that may be deleted and, as loading does, marks the events it
// caused.
func (g *generator) deleteEvent(item ids.ItemID) {
	var candidates []ledger.EventRecord
	for _, e := range g.liveEvents() {
		inBase := false
		for _, events := range g.base.Events {
			inBase = inBase || slices.ContainsFunc(events, func(b ledger.EventRecord) bool { return b.ID == e.ID })
		}
		if inBase && (item == "" || e.Item == item) && e.Kind.Deletable(g.book.Items[e.Item].Kind) {
			candidates = append(candidates, e)
		}
	}
	if len(candidates) == 0 {
		return
	}
	id := candidates[g.rng.IntN(len(candidates))].ID
	d := ledger.Deletion{At: g.now, By: fixtureEngine, Reason: "registered by mistake"}
	for _, events := range g.book.Events {
		for i := range events {
			if events[i].ID == id {
				events[i].Deleted = &d
			}
			if c := events[i].By.Cause; c.Kind == ledger.CauseKindEvent && c.Event == id {
				events[i].CauseDeleted = true
			}
		}
	}
	g.w.Deletions = append(g.w.Deletions, model.EventDeletion{Event: id, Deletion: d})
}

// correct corrects the question of a random decision, or the reason of a
// random live event or the text of a returned issue.
func (g *generator) correct() {
	fix := ledger.CorrectionRecord{At: g.now, By: fixtureEngine, Reason: "wrong text"}
	if decisions := slices.Sorted(maps.Keys(g.book.Decisions)); len(decisions) > 0 && g.rng.IntN(3) == 0 {
		d := g.book.Decisions[decisions[g.rng.IntN(len(decisions))]]
		old := d.Question
		fix.Decision = &ledger.DecisionFix{Question: &old}
		d.Question, d.Corrections = "corrected question", append(slices.Clone(d.Corrections), fix)
		g.book.Decisions[d.ID] = d
		return
	}
	live := g.liveEvents()
	target := live[g.rng.IntN(len(live))]
	events := g.book.Events[target.Item]
	e := &events[slices.IndexFunc(events, func(x ledger.EventRecord) bool { return x.ID == target.ID })]
	if p, ok := e.Payload.(ledger.Returned); ok {
		issues := slices.Clone(p.Issues)
		fix.Event = &ledger.EventFix{IssueTexts: map[string]string{issues[0].ID: issues[0].Text}}
		issues[0].Text, p.Issues = "corrected text", issues
		e.Payload = p
	} else {
		old := e.By.Reason
		fix.Event = &ledger.EventFix{Reason: &old}
		e.By.Reason = "corrected reason"
	}
	e.Corrections = append(e.Corrections, fix)
}

// surviving returns b with its deleted events removed, their Seq gaps kept,
// and its correction records dropped; each item's events are shuffled.
func surviving(b *model.Book, rng *rand.Rand) *model.Book {
	s := *b
	s.Events, s.Decisions = map[ids.ItemID][]ledger.EventRecord{}, map[ids.DecisionID]ledger.DecisionRecord{}
	for _, id := range slices.Sorted(maps.Keys(b.Events)) {
		var kept []ledger.EventRecord
		for _, e := range b.Events[id] {
			if e.Deleted == nil {
				e.Corrections = nil
				kept = append(kept, e)
			}
		}
		rng.Shuffle(len(kept), func(i, j int) { kept[i], kept[j] = kept[j], kept[i] })
		s.Events[id] = kept
	}
	for id, d := range b.Decisions {
		d.Corrections = nil
		s.Decisions[id] = d
	}
	return &s
}

// namedValue is a derived value with the function and argument it comes
// from.
type namedValue struct {
	function string
	argument any
	value    any
}

func (v namedValue) name() string { return fmt.Sprintf("%s(%+v)", v.function, v.argument) }

// derivedValues returns what the package derives from b, in a fixed order: per
// item its view, its plans and, for a task its verdict, for a unit when it can
// start; per constraint its value. It returns the first error met.
func derivedValues(b *model.Book) ([]namedValue, error) {
	var (
		out   []namedValue
		first error
	)
	add := func(function string, argument, v any, err error) {
		out = append(out, namedValue{function, argument, v})
		if err != nil && first == nil {
			first = fmt.Errorf("%s: %w", out[len(out)-1].name(), err)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(b.Items)) {
		view, err := ItemView(b, id)
		add("ItemView", id, view, err)
		plans, err := Plans(b, id)
		add("Plans", id, plans, err)
		switch b.Items[id].Kind {
		case ledger.ItemTask:
			verdict, verdictErr := Verdict(b, id)
			add("Verdict", id, verdict, verdictErr)
		case ledger.ItemUnit:
			at, ok, startErr := StartableAt(b, id)
			add("StartableAt", id, startable{At: at, OK: ok}, startErr)
		}
	}
	for _, c := range b.Constraints {
		v, err := Value(b, c)
		add("Value", c.Key, v, err)
	}
	return out, first
}

// oracleValues returns the oracle's values in the order of derivedValues.
func oracleValues(b *model.Book) []namedValue {
	var out []namedValue
	for _, id := range slices.Sorted(maps.Keys(b.Items)) {
		out = append(out, namedValue{value: oracleView(b, id)}, namedValue{value: oraclePlans(b, id)})
		switch b.Items[id].Kind {
		case ledger.ItemTask:
			out = append(out, namedValue{value: oracleVerdict(b, id)})
		case ledger.ItemUnit:
			out = append(out, namedValue{value: oracleStartable(b, id)})
		}
	}
	for _, c := range b.Constraints {
		var v ledger.ConstraintValue
		if c.Removed == nil {
			v, _ = oracleValue(b, c.Key, time.Time{})
		}
		out = append(out, namedValue{value: v})
	}
	return out
}

// liveSubmissions leaves out of the plans among values the submissions whose
// submitted event is deleted, which the surviving records do not hold.
func liveSubmissions(values []namedValue) []namedValue {
	out := slices.Clone(values)
	for i, v := range out {
		if p, ok := v.value.(ledger.ItemPlans); ok {
			p.Submissions = slices.DeleteFunc(slices.Clone(p.Submissions), func(s ledger.Submission) bool { return s.Deleted })
			if len(p.Submissions) == 0 {
				p.Submissions = nil
			}
			out[i].value = p
		}
	}
	return out
}

// mismatch names the first value of got that differs from the one at the same
// place in want and, for a struct, its first differing field.
func mismatch(got, want []namedValue) string {
	shown := func(v reflect.Value) string {
		if v.Kind() == reflect.Pointer && !v.IsNil() {
			v = v.Elem()
		}
		if v.Kind() == reflect.String {
			return fmt.Sprintf("%q", v.String())
		}
		return fmt.Sprintf("%+v", v.Interface())
	}
	for i, g := range got {
		if reflect.DeepEqual(g.value, want[i].value) {
			continue
		}
		gv, wv := reflect.ValueOf(g.value), reflect.ValueOf(want[i].value)
		if gv.Kind() == reflect.Struct {
			for f := range gv.NumField() {
				if !reflect.DeepEqual(gv.Field(f).Interface(), wv.Field(f).Interface()) {
					return fmt.Sprintf("%s.%s is %s, want %s",
						g.name(), gv.Type().Field(f).Name, shown(gv.Field(f)), shown(wv.Field(f)))
				}
			}
		}
		return fmt.Sprintf("%s is %s, want %s", g.name(), shown(gv), shown(wv))
	}
	return ""
}

// TestDeriveMatchesOracle checks property 1 of design-ledger: on random
// ledgers every derived value equals the oracle's, and equals the value
// derived again from the surviving records only.
func TestDeriveMatchesOracle(t *testing.T) {
	for seed := uint64(1); seed <= propertySeeds; seed++ {
		rng := rand.New(rand.NewPCG(seed, 0))
		b := randomLedger(rng).book
		got, err := derivedValues(b)
		if err != nil {
			t.Errorf("seed %d: %v", seed, err)
			continue
		}
		if d := mismatch(got, oracleValues(b)); d != "" {
			t.Errorf("seed %d: %s from the oracle", seed, d)
			continue
		}
		again, err := derivedValues(surviving(b, rng))
		if err != nil {
			t.Errorf("seed %d: surviving records: %v", seed, err)
			continue
		}
		if d := mismatch(again, liveSubmissions(got)); d != "" {
			t.Errorf("seed %d: on the surviving records %s", seed, d)
		}
	}
}

var valueChanges = map[ledger.ConstraintValue]ledger.ChangeKind{
	ledger.Met: ledger.ChangeConstraintMet, ledger.NotMet: ledger.ChangeConstraintUnmet,
	ledger.NeverMet: ledger.ChangeConstraintNeverMet,
}

var derivedKinds = []ledger.ChangeKind{
	ledger.ChangeConstraintMet, ledger.ChangeConstraintUnmet, ledger.ChangeConstraintNeverMet,
	ledger.ChangeHoldItemEnded, ledger.ChangeUnitsEnded,
}

func describe(kind ledger.ChangeKind, project ids.ProjectID, item ids.ItemID, d ledger.ChangeDetail) string {
	s := fmt.Sprintf("%s of %s/%s", kind, project, item)
	if d.Constraint != nil {
		s += fmt.Sprintf(" for %+v", *d.Constraint)
	}
	if d.Hold != "" {
		s += fmt.Sprintf(" for %s, counterpart %s", d.Hold, d.CounterpartStatus)
	}
	return s
}

// expectedChanges returns, described and sorted, the derived changes that
// design-ledger requires between before and after, found from the oracle over
// every constraint, hold and task of after.
func expectedChanges(before, after *model.Book) []string {
	var out []string
	add := func(kind ledger.ChangeKind, item ids.ItemID, d ledger.ChangeDetail) {
		out = append(out, describe(kind, after.Items[item].Project, item, d))
	}
	for _, c := range after.Constraints {
		if c.Removed != nil || oracleStatus(after, c.Key.Waiting).Ended() {
			continue
		}
		now, _ := oracleValue(after, c.Key, time.Time{})
		var old ledger.ConstraintValue
		existed := unremoved(before, c.Key) >= 0
		if existed {
			old, _ = oracleValue(before, c.Key, time.Time{})
		}
		if now != old && (existed || now == ledger.NeverMet) {
			key := c.Key
			add(valueChanges[now], key.Waiting, ledger.ChangeDetail{Constraint: &key})
		}
	}
	for _, h := range after.Holds {
		if h.Released != nil || h.Counterpart == "" {
			continue
		}
		if now := oracleStatus(after, h.Counterpart); now.Ended() && !oracleStatus(before, h.Counterpart).Ended() {
			add(ledger.ChangeHoldItemEnded, h.Item, ledger.ChangeDetail{Hold: h.ID, CounterpartStatus: now})
		}
	}
	for id, rec := range after.Items {
		if rec.Kind == ledger.ItemTask && !oracleStatus(after, id).Ended() &&
			!oracleUnitsEnded(before, id) && oracleUnitsEnded(after, id) {
			add(ledger.ChangeUnitsEnded, id, ledger.ChangeDetail{})
		}
	}
	slices.Sort(out)
	return out
}

// firstDifference names the first place where the sorted lists got and want
// differ.
func firstDifference(got, want []string) string {
	for i := range max(len(got), len(want)) {
		switch {
		case i >= len(got):
			return "missing " + want[i]
		case i >= len(want):
			return "unexpected " + got[i]
		case got[i] != want[i]:
			return fmt.Sprintf("got %s, want %s", got[i], want[i])
		}
	}
	return ""
}

// TestCompareCoversEveryDifference checks property 2 of design-ledger: for a
// random write on a random ledger, every difference of a constraint's value,
// a hold's counterpart or a task's units that design-ledger requires a change
// for has exactly one such change in Compare's result, and Compare reports no
// other derived change. Apply's result is also checked against the
// generator's own book.
func TestCompareCoversEveryDifference(t *testing.T) {
	seen := map[ledger.ChangeKind]bool{}
	for seed := uint64(1); seed <= propertySeeds; seed++ {
		g := randomLedger(rand.New(rand.NewPCG(seed, 0)))
		before, w := g.randomWrite()
		after, err := Apply(before, w)
		if err != nil {
			t.Errorf("seed %d: Apply: %v", seed, err)
			continue
		}
		if !reflect.DeepEqual(after, g.book) {
			t.Errorf("seed %d: Apply differs from the generator's book:\n%s", seed, bookDiff(after, g.book))
			continue
		}
		changes, err := Compare(before, after, w)
		if err != nil {
			t.Errorf("seed %d: Compare: %v", seed, err)
			continue
		}
		var got []string
		for _, c := range changes {
			if slices.Contains(derivedKinds, c.Kind) {
				got = append(got, describe(c.Kind, c.Project, c.Item, c.Detail))
				seen[c.Kind] = true
			}
		}
		slices.Sort(got)
		if d := firstDifference(got, expectedChanges(before, after)); d != "" {
			t.Errorf("seed %d: %s", seed, d)
		}
	}
	for _, k := range derivedKinds {
		if !seen[k] {
			t.Errorf("no seed gives a %s change", k)
		}
	}
}
