package endtoend

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// rndSeedWord is the second word of every seed's PCG source.
const rndSeedWord = 0x9e3779b97f4a7c15

// rndRefusals are the kinds of refusal the seeds must meet together.
var rndRefusals = []string{"a *ledger.CycleError", "another recoverable error", "a non-recoverable error"}

var errRndRollback = errors.New("roll back the refused write")

// TestRandomWritesMatchDerivation runs one seed of writes through every
// ledger.Writer method: a fixed prefix that reaches the rare states, then two
// writes drawn at random. After each write, in its transaction, the whole
// ledger read back is compared with the whole ledger read before it: the
// changes the write appended are those design-ledger "一次写入" and "账的变化"
// ask for, the write's Changed names the items whose records differ,
// derive.Apply of the write equals the reload, the write's own scope
// satisfies derive, and a deletion or correction leaves the derivation as
// property 1 says. A refused write leaves the ledger and the change log as
// they were.
func TestRandomWritesMatchDerivation(t *testing.T) {
	rndCheck(t, 1, 2)
}

// rndCheck runs seeds 1 to seeds, each on its own rig with the fixed prefix
// and then writes random writes, and, when every seed passed, fails on a
// coverage gap over all of them.
func rndCheck(t *testing.T, seeds, writes int) {
	cov := &rndCoverage{
		methods: map[string]bool{}, kinds: map[ledger.ChangeKind]bool{},
		registrants: map[ledger.RegistrantKind]bool{}, refusals: map[string]bool{},
	}
	for seed := range uint64(seeds) {
		t.Run(fmt.Sprintf("seed-%d", seed+1), func(t *testing.T) {
			run := newRndRun(t, seed+1, cov)
			run.prefix()
			for range writes {
				run.write(run.draw())
			}
		})
	}
	if !t.Failed() {
		cov.check(t)
	}
}

// rndCoverage is what the seeds of one test reached together.
type rndCoverage struct {
	methods     map[string]bool
	kinds       map[ledger.ChangeKind]bool
	registrants map[ledger.RegistrantKind]bool
	refusals    map[string]bool
}

func (cov *rndCoverage) check(t *testing.T) {
	t.Helper()
	writer := reflect.TypeFor[ledger.Writer]()
	for i := range writer.NumMethod() {
		if m := writer.Method(i).Name; !cov.methods[m] {
			t.Errorf("no write of the seeds called %s successfully", m)
		}
	}
	for _, k := range ledger.ChangeKind("").Values() {
		if !cov.kinds[k] {
			t.Errorf("no write of the seeds appended a %s change", k)
		}
	}
	for _, k := range ledger.RegistrantKind("").Values() {
		if !cov.registrants[k] {
			t.Errorf("no registrant of kind %s wrote", k)
		}
	}
	for _, r := range rndRefusals {
		if !cov.refusals[r] {
			t.Errorf("no write of the seeds was refused with %s", r)
		}
	}
}

// rndRun is one seeded sequence of writes on its own rig.
type rndRun struct {
	t    *testing.T
	r    *rig
	ctx  context.Context
	rng  *rand.Rand
	cov  *rndCoverage
	seed uint64
	n    int
	// book is the whole ledger now, state what derive gives on it and latest
	// the number of its newest change.
	book   *model.Book
	state  rndState
	latest int64
	// The records that successful writes created, in the order created.
	order     []ids.ItemID
	holds     []ids.HoldID
	subs      []ids.SubmissionID
	decisions []ids.DecisionID
	pendings  []ids.PendingID
	// sessions are the session decisions drawn, to draw repeats from.
	sessions []ledger.DecisionInput
}

// rndState is what derive gives on a whole ledger: the status of every item
// and the value of every constraint that is not removed.
type rndState struct {
	status map[ids.ItemID]ledger.Status
	values map[ledger.ConstraintKey]ledger.ConstraintValue
}

func newRndRun(t *testing.T, seed uint64, cov *rndCoverage) *rndRun {
	t.Helper()
	run := &rndRun{t: t, r: newRig(t), rng: rand.New(rand.NewPCG(seed, rndSeedWord)), cov: cov, seed: seed}
	run.ctx = tenanttest.Enter(t, context.Background(), tenantA)
	run.r.commit(t, run.ctx, func(ctx context.Context, tx *gorm.DB) error {
		run.book = run.r.whole(t, ctx, tx)
		return nil
	})
	run.state = run.derived("the empty ledger", run.book)
	return run
}

// rndDo is one call of a ledger.Writer method; it returns the result's
// Changed.
type rndDo func(ctx context.Context, tx *gorm.DB) ([]ids.ItemID, error)

// rndCall returns the rndDo of call with in, keeping the result in out when
// out is not nil.
func rndCall[In, Out any](call func(context.Context, *gorm.DB, In) (Out, error), in In, out *Out) rndDo {
	return func(ctx context.Context, tx *gorm.DB) ([]ids.ItemID, error) {
		res, err := call(ctx, tx, in)
		if out != nil {
			*out = res
		}
		return reflect.ValueOf(res).FieldByName("Changed").Interface().([]ids.ItemID), err
	}
}

// write runs do, a call of method, in its own transaction and checks it
// there. A refused call's transaction is rolled back after the check that it
// left the ledger and the change log as they were. The seed stops at the
// first write that fails a check. It returns the call's error.
func (run *rndRun) write(method string, do rndDo) error {
	t := run.t
	t.Helper()
	run.n++
	label := fmt.Sprintf("seed %d write %d %s", run.seed, run.n, method)
	var callErr error
	err := db.Transact(run.ctx, run.r.f.DB, func(ctx context.Context, tx *gorm.DB) error {
		calls := applyTapCalls(run.r)
		changed, err := do(ctx, tx)
		if callErr = err; err != nil {
			run.refused(ctx, tx, label, err)
			return errRndRollback
		}
		run.check(ctx, tx, label, calls, changed)
		run.cov.methods[method] = true
		return nil
	})
	if (callErr == nil) != (err == nil) || (err != nil && !errors.Is(err, errRndRollback)) {
		t.Fatalf("%s: the transaction ended with %v after the call returned %v", label, err, callErr)
	}
	if t.Failed() {
		t.FailNow()
	}
	return callErr
}

func (run *rndRun) refused(ctx context.Context, tx *gorm.DB, label string, err error) {
	t := run.t
	if !reflect.DeepEqual(run.r.whole(t, ctx, tx), run.book) {
		t.Errorf("%s was refused with %v but changed the ledger", label, err)
	}
	if got := run.r.latest(t, ctx, tx); got != run.latest {
		t.Errorf("%s was refused with %v but the latest change is %d, want %d", label, err, got, run.latest)
	}
	_, cycle := errors.AsType[*ledger.CycleError](err)
	switch {
	case cycle:
		run.cov.refusals[rndRefusals[0]] = true
	case ledger.IsRecoverable(err):
		run.cov.refusals[rndRefusals[1]] = true
	default:
		run.cov.refusals[rndRefusals[2]] = true
	}
}

// check compares, for a call that succeeded, the whole ledger read before it
// with the whole ledger read after it in tx; calls is the number of calls
// through the tap before it.
func (run *rndRun) check(ctx context.Context, tx *gorm.DB, label string, calls int, changed []ids.ItemID) {
	t := run.t
	before, sb := run.book, run.state
	after := run.r.whole(t, ctx, tx)
	sa := run.derived(label, after)
	changes := run.r.changesAfter(t, ctx, tx, "", run.latest)
	var w model.Writes
	switch n := applyTapCalls(run.r) - calls; n {
	case 0:
	case 1:
		call := run.r.tap.last(t)
		w = call.Applied.Writes
		if !reflect.DeepEqual(changes, call.Applied.Changes) {
			t.Errorf("%s: changes read back = %+v, want those Run returned %+v", label, changes, call.Applied.Changes)
		}
		if applied, err := derive.Apply(before, w); err != nil {
			t.Errorf("%s: derive.Apply on the whole ledger: %v", label, err)
		} else {
			applyCompare(t, label, before, w, applied, after)
		}
		for _, err := range walkSweepCall(call) {
			t.Errorf("%s: the write's own scope: %v", label, err)
		}
	default:
		t.Errorf("%s: %d calls went through the tap, want at most 1", label, n)
	}
	for i, c := range changes {
		if want := run.latest + int64(i) + 1; c.Number != want {
			t.Errorf("%s: change %d is numbered %d, want %d", label, i, c.Number, want)
		}
		run.cov.kinds[c.Kind] = true
		run.cov.registrants[c.By.Kind] = true
	}
	run.oracle(label, before, after, sb, sa, changes)
	run.checkChanged(label, before, after, changed)
	run.property1(label, before, after, w)

	run.book, run.state = after, sa
	if n := len(changes); n > 0 {
		run.latest = changes[n-1].Number
	}
	for _, rec := range w.Items {
		run.order = append(run.order, rec.ID)
	}
	for _, h := range w.Holds {
		run.holds = append(run.holds, h.ID)
	}
	for _, s := range w.Submissions {
		run.subs = append(run.subs, s.ID)
	}
	for _, d := range w.Decisions {
		run.decisions = append(run.decisions, d.ID)
	}
	for _, p := range w.Pendings {
		run.pendings = append(run.pendings, p.ID)
	}
}

func (run *rndRun) derived(label string, b *model.Book) rndState {
	s := rndState{status: map[ids.ItemID]ledger.Status{}, values: map[ledger.ConstraintKey]ledger.ConstraintValue{}}
	for id := range b.Items {
		status, err := derive.Status(b, id)
		if err != nil {
			run.t.Errorf("%s: Status(%s) on the whole ledger: %v", label, id, err)
		}
		s.status[id] = status
	}
	for _, c := range b.Constraints {
		if c.Removed == nil {
			v, err := derive.Value(b, c)
			if err != nil {
				run.t.Errorf("%s: Value(%+v) on the whole ledger: %v", label, c.Key, err)
			}
			s.values[c.Key] = v
		}
	}
	return s
}

// rndKey is what the oracle says about one change.
type rndKey struct {
	Kind        ledger.ChangeKind
	Project     ids.ProjectID
	Item        ids.ItemID
	Event       ledger.EventKind
	Counterpart ids.ItemID
	Key         ledger.ConstraintKey
	Hold        ids.HoldID
	Status      ledger.Status
}

func rndKeyOf(c ledger.Change) rndKey {
	k := rndKey{
		Kind: c.Kind, Project: c.Project, Item: c.Item, Event: c.Detail.EventKind, Counterpart: c.Detail.Counterpart,
		Hold: c.Detail.Hold, Status: c.Detail.CounterpartStatus,
	}
	if c.Detail.Constraint != nil {
		k.Key = *c.Detail.Constraint
	}
	return k
}

// rndGroup is where a change of kind k comes among a write's changes: each
// row's own change, then constraint and hold changes, then units-ended.
func rndGroup(k ledger.ChangeKind) int {
	switch k {
	case ledger.ChangeConstraintMet, ledger.ChangeConstraintUnmet, ledger.ChangeConstraintNeverMet, ledger.ChangeHoldItemEnded:
		return 1
	case ledger.ChangeUnitsEnded:
		return 2
	}
	return 0
}

// oracle checks the changes a write appended against the differences of the
// whole ledger before and after it, with derive's status and values on each.
func (run *rndRun) oracle(label string, before, after *model.Book, sb, sa rndState, changes []ledger.Change) {
	t := run.t
	var got [3][]rndKey
	group := 0
	for i, c := range changes {
		g := rndGroup(c.Kind)
		if g < group {
			t.Errorf("%s: change %d of kind %s comes after a change of a later group", label, i, c.Kind)
		}
		group = max(group, g)
		got[g] = append(got[g], rndKeyOf(c))
	}
	want := [3][]rndKey{rndOwn(before, after), rndDerivedChanges(before, after, sb, sa), rndUnitsEnded(before, after, sb, sa)}
	for g, what := range []string{"own", "constraint and hold", "units-ended"} {
		gs, ws := rndSorted(got[g]), rndSorted(want[g])
		if !slices.Equal(gs, ws) {
			t.Errorf("%s: %s changes\n  got:  %s\n  want: %s", label, what, strings.Join(gs, "\n        "), strings.Join(ws, "\n        "))
		}
	}
	for id, s := range sb.status {
		if sa.status[id] == s {
			continue
		}
		if !slices.ContainsFunc(changes, func(c ledger.Change) bool {
			return c.Item == id && (c.Kind == ledger.ChangeEvent || c.Kind == ledger.ChangeEventDeleted)
		}) {
			t.Errorf("%s: the status of %s moved from %s to %s without an event or event-deleted change naming it", label, id, s, sa.status[id])
		}
	}
}

func rndSorted(keys []rndKey) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = fmt.Sprintf("%+v", k)
	}
	slices.Sort(out)
	return out
}

// rndOwn returns the own changes the table of design-ledger "账的变化" asks for
// the records that differ between before and after: event for a new event,
// an item's creation included; event-deleted, event-sized and event-corrected;
// item-updated for an item whose attributes or live dependencies differ;
// wait-started for a wait that is new or has a new reason and wait-cancelled;
// hold-placed, hold-updated and hold-released; submission-updated;
// decision-recorded and decision-corrected; pending-raised, pending-noted,
// pending-answered and pending-withdrawn. Each is on its record's item, in the
// item's project, or in the decision's or pending item's project when it has
// no item.
func rndOwn(before, after *model.Book) []rndKey {
	var out []rndKey
	on := func(kind ledger.ChangeKind, item ids.ItemID, project ids.ProjectID) *rndKey {
		if item != "" {
			project = after.Items[item].Project
		}
		out = append(out, rndKey{Kind: kind, Project: project, Item: item})
		return &out[len(out)-1]
	}
	old := map[ids.EventID]ledger.EventRecord{}
	for _, list := range before.Events {
		for _, e := range list {
			old[e.ID] = e
		}
	}
	for _, list := range after.Events {
		for _, e := range list {
			o, existed := old[e.ID]
			if !existed {
				on(ledger.ChangeEvent, e.Item, "").Event = e.Kind
				continue
			}
			if o.Deleted == nil && e.Deleted != nil {
				on(ledger.ChangeEventDeleted, e.Item, "").Event = e.Kind
			}
			if was, _ := o.Payload.(ledger.Landed); was.Size == nil {
				if now, ok := e.Payload.(ledger.Landed); ok && now.Size != nil {
					on(ledger.ChangeEventSized, e.Item, "")
				}
			}
			if len(e.Corrections) > len(o.Corrections) {
				on(ledger.ChangeEventCorrected, e.Item, "")
			}
		}
	}
	liveBefore, liveAfter := rndLive(before), rndLive(after)
	for id, rec := range before.Items {
		if !reflect.DeepEqual(rec, after.Items[id]) || !maps.Equal(rndDependencies(liveBefore, id), rndDependencies(liveAfter, id)) {
			on(ledger.ChangeItemUpdated, id, "")
		}
	}
	for k, reason := range liveAfter {
		if was, ok := liveBefore[k]; k.Kind == ledger.ConstraintWait && (!ok || was != reason) {
			on(ledger.ChangeWaitStarted, k.Waiting, "").Counterpart = k.Counterpart
		}
	}
	for k := range liveBefore {
		if _, ok := liveAfter[k]; k.Kind == ledger.ConstraintWait && !ok {
			on(ledger.ChangeWaitCancelled, k.Waiting, "").Counterpart = k.Counterpart
		}
	}
	for id, h := range after.Holds {
		o, existed := before.Holds[id]
		if !existed {
			on(ledger.ChangeHoldPlaced, h.Item, "")
			continue
		}
		if o.Awaiting != h.Awaiting {
			on(ledger.ChangeHoldUpdated, h.Item, "")
		}
		if o.Released == nil && h.Released != nil {
			on(ledger.ChangeHoldReleased, h.Item, "")
		}
	}
	for id, s := range after.Submissions {
		if o, ok := before.Submissions[id]; ok && o.PlanVersion != s.PlanVersion {
			on(ledger.ChangeSubmissionUpdated, s.Unit, "")
		}
	}
	for id, d := range after.Decisions {
		if o, ok := before.Decisions[id]; !ok {
			on(ledger.ChangeDecisionRecorded, d.Item, d.Project)
		} else if len(d.Corrections) > len(o.Corrections) {
			on(ledger.ChangeDecisionCorrected, d.Item, d.Project)
		}
	}
	for id, p := range after.Pendings {
		o, existed := before.Pendings[id]
		item, project := p.Subject.Item, p.Subject.Project
		if !existed {
			on(ledger.ChangePendingRaised, item, project)
			continue
		}
		if len(p.Notes) > len(o.Notes) {
			on(ledger.ChangePendingNoted, item, project)
		}
		if o.Answer == nil && p.Answer != nil {
			on(ledger.ChangePendingAnswered, item, project)
		}
		if o.Withdrawn == nil && p.Withdrawn != nil {
			on(ledger.ChangePendingWithdrawn, item, project)
		}
	}
	return out
}

// rndLive returns the reason of every constraint of b that is not removed.
func rndLive(b *model.Book) map[ledger.ConstraintKey]string {
	out := map[ledger.ConstraintKey]string{}
	for _, c := range b.Constraints {
		if c.Removed == nil {
			out[c.Key] = c.Reason
		}
	}
	return out
}

// rndDependencies returns the live dependencies of item among live.
func rndDependencies(live map[ledger.ConstraintKey]string, item ids.ItemID) map[ledger.ConstraintKey]string {
	out := map[ledger.ConstraintKey]string{}
	for k, reason := range live {
		if k.Kind == ledger.ConstraintDependency && k.Waiting == item {
			out[k] = reason
		}
	}
	return out
}

// rndDerivedChanges returns the constraint and hold changes design-ledger
// asks for. For a constraint live before or after the write whose waiting
// item has not ended after it: constraint-never-met for one the write adds
// whose value is never-met; none for one it removes; otherwise the change of
// the new value when the value differs, on the waiting item, in its project,
// naming the key. hold-item-ended for a hold unreleased before and after whose
// counterpart was not ended before and is after, on the hold's item, naming
// the hold and the counterpart's status.
func rndDerivedChanges(before, after *model.Book, sb, sa rndState) []rndKey {
	var out []rndKey
	kinds := map[ledger.ConstraintValue]ledger.ChangeKind{
		ledger.Met: ledger.ChangeConstraintMet, ledger.NotMet: ledger.ChangeConstraintUnmet, ledger.NeverMet: ledger.ChangeConstraintNeverMet,
	}
	keys := slices.Collect(maps.Keys(sa.values))
	for k := range sb.values {
		if _, ok := sa.values[k]; !ok {
			keys = append(keys, k)
		}
	}
	for _, k := range keys {
		old, was := sb.values[k]
		now, is := sa.values[k]
		if sa.status[k.Waiting].Ended() || !is || (was && old == now) || (!was && now != ledger.NeverMet) {
			continue
		}
		out = append(out, rndKey{Kind: kinds[now], Project: after.Items[k.Waiting].Project, Item: k.Waiting, Key: k})
	}
	for id, h := range after.Holds {
		o, existed := before.Holds[id]
		cp := h.Counterpart
		if existed && o.Released == nil && h.Released == nil && cp != "" && !sb.status[cp].Ended() && sa.status[cp].Ended() {
			out = append(out, rndKey{
				Kind: ledger.ChangeHoldItemEnded, Project: after.Items[h.Item].Project, Item: h.Item, Hold: id, Status: sa.status[cp],
			})
		}
	}
	return out
}

// rndUnitsEnded returns a units-ended for each task not ended after the write
// whose units, at least one, were not all ended before and are all ended
// after.
func rndUnitsEnded(before, after *model.Book, sb, sa rndState) []rndKey {
	allEnded := func(b *model.Book, s rndState, task ids.ItemID) bool {
		n := 0
		for id, rec := range b.Items {
			if rec.Kind == ledger.ItemUnit && rec.Parent == task {
				if !s.status[id].Ended() {
					return false
				}
				n++
			}
		}
		return n > 0
	}
	var out []rndKey
	for id, rec := range after.Items {
		if rec.Kind == ledger.ItemTask && !sa.status[id].Ended() && allEnded(after, sa, id) && !allEnded(before, sb, id) {
			out = append(out, rndKey{Kind: ledger.ChangeUnitsEnded, Project: rec.Project, Item: id})
		}
	}
	return out
}

// rndRecords are the records of one item: its record, its events, the
// constraints it waits with, and its holds, plan versions, submissions,
// decisions and pending items.
type rndRecords struct {
	Item        ledger.ItemRecord
	Events      []ledger.EventRecord
	Constraints []ledger.ConstraintRecord
	Holds       []ledger.HoldRecord
	Plans       []ledger.PlanVersionRecord
	Submissions []ledger.SubmissionRecord
	Decisions   []ledger.DecisionRecord
	Pendings    []ledger.PendingRecord
}

// rndRecordsOf returns the records of every item of b, events without
// CauseDeleted, which Load computes.
func rndRecordsOf(b *model.Book) map[ids.ItemID]*rndRecords {
	out := map[ids.ItemID]*rndRecords{}
	for id, rec := range b.Items {
		r := &rndRecords{Item: rec, Plans: b.PlanVersions[id]}
		for _, e := range b.Events[id] {
			e.CauseDeleted = false
			r.Events = append(r.Events, e)
		}
		out[id] = r
	}
	for _, c := range b.Constraints {
		if r := out[c.Key.Waiting]; r != nil {
			r.Constraints = append(r.Constraints, c)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(b.Holds)) {
		if r := out[b.Holds[id].Item]; r != nil {
			r.Holds = append(r.Holds, b.Holds[id])
		}
	}
	for _, id := range slices.Sorted(maps.Keys(b.Submissions)) {
		if r := out[b.Submissions[id].Unit]; r != nil {
			r.Submissions = append(r.Submissions, b.Submissions[id])
		}
	}
	for _, id := range slices.Sorted(maps.Keys(b.Decisions)) {
		if r := out[b.Decisions[id].Item]; r != nil {
			r.Decisions = append(r.Decisions, b.Decisions[id])
		}
	}
	for _, id := range slices.Sorted(maps.Keys(b.Pendings)) {
		if r := out[b.Pendings[id].Subject.Item]; r != nil {
			r.Pendings = append(r.Pendings, b.Pendings[id])
		}
	}
	return out
}

// checkChanged checks that changed, the write's result, names exactly the
// items whose records differ between before and after.
func (run *rndRun) checkChanged(label string, before, after *model.Book, changed []ids.ItemID) {
	rb, ra := rndRecordsOf(before), rndRecordsOf(after)
	var want []ids.ItemID
	for id := range after.Items {
		if !reflect.DeepEqual(rb[id], ra[id]) {
			want = append(want, id)
		}
	}
	slices.Sort(want)
	if got := slices.Sorted(slices.Values(changed)); !slices.Equal(got, want) {
		run.t.Errorf("%s: Changed = %v, want the items whose records differ %v", label, got, want)
	}
}

// property1 checks, after a deletion, that derive gives on after what it
// gives on before with the deleted event dropped, and after a correction what
// it gives on before.
func (run *rndRun) property1(label string, before, after *model.Book, w model.Writes) {
	want := before
	switch {
	case len(w.Deletions) > 0:
		dropped := *before
		dropped.Events = maps.Clone(before.Events)
		for _, d := range w.Deletions {
			for item, list := range dropped.Events {
				dropped.Events[item] = slices.DeleteFunc(slices.Clone(list), func(e ledger.EventRecord) bool { return e.ID == d.Event })
			}
		}
		want = &dropped
	case len(w.Corrections) == 0:
		return
	}
	a, l := rndValues(want), rndValues(after)
	for _, name := range slices.Sorted(maps.Keys(l)) {
		if ar, ok := a[name]; !ok || !reflect.DeepEqual(ar, l[name]) {
			run.t.Errorf("%s: %s differs (property 1):\n  expected: %s\n  reloaded: %s", label, name, applyShow(ar, ok), applyShow(l[name], true))
		}
	}
	for name := range a {
		if _, ok := l[name]; !ok {
			run.t.Errorf("%s: %s is missing after the write (property 1)", label, name)
		}
	}
}

// rndValues returns what derive gives on b, keyed by function and argument:
// Status of every item, Plans of every unit and task with the submissions
// whose submitted event is deleted left out (Plans lists them, but they take
// no part in the derived values), Verdict of every task, StartableAt of every
// unit and Value of every constraint that is not removed.
func rndValues(b *model.Book) map[string]applyResult {
	out := map[string]applyResult{}
	for id, rec := range b.Items {
		out["Status "+string(id)] = applyCall(derive.Status(b, id))
		if rec.Kind == ledger.ItemWorkItem {
			continue
		}
		p, err := derive.Plans(b, id)
		p.Submissions = slices.DeleteFunc(p.Submissions, func(s ledger.Submission) bool { return s.Deleted })
		out["Plans "+string(id)] = applyCall(p, err)
		if rec.Kind == ledger.ItemTask {
			out["Verdict "+string(id)] = applyCall(derive.Verdict(b, id))
			continue
		}
		at, ok, err := derive.StartableAt(b, id)
		out["StartableAt "+string(id)] = applyCall(struct {
			At time.Time
			OK bool
		}{at, ok}, err)
	}
	for _, c := range b.Constraints {
		if c.Removed == nil {
			out[fmt.Sprintf("Value %+v", c.Key)] = applyCall(derive.Value(b, c))
		}
	}
	return out
}

// must runs a write of the prefix and stops the seed when it is refused.
func (run *rndRun) must(method string, do rndDo) {
	run.t.Helper()
	if err := run.write(method, do); err != nil {
		run.t.Fatalf("seed %d write %d %s: %v", run.seed, run.n, method, err)
	}
}

// refuse runs a write of the prefix that must be refused with an error for
// which want holds.
func (run *rndRun) refuse(method string, do rndDo, what string, want func(error) bool) {
	run.t.Helper()
	if err := run.write(method, do); err == nil || !want(err) {
		run.t.Fatalf("seed %d write %d %s: error %v, want %s", run.seed, run.n, method, err, what)
	}
}

// prefix writes the fixed start of every seed. In project-p, task T holds
// units A and B and task T1 unit U with work item X; B waits for U's approval
// and A for U's completion; in project-q, Q1 waits for U's landing. A then
// adds dependencies on B and Q1, in the order opposite to their identifiers,
// so derive.Apply appends them in an order Load does not keep. U is approved,
// the approval deleted, U lands and ends T1, which meets Q1's dependency from
// the other project, makes A's and B's never met and ends the counterpart of
// a hold on T. Every other method writes once, and three writes are refused.
func (run *rndRun) prefix() {
	w := run.r.w
	ref := func(r string) ledger.ItemRef { return ledger.ItemRef{Ref: r} }
	origin := ledger.Origin{Requirement: "requirement-r"}
	var p, q ledger.CreateResult
	run.must("CreateItems", rndCall(w.CreateItems, ledger.CreateInput{
		Project: projectP,
		Tasks: []ledger.NewTask{
			{Ref: "T", Title: "Deliver the rules", Origin: origin, TargetBranch: "main"},
			{Ref: "T1", Title: "Deliver the store", Origin: origin, TargetBranch: "main"},
		},
		Units: []ledger.NewUnit{
			{Ref: "A", Task: ref("T"), Title: "Write the rules"},
			{Ref: "B", Task: ref("T"), Title: "Write the tests"},
			{Ref: "U", Task: ref("T1"), Title: "Write the store"},
		},
		WorkItems: []ledger.NewWorkItem{{Ref: "X", Unit: ref("U"), Number: "1", Title: "Write the tables"}},
		Dependencies: []ledger.NewDependency{
			{Waiting: ref("B"), On: ref("U"), Until: ledger.UntilApproved, Blocks: ledger.BlocksStart, Reason: "the tests need the approved store"},
			{Waiting: ref("A"), On: ref("U"), Until: ledger.UntilCompleted, Blocks: ledger.BlocksStart, Reason: "the rules need the finished store"},
		},
		By: engine,
	}, &p))
	tk, a, b, u, x := p.Items["T"], p.Items["A"], p.Items["B"], p.Items["U"], p.Items["X"]
	run.must("CreateItems", rndCall(w.CreateItems, ledger.CreateInput{
		Project: projectQ,
		Tasks:   []ledger.NewTask{{Ref: "TQ", Title: "Use the store", Origin: origin, TargetBranch: "main"}},
		Units:   []ledger.NewUnit{{Ref: "Q1", Task: ref("TQ"), Title: "Read the store"}},
		Dependencies: []ledger.NewDependency{{
			Waiting: ref("Q1"), On: ledger.ItemRef{ID: u}, Until: ledger.UntilLanded, Blocks: ledger.BlocksStart, Reason: "needs the landed store",
		}},
		By: engine,
	}, &q))
	q1 := q.Items["Q1"]
	for _, on := range []ids.ItemID{max(b, q1), min(b, q1)} {
		run.must("UpdateItem", rndCall(w.UpdateItem, ledger.UpdateInput{
			Item: a, AddDependencies: []ledger.DependencySpec{{On: on, Until: ledger.UntilStarted, Blocks: ledger.BlocksStart, Reason: "the rules follow it"}},
			By: applyReasoned(engine, "the rules follow another unit"),
		}, nil))
	}
	run.refuse("UpdateItem", rndCall(w.UpdateItem, ledger.UpdateInput{
		Item: u, AddDependencies: []ledger.DependencySpec{{On: b, Until: ledger.UntilStarted, Blocks: ledger.BlocksStart, Reason: "the store follows the tests"}},
		By: applyReasoned(engine, "the store follows the tests"),
	}, nil), "a *ledger.CycleError", func(err error) bool { _, ok := errors.AsType[*ledger.CycleError](err); return ok })
	for v := range 2 {
		run.must("RegisterPlanVersion", rndCall(w.RegisterPlanVersion, ledger.PlanVersionInput{
			Item: u, CopyPath: fmt.Sprintf("plans/u-v%d.md", v+1), Digest: fmt.Sprintf("sha256:u%d", v+1), By: applyReasoned(engine, "the plan was written"),
		}, nil))
	}
	run.must("ReportWorkItem", rndCall(w.ReportWorkItem, ledger.WorkItemInput{Item: x, Kind: ledger.EventStarted, Run: applyRunBy.Registrant.Run}, nil))
	var sub ledger.SubmissionResult
	run.must("RegisterSubmission", rndCall(w.RegisterSubmission, ledger.SubmissionInput{Unit: u, PlanVersion: 1, By: applyReasoned(engine, "the store is ready")}, &sub))
	var approved ledger.EventResult
	run.must("RecordEvent", rndCall(w.RecordEvent, ledger.EventInput{Item: u, Payload: ledger.Approved{Submission: sub.Submission}, By: engine}, &approved))
	run.must("DeleteEvent", rndCall(w.DeleteEvent, ledger.DeleteInput{Event: approved.Event, By: applyReasoned(applyControlBy, "approved by mistake")}, nil))
	run.must("RepointSubmission", rndCall(w.RepointSubmission, ledger.RepointInput{
		Submission: sub.Submission, PlanVersion: 2, By: applyReasoned(engine, "the second plan was the one submitted"),
	}, nil))
	var decided ledger.DecisionResult
	run.must("RecordDecision", rndCall(w.RecordDecision, ledger.DecisionInput{
		Project: projectP, Item: u, Source: ledger.DecisionSourceSession, Question: "Which table comes first?",
		Options: []string{"events", "items"}, Choice: "events", Rationale: "Items refer to events.", Undo: "Write the items first.",
		SessionRuns: []ids.RunID{applyRunBy.Registrant.Run}, By: applyReasoned(applyRunBy, "the session chose"),
	}, &decided))
	run.must("Correct", rndCall(w.Correct, ledger.CorrectionInput{
		Decision: decided.Decision, DecisionFix: &ledger.DecisionFix{Choice: new("items")}, By: applyReasoned(applyRunBy, "the session chose again"),
	}, nil))
	run.must("Correct", rndCall(w.Correct, ledger.CorrectionInput{
		Event: sub.Event, EventFix: &ledger.EventFix{Reason: new("the store and its tests are ready")}, By: applyReasoned(applyControlBy, "the reason was short"),
	}, nil))
	var pending ledger.PendingResult
	run.must("RaisePending", rndCall(w.RaisePending, ledger.PendingInput{
		Subject: ledger.PendingSubject{Item: a}, Kind: ledger.PendingKindDecision, Stops: ledger.PendingStopsItem,
		Question: "Which rules come first?", Background: "Two orders are possible.", Options: []string{"by table", "by write"},
		By: applyReasoned(engine, "the order is open"),
	}, &pending))
	run.must("NotePending", rndCall(w.NotePending, ledger.PendingNoteInput{Pending: pending.Pending, Text: "The tables are done.", By: engine}, nil))
	run.must("AnswerPending", rndCall(w.AnswerPending, ledger.PendingAnswerInput{Pending: pending.Pending, Text: "by table", By: applyControlBy}, nil))
	run.must("WithdrawPending", rndCall(w.WithdrawPending, ledger.PendingWithdrawInput{Pending: pending.Pending, By: applyReasoned(engine, "the answer settled it")}, nil))
	var hold ledger.HoldResult
	run.must("PlaceHold", rndCall(w.PlaceHold, ledger.HoldInput{
		Item: tk, Reason: "waits-for-unit", Detail: "the store has to land", Counterpart: u, By: applyReasoned(engine, "T waits for the store"),
	}, &hold))
	run.must("UpdateHold", rndCall(w.UpdateHold, ledger.HoldUpdateInput{
		Hold: hold.Hold, Awaiting: ledger.HoldAwaiting{Change: "flow-change-1"}, By: applyReasoned(engine, "T waits for a change too"),
	}, nil))
	wait := ledger.WaitInput{Unit: a, On: q1, By: applyReasoned(engine, "the rules wait for the reader")}
	run.must("StartWait", rndCall(w.StartWait, wait, nil))
	run.must("CancelWait", rndCall(w.CancelWait, wait, nil))
	var landed ledger.EventResult
	run.must("RecordEvent", rndCall(w.RecordEvent, ledger.EventInput{Item: u, Payload: ledger.Landed{Base: "base-1", Tip: "tip-1"}, By: engine}, &landed))
	run.must("RecordSize", rndCall(w.RecordSize, ledger.SizeInput{
		Event: landed.Event, Size: ledger.ChangeSize{Files: 2, CodeAdded: 4, TestAdded: 9}, By: applyReasoned(engine, "the size was measured"),
	}, nil))
	run.must("ReleaseHold", rndCall(w.ReleaseHold, ledger.HoldReleaseInput{Hold: hold.Hold, By: applyReasoned(engine, "the store landed")}, nil))
	run.refuse("DeleteEvent", rndCall(w.DeleteEvent, ledger.DeleteInput{Event: landed.Event, By: applyReasoned(applyControlBy, "landed by mistake")}, nil),
		"a *ledger.DeleteRefusedError", func(err error) bool { _, ok := errors.AsType[*ledger.DeleteRefusedError](err); return ok })
	run.refuse("RecordEvent", rndCall(w.RecordEvent, ledger.EventInput{Item: tk, Payload: ledger.Started{}, By: engine}, nil),
		"ledger.ErrForm", func(err error) bool { return errors.Is(err, ledger.ErrForm) })
}

func rndOne[T any](rng *rand.Rand, list []T) T {
	var zero T
	if len(list) == 0 {
		return zero
	}
	return list[rng.IntN(len(list))]
}

// draw draws a write: the method and its inputs, from the whole ledger as it
// stands. Inputs are mostly valid; some draws name an ended item, a record of
// the wrong kind, a missing record or a cause that does not exist, or close a
// cycle. Choices follow the order in which records were created, never their
// identifiers, so a seed draws the same writes on every run.
func (run *rndRun) draw() (string, rndDo) {
	w, n := run.r.w, run.n+1
	units, works := run.items(ledger.ItemUnit), run.items(ledger.ItemWorkItem)
	planned := run.items(ledger.ItemUnit, ledger.ItemTask)
	control := func(reason string) ledger.By { return applyReasoned(applyControlBy, fmt.Sprintf("%s %d", reason, n)) }
	switch run.rng.IntN(25) {
	case 0, 1:
		return "CreateItems", rndCall(w.CreateItems, run.create(), nil)
	case 2, 3, 4, 5:
		return "RecordEvent", rndCall(w.RecordEvent, run.event(), nil)
	case 6:
		kind := rndOne(run.rng, []ledger.EventKind{ledger.EventStarted, ledger.EventCompleted})
		return "ReportWorkItem", rndCall(w.ReportWorkItem, ledger.WorkItemInput{Item: run.item(works), Kind: kind, Run: applyRunBy.Registrant.Run}, nil)
	case 7, 8:
		return "UpdateItem", rndCall(w.UpdateItem, run.update(), nil)
	case 9:
		return "StartWait", rndCall(w.StartWait, ledger.WaitInput{Unit: run.item(units), On: run.item(units), By: run.by("wait")}, nil)
	case 10:
		in := ledger.WaitInput{Unit: run.item(units), On: run.item(units), By: run.by("stop waiting")}
		if k, ok := run.constraint(ledger.ConstraintWait, ""); ok && run.rng.IntN(4) > 0 {
			in.Unit, in.On = k.Waiting, k.Counterpart
		}
		return "CancelWait", rndCall(w.CancelWait, in, nil)
	case 11:
		var counterpart ids.ItemID
		if run.rng.IntN(3) > 0 {
			counterpart = run.item(run.order)
		}
		return "PlaceHold", rndCall(w.PlaceHold, ledger.HoldInput{
			Item: run.item(planned), Reason: "waits-for-unit", Detail: fmt.Sprintf("hold %d", n), Counterpart: counterpart,
			Awaiting: run.awaiting(), By: run.by("hold"),
		}, nil)
	case 12:
		return "UpdateHold", rndCall(w.UpdateHold, ledger.HoldUpdateInput{Hold: rndOne(run.rng, run.holds), Awaiting: run.awaiting(), By: run.by("rehold")}, nil)
	case 13:
		return "ReleaseHold", rndCall(w.ReleaseHold, ledger.HoldReleaseInput{Hold: rndOne(run.rng, run.holds), By: run.by("release")}, nil)
	case 14:
		return "RegisterPlanVersion", rndCall(w.RegisterPlanVersion, ledger.PlanVersionInput{
			Item: run.item(planned), CopyPath: fmt.Sprintf("plans/p%d.md", n), Digest: fmt.Sprintf("sha256:p%d", n),
			NeedsWorktree: run.rng.IntN(2) == 0, By: run.by("plan"),
		}, nil)
	case 15:
		unit := run.item(units)
		in := ledger.SubmissionInput{Unit: unit, PlanVersion: run.version(unit), By: run.by("submit")}
		if run.rng.IntN(2) == 0 {
			in.Commits = &ledger.CommitRange{Base: "base", Tip: ledger.Commit(fmt.Sprintf("tip-%d", n))}
			in.Size = &ledger.ChangeSize{Files: 1 + run.rng.IntN(4), CodeAdded: run.rng.IntN(50)}
		}
		return "RegisterSubmission", rndCall(w.RegisterSubmission, in, nil)
	case 16:
		sub := rndOne(run.rng, run.subs)
		in := ledger.RepointInput{Submission: sub, PlanVersion: run.version(run.book.Submissions[sub].Unit), By: run.by("repoint")}
		return "RepointSubmission", rndCall(w.RepointSubmission, in, nil)
	case 17:
		e := rndOne(run.rng, run.events(func(e ledger.EventRecord) bool { return e.Kind == ledger.EventLanded }))
		size := ledger.ChangeSize{Files: 1 + run.rng.IntN(3), TestAdded: run.rng.IntN(9)}
		if p, ok := e.Payload.(ledger.Landed); ok && p.Size != nil && run.rng.IntN(2) == 0 {
			size = *p.Size
		}
		return "RecordSize", rndCall(w.RecordSize, ledger.SizeInput{Event: e.ID, Size: size, By: run.by("size")}, nil)
	case 18:
		return "RecordDecision", rndCall(w.RecordDecision, run.decision(), nil)
	case 19:
		return "RaisePending", rndCall(w.RaisePending, run.pending(), nil)
	case 20:
		in := ledger.PendingNoteInput{Pending: rndOne(run.rng, run.pendings), Text: fmt.Sprintf("Note %d.", n), By: run.by("note")}
		return "NotePending", rndCall(w.NotePending, in, nil)
	case 21:
		in := ledger.PendingAnswerInput{Pending: rndOne(run.rng, run.pendings), Text: rndOne(run.rng, []string{"this way", "that way"}), By: control("answer")}
		return "AnswerPending", rndCall(w.AnswerPending, in, nil)
	case 22:
		return "WithdrawPending", rndCall(w.WithdrawPending, ledger.PendingWithdrawInput{Pending: rndOne(run.rng, run.pendings), By: run.by("withdraw")}, nil)
	case 23:
		return "Correct", rndCall(w.Correct, run.correction(), nil)
	default:
		e := rndOne(run.rng, run.events(nil))
		return "DeleteEvent", rndCall(w.DeleteEvent, ledger.DeleteInput{Event: e.ID, By: control("delete")}, nil)
	}
}

// items returns the items of the given kinds in the order created.
func (run *rndRun) items(kinds ...ledger.ItemKind) []ids.ItemID {
	return slices.DeleteFunc(slices.Clone(run.order), func(id ids.ItemID) bool { return !slices.Contains(kinds, run.book.Items[id].Kind) })
}

// inProject returns the items of project of the given kinds.
func (run *rndRun) inProject(project ids.ProjectID, kinds ...ledger.ItemKind) []ids.ItemID {
	return slices.DeleteFunc(run.items(kinds...), func(id ids.ItemID) bool { return run.book.Items[id].Project != project })
}

// item draws one of list, seven times in eight among those not ended.
func (run *rndRun) item(list []ids.ItemID) ids.ItemID {
	open := slices.DeleteFunc(slices.Clone(list), func(id ids.ItemID) bool { return run.state.status[id].Ended() })
	if len(open) > 0 && run.rng.IntN(8) > 0 {
		list = open
	}
	return rndOne(run.rng, list)
}

// events returns the events of the whole ledger for which keep holds, by item
// in the order created and then in each item's order.
func (run *rndRun) events(keep func(ledger.EventRecord) bool) []ledger.EventRecord {
	var out []ledger.EventRecord
	for _, id := range run.order {
		for _, e := range run.book.Events[id] {
			if keep == nil || keep(e) {
				out = append(out, e)
			}
		}
	}
	return out
}

// constraint draws a live constraint of kind, of the waiting item when it is
// given, in the order of the waiting items' and counterparts' creation.
func (run *rndRun) constraint(kind ledger.ConstraintKind, waiting ids.ItemID) (ledger.ConstraintKey, bool) {
	var keys []ledger.ConstraintKey
	for k := range run.state.values {
		if k.Kind == kind && (waiting == "" || k.Waiting == waiting) {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return ledger.ConstraintKey{}, false
	}
	rank := func(id ids.ItemID) int { return slices.Index(run.order, id) }
	slices.SortFunc(keys, func(x, y ledger.ConstraintKey) int {
		for _, d := range []int{rank(x.Waiting) - rank(y.Waiting), rank(x.Counterpart) - rank(y.Counterpart)} {
			if d != 0 {
				return d
			}
		}
		return strings.Compare(string(x.Until)+" "+string(x.Blocks), string(y.Until)+" "+string(y.Blocks))
	})
	return rndOne(run.rng, keys), true
}

// by is the engine with a reason; one draw in twelve adds an existing event
// as the cause, and one in twenty-four an event that does not exist.
func (run *rndRun) by(what string) ledger.By {
	by := applyReasoned(engine, fmt.Sprintf("%s %d", what, run.n+1))
	switch run.rng.IntN(24) {
	case 0:
		by.Cause = ledger.Cause{Kind: ledger.CauseKindEvent, Event: ids.New[ids.EventID]()}
	case 1, 2:
		if e := rndOne(run.rng, run.events(nil)); e.ID != "" {
			by.Cause = ledger.Cause{Kind: ledger.CauseKindEvent, Event: e.ID}
		}
	}
	return by
}

// spec draws a dependency on on for an item of kind waiting, with a step of
// on and a step of the waiting item.
func (run *rndRun) spec(on ids.ItemID, waiting ledger.ItemKind) ledger.DependencySpec {
	untils := slices.DeleteFunc(ledger.Until("").Values(), func(u ledger.Until) bool { return !ledger.ValidUntil(run.book.Items[on].Kind, u) })
	blocks := slices.DeleteFunc(ledger.Blocks("").Values(), func(b ledger.Blocks) bool { return !ledger.ValidBlocks(waiting, b) })
	return ledger.DependencySpec{On: on, Until: rndOne(run.rng, untils), Blocks: rndOne(run.rng, blocks), Reason: fmt.Sprintf("needs it %d", run.n+1)}
}

// version draws a plan version of item, now and then one past its last.
func (run *rndRun) version(item ids.ItemID) int {
	return 1 + run.rng.IntN(len(run.book.PlanVersions[item])+1)
}

func (run *rndRun) awaiting() ledger.HoldAwaiting {
	switch run.rng.IntN(3) {
	case 0:
		return ledger.HoldAwaiting{Pending: rndOne(run.rng, run.pendings)}
	case 1:
		return ledger.HoldAwaiting{Change: fmt.Sprintf("flow-change-%d", run.n+1)}
	}
	return ledger.HoldAwaiting{}
}

// create draws items for one project: a task with one or two units, a unit
// under an existing task or a work item under an existing unit, and up to two
// dependencies of a new unit or work item on any item.
func (run *rndRun) create() ledger.CreateInput {
	n := run.n + 1
	project := rndOne(run.rng, []ids.ProjectID{projectP, projectQ})
	in := ledger.CreateInput{Project: project, By: run.by("create")}
	waiting, kind := []string{"u0"}, ledger.ItemUnit
	switch run.rng.IntN(3) {
	case 0:
		in.Tasks = []ledger.NewTask{{Ref: "t", Title: fmt.Sprintf("Task %d", n), Origin: ledger.Origin{Requirement: "requirement-r"}, TargetBranch: "main"}}
		for i := range 1 + run.rng.IntN(2) {
			in.Units = append(in.Units, ledger.NewUnit{Ref: fmt.Sprintf("u%d", i), Task: ledger.ItemRef{Ref: "t"}, Title: fmt.Sprintf("Unit %d %d", n, i)})
		}
		waiting = waiting[:0]
		for _, u := range in.Units {
			waiting = append(waiting, u.Ref)
		}
	case 1:
		task := run.item(run.inProject(project, ledger.ItemTask))
		in.Units = []ledger.NewUnit{{Ref: "u0", Task: ledger.ItemRef{ID: task}, Title: fmt.Sprintf("Unit %d", n), Urgent: run.rng.IntN(4) == 0}}
	default:
		unit := run.item(run.inProject(project, ledger.ItemUnit))
		in.WorkItems = []ledger.NewWorkItem{{Ref: "w", Unit: ledger.ItemRef{ID: unit}, Number: fmt.Sprint(n), Title: fmt.Sprintf("Work %d", n)}}
		waiting, kind = []string{"w"}, ledger.ItemWorkItem
	}
	for range run.rng.IntN(3) {
		s := run.spec(run.item(run.order), kind)
		in.Dependencies = append(in.Dependencies, ledger.NewDependency{
			Waiting: ledger.ItemRef{Ref: rndOne(run.rng, waiting)}, On: ledger.ItemRef{ID: s.On}, Until: s.Until, Blocks: s.Blocks, Reason: s.Reason,
		})
	}
	return in
}

// event draws an event of a kind RecordEvent takes for the item's kind; one
// in four is registered by the user's control.
func (run *rndRun) event() ledger.EventInput {
	n := run.n + 1
	item := run.item(run.order)
	var kinds []ledger.EventKind
	for _, k := range ledger.EventKind("").Values() {
		if k.Recordable() && k.AppliesTo(run.book.Items[item].Kind) {
			kinds = append(kinds, k)
		}
	}
	kind := rndOne(run.rng, kinds)
	by := run.by(string(kind))
	if run.rng.IntN(4) == 0 {
		by = applyReasoned(applyControlBy, fmt.Sprintf("the user registers %s %d", kind, n))
	}
	sub := run.book.Submissions[rndOne(run.rng, run.subs)].ID
	for _, e := range run.book.Events[item] {
		if p, ok := e.Payload.(ledger.Submitted); ok && e.Deleted == nil && run.rng.IntN(6) > 0 {
			sub = p.Submission
		}
	}
	version := run.version(item)
	var p ledger.Payload
	switch kind {
	case ledger.EventIssueLinked:
		p = ledger.IssueLinked{Issue: ledger.IssueRef{Ref: fmt.Sprintf("#%d", n)}}
	case ledger.EventPlanActivated:
		p = ledger.PlanActivated{Version: version}
	case ledger.EventPlanFailed:
		p = ledger.PlanFailed{Version: version, Failure: ledger.PlanFailureValidation, Reason: "the plan breaks a rule"}
	case ledger.EventPlanInvalidated:
		p = ledger.PlanInvalidated{Version: version, Invalidation: ledger.PlanInvalidationWithdrawn}
	case ledger.EventDependencyArranged:
		k, _ := run.constraint(ledger.ConstraintDependency, item)
		p = ledger.DependencyArranged{Dependency: k}
	case ledger.EventReturned:
		p = ledger.Returned{
			Submission: sub, ReturnKind: rndOne(run.rng, ledger.ReturnKind("").Values()),
			Issues: []ledger.ReviewIssue{{ID: "i1", Owner: ledger.IssueOwnerImplementation, Text: "a test fails"}},
		}
	case ledger.EventApproved:
		p = ledger.Approved{Submission: sub}
	case ledger.EventBoarded:
		p = ledger.Boarded{TargetBranch: "main", Segment: fmt.Sprintf("segment-%d", n), Base: "base", Tip: "tip"}
	case ledger.EventVoided:
		p = ledger.Voided{Segment: "segment", Reason: "the segment before it failed"}
	case ledger.EventUnboarded:
		p = ledger.Unboarded{Reason: rndOne(run.rng, ledger.UnboardReason("").Values())}
	case ledger.EventLanded:
		p = ledger.Landed{Base: "base", Tip: ledger.Commit(fmt.Sprintf("tip-%d", n))}
	case ledger.EventVerificationPassed:
		p = ledger.VerificationPassed{Grounds: "the checks passed"}
	case ledger.EventVerificationFailed:
		p = ledger.VerificationFailed{Grounds: "a check failed"}
	default:
		p = ledger.PayloadFor(kind)
	}
	return ledger.EventInput{Item: item, Payload: p, By: by}
}

// update draws a change of an item: a dependency added, one removed or added
// again with a new reason, its title, or a unit's priority or a task's scope.
func (run *rndRun) update() ledger.UpdateInput {
	n := run.n + 1
	item := run.item(run.order)
	kind := run.book.Items[item].Kind
	in := ledger.UpdateInput{Item: item, By: run.by("update")}
	switch run.rng.IntN(4) {
	case 0:
		in.AddDependencies = []ledger.DependencySpec{run.spec(run.item(run.order), kind)}
	case 1:
		if k, ok := run.constraint(ledger.ConstraintDependency, item); ok {
			s := ledger.DependencySpec{On: k.Counterpart, Until: k.Until, Blocks: k.Blocks, Reason: fmt.Sprintf("reconsidered %d", n)}
			if run.rng.IntN(2) == 0 {
				in.RemoveDependencies = []ledger.DependencySpec{s}
			} else {
				in.AddDependencies = []ledger.DependencySpec{s}
			}
			break
		}
		in.Title = new(fmt.Sprintf("Title %d", n))
	case 2:
		in.Title = new(fmt.Sprintf("Title %d", n))
	default:
		switch kind {
		case ledger.ItemUnit:
			in.Priority, in.Urgent = new(rndOne(run.rng, ledger.Priority("").Values())), new(run.rng.IntN(2) == 0)
		case ledger.ItemTask:
			in.Scope = new(fmt.Sprintf("Scope %d", n))
		default:
			in.Title = new(fmt.Sprintf("Title %d", n))
		}
	}
	return in
}

// decision draws a user's decision or a session's, one in four a session
// decision drawn before, which repeats it.
func (run *rndRun) decision() ledger.DecisionInput {
	if len(run.sessions) > 0 && run.rng.IntN(4) == 0 {
		return rndOne(run.rng, run.sessions)
	}
	n := run.n + 1
	project := rndOne(run.rng, []ids.ProjectID{projectP, projectQ})
	in := ledger.DecisionInput{
		Project: project, Source: ledger.DecisionSourceUser, Question: fmt.Sprintf("Which way %d?", n), Choice: "this way",
		By: applyReasoned(applyControlBy, "the user decided"),
	}
	if run.rng.IntN(2) == 0 {
		in.Item = run.item(run.inProject(project, ledger.ItemUnit, ledger.ItemTask))
	}
	if run.rng.IntN(2) == 0 {
		in.Source, in.Options, in.Rationale, in.Undo = ledger.DecisionSourceSession, []string{"this way", "that way"}, "It is shorter.", "Go the other way."
		in.SessionRuns, in.By = []ids.RunID{applyRunBy.Registrant.Run}, applyReasoned(applyRunBy, "the session decided")
		run.sessions = append(run.sessions, in)
	}
	return in
}

func (run *rndRun) pending() ledger.PendingInput {
	s := ledger.PendingSubject{Project: rndOne(run.rng, []ids.ProjectID{projectP, projectQ})}
	if run.rng.IntN(2) == 0 {
		s = ledger.PendingSubject{Item: run.item(run.order)}
	}
	return ledger.PendingInput{
		Subject: s, Kind: rndOne(run.rng, ledger.PendingKind("").Values()), Stops: rndOne(run.rng, ledger.PendingStops("").Values()),
		Question: fmt.Sprintf("What next %d?", run.n+1), Background: "Two ways are open.", Options: []string{"this way", "that way"},
		By: run.by("raise"),
	}
}

// correction draws a correction of an event's reason or of a returned issue's
// text, by the user's control, or of a decision's choice, by the run for a
// session's decision.
func (run *rndRun) correction() ledger.CorrectionInput {
	n := run.n + 1
	if len(run.decisions) == 0 || run.rng.IntN(2) == 0 {
		e := rndOne(run.rng, run.events(nil))
		fix := &ledger.EventFix{Reason: new(fmt.Sprintf("Corrected reason %d", n))}
		if p, ok := e.Payload.(ledger.Returned); ok && run.rng.IntN(2) == 0 {
			fix = &ledger.EventFix{IssueTexts: map[string]string{p.Issues[0].ID: fmt.Sprintf("Corrected issue %d", n)}}
		}
		return ledger.CorrectionInput{Event: e.ID, EventFix: fix, By: applyReasoned(applyControlBy, fmt.Sprintf("corrected %d", n))}
	}
	d := rndOne(run.rng, run.decisions)
	by := applyReasoned(applyControlBy, fmt.Sprintf("corrected %d", n))
	if run.book.Decisions[d].Source == ledger.DecisionSourceSession {
		by = applyReasoned(applyRunBy, fmt.Sprintf("corrected %d", n))
	}
	return ledger.CorrectionInput{Decision: d, DecisionFix: &ledger.DecisionFix{Choice: new(rndOne(run.rng, []string{"this way", "that way"}))}, By: by}
}
