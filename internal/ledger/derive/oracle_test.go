package derive

import (
	"cmp"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// oracleStatuses are the transitions of the state diagram.
var oracleStatuses = map[ledger.EventKind]ledger.Status{
	ledger.EventCreated:   ledger.StatusRegistered,
	ledger.EventStarted:   ledger.StatusStarted,
	ledger.EventLanded:    ledger.StatusLanded,
	ledger.EventCompleted: ledger.StatusCompleted,
	ledger.EventCancelled: ledger.StatusCancelled,
	ledger.EventReopened:  ledger.StatusRegistered,
}

// oracleStep is a step a dependency waits for: the events that reach it and
// those after which it no longer counts.
type oracleStep struct{ reach, undo []ledger.EventKind }

func kinds(k ...ledger.EventKind) []ledger.EventKind { return k }

// oracleSteps are the steps of each counterpart kind, with design-ledger's
// table of invalidating events.
var oracleSteps = map[ledger.ItemKind]map[ledger.Until]oracleStep{
	ledger.ItemTask: {
		ledger.UntilCompleted: {kinds(ledger.EventCompleted), kinds(ledger.EventReopened)},
	},
	ledger.ItemUnit: {
		ledger.UntilStarted: {kinds(ledger.EventStarted), kinds(ledger.EventCancelled)},
		ledger.UntilSubmitted: {
			kinds(ledger.EventSubmitted, ledger.EventApproved),
			kinds(ledger.EventReturned, ledger.EventReworked, ledger.EventCancelled),
		},
		ledger.UntilApproved: {
			kinds(ledger.EventApproved), kinds(ledger.EventReturned, ledger.EventReworked, ledger.EventCancelled),
		},
		ledger.UntilBoarded: {
			kinds(ledger.EventBoarded, ledger.EventLanded),
			kinds(ledger.EventVoided, ledger.EventUnboarded, ledger.EventReturned, ledger.EventReworked, ledger.EventCancelled),
		},
		ledger.UntilLanded:    {kinds(ledger.EventLanded), nil},
		ledger.UntilCompleted: {kinds(ledger.EventCompleted), nil},
	},
	ledger.ItemWorkItem: {
		ledger.UntilStarted:   {kinds(ledger.EventStarted), kinds(ledger.EventCancelled)},
		ledger.UntilCompleted: {kinds(ledger.EventCompleted), kinds(ledger.EventStarted)},
	},
}

// oracleItem is an item as replaying its live events forward from the first,
// by the state diagram and tables of design-ledger, leaves it. The oracle
// derives every value from such replays and calls nothing of the package
// under test.
type oracleItem struct {
	kind     ledger.ItemKind
	status   ledger.Status
	since    time.Time
	reopened bool
	issue    *ledger.IssueRef
	// reached holds, per step, the latest event that reached it, while no
	// later event undid it.
	reached map[ledger.Until]ledger.EventRecord

	registered      []int
	invalid, failed map[int]bool
	current         int
	activated       time.Time
	// settled is when each version last stopped being pending.
	settled map[int]time.Time

	latest ids.SubmissionID
	// valid reports whether latest is valid; reworked whether a rework or
	// cancellation came after it, which an approval does not undo.
	valid, reworked bool
	approval        *ledger.Approval
	issues          []ledger.ReviewIssue
	reviewReturns   int
	onTrain         bool
	boardedTip      ledger.Commit
	unboardedTip    ledger.Commit
	returns         map[ids.SubmissionID][]ledger.Return
	approvals       map[ids.SubmissionID][]ledger.Approval

	declared, verified *ledger.EventRecord
}

// replayOracle replays the item's live events registered at or before limit,
// all of them when limit is zero.
func replayOracle(b *model.Book, id ids.ItemID, limit time.Time) *oracleItem {
	o := &oracleItem{
		kind: b.Items[id].Kind, reached: map[ledger.Until]ledger.EventRecord{},
		invalid: map[int]bool{}, failed: map[int]bool{}, settled: map[int]time.Time{},
		returns: map[ids.SubmissionID][]ledger.Return{}, approvals: map[ids.SubmissionID][]ledger.Approval{},
	}
	var live []ledger.EventRecord
	for _, e := range b.Events[id] {
		if e.Deleted == nil && (limit.IsZero() || !e.At.After(limit)) {
			live = append(live, e)
		}
	}
	slices.SortFunc(live, func(x, y ledger.EventRecord) int { return cmp.Compare(x.Seq, y.Seq) })
	for _, e := range live {
		var pending []int
		for _, v := range o.registered {
			if o.state(v) == ledger.PlanVersionStatePending {
				pending = append(pending, v)
			}
		}
		o.apply(e)
		for _, v := range pending {
			if o.state(v) != ledger.PlanVersionStatePending {
				o.settled[v] = e.At
			}
		}
	}
	return o
}

func (o *oracleItem) apply(e ledger.EventRecord) {
	if s, ok := oracleStatuses[e.Kind]; ok {
		o.status, o.since = s, e.At
	}
	for until, step := range oracleSteps[o.kind] {
		switch {
		case slices.Contains(step.reach, e.Kind):
			o.reached[until] = e
		case slices.Contains(step.undo, e.Kind):
			delete(o.reached, until)
		}
	}
	switch p := e.Payload.(type) {
	case ledger.IssueLinked:
		o.issue = &p.Issue
	case ledger.PlanRegistered:
		o.registered = append(o.registered, p.Version)
	case ledger.PlanActivated:
		if slices.Contains(o.registered, p.Version) {
			o.current, o.activated, o.failed[p.Version] = p.Version, e.At, false
		}
	case ledger.PlanFailed:
		o.failed[p.Version] = true
	case ledger.PlanInvalidated:
		o.invalid[p.Version] = true
		if p.Version == o.current {
			o.current = 0
		}
	case ledger.Submitted:
		o.latest, o.valid, o.reworked, o.issues = p.Submission, true, false, nil
	case ledger.Returned:
		o.returns[p.Submission] = append(o.returns[p.Submission], ledger.Return{
			Event: e.ID, At: e.At, Kind: p.ReturnKind, Issues: p.Issues,
		})
		o.issues = p.Issues
		if p.ReturnKind == ledger.ReturnKindReview {
			o.reviewReturns++
			o.valid = o.valid && p.Submission != o.latest
		}
	case ledger.Approved:
		a := ledger.Approval{ID: p.Approval, Submission: p.Submission, At: e.At}
		o.approvals[p.Submission] = append(o.approvals[p.Submission], a)
		o.approval, o.issues = &a, nil
		o.valid = o.valid || p.Submission == o.latest && !o.reworked
	case ledger.Reworked, ledger.Cancelled:
		o.approval, o.valid, o.reworked = nil, false, true
	case ledger.Boarded:
		o.onTrain, o.boardedTip = true, p.Tip
	case ledger.Unboarded:
		o.onTrain, o.unboardedTip = false, o.boardedTip
	case ledger.Voided, ledger.Landed:
		o.onTrain = false
	case ledger.Reopened:
		o.reopened, o.declared, o.verified = true, nil, nil
	case ledger.NoMoreUnits:
		o.declared = &e
	case ledger.VerificationPassed, ledger.VerificationFailed:
		o.verified = &e
	}
}

func (o *oracleItem) state(v int) ledger.PlanVersionState {
	switch {
	case o.invalid[v]:
		return ledger.PlanVersionStateInvalidated
	case v == o.current:
		return ledger.PlanVersionStateCurrent
	case slices.ContainsFunc(o.registered, func(w int) bool { return w > v }):
		return ledger.PlanVersionStateInvalidated
	case o.failed[v]:
		return ledger.PlanVersionStateFailed
	}
	return ledger.PlanVersionStatePending
}

func oracleStatus(b *model.Book, id ids.ItemID) ledger.Status {
	return replayOracle(b, id, time.Time{}).status
}

func oracleView(b *model.Book, id ids.ItemID) ledger.Item {
	rec := b.Items[id]
	o := replayOracle(b, id, time.Time{})
	task := id
	switch rec.Kind {
	case ledger.ItemUnit:
		task = rec.Parent
	case ledger.ItemWorkItem:
		task = b.Items[rec.Parent].Parent
	}
	return ledger.Item{
		ItemRecord: rec, Task: task, Status: o.status, StatusSince: o.since, Reopened: o.reopened, Issue: o.issue,
	}
}

func oraclePlans(b *model.Book, id ids.ItemID) ledger.ItemPlans {
	o := replayOracle(b, id, time.Time{})
	plans := ledger.ItemPlans{Item: id, Current: o.current}
	for _, v := range slices.Sorted(slices.Values(o.registered)) {
		for _, r := range b.PlanVersions[id] {
			if r.Version == v {
				plans.Versions = append(plans.Versions, ledger.PlanVersion{PlanVersionRecord: r, State: o.state(v)})
			}
		}
	}
	if o.kind != ledger.ItemUnit {
		return plans
	}
	all := slices.SortedFunc(slices.Values(b.Events[id]), func(x, y ledger.EventRecord) int { return cmp.Compare(x.Seq, y.Seq) })
	for _, e := range all {
		if p, ok := e.Payload.(ledger.Submitted); ok {
			plans.Submissions = append(plans.Submissions, ledger.Submission{
				SubmissionRecord: b.Submissions[p.Submission], Deleted: e.Deleted != nil,
				Returns: o.returns[p.Submission], Approvals: o.approvals[p.Submission],
			})
		}
	}
	if o.valid {
		plans.ValidSubmission = o.latest
	}
	plans.ValidApproval, plans.ReviewReturns, plans.OnTrain = o.approval, o.reviewReturns, o.onTrain
	plans.UnboardedTip = o.unboardedTip
	rejected := map[string]bool{}
	for _, d := range b.Decisions {
		if d.Item == id {
			for _, issue := range d.RejectedIssues {
				rejected[issue] = true
			}
		}
	}
	for _, issue := range o.issues {
		if !rejected[issue.ID] {
			plans.OpenIssues = append(plans.OpenIssues, issue)
		}
	}
	return plans
}

func oracleVerdict(b *model.Book, task ids.ItemID) ledger.TaskVerdict {
	o := replayOracle(b, task, time.Time{})
	unitSince := func(e *ledger.EventRecord) bool {
		for _, rec := range b.Items {
			if rec.Kind == ledger.ItemUnit && rec.Parent == task && !rec.CreatedAt.Before(e.At) {
				return true
			}
		}
		return false
	}
	verdict := ledger.TaskVerdict{
		Task: task, NoMoreUnits: o.declared != nil && !unitSince(o.declared), UnitsEnded: oracleUnitsEnded(b, task),
	}
	if e := o.verified; e != nil {
		passed := e.Kind == ledger.EventVerificationPassed
		if !passed || !unitSince(e) {
			verdict.Verification = &passed
		}
	}
	return verdict
}

func oracleUnitsEnded(b *model.Book, task ids.ItemID) bool {
	units, ended := 0, 0
	for id, rec := range b.Items {
		if rec.Kind == ledger.ItemUnit && rec.Parent == task {
			units++
			if oracleStatus(b, id).Ended() {
				ended++
			}
		}
	}
	return units > 0 && ended == units
}

// oracleValue returns the value of the live constraint with key k from the
// events registered at or before limit, all of them when limit is zero, and,
// when it is met, the time of the event that meets it.
func oracleValue(b *model.Book, k ledger.ConstraintKey, limit time.Time) (ledger.ConstraintValue, time.Time) {
	o := replayOracle(b, k.Counterpart, limit)
	if k.Kind == ledger.ConstraintWait {
		switch o.status {
		case ledger.StatusLanded, ledger.StatusCompleted:
			return ledger.Met, o.since
		case ledger.StatusCancelled:
			return ledger.NeverMet, time.Time{}
		}
		return ledger.NotMet, time.Time{}
	}
	if e, ok := o.reached[k.Until]; ok {
		return ledger.Met, e.At
	}
	if o.status.Ended() ||
		o.kind == ledger.ItemWorkItem && replayOracle(b, b.Items[k.Counterpart].Parent, limit).status.Ended() {
		return ledger.NeverMet, time.Time{}
	}
	return ledger.NotMet, time.Time{}
}

// startable is what StartableAt returns.
type startable struct {
	At time.Time
	OK bool
}

func oracleStartable(b *model.Book, unit ids.ItemID) startable {
	o := replayOracle(b, unit, time.Time{})
	at, ok := o.activated, o.current != 0
	later := func(t time.Time) {
		if t.After(at) {
			at = t
		}
	}
	for _, v := range o.registered {
		if v > o.current {
			ok = ok && o.state(v) != ledger.PlanVersionStatePending
			later(o.settled[v])
		}
	}
	for _, c := range b.Constraints {
		k := c.Key
		if k.Waiting != unit || k.Kind == ledger.ConstraintDependency && k.Blocks != ledger.BlocksStart {
			continue
		}
		if c.Removed == nil {
			v, since := oracleValue(b, k, time.Time{})
			ok = ok && v == ledger.Met
			later(since)
		} else if v, _ := oracleValue(b, k, c.Removed.At); v != ledger.Met {
			later(c.Removed.At)
		}
	}
	for _, h := range b.Holds {
		switch {
		case h.Item != unit:
		case h.Released == nil:
			ok = false
		default:
			later(h.Released.At)
		}
	}
	if !ok {
		return startable{}
	}
	return startable{At: at, OK: true}
}
