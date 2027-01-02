package ledgermodel

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// unitValues derives the values of unit id from the records (design-ledger
// "从事件推导状态", "依赖和等待的值" and "单元可以开工的时刻"). It fails with
// *port.NotFoundError when a record it needs is missing.
func (l *Ledger) unitValues(id ids.ItemID) (port.UnitValues, error) {
	rec, err := l.item(id, port.ItemKindUnit)
	if err != nil {
		return port.UnitValues{}, err
	}
	live := l.live(id)
	v := port.UnitValues{
		ID: id, Project: rec.Project, Task: rec.Parent, Title: rec.Title, Priority: rec.Priority,
		Urgent: rec.Urgent, Theme: rec.Theme, Fix: rec.Fix, IntroducedBy: rec.IntroducedBy,
		Issue: issueOf(live), Holds: l.holdsOf(id), OpenWorkItems: l.openWorkItems(id), Pendings: l.pendingsOf(id),
	}
	if v.Status, v.StatusSince, err = statusOf(id, live); err != nil {
		return port.UnitValues{}, err
	}
	if v.Versions, v.Current, err = l.plans(id, live); err != nil {
		return port.UnitValues{}, err
	}
	if v.Submissions, err = l.submissionsOf(id, live); err != nil {
		return port.UnitValues{}, err
	}
	l.review(id, live, &v)
	v.Returns = returnsOf(live, v.Submissions)
	if v.Dependencies, err = l.constraintValues(id, port.ConstraintKindDependency, live); err != nil {
		return port.UnitValues{}, err
	}
	if v.Waits, err = l.constraintValues(id, port.ConstraintKindWait, live); err != nil {
		return port.UnitValues{}, err
	}
	for _, w := range v.OpenWorkItems {
		var deps []port.DependencyValue
		if deps, err = l.constraintValues(w, port.ConstraintKindDependency, l.live(w)); err != nil {
			return port.UnitValues{}, err
		}
		v.WorkItemDependencies = append(v.WorkItemDependencies, deps...)
	}
	if v.StartableAt, err = l.startableAt(id, live); err != nil {
		return port.UnitValues{}, err
	}
	return v, nil
}

// taskValues derives the values of task id from the records. It fails with
// *port.NotFoundError when a record it needs is missing.
func (l *Ledger) taskValues(id ids.ItemID) (port.TaskValues, error) {
	rec, err := l.item(id, port.ItemKindTask)
	if err != nil {
		return port.TaskValues{}, err
	}
	live := l.live(id)
	v := port.TaskValues{
		ID: id, Project: rec.Project, Title: rec.Title, Origin: rec.Origin, Scope: rec.Scope,
		DoneCriteria: rec.DoneCriteria, TargetBranch: rec.TargetBranch, Interfaces: rec.Interfaces,
		Issue: issueOf(live), Holds: l.holdsOf(id), Pendings: l.pendingsOf(id),
	}
	if v.Status, v.StatusSince, err = statusOf(id, live); err != nil {
		return port.TaskValues{}, err
	}
	if v.Versions, v.Current, err = l.plans(id, live); err != nil {
		return port.TaskValues{}, err
	}
	if v.Units, err = l.unitsOf(id); err != nil {
		return port.TaskValues{}, err
	}
	v.UnitsEnded = len(v.Units) > 0 && !slices.ContainsFunc(v.Units, func(u port.ItemInfo) bool { return !u.Status.Ended() })
	var declared, verified int64
	var passed bool
	for _, e := range live {
		switch p := e.Payload.(type) {
		case port.Reopened:
			v.Reopened, declared, verified = true, 0, 0
		case port.NoMoreUnits:
			declared = e.Seq
		case port.VerificationPassed:
			v.Verifications = append(v.Verifications, port.Verification{Event: e.ID, At: e.At, Passed: true, Grounds: p.Grounds})
			verified, passed = e.Seq, true
		case port.VerificationFailed:
			v.Verifications = append(v.Verifications, port.Verification{Event: e.ID, At: e.At, Grounds: p.Grounds})
			verified, passed = e.Seq, false
		}
	}
	// A unit's first event is its created event.
	unitSince := func(seq int64) bool {
		return slices.ContainsFunc(v.Units, func(u port.ItemInfo) bool { return l.events[u.ID][0].Seq > seq })
	}
	v.NoMoreUnits = declared != 0 && !unitSince(declared)
	if verified != 0 && (!passed || !unitSince(verified)) {
		v.Verification = &passed
	}
	return v, nil
}

// item returns the record of id, which must be of kind unless kind is empty.
func (l *Ledger) item(id ids.ItemID, kind port.ItemKind) (item, error) {
	rec, ok := l.items[id]
	switch {
	case !ok:
		return item{}, &port.NotFoundError{Kind: port.RecordKindItem, ID: string(id)}
	case kind != "" && rec.Kind != kind:
		return item{}, fmt.Errorf("ledgermodel: item %s is a %s, not a %s", id, rec.Kind, kind)
	}
	return rec, nil
}

// live returns the events of id that are not deleted, in order.
func (l *Ledger) live(id ids.ItemID) []event {
	var out []event
	for _, e := range l.events[id] {
		if !e.Deleted {
			out = append(out, e)
		}
	}
	return out
}

func changesStatus(k port.EventKind) bool {
	switch k {
	case port.EventCreated, port.EventStarted, port.EventLanded, port.EventCompleted, port.EventCancelled,
		port.EventReopened:
		return true
	}
	return false
}

func statusAfter(k port.EventKind) port.Status {
	switch k {
	case port.EventStarted:
		return port.StatusStarted
	case port.EventLanded:
		return port.StatusLanded
	case port.EventCompleted:
		return port.StatusCompleted
	case port.EventCancelled:
		return port.StatusCancelled
	}
	return port.StatusRegistered
}

// lastStatus returns the latest status-changing event of events and whether
// it ends the item; an item without one has not ended.
func lastStatus(events []event) (event, bool) {
	var last event
	for _, e := range events {
		if changesStatus(e.Kind) {
			last = e
		}
	}
	return last, last.Kind != "" && statusAfter(last.Kind).Ended()
}

func statusOf(id ids.ItemID, live []event) (port.Status, time.Time, error) {
	last, _ := lastStatus(live)
	if last.Kind == "" {
		return "", time.Time{}, fmt.Errorf("ledgermodel: item %s has no live status-changing event", id)
	}
	return statusAfter(last.Kind), last.At, nil
}

func issueOf(live []event) *port.IssueRef {
	var issue *port.IssueRef
	for _, e := range live {
		if p, ok := e.Payload.(port.IssueLinked); ok {
			issue = &p.Issue
		}
	}
	return issue
}

// plans returns the plan versions of id with their states, in ascending
// order, and its current version. A version whose plan-registered event is
// deleted is left out.
func (l *Ledger) plans(id ids.ItemID, live []event) ([]port.PlanVersion, int, error) {
	var numbers []int
	for _, e := range live {
		if e.Kind == port.EventPlanRegistered {
			numbers = append(numbers, e.Version)
		}
	}
	slices.Sort(numbers)
	current := 0
	failed, invalidated := map[int]bool{}, map[int]bool{}
	for _, e := range live {
		if e.Kind == port.EventPlanRegistered {
			failed[e.Version] = false
		}
		switch p := e.Payload.(type) {
		case port.PlanActivated:
			failed[p.Version] = false
			if slices.Contains(numbers, p.Version) {
				current = p.Version
			}
		case port.PlanFailed:
			failed[p.Version] = true
		case port.PlanInvalidated:
			invalidated[p.Version] = true
			if p.Version == current {
				current = 0
			}
		}
	}
	var out []port.PlanVersion
	for _, n := range numbers {
		i := slices.IndexFunc(l.versions[id], func(pv port.PlanVersion) bool { return pv.Version == n })
		if i < 0 {
			return nil, 0, &port.NotFoundError{Kind: port.RecordKindPlanVersion, ID: fmt.Sprintf("%s/%d", id, n)}
		}
		pv := l.versions[id][i]
		switch {
		case invalidated[n]:
			pv.State = port.PlanVersionStateInvalidated
		case n == current:
			pv.State = port.PlanVersionStateCurrent
		case n < numbers[len(numbers)-1]:
			pv.State = port.PlanVersionStateInvalidated
		case failed[n]:
			pv.State = port.PlanVersionStateFailed
		default:
			pv.State = port.PlanVersionStatePending
		}
		out = append(out, pv)
	}
	return out, current, nil
}

// submissionsOf returns the submissions of unit id in the order of their
// submitted events, deleted ones marked, each with the approvals aimed at it.
func (l *Ledger) submissionsOf(id ids.ItemID, live []event) ([]port.Submission, error) {
	var out []port.Submission
	for _, e := range l.events[id] {
		if e.Kind != port.EventSubmitted {
			continue
		}
		s, ok := l.submissions[e.Submission]
		if !ok {
			return nil, &port.NotFoundError{Kind: port.RecordKindSubmission, ID: string(e.Submission)}
		}
		s.Deleted = e.Deleted
		for _, a := range live {
			if p, ok := a.Payload.(port.Approved); ok && p.Submission == s.ID {
				s.Approvals = append(s.Approvals, port.Approval{ID: a.Approval, Submission: s.ID, At: a.At})
			}
		}
		out = append(out, s)
	}
	return out, nil
}

// review sets the valid submission and approval, the open review issues and
// whether the unit is on the train.
func (l *Ledger) review(id ids.ItemID, live []event, v *port.UnitValues) {
	var (
		latest   ids.SubmissionID
		returned bool
		issues   []port.ReviewIssue
	)
	for _, e := range live {
		if e.Kind == port.EventSubmitted {
			latest, returned, issues = e.Submission, false, nil
		}
		switch p := e.Payload.(type) {
		case port.Returned:
			issues = p.Issues
			returned = returned || (p.ReturnKind == port.ReturnKindReview && p.Submission == latest)
		case port.Approved:
			returned = returned && p.Submission != latest
			v.ValidApproval = &port.Approval{ID: e.Approval, Submission: p.Submission, At: e.At}
			issues = nil
		case port.Reworked, port.Cancelled:
			latest, v.ValidApproval = "", nil
		case port.Boarded:
			v.OnTrain = true
		case port.Voided, port.Unboarded, port.Landed:
			v.OnTrain = false
		}
	}
	if !returned {
		v.ValidSubmission = latest
	}
	rejected := map[string]bool{}
	for _, d := range l.decisions {
		if d.Item == id {
			for _, issue := range d.RejectedIssues {
				rejected[issue] = true
			}
		}
	}
	for _, issue := range issues {
		if !rejected[issue.ID] {
			v.OpenIssues = append(v.OpenIssues, issue)
		}
	}
}

// returnsOf returns the returns of the submissions not deleted, in order.
func returnsOf(live []event, subs []port.Submission) []port.Return {
	var out []port.Return
	for _, e := range live {
		p, ok := e.Payload.(port.Returned)
		if !ok || slices.ContainsFunc(subs, func(s port.Submission) bool { return s.ID == p.Submission && s.Deleted }) {
			continue
		}
		out = append(out, port.Return{Event: e.ID, Submission: p.Submission, At: e.At, Kind: p.ReturnKind, Issues: p.Issues})
	}
	return out
}

// constraintValues returns the live constraints of kind that item id waits
// through, in the order registered, with their values.
func (l *Ledger) constraintValues(id ids.ItemID, kind port.ConstraintKind, live []event) ([]port.DependencyValue, error) {
	var out []port.DependencyValue
	for _, c := range l.constraints {
		d := c.Dependency
		if d.Waiting != id || d.Kind != kind || c.RemovedSeq != 0 {
			continue
		}
		cp, err := l.item(d.Counterpart, "")
		if err != nil {
			return nil, err
		}
		value, _, err := l.value(d, math.MaxInt64)
		if err != nil {
			return nil, err
		}
		dv := port.DependencyValue{
			Dependency: d, Reason: c.Reason, Value: value, CounterpartKind: cp.Kind,
			CounterpartProject: cp.Project, RegisteredAt: c.RegisteredAt,
		}
		for _, e := range live {
			if p, ok := e.Payload.(port.DependencyArranged); ok && p.Dependency == d {
				dv.ArrangedAt = &e.At
			}
		}
		out = append(out, dv)
	}
	return out, nil
}

// value returns the value of d from the live events that its counterpart,
// and the unit of a work item counterpart, registered before the record
// numbered before; when d is met, also the time of the event that meets it.
func (l *Ledger) value(d port.Dependency, before int64) (port.ConstraintValue, time.Time, error) {
	cp, err := l.item(d.Counterpart, "")
	if err != nil {
		return "", time.Time{}, err
	}
	events := registeredBefore(l.live(cp.ID), before)
	last, ended := lastStatus(events)
	switch d.Kind {
	case port.ConstraintKindWait:
		switch {
		case !ended:
			return port.ConstraintValueNotMet, time.Time{}, nil
		case last.Kind == port.EventCancelled:
			return port.ConstraintValueNeverMet, time.Time{}, nil
		}
		return port.ConstraintValueMet, last.At, nil
	case port.ConstraintKindDependency:
	default:
		return "", time.Time{}, fmt.Errorf("ledgermodel: constraint of %s on %s has kind %q", d.Waiting, d.Counterpart, d.Kind)
	}
	if !slices.Contains(untilsOf(cp.Kind), d.Until) {
		return "", time.Time{}, fmt.Errorf("ledgermodel: dependency of %s on %s waits for %q, which a %s does not reach",
			d.Waiting, d.Counterpart, d.Until, cp.Kind)
	}
	reach, undo := reaching(d.Until), undoing(cp.Kind, d.Until)
	var step event
	met := false
	for _, e := range events {
		switch {
		case slices.Contains(reach, e.Kind):
			step, met = e, true
		case slices.Contains(undo, e.Kind):
			met = false
		}
	}
	unitEnded := false
	if cp.Kind == port.ItemKindWorkItem {
		_, unitEnded = lastStatus(registeredBefore(l.live(cp.Parent), before))
	}
	switch {
	case met:
		return port.ConstraintValueMet, step.At, nil
	case ended || unitEnded:
		return port.ConstraintValueNeverMet, time.Time{}, nil
	}
	return port.ConstraintValueNotMet, time.Time{}, nil
}

func registeredBefore(events []event, before int64) []event {
	var out []event
	for _, e := range events {
		if e.Seq < before {
			out = append(out, e)
		}
	}
	return out
}

// untilsOf returns the steps a dependency may wait for on a counterpart of
// kind k.
func untilsOf(k port.ItemKind) []port.Until {
	switch k {
	case port.ItemKindTask:
		return []port.Until{port.UntilCompleted}
	case port.ItemKindUnit:
		return port.Until("").Values()
	case port.ItemKindWorkItem:
		return []port.Until{port.UntilStarted, port.UntilCompleted}
	}
	return nil
}

// reaching returns the event kinds that reach step u of a counterpart.
func reaching(u port.Until) []port.EventKind {
	switch u {
	case port.UntilSubmitted:
		return []port.EventKind{port.EventSubmitted, port.EventApproved}
	case port.UntilBoarded:
		return []port.EventKind{port.EventBoarded, port.EventLanded}
	}
	return []port.EventKind{port.EventKind(u)}
}

// undoing returns the event kinds after which a reached step u of a
// counterpart of kind k no longer counts.
func undoing(k port.ItemKind, u port.Until) []port.EventKind {
	switch {
	case u == port.UntilStarted:
		return []port.EventKind{port.EventCancelled}
	case u == port.UntilSubmitted, u == port.UntilApproved:
		return []port.EventKind{port.EventReturned, port.EventReworked, port.EventCancelled}
	case u == port.UntilBoarded:
		return []port.EventKind{port.EventVoided, port.EventUnboarded, port.EventReturned, port.EventReworked, port.EventCancelled}
	case u == port.UntilCompleted && k == port.ItemKindWorkItem:
		return []port.EventKind{port.EventStarted}
	case u == port.UntilCompleted && k == port.ItemKindTask:
		return []port.EventKind{port.EventReopened}
	}
	return nil
}

// startableAt returns the time from which unit id can start, nil when one of
// its conditions to start does not hold.
func (l *Ledger) startableAt(id ids.ItemID, live []event) (*time.Time, error) {
	at, ok := plansSince(live)
	for _, c := range l.constraints {
		d := c.Dependency
		if d.Waiting != id || (d.Kind != port.ConstraintKindWait && d.Blocks != port.BlocksStart) {
			continue
		}
		before := int64(math.MaxInt64)
		if c.RemovedSeq != 0 {
			before = c.RemovedSeq
		}
		value, metAt, err := l.value(d, before)
		switch {
		case err != nil:
			return nil, err
		case c.RemovedSeq == 0:
			at, ok = later(at, metAt), ok && value == port.ConstraintValueMet
		case value != port.ConstraintValueMet:
			at = later(at, c.RemovedAt)
		}
	}
	for _, h := range l.holds {
		switch {
		case h.Item != id:
		case h.ReleasedAt == nil:
			ok = false
		default:
			at = later(at, *h.ReleasedAt)
		}
	}
	if !ok {
		return nil, nil
	}
	return &at, nil
}

// plansSince returns the time from which the events have given a current plan
// version and no newer version waiting to take effect: the later of the
// current version's activation and the time the newest version, when newer,
// failed or became invalid. It returns false without a current version or
// with a newer one pending.
func plansSince(live []event) (time.Time, bool) {
	registered := map[int]bool{}
	newest := 0
	for _, e := range live {
		if e.Kind == port.EventPlanRegistered {
			registered[e.Version], newest = true, max(newest, e.Version)
		}
	}
	// Versions between the current and the newest became invalid when a newer
	// one was registered, before the newest could fail or become invalid, so
	// only the newest gives a time.
	var (
		current          int
		activated, since time.Time
		failed, invalid  bool
	)
	for _, e := range live {
		settled := failed || invalid
		if e.Kind == port.EventPlanRegistered {
			failed = failed && e.Version != newest
		}
		switch p := e.Payload.(type) {
		case port.PlanActivated:
			failed = failed && p.Version != newest
			if registered[p.Version] {
				current, activated = p.Version, e.At
			}
		case port.PlanFailed:
			failed = failed || p.Version == newest
		case port.PlanInvalidated:
			invalid = invalid || p.Version == newest
			if p.Version == current {
				current = 0
			}
		}
		if !settled && (failed || invalid) {
			since = e.At
		}
	}
	switch {
	case current == 0, current != newest && !failed && !invalid:
		return time.Time{}, false
	case current == newest:
		return activated, true
	}
	return later(activated, since), true
}

func later(x, y time.Time) time.Time {
	if y.After(x) {
		return y
	}
	return x
}

func (l *Ledger) holdsOf(id ids.ItemID) []port.Hold {
	var out []port.Hold
	for _, h := range l.holds {
		if h.Item == id {
			out = append(out, h)
		}
	}
	return out
}

func (l *Ledger) pendingsOf(id ids.ItemID) []port.PendingValue {
	var out []port.PendingValue
	for _, p := range l.pendings {
		if p.Subject.Item == id {
			out = append(out, p)
		}
	}
	return out
}

// projectPendings returns the pending items about project itself, with no
// item, answered and withdrawn ones included, as the ledger's
// ProjectPendings does; the port leaves their order open.
func (l *Ledger) projectPendings(project ids.ProjectID) []port.PendingValue {
	var out []port.PendingValue
	for _, p := range l.pendings {
		if p.Subject.Item == "" && p.Subject.Project == project {
			out = append(out, p)
		}
	}
	return out
}

// openWorkItems returns the work items of unit id that have not ended,
// sorted.
func (l *Ledger) openWorkItems(id ids.ItemID) []ids.ItemID {
	var out []ids.ItemID
	for w, rec := range l.items {
		if _, ended := lastStatus(l.live(w)); rec.Kind == port.ItemKindWorkItem && rec.Parent == id && !ended {
			out = append(out, w)
		}
	}
	slices.Sort(out)
	return out
}

// unitsOf returns the units of task id, ended ones included, sorted.
func (l *Ledger) unitsOf(id ids.ItemID) ([]port.ItemInfo, error) {
	var out []port.ItemInfo
	for _, u := range slices.Sorted(maps.Keys(l.items)) {
		rec := l.items[u]
		if rec.Kind != port.ItemKindUnit || rec.Parent != id {
			continue
		}
		status, _, err := statusOf(u, l.live(u))
		if err != nil {
			return nil, err
		}
		out = append(out, port.ItemInfo{
			ID: u, Kind: port.ItemKindUnit, Project: rec.Project, Parent: id, Task: id, Unit: u, Status: status,
		})
	}
	return out, nil
}
