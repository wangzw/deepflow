package ledgermodel

import (
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Apply performs w as port.LedgerWriter.Write does, as of time now: it
// checks w (design-ledger "登记时的检查", as far as the model's records can),
// writes the records and returns the result with the changes appended, in
// order (design-ledger "一次写入" and "账的变化"). A write that changes
// nothing returns Applied false and no changes. After an error the ledger is
// unchanged.
func (l *Ledger) Apply(w port.LedgerWrite, now time.Time) (port.WriteResult, []port.LedgerChange, error) {
	t := &txn{before: l, l: l.fork(), now: now, touched: map[ids.ItemID]bool{}}
	res, err := t.run(w)
	if err == nil {
		err = t.derive()
	}
	if err != nil {
		return port.WriteResult{}, nil, err
	}
	res.Changed = slices.Sorted(maps.Keys(t.touched))
	res.Applied = len(t.changes) > 0
	*l = *t.l
	return res, t.changes, nil
}

// txn is one write: l is the ledger it writes, a copy of before.
type txn struct {
	before  *Ledger
	l       *Ledger
	now     time.Time
	by      port.By
	changes []port.LedgerChange
	// touched holds the items whose records the write changed.
	touched map[ids.ItemID]bool
	// events lists the events the write added or deleted, in order.
	events []port.EventRef
}

func (t *txn) run(w port.LedgerWrite) (port.WriteResult, error) {
	switch w := w.(type) {
	case port.CreateItems:
		t.by = w.By
		return t.createItems(w)
	case port.RecordEvent:
		t.by = w.By
		return t.recordEvent(w)
	case port.UpdateItem:
		t.by = w.By
		return port.WriteResult{}, t.updateItem(w)
	case port.StartWait:
		t.by = w.By
		return port.WriteResult{}, t.startWait(w)
	case port.CancelWait:
		t.by = w.By
		return port.WriteResult{}, t.cancelWait(w)
	case port.PlaceHold:
		t.by = w.By
		return t.placeHold(w)
	case port.UpdateHold:
		t.by = w.By
		return port.WriteResult{}, t.updateHold(w)
	case port.ReleaseHold:
		t.by = w.By
		return port.WriteResult{}, t.releaseHold(w)
	case port.RegisterPlanVersion:
		t.by = w.By
		return t.registerPlanVersion(w)
	case port.RegisterSubmission:
		t.by = w.By
		return t.registerSubmission(w)
	case port.RepointSubmission:
		t.by = w.By
		return port.WriteResult{}, t.repointSubmission(w)
	case port.RecordSize:
		t.by = w.By
		return port.WriteResult{}, t.recordSize(w)
	case port.RecordDecision:
		t.by = w.By
		return t.recordDecision(w)
	case port.RaisePending:
		t.by = w.By
		return t.raisePending(w)
	case port.NotePending:
		t.by = w.By
		return port.WriteResult{}, t.notePending(w)
	case port.AnswerPending:
		t.by = w.By
		return port.WriteResult{}, t.answerPending(w)
	case port.WithdrawPending:
		t.by = w.By
		return port.WriteResult{}, t.withdrawPending(w)
	case port.Correct:
		t.by = w.By
		return port.WriteResult{}, t.correct(w)
	case port.DeleteEvent:
		t.by = w.By
		return port.WriteResult{}, t.deleteEvent(w)
	}
	return port.WriteResult{}, fmt.Errorf("%w: unknown ledger write %T", port.ErrForm, w)
}

func form(format string, args ...any) error {
	return fmt.Errorf("%w: %s", port.ErrForm, fmt.Sprintf(format, args...))
}

func blank(s string) bool { return strings.TrimSpace(s) == "" }

func ref(kind port.RecordKind, id string) port.RecordRef { return port.RecordRef{Kind: kind, ID: id} }

func missing(role port.TargetRole, kind port.RecordKind, id string) error {
	return &port.TargetNotFoundError{Role: role, Kind: kind, ID: id}
}

func notFound(kind port.RecordKind, id string) error {
	return &port.NotFoundError{Kind: kind, ID: id}
}

func constraintID(d port.Dependency) string {
	return fmt.Sprintf("%s:%s>%s/%s/%s", d.Kind, d.Waiting, d.Counterpart, d.Until, d.Blocks)
}

// add appends a change under project and item.
func (t *txn) add(project ids.ProjectID, item ids.ItemID, kind port.LedgerChangeKind, d port.ChangeDetail, recs ...port.RecordRef) {
	t.l.changes++
	t.changes = append(t.changes, port.LedgerChange{
		Number: t.l.changes, Project: project, Item: item, Kind: kind, Records: recs, At: t.now, By: t.by.Registrant, Detail: d,
	})
}

// addFor appends a change of an item's own records.
func (t *txn) addFor(item ids.ItemID, kind port.LedgerChangeKind, d port.ChangeDetail, recs ...port.RecordRef) {
	t.touched[item] = true
	t.add(t.l.items[item].Project, item, kind, d, recs...)
}

// event appends an event to item and the change that records it.
func (t *txn) event(item ids.ItemID, e event, recs ...port.RecordRef) event {
	e.Seq, e.At, e.Reason, e.Cause = t.l.next(), t.now, t.by.Reason, t.by.Cause
	e.ID = ids.EventID("e" + strconv.FormatInt(e.Seq, 10))
	if e.Payload != nil {
		e.Kind = e.Payload.Kind()
	}
	t.l.events[item] = append(t.l.events[item], e)
	t.events = append(t.events, port.EventRef{Item: item, Event: e.ID})
	t.addFor(item, port.LedgerChangeEvent, port.ChangeDetail{EventKind: e.Kind}, append([]port.RecordRef{ref(port.RecordKindEvent, string(e.ID))}, recs...)...)
	return e
}

func (t *txn) newID(prefix string) string { return prefix + strconv.FormatInt(t.l.next(), 10) }

func (l *Ledger) ended(id ids.ItemID) bool {
	_, ended := lastStatus(l.live(id))
	return ended
}

func errEnded(id ids.ItemID) error { return fmt.Errorf("%w: %s", port.ErrEnded, id) }

func (l *Ledger) findEvent(id ids.EventID) (ids.ItemID, int, bool) {
	for item, es := range l.events {
		if i := slices.IndexFunc(es, func(e event) bool { return e.ID == id }); i >= 0 {
			return item, i, true
		}
	}
	return "", 0, false
}

func (l *Ledger) findHold(id port.HoldID) int {
	return slices.IndexFunc(l.holds, func(h port.Hold) bool { return h.ID == id })
}

func (l *Ledger) findPending(id ids.PendingID) int {
	return slices.IndexFunc(l.pendings, func(p port.PendingValue) bool { return p.ID == id })
}

func (l *Ledger) findDecision(id ids.DecisionID) int {
	return slices.IndexFunc(l.decisions, func(d decision) bool { return d.ID == id })
}

// findConstraint returns the index of the live constraint named d, or -1.
func (l *Ledger) findConstraint(d port.Dependency) int {
	return slices.IndexFunc(l.constraints, func(c constraint) bool { return c.Dependency == d && c.RemovedSeq == 0 })
}

func (l *Ledger) everConstrained(d port.Dependency) bool {
	return slices.ContainsFunc(l.constraints, func(c constraint) bool { return c.Dependency == d })
}

// latestSubmission returns the submission of the latest submitted event of
// unit that is not deleted.
func (l *Ledger) latestSubmission(unit ids.ItemID) ids.SubmissionID {
	var latest ids.SubmissionID
	for _, e := range l.live(unit) {
		if e.Kind == port.EventSubmitted {
			latest = e.Submission
		}
	}
	return latest
}

func (l *Ledger) planRegistered(item ids.ItemID, version int) bool {
	return slices.ContainsFunc(l.live(item), func(e event) bool { return e.Kind == port.EventPlanRegistered && e.Version == version })
}

func (l *Ledger) unitOfSubmission(id ids.SubmissionID) ids.ItemID {
	for item, es := range l.events {
		if slices.ContainsFunc(es, func(e event) bool { return e.Kind == port.EventSubmitted && e.Submission == id }) {
			return item
		}
	}
	return ""
}

func (l *Ledger) checkCause(c port.Cause) error {
	switch c.Kind {
	case port.CauseKindEvent:
		if _, _, found := l.findEvent(c.Event); !found {
			return missing(port.TargetRoleCause, port.RecordKindEvent, string(c.Event))
		}
	case port.CauseKindDecision:
		if l.findDecision(c.Decision) < 0 {
			return missing(port.TargetRoleCause, port.RecordKindDecision, string(c.Decision))
		}
	case port.CauseKindPending:
		if l.findPending(c.Pending) < 0 {
			return missing(port.TargetRoleCause, port.RecordKindPending, string(c.Pending))
		}
	}
	return nil
}

func (l *Ledger) checkAwaiting(a port.HoldAwaiting) error {
	switch {
	case a.Pending != "" && a.Change != "":
		return form("a hold awaits a pending item or a change, not both")
	case a.Pending != "" && l.findPending(a.Pending) < 0:
		return notFound(port.RecordKindPending, string(a.Pending))
	}
	return nil
}

func (t *txn) createItems(w port.CreateItems) (port.WriteResult, error) {
	l := t.l
	res := port.WriteResult{Items: map[string]ids.ItemID{}}
	if blank(string(w.Project)) {
		return res, form("create-items names no project")
	}
	assign := func(r string) error {
		if _, dup := res.Items[r]; dup || blank(r) {
			return form("item ref %q is empty or used twice", r)
		}
		for {
			id := ids.ItemID(strconv.FormatInt(l.next(), 10))
			if _, taken := l.items[id]; !taken {
				res.Items[r] = id
				return nil
			}
		}
	}
	for _, n := range w.Tasks {
		if err := assign(n.Ref); err != nil {
			return res, err
		}
	}
	for _, n := range w.Units {
		if err := assign(n.Ref); err != nil {
			return res, err
		}
	}
	for _, n := range w.WorkItems {
		if err := assign(n.Ref); err != nil {
			return res, err
		}
	}
	resolve := func(r port.ItemRef) (ids.ItemID, bool, error) {
		switch {
		case (r.ID == "") == (r.Ref == ""):
			return "", true, form("item reference %+v names neither or both of ID and Ref", r)
		case r.Ref != "":
			id, ok := res.Items[r.Ref]
			if !ok {
				return "", true, form("item ref %q is not created by the call", r.Ref)
			}
			return id, true, nil
		}
		_, ok := l.items[r.ID]
		return r.ID, ok, nil
	}
	parent := func(r port.ItemRef, kind port.ItemKind) (ids.ItemID, error) {
		id, ok, err := resolve(r)
		switch {
		case err != nil:
			return "", err
		case !ok:
			return "", notFound(port.RecordKindItem, string(id))
		case l.items[id].Kind != kind || l.items[id].Project != w.Project:
			return "", form("item %s is not a %s of project %s", id, kind, w.Project)
		case l.ended(id):
			return "", form("item %s has ended", id)
		}
		return id, nil
	}
	create := func(rec item) {
		l.items[rec.ID] = rec
		t.event(rec.ID, event{Kind: port.EventCreated}, ref(port.RecordKindItem, string(rec.ID)))
	}
	for _, n := range w.Tasks {
		if blank(n.Title) || (n.Origin.Requirement == "") == (n.Origin.Report == "") {
			return res, form("task %q needs a title and exactly one origin", n.Ref)
		}
		create(item{
			ID: res.Items[n.Ref], Kind: port.ItemKindTask, Project: w.Project, Title: n.Title, Origin: n.Origin,
			Scope: n.Scope, DoneCriteria: n.DoneCriteria, TargetBranch: n.TargetBranch, Interfaces: n.Interfaces,
		})
	}
	for _, n := range w.Units {
		task, err := parent(n.Task, port.ItemKindTask)
		if err != nil {
			return res, err
		}
		if blank(n.Title) || !n.Priority.Valid() {
			return res, form("unit %q needs a title and a priority", n.Ref)
		}
		if err := t.checkIntroducedBy(n.IntroducedBy); err != nil {
			return res, err
		}
		create(item{
			ID: res.Items[n.Ref], Kind: port.ItemKindUnit, Project: w.Project, Parent: task, Title: n.Title,
			Priority: n.Priority, Urgent: n.Urgent, Theme: n.Theme, Fix: n.Fix, IntroducedBy: n.IntroducedBy,
		})
	}
	for _, n := range w.WorkItems {
		unit, err := parent(n.Unit, port.ItemKindUnit)
		if err != nil {
			return res, err
		}
		if blank(n.Title) {
			return res, form("work item %q needs a title", n.Ref)
		}
		create(item{ID: res.Items[n.Ref], Kind: port.ItemKindWorkItem, Project: w.Project, Parent: unit, Title: n.Title, Number: n.Number})
	}
	// updated holds the items that need no item-updated change: those the
	// call creates and those already given one.
	updated := map[ids.ItemID]bool{}
	for _, id := range res.Items {
		updated[id] = true
	}
	var waiting []ids.ItemID
	for _, n := range w.Dependencies {
		from, ok, err := resolve(n.Waiting)
		switch {
		case err != nil:
			return res, err
		case !ok:
			return res, notFound(port.RecordKindItem, string(from))
		}
		on, ok, err := resolve(n.On)
		switch {
		case err != nil:
			return res, err
		case !ok:
			return res, missing(port.TargetRoleCounterpart, port.RecordKindItem, string(on))
		}
		d := port.Dependency{Kind: port.ConstraintKindDependency, Waiting: from, Counterpart: on, Until: n.Until, Blocks: n.Blocks}
		added, changed, err := t.constrain(d, n.Reason)
		if err != nil {
			return res, err
		}
		if changed && !updated[from] {
			updated[from] = true
			t.addFor(from, port.LedgerChangeItemUpdated, port.ChangeDetail{Fields: []string{"dependencies"}})
		}
		if added {
			waiting = append(waiting, from)
		}
	}
	return res, t.checkCycles(waiting)
}

func (t *txn) checkIntroducedBy(b *port.IntroducedBy) error {
	if b == nil {
		return nil
	}
	if (len(b.Units) == 0) == (b.Unknown == "") {
		return form("introduced-by names units or says they are unknown, not both or neither")
	}
	for _, u := range b.Units {
		if _, ok := t.l.items[u]; !ok {
			return missing(port.TargetRoleIntroducedBy, port.RecordKindItem, string(u))
		}
	}
	return nil
}

// constrain registers the dependency or wait d with its reason, or only
// updates the reason of a live one. It reports whether it registered d and
// whether anything changed.
func (t *txn) constrain(d port.Dependency, reason string) (added, changed bool, err error) {
	l := t.l
	if err = d.Validate(); err != nil {
		return false, false, fmt.Errorf("%w: %w", port.ErrForm, err)
	}
	if blank(reason) {
		return false, false, form("a %s of %s needs a reason", d.Kind, d.Waiting)
	}
	waiting, err := l.item(d.Waiting, "")
	if err != nil {
		return false, false, err
	}
	cp, ok := l.items[d.Counterpart]
	if !ok {
		return false, false, missing(port.TargetRoleCounterpart, port.RecordKindItem, string(d.Counterpart))
	}
	switch {
	case d.Kind == port.ConstraintKindWait:
		if waiting.Kind != port.ItemKindUnit || cp.Kind != port.ItemKindUnit {
			return false, false, form("a wait is between units, not %s and %s", waiting.Kind, cp.Kind)
		}
	case waiting.Kind == port.ItemKindTask:
		return false, false, form("a task has no dependencies")
	case waiting.Kind == port.ItemKindWorkItem && d.Blocks != port.BlocksStart,
		!slices.Contains(untilsOf(cp.Kind), d.Until):
		return false, false, form("a %s cannot wait for %s of a %s or block %s", waiting.Kind, d.Until, cp.Kind, d.Blocks)
	}
	if i := l.findConstraint(d); i >= 0 {
		if l.constraints[i].Reason == reason {
			return false, false, nil
		}
		c := l.constraints[i]
		c.Reason = reason
		l.constraints[i] = c
		return false, true, nil
	}
	l.constraints = append(l.constraints, constraint{Dependency: d, Reason: reason, RegisteredAt: t.now})
	return true, true, nil
}

// unconstrain ends the live constraint d and reports whether there was one;
// it fails when d was never registered.
func (t *txn) unconstrain(d port.Dependency) (bool, error) {
	l := t.l
	i := l.findConstraint(d)
	if i < 0 {
		if l.everConstrained(d) {
			return false, nil
		}
		return false, notFound(port.RecordKindConstraint, constraintID(d))
	}
	c := l.constraints[i]
	c.RemovedSeq, c.RemovedAt = l.next(), t.now
	l.constraints[i] = c
	return true, nil
}

// graph returns, for every item that waits, the items it waits for, the
// descendants of a counterpart included. A work item not ended waits for
// its unit if the unit has not ended: it starts after the unit starts.
func (l *Ledger) graph() map[ids.ItemID][]ids.ItemID {
	g := map[ids.ItemID][]ids.ItemID{}
	var below func(id ids.ItemID) []ids.ItemID
	below = func(id ids.ItemID) []ids.ItemID {
		var out []ids.ItemID
		for _, c := range slices.Sorted(maps.Keys(l.items)) {
			if l.items[c].Parent == id {
				out = append(append(out, c), below(c)...)
			}
		}
		return out
	}
	for _, id := range slices.Sorted(maps.Keys(l.items)) {
		if rec := l.items[id]; rec.Kind == port.ItemKindWorkItem && !l.ended(id) && !l.ended(rec.Parent) {
			g[id] = append(g[id], rec.Parent)
		}
	}
	for _, c := range l.constraints {
		d := c.Dependency
		if c.RemovedSeq == 0 && !l.ended(d.Waiting) {
			g[d.Waiting] = append(append(g[d.Waiting], d.Counterpart), below(d.Counterpart)...)
		}
	}
	return g
}

// checkCycles fails with *port.CycleError when one of the items waits for
// itself in the graph. The items are the waiting items of the constraints
// the write registers; a write that registers none is not checked.
func (t *txn) checkCycles(items []ids.ItemID) error {
	if len(items) == 0 {
		return nil
	}
	g := t.l.graph()
	for _, start := range items {
		var path []ids.ItemID
		seen := map[ids.ItemID]bool{}
		var walk func(n ids.ItemID) bool
		walk = func(n ids.ItemID) bool {
			path = append(path, n)
			for _, m := range g[n] {
				if m == start {
					return true
				}
				if !seen[m] {
					seen[m] = true
					if walk(m) {
						return true
					}
				}
			}
			path = path[:len(path)-1]
			return false
		}
		if walk(start) {
			return &port.CycleError{Items: path}
		}
	}
	return nil
}

func allowedOn(k port.EventKind, ik port.ItemKind) bool {
	switch k {
	case port.EventIssueLinked:
		return ik != port.ItemKindWorkItem
	case port.EventPlanActivated, port.EventPlanFailed, port.EventPlanInvalidated:
		return ik != port.ItemKindWorkItem
	case port.EventStarted:
		return ik != port.ItemKindTask
	case port.EventCompleted, port.EventCancelled:
		return true
	case port.EventReopened, port.EventNoMoreUnits, port.EventVerificationPassed, port.EventVerificationFailed:
		return ik == port.ItemKindTask
	}
	return ik == port.ItemKindUnit
}

func (t *txn) recordEvent(w port.RecordEvent) (port.WriteResult, error) {
	l := t.l
	var res port.WriteResult
	rec, err := l.item(w.Item, "")
	if err != nil {
		return res, err
	}
	if w.Payload == nil || !allowedOn(w.Payload.Kind(), rec.Kind) {
		return res, form("a %s takes no event %v", rec.Kind, w.Payload)
	}
	k := w.Payload.Kind()
	switch {
	case rec.Kind == port.ItemKindUnit && l.ended(w.Item) && k != port.EventIssueLinked,
		rec.Kind == port.ItemKindTask && l.ended(w.Item) && k != port.EventIssueLinked && k != port.EventReopened:
		return res, errEnded(w.Item)
	}
	if err = l.checkCause(w.By.Cause); err != nil {
		return res, err
	}
	e := event{Payload: w.Payload}
	var recs []port.RecordRef
	switch p := w.Payload.(type) {
	case port.PlanActivated:
		err = t.checkVersion(w.Item, p.Version, true)
	case port.PlanFailed:
		err = t.checkVersion(w.Item, p.Version, false)
	case port.PlanInvalidated:
		err = t.checkVersion(w.Item, p.Version, false)
	case port.DependencyArranged:
		if p.Dependency.Waiting != w.Item || l.findConstraint(p.Dependency) < 0 || p.Dependency.Kind != port.ConstraintKindDependency {
			err = notFound(port.RecordKindConstraint, constraintID(p.Dependency))
		}
	case port.Returned:
		err = t.checkReview(w.Item, p.Submission)
		if err == nil && (len(p.Issues) == 0 || !p.ReturnKind.Valid()) {
			err = form("a return has a kind and at least one issue")
		}
		seen := map[string]bool{}
		for _, issue := range p.Issues {
			if err == nil && (blank(issue.ID) || seen[issue.ID]) {
				err = form("review issue id %q is empty or repeated", issue.ID)
			}
			seen[issue.ID] = true
		}
	case port.Approved:
		err = t.checkReview(w.Item, p.Submission)
		e.Approval = ids.ApprovalID(t.newID("a"))
		recs = append(recs, ref(port.RecordKindApproval, string(e.Approval)))
		res.Approval = e.Approval
	}
	if err != nil {
		return res, err
	}
	res.Event = t.event(w.Item, e, recs...).ID
	return res, nil
}

// checkVersion checks that version is registered on item and, when activating
// it, not invalidated.
func (t *txn) checkVersion(item ids.ItemID, version int, activating bool) error {
	if !t.l.planRegistered(item, version) {
		return notFound(port.RecordKindPlanVersion, fmt.Sprintf("%s/%d", item, version))
	}
	if !activating {
		return nil
	}
	versions, _, err := t.l.plans(item, t.l.live(item))
	if err != nil {
		return err
	}
	if slices.ContainsFunc(versions, func(v port.PlanVersion) bool {
		return v.Version == version && v.State == port.PlanVersionStateInvalidated
	}) {
		return form("plan version %d of %s is no longer valid", version, item)
	}
	return nil
}

// checkReview checks that s is the latest submission of unit.
func (t *txn) checkReview(unit ids.ItemID, s ids.SubmissionID) error {
	if _, ok := t.l.submissions[s]; !ok {
		return notFound(port.RecordKindSubmission, string(s))
	}
	if t.l.latestSubmission(unit) != s {
		return form("submission %s is not the latest of %s", s, unit)
	}
	return nil
}

func (t *txn) updateItem(w port.UpdateItem) error {
	l := t.l
	rec, err := l.item(w.Item, "")
	if err != nil {
		return err
	}
	if rec.Kind != port.ItemKindWorkItem && l.ended(w.Item) {
		return errEnded(w.Item)
	}
	var fields []string
	set := func(name string, differs bool, apply func()) {
		if differs {
			fields = append(fields, name)
			apply()
		}
	}
	only := func(field string, kind port.ItemKind) error {
		if rec.Kind != kind {
			return form("a %s has no %s", rec.Kind, field)
		}
		return nil
	}
	if w.Title != nil {
		if blank(*w.Title) {
			return form("a title is not blank")
		}
		set("title", *w.Title != rec.Title, func() { rec.Title = *w.Title })
	}
	if w.Scope != nil {
		if err = only("scope", port.ItemKindTask); err != nil {
			return err
		}
		set("scope", *w.Scope != rec.Scope, func() { rec.Scope = *w.Scope })
	}
	if w.DoneCriteria != nil {
		if err = only("done criteria", port.ItemKindTask); err != nil {
			return err
		}
		set("done-criteria", *w.DoneCriteria != rec.DoneCriteria, func() { rec.DoneCriteria = *w.DoneCriteria })
	}
	if w.Priority != nil {
		if err = only("priority", port.ItemKindUnit); err != nil {
			return err
		}
		if !w.Priority.Valid() {
			return form("priority %q", *w.Priority)
		}
		set("priority", *w.Priority != rec.Priority, func() { rec.Priority = *w.Priority })
	}
	if w.Urgent != nil {
		if err = only("urgent", port.ItemKindUnit); err != nil {
			return err
		}
		set("urgent", *w.Urgent != rec.Urgent, func() { rec.Urgent = *w.Urgent })
	}
	if w.Theme != nil {
		if err = only("theme", port.ItemKindUnit); err != nil {
			return err
		}
		set("theme", *w.Theme != rec.Theme, func() { rec.Theme = *w.Theme })
	}
	if w.IntroducedBy != nil {
		if err = only("introduced-by", port.ItemKindUnit); err != nil {
			return err
		}
		if err = t.checkIntroducedBy(w.IntroducedBy); err != nil {
			return err
		}
		set("introduced-by", !reflect.DeepEqual(rec.IntroducedBy, w.IntroducedBy), func() { rec.IntroducedBy = w.IntroducedBy })
	}
	l.items[w.Item] = rec
	added, changed, err := t.updateDependencies(w)
	if err != nil {
		return err
	}
	if changed {
		fields = append(fields, "dependencies")
	}
	if len(fields) == 0 {
		return nil
	}
	t.addFor(w.Item, port.LedgerChangeItemUpdated, port.ChangeDetail{Fields: fields})
	if !added {
		return nil
	}
	return t.checkCycles([]ids.ItemID{w.Item})
}

// updateDependencies adds and removes the dependencies of w; a dependency
// both removed and added stays, with the reason of the addition. It reports
// whether it registered a dependency and whether anything changed.
func (t *txn) updateDependencies(w port.UpdateItem) (added, changed bool, err error) {
	key := func(s port.DependencySpec) port.Dependency {
		return port.Dependency{Kind: port.ConstraintKindDependency, Waiting: w.Item, Counterpart: s.On, Until: s.Until, Blocks: s.Blocks}
	}
	adding := map[port.Dependency]string{}
	var order []port.Dependency
	for _, s := range w.AddDependencies {
		if _, ok := adding[key(s)]; !ok {
			order = append(order, key(s))
		}
		adding[key(s)] = s.Reason
	}
	for _, s := range w.RemoveDependencies {
		if _, stays := adding[key(s)]; stays {
			continue
		}
		if blank(s.Reason) {
			return false, false, form("removing a dependency of %s needs a reason", w.Item)
		}
		done, err := t.unconstrain(key(s))
		if err != nil {
			return false, false, err
		}
		changed = changed || done
	}
	for _, d := range order {
		registered, done, err := t.constrain(d, adding[d])
		if err != nil {
			return false, false, err
		}
		added = added || registered
		changed = changed || done
	}
	return added, changed, nil
}

func (t *txn) startWait(w port.StartWait) error {
	unit, err := t.l.item(w.Unit, "")
	if err != nil {
		return err
	}
	if unit.Kind == port.ItemKindUnit && t.l.ended(w.Unit) {
		return errEnded(w.Unit)
	}
	d := port.Dependency{Kind: port.ConstraintKindWait, Waiting: w.Unit, Counterpart: w.On}
	added, changed, err := t.constrain(d, w.By.Reason)
	if err != nil || !changed {
		return err
	}
	t.addFor(w.Unit, port.LedgerChangeWaitStarted, port.ChangeDetail{Counterpart: w.On}, ref(port.RecordKindConstraint, constraintID(d)))
	if !added {
		return nil
	}
	return t.checkCycles([]ids.ItemID{w.Unit})
}

func (t *txn) cancelWait(w port.CancelWait) error {
	d := port.Dependency{Kind: port.ConstraintKindWait, Waiting: w.Unit, Counterpart: w.On}
	if blank(w.By.Reason) {
		return form("cancelling a wait of %s needs a reason", w.Unit)
	}
	done, err := t.unconstrain(d)
	if err != nil || !done {
		return err
	}
	t.addFor(w.Unit, port.LedgerChangeWaitCancelled, port.ChangeDetail{Counterpart: w.On}, ref(port.RecordKindConstraint, constraintID(d)))
	return nil
}

func (t *txn) placeHold(w port.PlaceHold) (port.WriteResult, error) {
	l := t.l
	var res port.WriteResult
	rec, err := l.item(w.Item, "")
	switch {
	case err != nil:
		return res, err
	case rec.Kind == port.ItemKindWorkItem:
		return res, form("a hold is placed on a unit or a task, not a %s", rec.Kind)
	case l.ended(w.Item):
		return res, errEnded(w.Item)
	case blank(w.Reason):
		return res, form("a hold needs a reason")
	}
	if _, ok := l.items[w.Counterpart]; w.Counterpart != "" && !ok {
		return res, missing(port.TargetRoleCounterpart, port.RecordKindItem, string(w.Counterpart))
	}
	if err := l.checkAwaiting(w.Awaiting); err != nil {
		return res, err
	}
	h := port.Hold{
		ID: port.HoldID(t.newID("h")), Item: w.Item, Reason: w.Reason, Detail: w.Detail,
		Counterpart: w.Counterpart, Awaiting: w.Awaiting, PlacedAt: t.now,
	}
	l.holds = append(l.holds, h)
	res.Hold = h.ID
	t.addFor(w.Item, port.LedgerChangeHoldPlaced, port.ChangeDetail{HoldReason: w.Reason}, ref(port.RecordKindHold, string(h.ID)))
	return res, nil
}

func (t *txn) updateHold(w port.UpdateHold) error {
	l := t.l
	i := l.findHold(w.Hold)
	switch {
	case i < 0:
		return notFound(port.RecordKindHold, string(w.Hold))
	case l.holds[i].ReleasedAt != nil:
		return form("hold %s is released", w.Hold)
	}
	if err := l.checkAwaiting(w.Awaiting); err != nil {
		return err
	}
	h := l.holds[i]
	if h.Awaiting == w.Awaiting {
		return nil
	}
	h.Awaiting = w.Awaiting
	l.holds[i] = h
	t.addFor(h.Item, port.LedgerChangeHoldUpdated, port.ChangeDetail{HoldReason: h.Reason}, ref(port.RecordKindHold, string(h.ID)))
	return nil
}

func (t *txn) releaseHold(w port.ReleaseHold) error {
	l := t.l
	i := l.findHold(w.Hold)
	switch {
	case i < 0:
		return notFound(port.RecordKindHold, string(w.Hold))
	case l.holds[i].ReleasedAt != nil:
		return nil
	case blank(w.By.Reason):
		return form("releasing a hold needs a reason")
	}
	h := l.holds[i]
	released := t.now
	h.ReleasedAt, h.ReleaseReason = &released, w.By.Reason
	l.holds[i] = h
	t.addFor(h.Item, port.LedgerChangeHoldReleased, port.ChangeDetail{HoldReason: h.Reason}, ref(port.RecordKindHold, string(h.ID)))
	return nil
}

func (t *txn) registerPlanVersion(w port.RegisterPlanVersion) (port.WriteResult, error) {
	l := t.l
	var res port.WriteResult
	rec, err := l.item(w.Item, "")
	switch {
	case err != nil:
		return res, err
	case rec.Kind == port.ItemKindWorkItem:
		return res, form("a work item has no plan")
	case l.ended(w.Item):
		return res, errEnded(w.Item)
	case blank(w.CopyPath), blank(w.Digest), slices.ContainsFunc(w.Credentials, blank):
		return res, form("a plan version names its copy, digest and credentials")
	}
	v := 1
	for _, pv := range l.versions[w.Item] {
		v = max(v, pv.Version+1)
	}
	l.versions[w.Item] = append(l.versions[w.Item], port.PlanVersion{
		Version: v, CopyPath: w.CopyPath, Digest: w.Digest,
		NeedsWorktree: w.NeedsWorktree, ChangesCode: w.ChangesCode, Credentials: slices.Clone(w.Credentials), RegisteredAt: t.now,
	})
	res.Version = v
	res.Event = t.event(w.Item, event{Kind: port.EventPlanRegistered, Version: v}).ID
	return res, nil
}

func validArtifact(a *port.Artifact) bool { return a == nil || (!blank(a.Path) && !blank(a.Digest)) }

func validSize(s port.ChangeSize) bool {
	return !slices.ContainsFunc([]int{
		s.Files, s.CodeAdded, s.CodeDeleted, s.TestAdded, s.TestDeleted, s.DocAdded, s.DocDeleted,
		s.GeneratedAdded, s.GeneratedDeleted,
	}, func(n int) bool { return n < 0 })
}

func (t *txn) registerSubmission(w port.RegisterSubmission) (port.WriteResult, error) {
	l := t.l
	var res port.WriteResult
	rec, err := l.item(w.Unit, "")
	switch {
	case err != nil:
		return res, err
	case rec.Kind != port.ItemKindUnit:
		return res, form("a %s has no submission", rec.Kind)
	case l.ended(w.Unit):
		return res, errEnded(w.Unit)
	case !l.planRegistered(w.Unit, w.PlanVersion):
		return res, notFound(port.RecordKindPlanVersion, fmt.Sprintf("%s/%d", w.Unit, w.PlanVersion))
	case (w.Commits == nil) != (w.Size == nil), w.Size != nil && !validSize(*w.Size),
		w.Commits != nil && (blank(string(w.Commits.Base)) || blank(string(w.Commits.Tip))),
		!validArtifact(w.Evidence), !validArtifact(w.Report), !validArtifact(w.Export):
		return res, form("a submission has commits with their size, or neither, and artifacts with path and digest")
	}
	s := port.Submission{
		ID: ids.SubmissionID(t.newID("s")), PlanVersion: w.PlanVersion, Commits: w.Commits, Evidence: w.Evidence,
		Report: w.Report, Export: w.Export, Size: w.Size, RegisteredAt: t.now,
	}
	l.submissions[s.ID] = s
	res.Submission = s.ID
	res.Event = t.event(w.Unit, event{Kind: port.EventSubmitted, Submission: s.ID}, ref(port.RecordKindSubmission, string(s.ID))).ID
	return res, nil
}

func (t *txn) repointSubmission(w port.RepointSubmission) error {
	l := t.l
	s, ok := l.submissions[w.Submission]
	if !ok {
		return notFound(port.RecordKindSubmission, string(w.Submission))
	}
	unit := l.unitOfSubmission(w.Submission)
	if !l.planRegistered(unit, w.PlanVersion) {
		return notFound(port.RecordKindPlanVersion, fmt.Sprintf("%s/%d", unit, w.PlanVersion))
	}
	if s.PlanVersion == w.PlanVersion {
		return nil
	}
	before := s.PlanVersion
	s.PlanVersion = w.PlanVersion
	l.submissions[w.Submission] = s
	t.addFor(unit, port.LedgerChangeSubmissionUpdated,
		port.ChangeDetail{PlanVersionBefore: before, PlanVersionAfter: w.PlanVersion, Reason: w.By.Reason},
		ref(port.RecordKindSubmission, string(w.Submission)))
	return nil
}

func (t *txn) recordSize(w port.RecordSize) error {
	l := t.l
	item, i, ok := l.findEvent(w.Event)
	if !ok {
		return notFound(port.RecordKindEvent, string(w.Event))
	}
	e := l.events[item][i]
	landed, isLanded := e.Payload.(port.Landed)
	if !isLanded || !validSize(w.Size) {
		return form("a size is recorded, not negative, on a landed event")
	}
	if landed.Size != nil {
		if *landed.Size == w.Size {
			return nil
		}
		return form("event %s has another size", w.Event)
	}
	size := w.Size
	landed.Size = &size
	e.Payload = landed
	l.events[item][i] = e
	t.addFor(item, port.LedgerChangeEventSized, port.ChangeDetail{}, ref(port.RecordKindEvent, string(w.Event)))
	return nil
}

func (t *txn) recordDecision(w port.RecordDecision) (port.WriteResult, error) {
	l := t.l
	var res port.WriteResult
	if w.Item != "" {
		rec, err := l.item(w.Item, "")
		if err != nil {
			return res, err
		}
		if rec.Project != w.Project {
			return res, form("item %s is not in project %s", w.Item, w.Project)
		}
	}
	switch {
	case blank(string(w.Project)), !w.Source.Valid(), blank(w.Question), blank(w.Choice):
		return res, form("a decision names its project, source, question and choice")
	case w.Source == port.DecisionSourceSession && (len(w.Options) == 0 || blank(w.Rationale) || blank(w.Undo)):
		return res, form("a session's decision gives options, a rationale and how to undo it")
	}
	if b := w.Basis; b != nil {
		if (b.Grant == "") == (b.Pending == "") {
			return res, form("a basis is a grant or a pending item")
		}
		if b.Pending != "" && l.findPending(b.Pending) < 0 {
			return res, missing(port.TargetRoleBasis, port.RecordKindPending, string(b.Pending))
		}
	}
	if err := l.checkCause(w.By.Cause); err != nil {
		return res, err
	}
	d := decision{
		ID: ids.DecisionID(t.newID("d")), Project: w.Project, Item: w.Item, Source: w.Source, Question: w.Question,
		Options: slices.Clone(w.Options), Choice: w.Choice, Rationale: w.Rationale, Undo: w.Undo, Basis: w.Basis,
		RejectedIssues: slices.Clone(w.RejectedIssues),
	}
	l.decisions = append(l.decisions, d)
	res.Decision = d.ID
	if w.Item != "" {
		t.touched[w.Item] = true
	}
	t.add(w.Project, w.Item, port.LedgerChangeDecisionRecorded, port.ChangeDetail{Source: w.Source}, ref(port.RecordKindDecision, string(d.ID)))
	return res, nil
}

// pendingChange appends a change of the pending item at index i.
func (t *txn) pendingChange(i int, kind port.LedgerChangeKind) {
	p := t.l.pendings[i]
	project := p.Subject.Project
	if p.Subject.Item != "" {
		t.touched[p.Subject.Item] = true
		project = t.l.items[p.Subject.Item].Project
	}
	t.add(project, p.Subject.Item, kind, port.ChangeDetail{}, ref(port.RecordKindPending, string(p.ID)))
}

func (t *txn) raisePending(w port.RaisePending) (port.WriteResult, error) {
	l := t.l
	var res port.WriteResult
	s := w.Subject
	extras := 0
	for _, x := range []bool{s.TargetBranch != "", s.Credential != "", s.Report != ""} {
		if x {
			extras++
		}
	}
	if s.Item != "" {
		rec, err := l.item(s.Item, "")
		if err != nil {
			return res, err
		}
		if extras > 0 || (s.Project != "" && s.Project != rec.Project) {
			return res, form("a pending item about %s names no other subject", s.Item)
		}
	} else if blank(string(s.Project)) || extras > 1 {
		return res, form("a pending item about a project names it and at most one description")
	}
	if !w.Kind.Valid() || !w.Stops.Valid() || blank(w.Question) || blank(w.Background) || len(w.Options) == 0 {
		return res, form("a pending item has a kind, what it stops, a question, a background and options")
	}
	if err := l.checkCause(w.By.Cause); err != nil {
		return res, err
	}
	p := port.PendingValue{ID: ids.PendingID(t.newID("q")), Subject: s, Kind: w.Kind, Raiser: w.Raiser, Stops: w.Stops, RaisedAt: t.now}
	l.pendings = append(l.pendings, p)
	res.Pending = p.ID
	t.pendingChange(len(l.pendings)-1, port.LedgerChangePendingRaised)
	return res, nil
}

func (t *txn) notePending(w port.NotePending) error {
	i := t.l.findPending(w.Pending)
	switch {
	case i < 0:
		return notFound(port.RecordKindPending, string(w.Pending))
	case blank(w.Text):
		return form("a note is not blank")
	}
	t.pendingChange(i, port.LedgerChangePendingNoted)
	return nil
}

func (t *txn) answerPending(w port.AnswerPending) error {
	l := t.l
	i := l.findPending(w.Pending)
	switch {
	case i < 0:
		return notFound(port.RecordKindPending, string(w.Pending))
	case blank(w.Text):
		return form("an answer is not blank")
	}
	p := l.pendings[i]
	switch {
	case p.Answered && p.Answer == w.Text:
		return nil
	case p.Answered:
		return &port.AnsweredError{Existing: p.Answer}
	case p.Withdrawn:
		return form("pending item %s is withdrawn", w.Pending)
	}
	answered := t.now
	p.Answered, p.AnsweredAt, p.Answer = true, &answered, w.Text
	l.pendings[i] = p
	t.pendingChange(i, port.LedgerChangePendingAnswered)
	return nil
}

func (t *txn) withdrawPending(w port.WithdrawPending) error {
	l := t.l
	i := l.findPending(w.Pending)
	switch {
	case i < 0:
		return notFound(port.RecordKindPending, string(w.Pending))
	case l.pendings[i].Withdrawn:
		return nil
	case blank(w.By.Reason):
		return form("withdrawing a pending item needs a reason")
	}
	p := l.pendings[i]
	p.Withdrawn = true
	l.pendings[i] = p
	t.pendingChange(i, port.LedgerChangePendingWithdrawn)
	return nil
}

func (t *txn) correct(w port.Correct) error {
	switch {
	case (w.Event == "") == (w.Decision == ""), w.Event != "" && w.EventFix == nil, w.Decision != "" && w.DecisionFix == nil:
		return form("a correction names one event or one decision with its fix")
	case blank(w.By.Reason):
		return form("a correction needs a reason")
	case w.Event != "":
		return t.correctEvent(w.Event, *w.EventFix)
	}
	return t.correctDecision(w.Decision, *w.DecisionFix)
}

func (t *txn) correctEvent(id ids.EventID, fix port.EventFix) error {
	l := t.l
	item, i, ok := l.findEvent(id)
	if !ok {
		return notFound(port.RecordKindEvent, string(id))
	}
	e := l.events[item][i]
	var fields []string
	if fix.Reason != nil && *fix.Reason != e.Reason {
		e.Reason = *fix.Reason
		fields = append(fields, "reason")
	}
	if fix.Cause != nil {
		if err := l.checkCause(*fix.Cause); err != nil {
			return err
		}
		if *fix.Cause != e.Cause {
			e.Cause = *fix.Cause
			fields = append(fields, "cause")
		}
	}
	if len(fix.IssueTexts) > 0 {
		returned, isReturned := e.Payload.(port.Returned)
		if !isReturned {
			return form("event %s has no issues", id)
		}
		returned.Issues = slices.Clone(returned.Issues)
		changed := false
		for _, issue := range slices.Sorted(maps.Keys(fix.IssueTexts)) {
			j := slices.IndexFunc(returned.Issues, func(r port.ReviewIssue) bool { return r.ID == issue })
			if j < 0 {
				return form("event %s has no issue %q", id, issue)
			}
			changed = changed || returned.Issues[j].Text != fix.IssueTexts[issue]
			returned.Issues[j].Text = fix.IssueTexts[issue]
		}
		if changed {
			e.Payload = returned
			fields = append(fields, "issue-texts")
		}
	}
	if len(fields) == 0 {
		return nil
	}
	l.events[item][i] = e
	t.addFor(item, port.LedgerChangeEventCorrected, port.ChangeDetail{Fields: fields}, ref(port.RecordKindEvent, string(id)))
	return nil
}

func (t *txn) correctDecision(id ids.DecisionID, fix port.DecisionFix) error {
	l := t.l
	i := l.findDecision(id)
	if i < 0 {
		return notFound(port.RecordKindDecision, string(id))
	}
	d := l.decisions[i]
	var fields []string
	text := func(name string, fixed *string, current *string) {
		if fixed != nil && *fixed != *current {
			*current = *fixed
			fields = append(fields, name)
		}
	}
	text("question", fix.Question, &d.Question)
	if fix.Options != nil && !slices.Equal(fix.Options, d.Options) {
		d.Options = slices.Clone(fix.Options)
		fields = append(fields, "options")
	}
	text("choice", fix.Choice, &d.Choice)
	text("rationale", fix.Rationale, &d.Rationale)
	text("undo", fix.Undo, &d.Undo)
	if b := fix.Basis; b != nil {
		if (b.Grant == "") == (b.Pending == "") {
			return form("a basis is a grant or a pending item")
		}
		if b.Pending != "" && l.findPending(b.Pending) < 0 {
			return missing(port.TargetRoleBasis, port.RecordKindPending, string(b.Pending))
		}
		if !reflect.DeepEqual(d.Basis, b) {
			d.Basis = b
			fields = append(fields, "basis")
		}
	}
	if len(fields) == 0 {
		return nil
	}
	l.decisions[i] = d
	if d.Item != "" {
		t.touched[d.Item] = true
	}
	t.add(d.Project, d.Item, port.LedgerChangeDecisionCorrected, port.ChangeDetail{Fields: fields}, ref(port.RecordKindDecision, string(id)))
	return nil
}

func (t *txn) deleteEvent(w port.DeleteEvent) error {
	l := t.l
	item, i, ok := l.findEvent(w.Event)
	switch {
	case !ok:
		return notFound(port.RecordKindEvent, string(w.Event))
	case blank(w.By.Reason):
		return form("deleting an event needs a reason")
	case l.events[item][i].Deleted:
		return nil
	}
	e := l.events[item][i]
	switch {
	case e.Kind == port.EventCreated:
		return &port.DeleteRefusedError{Refusal: port.DeleteRefusalCreation}
	case e.Kind == port.EventStarted && l.items[item].Kind == port.ItemKindUnit:
		return &port.DeleteRefusedError{Refusal: port.DeleteRefusalUnitStart}
	case e.Kind == port.EventLanded:
		return &port.DeleteRefusedError{Refusal: port.DeleteRefusalLanding}
	}
	e.Deleted = true
	l.events[item][i] = e
	t.events = append(t.events, port.EventRef{Item: item, Event: e.ID})
	t.addFor(item, port.LedgerChangeEventDeleted, port.ChangeDetail{EventKind: e.Kind}, ref(port.RecordKindEvent, string(e.ID)))
	return nil
}

// derive appends the changes that follow from comparing the derived values
// before and after the write: the constraints whose value changed, the holds
// whose counterpart ended and the tasks whose units all ended (design-ledger
// "一次写入").
func (t *txn) derive() error {
	b, a := t.before, t.l
	for _, c := range a.constraints {
		d := c.Dependency
		if c.RemovedSeq != 0 || a.ended(d.Waiting) {
			continue
		}
		after, _, err := a.value(d, math.MaxInt64)
		if err != nil {
			return err
		}
		var was port.ConstraintValue
		if b.findConstraint(d) >= 0 {
			if was, _, err = b.value(d, math.MaxInt64); err != nil {
				return err
			}
		}
		var kind port.LedgerChangeKind
		switch {
		case was == after, was == "" && after != port.ConstraintValueNeverMet:
			continue
		case after == port.ConstraintValueMet:
			kind = port.LedgerChangeConstraintMet
		case after == port.ConstraintValueNeverMet:
			kind = port.LedgerChangeConstraintNeverMet
		default:
			kind = port.LedgerChangeConstraintUnmet
		}
		detail := port.ChangeDetail{Constraint: &d}
		if was != "" {
			detail.CausedBy = t.causeOf(d.Counterpart)
		}
		t.add(a.items[d.Waiting].Project, d.Waiting, kind, detail, ref(port.RecordKindConstraint, constraintID(d)))
	}
	for _, h := range a.holds {
		if h.ReleasedAt != nil || h.Counterpart == "" || !a.ended(h.Counterpart) || b.ended(h.Counterpart) {
			continue
		}
		last, _ := lastStatus(a.live(h.Counterpart))
		t.add(a.items[h.Item].Project, h.Item, port.LedgerChangeHoldItemEnded,
			port.ChangeDetail{Hold: h.ID, CounterpartStatus: statusAfter(last.Kind)}, ref(port.RecordKindHold, string(h.ID)))
	}
	for _, id := range slices.Sorted(maps.Keys(a.items)) {
		if a.items[id].Kind == port.ItemKindTask && !a.ended(id) && a.unitsEnded(id) && !b.unitsEnded(id) {
			t.add(a.items[id].Project, id, port.LedgerChangeUnitsEnded, port.ChangeDetail{})
		}
	}
	return nil
}

// unitsEnded reports whether task id has units, all ended, whether or not
// the task itself has ended.
func (l *Ledger) unitsEnded(id ids.ItemID) bool {
	units := 0
	for u, rec := range l.items {
		if rec.Kind == port.ItemKindUnit && rec.Parent == id {
			if !l.ended(u) {
				return false
			}
			units++
		}
	}
	return units > 0
}

// causeOf returns the latest event of the write on counterpart or on an item
// above it, nil when there is none.
func (t *txn) causeOf(counterpart ids.ItemID) *port.EventRef {
	chain := []ids.ItemID{counterpart}
	for p := t.l.items[counterpart].Parent; p != ""; p = t.l.items[p].Parent {
		chain = append(chain, p)
	}
	for i := len(t.events) - 1; i >= 0; i-- {
		if slices.Contains(chain, t.events[i].Item) {
			e := t.events[i]
			return &e
		}
	}
	return nil
}
