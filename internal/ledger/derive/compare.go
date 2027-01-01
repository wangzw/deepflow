package derive

import (
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Compare returns the changes w appends, given the Books before and after it,
// after as Apply gives it. Number, At and By are left zero; nil is returned
// when w.Duplicate is set.
//
// The changes come in this order. First each row's own change, in the order of
// the fields of w and of the rows within a field; an item-updated, one per
// existing item whose attributes change, comes at the first row that
// concerns the item. Then the constraint changes, by waiting item, kind,
// counterpart, until and blocks; then hold-item-ended, by hold; last
// units-ended, by task. Detail.Fields names, in this order, the fields title,
// scope, done-criteria, priority, urgent, theme, introduced-by and
// dependencies of an item, reason, cause and issue-texts of an event, and
// question, options, choice, rationale, undo and basis of a decision.
//
// It returns an error wrapping ErrIncomplete when a Book lacks a record the
// comparison needs; among them are the records of the items of the events,
// holds and submissions that the rows of w name. It also returns the errors
// of Value.
func Compare(before, after *model.Book, w model.Writes) ([]ledger.Change, error) {
	if w.Duplicate != (ledger.RecordRef{}) {
		return nil, nil
	}
	c := newComparer(before, after, w)
	c.own()
	for _, r := range c.affectedConstraints() {
		c.constraintChange(r)
	}
	for _, h := range c.affectedHolds() {
		c.holdChange(h)
	}
	for _, task := range c.affectedTasks() {
		c.unitsChange(task)
	}
	if c.err != nil {
		return nil, c.err
	}
	return c.changes, nil
}

func (c *comparer) own() {
	w := c.w
	for _, u := range w.ItemUpdates {
		c.itemUpdated(u.New.ID)
	}
	for _, e := range w.Events {
		c.add(e.Item, ledger.ChangeEvent, eventRecords(e), ledger.ChangeDetail{EventKind: e.Kind})
	}
	for _, d := range w.Deletions {
		if e, ok := c.event(d.Event); ok {
			c.add(e.Item, ledger.ChangeEventDeleted, eventRecords(e), ledger.ChangeDetail{EventKind: e.Kind})
		}
	}
	for _, s := range w.Sizes {
		if e, ok := c.event(s.Event); ok {
			c.add(e.Item, ledger.ChangeEventSized, refs(ledger.RecordKindEvent, e.ID), ledger.ChangeDetail{})
		}
	}
	for _, r := range w.Constraints {
		c.constraintRow(r.Key, ledger.ChangeWaitStarted)
	}
	for _, r := range w.ConstraintReasons {
		c.constraintRow(r.Key, ledger.ChangeWaitStarted)
	}
	for _, r := range w.ConstraintRemovals {
		c.constraintRow(r.Key, ledger.ChangeWaitCancelled)
	}
	for _, h := range w.Holds {
		c.add(h.Item, ledger.ChangeHoldPlaced, refs(ledger.RecordKindHold, h.ID), ledger.ChangeDetail{HoldReason: h.Reason})
	}
	for _, u := range w.HoldUpdates {
		old, now := find(c, c.before.Holds, ledger.RecordKindHold, u.Hold), find(c, c.after.Holds, ledger.RecordKindHold, u.Hold)
		c.add(old.Item, ledger.ChangeHoldUpdated, refs(ledger.RecordKindHold, u.Hold), ledger.ChangeDetail{
			HoldReason: old.Reason, AwaitingBefore: &old.Awaiting, AwaitingAfter: &now.Awaiting,
		})
	}
	for _, r := range w.HoldReleases {
		h := find(c, c.before.Holds, ledger.RecordKindHold, r.Hold)
		c.add(h.Item, ledger.ChangeHoldReleased, refs(ledger.RecordKindHold, r.Hold), ledger.ChangeDetail{HoldReason: h.Reason})
	}
	for _, r := range w.Repoints {
		old := find(c, c.before.Submissions, ledger.RecordKindSubmission, r.Submission)
		now := find(c, c.after.Submissions, ledger.RecordKindSubmission, r.Submission)
		c.add(old.Unit, ledger.ChangeSubmissionUpdated, refs(ledger.RecordKindSubmission, r.Submission), ledger.ChangeDetail{
			PlanVersionBefore: old.PlanVersion, PlanVersionAfter: now.PlanVersion, Reason: r.Reason,
		})
	}
	for _, d := range w.Decisions {
		c.addIn(d.Project, d.Item, ledger.ChangeDecisionRecorded, refs(ledger.RecordKindDecision, d.ID),
			ledger.ChangeDetail{Source: d.Source})
	}
	for _, r := range w.Corrections {
		c.correction(r)
	}
	for _, p := range w.Pendings {
		c.addIn(p.Subject.Project, p.Subject.Item, ledger.ChangePendingRaised, refs(ledger.RecordKindPending, p.ID),
			ledger.ChangeDetail{})
	}
	for _, n := range w.PendingNotes {
		c.pendingRow(n.Pending, ledger.ChangePendingNoted)
	}
	for _, a := range w.PendingAnswers {
		c.pendingRow(a.Pending, ledger.ChangePendingAnswered)
	}
	for _, r := range w.PendingWithdrawals {
		c.pendingRow(r.Pending, ledger.ChangePendingWithdrawn)
	}
}

// itemUpdated adds the item-updated of an item w does not create, once, when
// its attributes change.
func (c *comparer) itemUpdated(id ids.ItemID) {
	if c.created[id] || c.updated[id] {
		return
	}
	c.updated[id] = true
	old, err := Attributes(c.before, id)
	c.fail(err)
	now, err := Attributes(c.after, id)
	c.fail(err)
	if fields := attributeFields(old, now); len(fields) > 0 {
		c.add(id, ledger.ChangeItemUpdated, nil, ledger.ChangeDetail{Fields: fields, ItemBefore: &old, ItemAfter: &now})
	}
}

// constraintRow adds the change of a row that writes the constraint with key
// k: an item-updated for a dependency, wait for a wait.
func (c *comparer) constraintRow(k ledger.ConstraintKey, wait ledger.ChangeKind) {
	if k.Kind != ledger.ConstraintWait {
		c.itemUpdated(k.Waiting)
		return
	}
	c.add(k.Waiting, wait, nil, ledger.ChangeDetail{Counterpart: k.Counterpart})
}

func (c *comparer) correction(r model.CorrectionWrite) {
	if r.Event != "" {
		if e, ok := c.event(r.Event); ok {
			c.add(e.Item, ledger.ChangeEventCorrected, refs(ledger.RecordKindEvent, e.ID),
				ledger.ChangeDetail{Fields: eventFields(r.Record.Event)})
		}
		return
	}
	d := find(c, c.before.Decisions, ledger.RecordKindDecision, r.Decision)
	c.addIn(d.Project, d.Item, ledger.ChangeDecisionCorrected, refs(ledger.RecordKindDecision, r.Decision),
		ledger.ChangeDetail{Fields: decisionFields(r.Record.Decision)})
}

func (c *comparer) pendingRow(id ids.PendingID, kind ledger.ChangeKind) {
	s := find(c, c.before.Pendings, ledger.RecordKindPending, id).Subject
	c.addIn(s.Project, s.Item, kind, refs(ledger.RecordKindPending, id), ledger.ChangeDetail{})
}

// constraintChange adds the change of an affected constraint, if any. Both
// values are derived whatever the waiting item's status, so that a Book
// lacking a record fails whatever the values are.
func (c *comparer) constraintChange(r ledger.ConstraintRecord) {
	waiting := c.status(c.after, r.Key.Waiting)
	now, err := Value(c.after, r)
	c.fail(err)
	var old ledger.ConstraintValue
	prev, err := applier{b: c.before}.constraint(r.Key)
	existed := err == nil
	if existed {
		old, err = Value(c.before, *prev)
		c.fail(err)
	}
	if waiting.Ended() || now == old || !existed && now != ledger.NeverMet {
		return
	}
	kind := map[ledger.ConstraintValue]ledger.ChangeKind{
		ledger.Met: ledger.ChangeConstraintMet, ledger.NotMet: ledger.ChangeConstraintUnmet,
		ledger.NeverMet: ledger.ChangeConstraintNeverMet,
	}[now]
	key := r.Key
	d := ledger.ChangeDetail{Constraint: &key}
	if existed {
		d.CausedBy = c.causedBy(key.Counterpart)
	}
	c.add(key.Waiting, kind, nil, d)
}

// causedBy returns the last event w adds or deletes on the counterpart, or
// else, for a work item, on its unit; nil when there is none.
func (c *comparer) causedBy(counterpart ids.ItemID) *ledger.EventRef {
	e, ok := c.last[counterpart]
	if rec := c.after.Items[counterpart]; !ok && rec.Kind == ledger.ItemWorkItem {
		e, ok = c.last[rec.Parent]
	}
	if !ok {
		return nil
	}
	return &ledger.EventRef{Item: e.Item, Event: e.ID}
}

func (c *comparer) holdChange(h ledger.HoldRecord) {
	p := c.project(h.Item)
	old, now := c.statusBefore(h.Counterpart), c.status(c.after, h.Counterpart)
	if !old.Ended() && now.Ended() {
		c.addIn(p, h.Item, ledger.ChangeHoldItemEnded, refs(ledger.RecordKindHold, h.ID),
			ledger.ChangeDetail{Hold: h.ID, CounterpartStatus: now})
	}
}

func (c *comparer) unitsChange(task ids.ItemID) {
	status := c.status(c.after, task)
	old, err := unitsEnded(c.before, unitsOf(c.before, task))
	c.fail(err)
	now, err := unitsEnded(c.after, unitsOf(c.after, task))
	c.fail(err)
	if !status.Ended() && !old && now {
		c.add(task, ledger.ChangeUnitsEnded, nil, ledger.ChangeDetail{})
	}
}

// add adds a change under the item and the item's project.
func (c *comparer) add(item ids.ItemID, kind ledger.ChangeKind, records []ledger.RecordRef, d ledger.ChangeDetail) {
	c.addIn(c.project(item), item, kind, records, d)
}

func (c *comparer) addIn(
	p ids.ProjectID, item ids.ItemID, kind ledger.ChangeKind, records []ledger.RecordRef, d ledger.ChangeDetail,
) {
	c.changes = append(c.changes, ledger.Change{Project: p, Item: item, Kind: kind, Records: records, Detail: d})
}

func (c *comparer) project(item ids.ItemID) ids.ProjectID {
	rec, err := record(c.after, item)
	c.fail(err)
	return rec.Project
}

// find returns m[id], failing with an error wrapping ErrIncomplete when m
// lacks it.
func find[K ~string, V any](c *comparer, m map[K]V, kind ledger.RecordKind, id K) V {
	v, ok := m[id]
	if !ok {
		c.fail(missing(kind, string(id)))
	}
	return v
}

// eventRecords returns the event and the submission and approval its payload
// names.
func eventRecords(e ledger.EventRecord) []ledger.RecordRef {
	out := refs(ledger.RecordKindEvent, e.ID)
	switch p := e.Payload.(type) {
	case ledger.Submitted:
		out = append(out, refs(ledger.RecordKindSubmission, p.Submission)...)
	case ledger.Returned:
		out = append(out, refs(ledger.RecordKindSubmission, p.Submission)...)
	case ledger.Approved:
		out = append(out, ledger.RecordRef{Kind: ledger.RecordKindSubmission, ID: string(p.Submission)},
			ledger.RecordRef{Kind: ledger.RecordKindApproval, ID: string(p.Approval)})
	}
	return out
}

func refs[K ~string](kind ledger.RecordKind, id K) []ledger.RecordRef {
	return []ledger.RecordRef{{Kind: kind, ID: string(id)}}
}

type field struct {
	name    string
	changed bool
}

func names(fields ...field) []string {
	var out []string
	for _, f := range fields {
		if f.changed {
			out = append(out, f.name)
		}
	}
	return out
}

func attributeFields(x, y ledger.ItemAttributes) []string {
	return names(
		field{"title", x.Title != y.Title}, field{"scope", x.Scope != y.Scope},
		field{"done-criteria", x.DoneCriteria != y.DoneCriteria}, field{"priority", x.Priority != y.Priority},
		field{"urgent", x.Urgent != y.Urgent}, field{"theme", x.Theme != y.Theme},
		field{"introduced-by", !sameIntroducedBy(x.IntroducedBy, y.IntroducedBy)},
		field{"dependencies", !slices.Equal(x.Dependencies, y.Dependencies)},
	)
}

func sameIntroducedBy(x, y *ledger.IntroducedBy) bool {
	if x == nil || y == nil {
		return x == y
	}
	return x.Unknown == y.Unknown && slices.Equal(x.Units, y.Units)
}

// eventFields names the members of a correction's replaced values that are
// set.
func eventFields(f *ledger.EventFix) []string {
	if f == nil {
		return nil
	}
	return names(field{"reason", f.Reason != nil}, field{"cause", f.Cause != nil}, field{"issue-texts", f.IssueTexts != nil})
}

func decisionFields(f *ledger.DecisionFix) []string {
	if f == nil {
		return nil
	}
	return names(
		field{"question", f.Question != nil}, field{"options", f.Options != nil}, field{"choice", f.Choice != nil},
		field{"rationale", f.Rationale != nil}, field{"undo", f.Undo != nil}, field{"basis", f.Basis != nil},
	)
}
