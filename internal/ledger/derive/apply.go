package derive

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Apply returns a new Book: b with every row of w applied as the tables store
// it. Neither b nor w is modified, and the result shares no slice, map or
// pointer with them. With w.Duplicate set it returns a copy of b.
//
// An update replaces only an item's title, scope, done criteria, priority,
// urgency, theme and introducing units. A deletion marks CauseDeleted on the
// events it causes; a new event, and an event whose cause a correction
// replaces, gets CauseDeleted from its cause's event when the Book holds it.
// A non-nil zero Cause or Basis in a fix clears it; non-nil Options, even
// empty, replace the options.
//
// A row that updates a record b does not hold returns an error wrapping
// ErrIncomplete. A second deletion or size of an event, a size for an event
// that is not a landing, a second unremoved constraint with one key, a
// correction naming neither or both of an event and a decision, and issue
// texts for issues the event does not have return other errors.
func Apply(b *model.Book, w model.Writes) (*model.Book, error) {
	a := applier{b: cloneBook(b)}
	if w.Duplicate != (ledger.RecordRef{}) {
		return a.b, nil
	}
	for _, step := range []func(model.Writes) error{
		a.items, a.events, a.constraints, a.holds, a.plans, a.decisions, a.pendings,
	} {
		if err := step(w); err != nil {
			return nil, err
		}
	}
	return a.b, nil
}

type applier struct{ b *model.Book }

func (a applier) items(w model.Writes) error {
	for _, r := range w.Items {
		put(&a.b.Items, r.ID, cloneItem(r))
	}
	for _, u := range w.ItemUpdates {
		rec, err := record(a.b, u.New.ID)
		if err != nil {
			return err
		}
		rec.Title = u.New.Title
		if t := u.New.Task; t != nil && rec.Task != nil {
			rec.Task.Scope, rec.Task.DoneCriteria = t.Scope, t.DoneCriteria
		}
		if n := u.New.Unit; n != nil && rec.Unit != nil {
			rec.Unit.Priority, rec.Unit.Urgent, rec.Unit.Theme = n.Priority, n.Urgent, n.Theme
			rec.Unit.IntroducedBy = cloneIntroducedBy(n.IntroducedBy)
		}
		a.b.Items[rec.ID] = rec
	}
	return nil
}

func (a applier) events(w model.Writes) error {
	added := map[ids.ItemID]bool{}
	for _, e := range w.Events {
		e = cloneEvent(e)
		e.CauseDeleted = a.causeDeleted(e.By.Cause)
		put(&a.b.Events, e.Item, append(a.b.Events[e.Item], e))
		added[e.Item] = true
	}
	for item := range added {
		slices.SortStableFunc(a.b.Events[item], bySeq)
	}
	for _, d := range w.Deletions {
		e, err := a.event(d.Event)
		if err != nil {
			return err
		}
		if e.Deleted != nil {
			return fmt.Errorf("derive: event %q is deleted twice", d.Event)
		}
		e.Deleted = clonePtr(&d.Deletion)
		for _, events := range a.b.Events {
			for i := range events {
				if c := events[i].By.Cause; c.Kind == ledger.CauseKindEvent && c.Event == d.Event {
					events[i].CauseDeleted = true
				}
			}
		}
	}
	for _, s := range w.Sizes {
		e, err := a.event(s.Event)
		if err != nil {
			return err
		}
		landed, ok := e.Payload.(ledger.Landed)
		if !ok || landed.Size != nil {
			return fmt.Errorf("derive: event %q of kind %s cannot take a size", e.ID, e.Kind)
		}
		landed.Size = clonePtr(&s.New)
		e.Payload = landed
	}
	return nil
}

func (a applier) constraints(w model.Writes) error {
	for _, c := range w.Constraints {
		if _, err := a.constraint(c.Key); err == nil {
			return fmt.Errorf("derive: constraint %q is registered twice", keyName(c.Key))
		}
		a.b.Constraints = append(a.b.Constraints, cloneConstraint(c))
	}
	for _, r := range w.ConstraintReasons {
		c, err := a.constraint(r.Key)
		if err != nil {
			return err
		}
		c.Reason = r.New
	}
	for _, r := range w.ConstraintRemovals {
		c, err := a.constraint(r.Key)
		if err != nil {
			return err
		}
		c.Removed = clonePtr(&r.Removal)
	}
	return nil
}

func (a applier) holds(w model.Writes) error {
	for _, h := range w.Holds {
		put(&a.b.Holds, h.ID, cloneHold(h))
	}
	for _, u := range w.HoldUpdates {
		if err := update(a.b.Holds, ledger.RecordKindHold, u.Hold, func(h *ledger.HoldRecord) {
			h.Awaiting = u.New
		}); err != nil {
			return err
		}
	}
	for _, r := range w.HoldReleases {
		if err := update(a.b.Holds, ledger.RecordKindHold, r.Hold, func(h *ledger.HoldRecord) {
			h.Released = clonePtr(&r.Removal)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (a applier) plans(w model.Writes) error {
	for _, v := range w.PlanVersions {
		put(&a.b.PlanVersions, v.Item, append(a.b.PlanVersions[v.Item], clonePlanVersion(v)))
	}
	for _, s := range w.Submissions {
		put(&a.b.Submissions, s.ID, cloneSubmission(s))
	}
	for _, r := range w.Repoints {
		if err := update(a.b.Submissions, ledger.RecordKindSubmission, r.Submission, func(s *ledger.SubmissionRecord) {
			s.PlanVersion = r.New
		}); err != nil {
			return err
		}
	}
	return nil
}

func (a applier) decisions(w model.Writes) error {
	for _, d := range w.Decisions {
		put(&a.b.Decisions, d.ID, cloneDecision(d))
	}
	for _, c := range w.Corrections {
		if err := a.correct(c); err != nil {
			return err
		}
	}
	return nil
}

func (a applier) correct(c model.CorrectionWrite) error {
	rec := cloneCorrection(c.Record)
	switch {
	case c.Event != "" && c.Decision == "":
		e, err := a.event(c.Event)
		if err != nil {
			return err
		}
		e.Corrections = append(e.Corrections, rec)
		return a.fixEvent(e, c.NewEvent)
	case c.Decision != "" && c.Event == "":
		return update(a.b.Decisions, ledger.RecordKindDecision, c.Decision, func(d *ledger.DecisionRecord) {
			d.Corrections = append(d.Corrections, rec)
			fixDecision(d, c.NewDecision)
		})
	}
	return errors.New("derive: a correction names neither or both of an event and a decision")
}

func (a applier) fixEvent(e *ledger.EventRecord, fix *ledger.EventFix) error {
	if fix == nil {
		return nil
	}
	set(&e.By.Reason, fix.Reason)
	if fix.Cause != nil {
		e.By.Cause = *fix.Cause
		e.CauseDeleted = a.causeDeleted(e.By.Cause)
	}
	if len(fix.IssueTexts) == 0 {
		return nil
	}
	returned, ok := e.Payload.(ledger.Returned)
	if !ok {
		return fmt.Errorf("derive: event %q of kind %s has no review issues", e.ID, e.Kind)
	}
	for _, id := range slices.Sorted(maps.Keys(fix.IssueTexts)) {
		i := slices.IndexFunc(returned.Issues, func(x ledger.ReviewIssue) bool { return x.ID == id })
		if i < 0 {
			return fmt.Errorf("derive: event %q has no review issue %q", e.ID, id)
		}
		returned.Issues[i].Text = fix.IssueTexts[id]
	}
	e.Payload = returned
	return nil
}

func fixDecision(d *ledger.DecisionRecord, fix *ledger.DecisionFix) {
	if fix == nil {
		return
	}
	set(&d.Question, fix.Question)
	set(&d.Choice, fix.Choice)
	set(&d.Rationale, fix.Rationale)
	set(&d.Undo, fix.Undo)
	if fix.Options != nil {
		d.Options = slices.Clone(fix.Options)
	}
	if fix.Basis != nil {
		d.Basis = nil
		if *fix.Basis != (ledger.Basis{}) {
			d.Basis = clonePtr(fix.Basis)
		}
	}
}

func (a applier) pendings(w model.Writes) error {
	for _, p := range w.Pendings {
		put(&a.b.Pendings, p.ID, clonePending(p))
	}
	for _, n := range w.PendingNotes {
		if err := update(a.b.Pendings, ledger.RecordKindPending, n.Pending, func(p *ledger.PendingRecord) {
			p.Notes = append(p.Notes, n.Note)
		}); err != nil {
			return err
		}
	}
	for _, an := range w.PendingAnswers {
		if err := update(a.b.Pendings, ledger.RecordKindPending, an.Pending, func(p *ledger.PendingRecord) {
			p.Answer = clonePtr(&an.Answer)
		}); err != nil {
			return err
		}
	}
	for _, wd := range w.PendingWithdrawals {
		if err := update(a.b.Pendings, ledger.RecordKindPending, wd.Pending, func(p *ledger.PendingRecord) {
			p.Withdrawn = clonePtr(&wd.Removal)
		}); err != nil {
			return err
		}
	}
	return nil
}

// event returns the event in place, valid until the next append to its item.
func (a applier) event(id ids.EventID) (*ledger.EventRecord, error) {
	item, i, err := findEvent(a.b, id)
	if err != nil {
		return nil, err
	}
	return &a.b.Events[item][i], nil
}

// constraint returns the unremoved constraint with key k in place.
func (a applier) constraint(k ledger.ConstraintKey) (*ledger.ConstraintRecord, error) {
	for i := range a.b.Constraints {
		if c := &a.b.Constraints[i]; c.Key == k && c.Removed == nil {
			return c, nil
		}
	}
	return nil, missing(ledger.RecordKindConstraint, keyName(k))
}

func (a applier) causeDeleted(c ledger.Cause) bool {
	if c.Kind != ledger.CauseKindEvent {
		return false
	}
	item, i, err := findEvent(a.b, c.Event)
	return err == nil && a.b.Events[item][i].Deleted != nil
}

func findEvent(b *model.Book, id ids.EventID) (ids.ItemID, int, error) {
	for item, events := range b.Events {
		for i := range events {
			if events[i].ID == id {
				return item, i, nil
			}
		}
	}
	return "", 0, missing(ledger.RecordKindEvent, string(id))
}

func keyName(k ledger.ConstraintKey) string {
	if k.Kind == ledger.ConstraintWait {
		return fmt.Sprintf("%s/%s", k.Waiting, k.Counterpart)
	}
	return fmt.Sprintf("%s/%s/%s/%s", k.Waiting, k.Counterpart, k.Until, k.Blocks)
}

func put[K comparable, V any](m *map[K]V, k K, v V) {
	if *m == nil {
		*m = map[K]V{}
	}
	(*m)[k] = v
}

func update[K ~string, V any](m map[K]V, kind ledger.RecordKind, id K, f func(*V)) error {
	v, ok := m[id]
	if !ok {
		return missing(kind, string(id))
	}
	f(&v)
	m[id] = v
	return nil
}

func set[T any](dst, src *T) {
	if src != nil {
		*dst = *src
	}
}

func cloneBook(b *model.Book) *model.Book {
	return &model.Book{
		Items:        cloneMap(b.Items, cloneItem),
		Events:       cloneMap(b.Events, cloneEach(cloneEvent)),
		Constraints:  cloneEach(cloneConstraint)(b.Constraints),
		Holds:        cloneMap(b.Holds, cloneHold),
		PlanVersions: cloneMap(b.PlanVersions, cloneEach(clonePlanVersion)),
		Submissions:  cloneMap(b.Submissions, cloneSubmission),
		Decisions:    cloneMap(b.Decisions, cloneDecision),
		Pendings:     cloneMap(b.Pendings, clonePending),
		Projects:     maps.Clone(b.Projects),
	}
}

func cloneMap[K comparable, V any](m map[K]V, f func(V) V) map[K]V {
	if m == nil {
		return nil
	}
	c := make(map[K]V, len(m))
	for k, v := range m {
		c[k] = f(v)
	}
	return c
}

func cloneEach[E any](f func(E) E) func([]E) []E {
	return func(s []E) []E {
		if s == nil {
			return nil
		}
		c := make([]E, len(s))
		for i, e := range s {
			c[i] = f(e)
		}
		return c
	}
}

func clonePtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	c := *p
	return &c
}

func cloneItem(r ledger.ItemRecord) ledger.ItemRecord {
	r.Task, r.WorkItem = clonePtr(r.Task), clonePtr(r.WorkItem)
	if r.Unit = clonePtr(r.Unit); r.Unit != nil {
		r.Unit.IntroducedBy = cloneIntroducedBy(r.Unit.IntroducedBy)
	}
	return r
}

func cloneIntroducedBy(p *ledger.IntroducedBy) *ledger.IntroducedBy {
	if p = clonePtr(p); p != nil {
		p.Units = slices.Clone(p.Units)
	}
	return p
}

func cloneEvent(e ledger.EventRecord) ledger.EventRecord {
	switch p := e.Payload.(type) {
	case ledger.Returned:
		p.Issues = slices.Clone(p.Issues)
		e.Payload = p
	case ledger.Landed:
		p.Size = clonePtr(p.Size)
		e.Payload = p
	}
	e.Deleted = clonePtr(e.Deleted)
	e.Corrections = cloneEach(cloneCorrection)(e.Corrections)
	return e
}

func cloneCorrection(c ledger.CorrectionRecord) ledger.CorrectionRecord {
	if c.Event = clonePtr(c.Event); c.Event != nil {
		f := c.Event
		f.Reason, f.Cause, f.IssueTexts = clonePtr(f.Reason), clonePtr(f.Cause), maps.Clone(f.IssueTexts)
	}
	if c.Decision = clonePtr(c.Decision); c.Decision != nil {
		f := c.Decision
		f.Question, f.Choice, f.Rationale = clonePtr(f.Question), clonePtr(f.Choice), clonePtr(f.Rationale)
		f.Undo, f.Basis, f.Options = clonePtr(f.Undo), clonePtr(f.Basis), slices.Clone(f.Options)
	}
	return c
}

func cloneConstraint(c ledger.ConstraintRecord) ledger.ConstraintRecord {
	c.Removed = clonePtr(c.Removed)
	return c
}

func cloneHold(h ledger.HoldRecord) ledger.HoldRecord {
	h.Released = clonePtr(h.Released)
	return h
}

func clonePlanVersion(v ledger.PlanVersionRecord) ledger.PlanVersionRecord {
	v.Credentials = slices.Clone(v.Credentials)
	return v
}

func cloneSubmission(s ledger.SubmissionRecord) ledger.SubmissionRecord {
	s.Commits, s.Evidence, s.Report = clonePtr(s.Commits), clonePtr(s.Evidence), clonePtr(s.Report)
	s.Export, s.Size = clonePtr(s.Export), clonePtr(s.Size)
	return s
}

func cloneDecision(d ledger.DecisionRecord) ledger.DecisionRecord {
	d.Options, d.RejectedIssues, d.Basis = slices.Clone(d.Options), slices.Clone(d.RejectedIssues), clonePtr(d.Basis)
	d.Corrections = cloneEach(cloneCorrection)(d.Corrections)
	return d
}

func clonePending(p ledger.PendingRecord) ledger.PendingRecord {
	p.Options, p.Notes = slices.Clone(p.Options), slices.Clone(p.Notes)
	p.Answer, p.Withdrawn = clonePtr(p.Answer), clonePtr(p.Withdrawn)
	return p
}
