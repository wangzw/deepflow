package ledgermodel

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var _ modelcheck.LedgerModel = (*Ledger)(nil)

// Seed replaces the records of l with events that give the ledger values of
// the units and tasks of s. Items that values name but s lacks (the units of
// a task, the counterparts of a constraint, the open work items of a unit)
// are added with the events their values need. The events are then derived
// again and compared with the status, its time, the plan versions, the
// current version, the issue, the train state, the valid submission and
// approval, the open review issues, the values of dependencies and waits,
// the open work items, and for a task also the units, the no-more-units
// declaration and the number of verifications; a difference makes Seed
// fail. The other values (StartableAt, Returns, the content of
// Verifications, ArrangedAt, the registrations of Submissions) are not
// compared: they are computed from the events, which Seed writes from s.
// Seed adds the valid submission when s does not list it. When there are
// open review issues and s lists no return, Seed adds a return of the last
// submission; if there is no submission at that point, Seed fails. The
// pending items about the project itself in s.ProjectView are stored as they
// are; one about an item or another project makes Seed fail. l is unchanged
// on failure.
func (l *Ledger) Seed(s *core.Snapshot) error {
	d := &seeder{l: New(), s: s, events: map[ids.EventID]bool{}}
	if err := d.run(); err != nil {
		return err
	}
	*l = *d.l
	return nil
}

// Clone returns a copy of l that copies on write: the records are immutable
// values that l and the copy share.
func (l *Ledger) Clone() modelcheck.LedgerModel { return l.fork() }

// Fill sets the ledger values of every unit and task l holds in s, adding a
// view for one s lacks, the tasks of every report s holds, and the pending
// items about s's project itself, answered and withdrawn ones included.
func (l *Ledger) Fill(s *core.Snapshot) error {
	if s.Units == nil {
		s.Units = map[ids.ItemID]*core.UnitView{}
	}
	if s.Tasks == nil {
		s.Tasks = map[ids.ItemID]*core.TaskView{}
	}
	byReport := map[ids.ReportID][]ids.ItemID{}
	for _, id := range slices.Sorted(maps.Keys(l.items)) {
		switch rec := l.items[id]; rec.Kind {
		case port.ItemKindUnit:
			v, err := l.unitValues(id)
			if err != nil {
				return err
			}
			if s.Units[id] == nil {
				s.Units[id] = &core.UnitView{}
			}
			s.Units[id].Ledger = v
		case port.ItemKindTask:
			v, err := l.taskValues(id)
			if err != nil {
				return err
			}
			if s.Tasks[id] == nil {
				s.Tasks[id] = &core.TaskView{}
			}
			s.Tasks[id].Ledger = v
			if rec.Origin.Report != "" {
				byReport[rec.Origin.Report] = append(byReport[rec.Origin.Report], id)
			}
		}
	}
	for id, r := range s.Reports {
		r.Tasks = byReport[id]
	}
	s.ProjectView.Pendings = l.projectPendings(s.Project)
	return nil
}

// seeder builds the records of a ledger from the values of a snapshot.
type seeder struct {
	l      *Ledger
	s      *core.Snapshot
	events map[ids.EventID]bool
}

func refuse(id ids.ItemID, format string, args ...any) error {
	return fmt.Errorf("ledgermodel: cannot seed %s: %s", id, fmt.Sprintf(format, args...))
}

func (d *seeder) run() error {
	units, tasks := slices.Sorted(maps.Keys(d.s.Units)), slices.Sorted(maps.Keys(d.s.Tasks))
	for _, id := range tasks {
		v := d.s.Tasks[id].Ledger
		if v.ID != id {
			return refuse(id, "its view holds the values of %q", v.ID)
		}
		d.add(item{
			ID: id, Kind: port.ItemKindTask, Project: v.Project, Title: v.Title, Origin: v.Origin, Scope: v.Scope,
			DoneCriteria: v.DoneCriteria, TargetBranch: v.TargetBranch, Interfaces: v.Interfaces,
		}, v.StatusSince)
	}
	for _, id := range units {
		v := d.s.Units[id].Ledger
		switch {
		case v.ID != id:
			return refuse(id, "its view holds the values of %q", v.ID)
		case d.l.items[id].Kind != "":
			return refuse(id, "it is also a task")
		}
		d.add(item{
			ID: id, Kind: port.ItemKindUnit, Project: v.Project, Parent: v.Task, Title: v.Title, Priority: v.Priority,
			Urgent: v.Urgent, Theme: v.Theme, Fix: v.Fix, IntroducedBy: v.IntroducedBy,
		}, v.StatusSince)
	}
	for _, id := range tasks {
		for _, u := range d.s.Tasks[id].Ledger.Units {
			if _, ok := d.l.items[u.ID]; !ok {
				d.add(item{ID: u.ID, Kind: port.ItemKindUnit, Project: u.Project, Parent: id}, time.Time{})
			}
		}
	}
	for _, id := range units {
		for _, w := range d.s.Units[id].Ledger.OpenWorkItems {
			if _, ok := d.l.items[w]; !ok {
				d.add(item{ID: w, Kind: port.ItemKindWorkItem, Project: d.l.items[id].Project, Parent: id}, time.Time{})
			}
		}
	}
	for _, id := range tasks {
		if err := d.task(d.s.Tasks[id].Ledger); err != nil {
			return err
		}
	}
	for _, id := range units {
		if err := d.unit(d.s.Units[id].Ledger); err != nil {
			return err
		}
	}
	for _, id := range units {
		if err := d.constraints(d.s.Units[id].Ledger); err != nil {
			return err
		}
	}
	for _, p := range d.s.ProjectView.Pendings {
		if p.Subject.Item != "" || p.Subject.Project != d.s.Project {
			return fmt.Errorf("ledgermodel: cannot seed pending item %s: it is not about project %s itself", p.ID, d.s.Project)
		}
		d.l.pendings = append(d.l.pendings, p)
	}
	return d.verify(units, tasks)
}

// add registers rec with its created event at at.
func (d *seeder) add(rec item, at time.Time) {
	d.l.items[rec.ID] = rec
	d.event(rec.ID, at, event{Kind: port.EventCreated})
}

// event appends e to item id, at time at, and returns its id.
func (d *seeder) event(id ids.ItemID, at time.Time, e event) ids.EventID {
	e.Seq, e.At = d.l.next(), at
	if e.ID == "" {
		e.ID = ids.EventID(uuid('e', e.Seq))
	}
	if e.Payload != nil {
		e.Kind = e.Payload.Kind()
	}
	d.events[e.ID] = true
	d.l.events[id] = append(d.l.events[id], e)
	return e.ID
}

func (d *seeder) happen(id ids.ItemID, at time.Time, kinds ...port.EventKind) {
	for _, k := range kinds {
		d.event(id, at, event{Payload: port.PayloadFor(k)})
	}
}

// statusKinds returns the events that give item kind the status st: those
// before the records of review and train (early) and those after (late).
func statusKinds(id ids.ItemID, kind port.ItemKind, st port.Status, reopened bool) (early, late []port.EventKind, err error) {
	if kind == port.ItemKindTask {
		if reopened {
			early = []port.EventKind{port.EventCompleted, port.EventReopened}
		}
		switch st {
		case port.StatusRegistered:
		case port.StatusCompleted:
			late = []port.EventKind{port.EventCompleted}
		case port.StatusCancelled:
			late = []port.EventKind{port.EventCancelled}
		default:
			return nil, nil, refuse(id, "a task cannot have the status %q", st)
		}
		return early, late, nil
	}
	switch st {
	case port.StatusRegistered:
	case port.StatusStarted:
		early = []port.EventKind{port.EventStarted}
	case port.StatusLanded:
		early, late = []port.EventKind{port.EventStarted}, []port.EventKind{port.EventLanded}
	case port.StatusCompleted:
		early, late = []port.EventKind{port.EventStarted}, []port.EventKind{port.EventCompleted}
	case port.StatusCancelled:
		late = []port.EventKind{port.EventCancelled}
	default:
		return nil, nil, refuse(id, "an item cannot have the status %q", st)
	}
	return early, late, nil
}

// plans records the plan versions of id and the activation of current.
func (d *seeder) plans(id ids.ItemID, versions []port.PlanVersion, current int, at time.Time) error {
	if current != 0 && !slices.ContainsFunc(versions, func(v port.PlanVersion) bool { return v.Version == current }) {
		return refuse(id, "its current plan version %d is not among its versions", current)
	}
	for _, v := range slices.SortedFunc(slices.Values(versions), func(a, b port.PlanVersion) int { return a.Version - b.Version }) {
		pv := v
		pv.State = ""
		d.l.versions[id] = append(d.l.versions[id], pv)
		d.event(id, v.RegisteredAt, event{Kind: port.EventPlanRegistered, Version: v.Version})
		if v.Version == current {
			d.event(id, at, event{Payload: port.PlanActivated{Version: v.Version}})
		}
		switch v.State {
		case port.PlanVersionStateFailed:
			d.event(id, at, event{Payload: port.PlanFailed{Version: v.Version}})
		case port.PlanVersionStateInvalidated:
			d.event(id, at, event{Payload: port.PlanInvalidated{Version: v.Version}})
		}
	}
	return nil
}

func (d *seeder) task(v port.TaskValues) error {
	early, late, err := statusKinds(v.ID, port.ItemKindTask, v.Status, v.Reopened)
	if err != nil {
		return err
	}
	d.happen(v.ID, v.StatusSince, early...)
	if v.Issue != nil {
		d.event(v.ID, v.StatusSince, event{Payload: port.IssueLinked{Issue: *v.Issue}})
	}
	if err = d.plans(v.ID, v.Versions, v.Current, v.StatusSince); err != nil {
		return err
	}
	for _, x := range v.Verifications {
		var p port.EventPayload = port.VerificationFailed{Grounds: x.Grounds}
		if x.Passed {
			p = port.VerificationPassed{Grounds: x.Grounds}
		}
		if d.events[x.Event] {
			return refuse(v.ID, "event %s is used twice", x.Event)
		}
		d.event(v.ID, x.At, event{ID: x.Event, Payload: p})
	}
	d.happen(v.ID, v.StatusSince, late...)
	for _, u := range v.Units {
		if d.s.Units[u.ID] != nil {
			continue
		}
		ue, ul, err := statusKinds(u.ID, port.ItemKindUnit, u.Status, false)
		if err != nil {
			return err
		}
		d.happen(u.ID, time.Time{}, slices.Concat(ue, ul)...)
	}
	if v.NoMoreUnits {
		d.happen(v.ID, v.StatusSince, port.EventNoMoreUnits)
	}
	return d.records(v.ID, v.Holds, v.Pendings)
}

func (d *seeder) unit(v port.UnitValues) error {
	early, late, err := statusKinds(v.ID, port.ItemKindUnit, v.Status, false)
	if err != nil {
		return err
	}
	at := v.StatusSince
	d.happen(v.ID, at, early...)
	if v.Issue != nil {
		d.event(v.ID, at, event{Payload: port.IssueLinked{Issue: *v.Issue}})
	}
	if err = d.plans(v.ID, v.Versions, v.Current, at); err != nil {
		return err
	}
	if err = d.review(v); err != nil {
		return err
	}
	if v.OnTrain {
		d.happen(v.ID, at, port.EventBoarded)
	}
	d.happen(v.ID, at, late...)
	for _, dv := range slices.Concat(v.Dependencies, v.Waits, v.WorkItemDependencies) {
		if dv.ArrangedAt != nil {
			d.event(dv.Dependency.Waiting, *dv.ArrangedAt, event{Payload: port.DependencyArranged{Dependency: dv.Dependency}})
		}
	}
	return d.records(v.ID, v.Holds, v.Pendings)
}

// review records the submissions of v in order, each followed by the returns
// of it and its approvals.
func (d *seeder) review(v port.UnitValues) error {
	id, at := v.ID, v.StatusSince
	subs := slices.Clone(v.Submissions)
	has := func(s ids.SubmissionID) int {
		return slices.IndexFunc(subs, func(x port.Submission) bool { return x.ID == s })
	}
	if v.ValidSubmission != "" && has(v.ValidSubmission) < 0 {
		subs = append(subs, port.Submission{ID: v.ValidSubmission, PlanVersion: v.Current, RegisteredAt: at})
	}
	returns := slices.Clone(v.Returns)
	if len(returns) == 0 && len(v.OpenIssues) > 0 {
		if len(subs) == 0 {
			return refuse(id, "it has open review issues and no submission")
		}
		returns = []port.Return{{Submission: subs[len(subs)-1].ID, At: at, Kind: port.ReturnKindReview, Issues: v.OpenIssues}}
	}
	if a := v.ValidApproval; a != nil {
		i := has(a.Submission)
		if i < 0 {
			return refuse(id, "its valid approval %s is of submission %q, which it lacks", a.ID, a.Submission)
		}
		if !slices.ContainsFunc(subs[i].Approvals, func(x port.Approval) bool { return x.ID == a.ID }) {
			subs[i].Approvals = append(slices.Clone(subs[i].Approvals), *a)
		}
	}
	for _, r := range returns {
		if has(r.Submission) < 0 {
			return refuse(id, "a return is of submission %q, which it lacks", r.Submission)
		}
	}
	for _, s := range subs {
		rec := s
		rec.Deleted, rec.Approvals = false, nil
		d.l.submissions[s.ID] = rec
		d.event(id, s.RegisteredAt, event{Kind: port.EventSubmitted, Submission: s.ID, Deleted: s.Deleted})
		for _, r := range returns {
			if r.Submission != s.ID {
				continue
			}
			if r.Event != "" && d.events[r.Event] {
				return refuse(id, "event %s is used twice", r.Event)
			}
			d.event(id, r.At, event{ID: r.Event, Payload: port.Returned{
				Submission: s.ID, ReturnKind: r.Kind, Issues: slices.Clone(r.Issues),
			}})
		}
		for _, a := range s.Approvals {
			d.event(id, a.At, event{Payload: port.Approved{Submission: s.ID}, Approval: a.ID})
		}
	}
	return nil
}

// records stores the holds and pending items of item id.
func (d *seeder) records(id ids.ItemID, holds []port.Hold, pendings []port.PendingValue) error {
	for _, h := range holds {
		if h.Item != id {
			return refuse(id, "hold %s is of item %q", h.ID, h.Item)
		}
		if h.ReleasedAt != nil {
			h.ReleasedAt = copyOf(*h.ReleasedAt)
		}
		d.l.holds = append(d.l.holds, h)
	}
	for _, p := range pendings {
		if p.Subject.Item != id {
			return refuse(id, "pending item %s is of item %q", p.ID, p.Subject.Item)
		}
		if p.AnsweredAt != nil {
			p.AnsweredAt = copyOf(*p.AnsweredAt)
		}
		d.l.pendings = append(d.l.pendings, p)
	}
	return nil
}

func copyOf[T any](v T) *T { return &v }

// constraints records the live dependencies and waits of v. A counterpart
// that the ledger lacks is added, with the events that give the value.
func (d *seeder) constraints(v port.UnitValues) error {
	for _, dv := range slices.Concat(v.Dependencies, v.Waits, v.WorkItemDependencies) {
		c := dv.Dependency
		if c.Waiting != v.ID && !slices.Contains(v.OpenWorkItems, c.Waiting) {
			return refuse(v.ID, "a constraint is of item %q", c.Waiting)
		}
		if _, ok := d.l.items[c.Counterpart]; !ok {
			if err := d.counterpart(dv); err != nil {
				return err
			}
		}
		d.l.constraints = append(d.l.constraints, constraint{Dependency: c, Reason: dv.Reason, RegisteredAt: dv.RegisteredAt})
	}
	return nil
}

func (d *seeder) counterpart(dv port.DependencyValue) error {
	c := dv.Dependency
	switch dv.CounterpartKind {
	case port.ItemKindTask, port.ItemKindUnit, port.ItemKindWorkItem:
	default:
		return refuse(c.Waiting, "counterpart %s has no kind", c.Counterpart)
	}
	d.add(item{ID: c.Counterpart, Kind: dv.CounterpartKind, Project: dv.CounterpartProject}, time.Time{})
	var kinds []port.EventKind
	switch dv.Value {
	case port.ConstraintValueNotMet:
	case port.ConstraintValueNeverMet:
		kinds = []port.EventKind{port.EventCancelled}
	case port.ConstraintValueMet:
		var err error
		if kinds, err = meeting(dv); err != nil {
			return err
		}
	default:
		return refuse(c.Waiting, "a constraint has the value %q", dv.Value)
	}
	for _, k := range kinds {
		d.reach(c.Counterpart, k)
	}
	return nil
}

// meeting returns the events that meet dv on a counterpart that has none.
func meeting(dv port.DependencyValue) ([]port.EventKind, error) {
	c := dv.Dependency
	completed := []port.EventKind{port.EventStarted, port.EventCompleted}
	if dv.CounterpartKind == port.ItemKindTask {
		completed = completed[1:]
	}
	if c.Kind == port.ConstraintKindWait {
		return completed, nil
	}
	if !slices.Contains(untilsOf(dv.CounterpartKind), c.Until) {
		return nil, refuse(c.Waiting, "a %s does not reach %q", dv.CounterpartKind, c.Until)
	}
	chain := []port.EventKind{port.EventStarted, port.EventSubmitted, port.EventApproved, port.EventBoarded, port.EventLanded}
	switch c.Until {
	case port.UntilStarted:
		return chain[:1], nil
	case port.UntilSubmitted:
		return chain[:2], nil
	case port.UntilApproved:
		return chain[:3], nil
	case port.UntilBoarded:
		return chain[:4], nil
	case port.UntilLanded:
		return chain, nil
	}
	return completed, nil
}

// reach records an event of kind k on a counterpart added by the seed; a
// submission or approval it needs is added with it.
func (d *seeder) reach(id ids.ItemID, k port.EventKind) {
	var last ids.SubmissionID
	for _, e := range d.l.events[id] {
		if e.Kind == port.EventSubmitted {
			last = e.Submission
		}
	}
	switch k {
	case port.EventSubmitted:
		sid := ids.SubmissionID(uuid('s', d.l.seq+1))
		d.l.submissions[sid] = port.Submission{ID: sid}
		d.event(id, time.Time{}, event{Kind: port.EventSubmitted, Submission: sid})
	case port.EventApproved:
		aid := ids.ApprovalID(uuid('a', d.l.seq+1))
		d.event(id, time.Time{}, event{Payload: port.Approved{Submission: last}, Approval: aid})
	default:
		d.happen(id, time.Time{}, k)
	}
}

// verify derives the values of the units and tasks of s from the records and
// compares them with the values seeded, so a value that the events do not
// give makes Seed fail.
func (d *seeder) verify(units, tasks []ids.ItemID) error {
	for _, id := range tasks {
		want := d.s.Tasks[id].Ledger
		got, err := d.l.taskValues(id)
		if err != nil {
			return fmt.Errorf("ledgermodel: cannot seed %s: %w", id, err)
		}
		if field := differs(
			[]any{
				want.Status, stamp(want.StatusSince), want.Reopened, issueText(want.Issue), infos(want.Units), want.NoMoreUnits,
				want.UnitsEnded, len(want.Verifications), versionsOf(want.Versions), want.Current,
			},
			[]any{
				got.Status, stamp(got.StatusSince), got.Reopened, issueText(got.Issue), infos(got.Units), got.NoMoreUnits,
				got.UnitsEnded, len(got.Verifications), versionsOf(got.Versions), got.Current,
			},
			"status", "status time", "reopened", "issue", "units", "no more units", "units ended", "verifications", "versions", "current version",
		); field != "" {
			return refuse(id, "the events give another %s", field)
		}
	}
	for _, id := range units {
		want := d.s.Units[id].Ledger
		got, err := d.l.unitValues(id)
		if err != nil {
			return fmt.Errorf("ledgermodel: cannot seed %s: %w", id, err)
		}
		subs := func(v port.UnitValues, skipEmpty bool) []ids.SubmissionID {
			if len(want.Submissions) == 0 && skipEmpty {
				return nil
			}
			var out []ids.SubmissionID
			for _, s := range v.Submissions {
				out = append(out, s.ID)
			}
			return out
		}
		if field := differs(
			[]any{
				want.Status, stamp(want.StatusSince), issueText(want.Issue), versionsOf(want.Versions), want.Current, subs(want, true),
				want.ValidSubmission, approvalID(want.ValidApproval), reviewIssueIDs(want.OpenIssues), want.OnTrain,
				values(want.Dependencies), values(want.Waits), values(want.WorkItemDependencies), slices.Sorted(slices.Values(want.OpenWorkItems)),
			},
			[]any{
				got.Status, stamp(got.StatusSince), issueText(got.Issue), versionsOf(got.Versions), got.Current, subs(got, true),
				got.ValidSubmission, approvalID(got.ValidApproval), reviewIssueIDs(got.OpenIssues), got.OnTrain,
				values(got.Dependencies), values(got.Waits), values(got.WorkItemDependencies), got.OpenWorkItems,
			},
			"status", "status time", "issue", "versions", "current version", "submissions", "valid submission", "valid approval",
			"open issues", "train state", "dependencies", "waits", "work item dependencies", "open work items",
		); field != "" {
			return refuse(id, "the events give another %s", field)
		}
	}
	return nil
}

// differs returns the name of the first of names whose value in want and got
// prints differently, or "".
func differs(want, got []any, names ...string) string {
	for i, n := range names {
		if fmt.Sprint(want[i]) != fmt.Sprint(got[i]) {
			return n
		}
	}
	return ""
}

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func issueText(i *port.IssueRef) string {
	if i == nil {
		return ""
	}
	return fmt.Sprint(*i)
}

func approvalID(a *port.Approval) string {
	if a == nil {
		return ""
	}
	return string(a.ID) + "/" + string(a.Submission)
}

func reviewIssueIDs(issues []port.ReviewIssue) []string {
	var out []string
	for _, i := range issues {
		out = append(out, i.ID)
	}
	return out
}

func versionsOf(vs []port.PlanVersion) []string {
	var out []string
	for _, v := range vs {
		out = append(out, fmt.Sprintf("%d:%s", v.Version, v.State))
	}
	return out
}

func infos(us []port.ItemInfo) []string {
	var out []string
	for _, u := range us {
		out = append(out, fmt.Sprintf("%s:%s", u.ID, u.Status))
	}
	slices.Sort(out)
	return out
}

func values(dvs []port.DependencyValue) []string {
	var out []string
	for _, dv := range dvs {
		out = append(out, fmt.Sprintf("%s:%s", constraintID(dv.Dependency), dv.Value))
	}
	return out
}
