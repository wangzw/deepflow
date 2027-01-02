package assembly

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/ledger"
)

// Units gives one UnitValues per given unit from one batch read of each kind
// of record; the reads that cannot be narrowed to the given ids, the open work
// items and the pending items, run once per project.
func (a *ledgerAdapter) Units(ctx context.Context, tx *gorm.DB, units []ids.ItemID) ([]port.UnitValues, error) {
	return readValues(ctx, a, tx, units, a.unitValues)
}

// Tasks gives one TaskValues per given task as Units does for units.
func (a *ledgerAdapter) Tasks(ctx context.Context, tx *gorm.DB, tasks []ids.ItemID) ([]port.TaskValues, error) {
	return readValues(ctx, a, tx, tasks, a.taskValues)
}

// readValues runs read over the distinct ids in one transaction and answers
// in the order given, a repeated id in place.
func readValues[V any](ctx context.Context, a *ledgerAdapter, tx *gorm.DB, asked []ids.ItemID, read func(context.Context, *gorm.DB, []ids.ItemID) (map[ids.ItemID]V, error)) ([]V, error) {
	out := make([]V, 0, len(asked))
	if len(asked) == 0 {
		return out, nil
	}
	distinct := uniqueIDs(asked)
	var (
		values map[ids.ItemID]V
		inner  error
	)
	run := func(tx *gorm.DB) error {
		values, inner = read(ctx, tx, distinct)
		return inner
	}
	var err error
	if tx != nil {
		err = run(tx)
	} else {
		err = dbtx.ReadOnly(ctx, a.db, nil, run)
	}
	switch {
	case inner != nil:
		return nil, inner
	case err != nil:
		return nil, portError("values", err)
	}
	for _, id := range asked {
		out = append(out, values[id])
	}
	return out, nil
}

// uniqueIDs returns ids without repeats, in the order of first appearance.
func uniqueIDs(all []ids.ItemID) []ids.ItemID {
	out := make([]ids.ItemID, 0, len(all))
	for _, id := range all {
		if !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

// itemsOfKind reads the items and requires each to be of kind.
func (a *ledgerAdapter) itemsOfKind(ctx context.Context, tx *gorm.DB, asked []ids.ItemID, kind ledger.ItemKind) (map[ids.ItemID]ledger.Item, error) {
	got, err := a.ledger.Items(ctx, tx, asked)
	if err != nil {
		return nil, portError("items", err)
	}
	byID := make(map[ids.ItemID]ledger.Item, len(got))
	for _, it := range got {
		if it.Kind != kind {
			return nil, fmt.Errorf("%w: item %s is not a %s", port.ErrInvalid, it.ID, kind)
		}
		byID[it.ID] = it
	}
	return byID, nil
}

// projectsOf returns the projects of items, sorted.
func projectsOf(items map[ids.ItemID]ledger.Item) []ids.ProjectID {
	var out []ids.ProjectID
	for _, it := range items {
		if !slices.Contains(out, it.Project) {
			out = append(out, it.Project)
		}
	}
	slices.Sort(out)
	return out
}

// childrenByParent reads the items of kind of each project, ended ones too
// unless open, grouped by their parent.
func (a *ledgerAdapter) childrenByParent(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID, kind ledger.ItemKind, open bool) (map[ids.ItemID][]port.ItemInfo, error) {
	out := map[ids.ItemID][]port.ItemInfo{}
	for _, p := range projects {
		f := ledger.ItemFilter{Project: p, Kinds: []ledger.ItemKind{kind}}
		if open {
			notEnded := false
			f.Ended = &notEnded
		}
		infos, err := a.listItems(ctx, tx, f)
		if err != nil {
			return nil, err
		}
		for _, info := range infos {
			out[info.Parent] = append(out[info.Parent], info)
		}
	}
	return out, nil
}

// pendingsBySubject reads the pending items of each project, grouped by the
// item they are about.
func (a *ledgerAdapter) pendingsBySubject(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID) (map[ids.ItemID][]port.PendingValue, error) {
	out := map[ids.ItemID][]port.PendingValue{}
	for _, p := range projects {
		records, err := a.pendingRecords(ctx, tx, ledger.PendingFilter{Project: p})
		if err != nil {
			return nil, err
		}
		for _, r := range records {
			v, convErr := portPendingValue(r)
			if convErr != nil {
				return nil, unmappedResult("pendings", convErr)
			}
			out[r.Subject.Item] = append(out[r.Subject.Item], v)
		}
	}
	return out, nil
}

// holdsByItem reads the holds of the items, released ones too.
func (a *ledgerAdapter) holdsByItem(ctx context.Context, tx *gorm.DB, asked []ids.ItemID) (map[ids.ItemID][]port.Hold, error) {
	records, err := a.ledger.Holds(ctx, tx, ledger.HoldFilter{Items: asked, IncludeReleased: true})
	if err != nil {
		return nil, portError("holds", err)
	}
	out := map[ids.ItemID][]port.Hold{}
	for _, h := range records {
		hold := port.Hold{
			ID: port.HoldID(h.ID), Item: h.Item, Reason: h.Reason, Detail: h.Detail, Counterpart: h.Counterpart,
			Awaiting: port.HoldAwaiting(h.Awaiting), PlacedAt: h.PlacedAt,
		}
		if h.Released != nil {
			at := h.Released.At
			hold.ReleasedAt, hold.ReleaseReason = &at, h.Released.Reason
		}
		out[h.Item] = append(out[h.Item], hold)
	}
	return out, nil
}

// eventsByItem reads the events of the items, deleted ones left out.
func (a *ledgerAdapter) eventsByItem(ctx context.Context, tx *gorm.DB, asked []ids.ItemID) (map[ids.ItemID][]ledger.EventRecord, error) {
	records, err := a.ledger.Events(ctx, tx, asked)
	if err != nil {
		return nil, portError("events", err)
	}
	out := map[ids.ItemID][]ledger.EventRecord{}
	for _, e := range records {
		if e.Deleted == nil {
			out[e.Item] = append(out[e.Item], e)
		}
	}
	return out, nil
}

func (a *ledgerAdapter) unitValues(ctx context.Context, tx *gorm.DB, asked []ids.ItemID) (map[ids.ItemID]port.UnitValues, error) {
	items, err := a.itemsOfKind(ctx, tx, asked, ledger.ItemUnit)
	if err != nil {
		return nil, err
	}
	plans, err := a.ledger.Plans(ctx, tx, asked)
	if err != nil {
		return nil, portError("plans", err)
	}
	startable, err := a.ledger.StartableAt(ctx, tx, asked)
	if err != nil {
		return nil, portError("startable at", err)
	}
	projects := projectsOf(items)
	workItems, err := a.childrenByParent(ctx, tx, projects, ledger.ItemWorkItem, true)
	if err != nil {
		return nil, err
	}
	waiting := slices.Clone(asked)
	for _, id := range asked {
		for _, w := range workItems[id] {
			waiting = append(waiting, w.ID)
		}
	}
	constraints, err := a.ledger.Constraints(ctx, tx, ledger.ConstraintFilter{Waiting: waiting})
	if err != nil {
		return nil, portError("constraints", err)
	}
	holds, err := a.holdsByItem(ctx, tx, asked)
	if err != nil {
		return nil, err
	}
	events, err := a.eventsByItem(ctx, tx, waiting)
	if err != nil {
		return nil, err
	}
	var counterparts []ids.ItemID
	for _, c := range constraints {
		counterparts = append(counterparts, c.Key.Counterpart)
	}
	counterpartItems := map[ids.ItemID]ledger.Item{}
	if counterparts = uniqueIDs(counterparts); len(counterparts) > 0 {
		got, itemsErr := a.ledger.Items(ctx, tx, counterparts)
		if itemsErr != nil {
			return nil, portError("items", itemsErr)
		}
		for _, it := range got {
			counterpartItems[it.ID] = it
		}
	}
	pendings, err := a.pendingsBySubject(ctx, tx, projects)
	if err != nil {
		return nil, err
	}

	out := make(map[ids.ItemID]port.UnitValues, len(asked))
	for _, id := range asked {
		it := items[id]
		v, convErr := portUnitBase(it)
		if convErr == nil {
			convErr = fillUnit(&v, id, plans, events[id], constraints, counterpartItems)
		}
		if convErr != nil {
			return nil, unmappedResult("unit values", convErr)
		}
		v.Holds, v.Pendings = holds[id], pendings[id]
		if at, ok := startable[id]; ok {
			v.StartableAt = &at
		}
		for _, w := range workItems[id] {
			v.OpenWorkItems = append(v.OpenWorkItems, w.ID)
			dependencies, depErr := workItemDependencies(w.ID, events[w.ID], constraints, counterpartItems)
			if depErr != nil {
				return nil, unmappedResult("unit values", depErr)
			}
			v.WorkItemDependencies = append(v.WorkItemDependencies, dependencies...)
		}
		out[id] = v
	}
	return out, nil
}

// portUnitBase converts the attributes and the status of a unit.
func portUnitBase(it ledger.Item) (port.UnitValues, error) {
	if it.Unit == nil {
		return port.UnitValues{}, errors.New("a unit has no unit fields")
	}
	priority, err := priorityTable.portOf(it.Unit.Priority)
	if err != nil {
		return port.UnitValues{}, err
	}
	status, err := statusTable.portOf(it.Status)
	if err != nil {
		return port.UnitValues{}, err
	}
	v := port.UnitValues{
		ID: it.ID, Project: it.Project, Task: it.Task, Title: it.Title, Priority: priority, Urgent: it.Unit.Urgent,
		Theme: it.Unit.Theme, Fix: it.Unit.Fix, Status: status, StatusSince: it.StatusSince, Issue: portIssueRef(it.Issue),
	}
	if by := it.Unit.IntroducedBy; by != nil {
		v.IntroducedBy = &port.IntroducedBy{Units: slices.Clone(by.Units), Unknown: by.Unknown}
	}
	return v, nil
}

func portIssueRef(r *ledger.IssueRef) *port.IssueRef {
	if r == nil {
		return nil
	}
	ref := portIssue(*r)
	return &ref
}

// fillUnit sets the plan, submission, return and constraint values of unit id.
func fillUnit(v *port.UnitValues, id ids.ItemID, plans []ledger.ItemPlans, events []ledger.EventRecord, constraints []ledger.Constraint, counterparts map[ids.ItemID]ledger.Item) error {
	i := slices.IndexFunc(plans, func(p ledger.ItemPlans) bool { return p.Item == id })
	if i < 0 {
		return errors.New("the plans of a unit are missing")
	}
	p := plans[i]
	var err error
	if v.Versions, err = portVersions(p.Versions); err != nil {
		return err
	}
	v.Current, v.ValidSubmission, v.OnTrain = p.Current, p.ValidSubmission, p.OnTrain
	if p.ValidApproval != nil {
		approval := port.Approval(*p.ValidApproval)
		v.ValidApproval = &approval
	}
	if v.OpenIssues, err = portIssues(p.OpenIssues); err != nil {
		return err
	}
	seq := map[ids.EventID]int{}
	for _, e := range events {
		seq[e.ID] = e.Seq
	}
	for _, s := range p.Submissions {
		v.Submissions = append(v.Submissions, portSubmission(s))
		if s.Deleted {
			continue
		}
		for _, r := range s.Returns {
			ret, retErr := portReturn(s.ID, r)
			if retErr != nil {
				return retErr
			}
			v.Returns = append(v.Returns, ret)
		}
	}
	slices.SortStableFunc(v.Returns, func(x, y port.Return) int {
		return cmp.Or(cmp.Compare(seq[x.Event], seq[y.Event]), x.At.Compare(y.At))
	})

	arranged := map[ledger.ConstraintKey]time.Time{}
	byRegistration := slices.DeleteFunc(slices.Clone(constraints), func(c ledger.Constraint) bool { return c.Key.Waiting != id })
	slices.SortStableFunc(byRegistration, func(x, y ledger.Constraint) int { return x.RegisteredAt.Compare(y.RegisteredAt) })
	for _, e := range events {
		if p, ok := e.Payload.(ledger.DependencyArranged); ok {
			arranged[p.Dependency] = e.At
		}
	}
	for _, c := range byRegistration {
		dv, dvErr := portDependencyValue(c, counterparts)
		if dvErr != nil {
			return dvErr
		}
		if at, ok := arranged[c.Key]; ok {
			dv.ArrangedAt = &at
		}
		if c.Key.Kind == ledger.ConstraintWait {
			v.Waits = append(v.Waits, dv)
		} else {
			v.Dependencies = append(v.Dependencies, dv)
		}
	}
	return nil
}

// workItemDependencies returns the dependencies of work item id as registered.
func workItemDependencies(id ids.ItemID, events []ledger.EventRecord, constraints []ledger.Constraint, counterparts map[ids.ItemID]ledger.Item) ([]port.DependencyValue, error) {
	own := slices.DeleteFunc(slices.Clone(constraints), func(c ledger.Constraint) bool {
		return c.Key.Waiting != id || c.Key.Kind == ledger.ConstraintWait
	})
	slices.SortStableFunc(own, func(x, y ledger.Constraint) int { return x.RegisteredAt.Compare(y.RegisteredAt) })
	var out []port.DependencyValue
	for _, c := range own {
		dv, err := portDependencyValue(c, counterparts)
		if err != nil {
			return nil, err
		}
		for _, e := range events {
			if p, ok := e.Payload.(ledger.DependencyArranged); ok && p.Dependency == c.Key {
				at := e.At
				dv.ArrangedAt = &at
			}
		}
		out = append(out, dv)
	}
	return out, nil
}

func portDependencyValue(c ledger.Constraint, counterparts map[ids.ItemID]ledger.Item) (port.DependencyValue, error) {
	dependency, err := portDependency(c.Key)
	if err != nil {
		return port.DependencyValue{}, err
	}
	value, err := constraintValueTable.portOf(c.Value)
	if err != nil {
		return port.DependencyValue{}, err
	}
	cp, ok := counterparts[c.Key.Counterpart]
	if !ok {
		return port.DependencyValue{}, errors.New("the counterpart of a constraint is missing")
	}
	kind, err := itemKindTable.portOf(cp.Kind)
	if err != nil {
		return port.DependencyValue{}, err
	}
	return port.DependencyValue{
		Dependency: dependency, Reason: c.Reason, Value: value, CounterpartKind: kind, CounterpartProject: cp.Project,
		RegisteredAt: c.RegisteredAt,
	}, nil
}

func portVersions(versions []ledger.PlanVersion) ([]port.PlanVersion, error) {
	var out []port.PlanVersion
	for _, pv := range versions {
		state, err := planVersionStateTable.portOf(pv.State)
		if err != nil {
			return nil, err
		}
		out = append(out, port.PlanVersion{
			Version: pv.Version, CopyPath: pv.CopyPath, Digest: pv.Digest, NeedsWorktree: pv.NeedsWorktree,
			ChangesCode: pv.ChangesCode, Credentials: slices.Clone(pv.Credentials), State: state, RegisteredAt: pv.RegisteredAt,
		})
	}
	return out, nil
}

func portSubmission(s ledger.Submission) port.Submission {
	out := port.Submission{
		ID: s.ID, PlanVersion: s.PlanVersion, Size: portSize(s.Size), RegisteredAt: s.RegisteredAt, Deleted: s.Deleted,
		Evidence: portArtifact(s.Evidence), Report: portArtifact(s.Report), Export: portArtifact(s.Export),
	}
	if s.Commits != nil {
		commits := port.CommitRange{Base: port.Commit(s.Commits.Base), Tip: port.Commit(s.Commits.Tip)}
		out.Commits = &commits
	}
	for _, ap := range s.Approvals {
		out.Approvals = append(out.Approvals, port.Approval(ap))
	}
	return out
}

func portArtifact(a *ledger.Artifact) *port.Artifact {
	if a == nil {
		return nil
	}
	artifact := port.Artifact(*a)
	return &artifact
}

func portReturn(submission ids.SubmissionID, r ledger.Return) (port.Return, error) {
	kind, err := returnKindTable.portOf(r.Kind)
	if err != nil {
		return port.Return{}, err
	}
	issues, err := portIssues(r.Issues)
	if err != nil {
		return port.Return{}, err
	}
	return port.Return{Event: r.Event, Submission: submission, At: r.At, Kind: kind, Issues: issues}, nil
}

func (a *ledgerAdapter) taskValues(ctx context.Context, tx *gorm.DB, asked []ids.ItemID) (map[ids.ItemID]port.TaskValues, error) {
	items, err := a.itemsOfKind(ctx, tx, asked, ledger.ItemTask)
	if err != nil {
		return nil, err
	}
	plans, err := a.ledger.Plans(ctx, tx, asked)
	if err != nil {
		return nil, portError("plans", err)
	}
	verdicts, err := a.ledger.TaskVerdicts(ctx, tx, asked)
	if err != nil {
		return nil, portError("task verdicts", err)
	}
	holds, err := a.holdsByItem(ctx, tx, asked)
	if err != nil {
		return nil, err
	}
	events, err := a.eventsByItem(ctx, tx, asked)
	if err != nil {
		return nil, err
	}
	projects := projectsOf(items)
	units, err := a.childrenByParent(ctx, tx, projects, ledger.ItemUnit, false)
	if err != nil {
		return nil, err
	}
	pendings, err := a.pendingsBySubject(ctx, tx, projects)
	if err != nil {
		return nil, err
	}

	out := make(map[ids.ItemID]port.TaskValues, len(asked))
	for _, id := range asked {
		v, convErr := portTaskBase(items[id])
		if convErr == nil {
			convErr = fillTask(&v, id, plans, verdicts, events[id])
		}
		if convErr != nil {
			return nil, unmappedResult("task values", convErr)
		}
		v.Units, v.Holds, v.Pendings = units[id], holds[id], pendings[id]
		out[id] = v
	}
	return out, nil
}

// portTaskBase converts the attributes and the status of a task.
func portTaskBase(it ledger.Item) (port.TaskValues, error) {
	if it.ItemRecord.Task == nil {
		return port.TaskValues{}, errors.New("a task has no task fields")
	}
	status, err := statusTable.portOf(it.Status)
	if err != nil {
		return port.TaskValues{}, err
	}
	t := it.ItemRecord.Task
	return port.TaskValues{
		ID: it.ID, Project: it.Project, Title: it.Title, Status: status, StatusSince: it.StatusSince, Reopened: it.Reopened,
		Origin: port.Origin(t.Origin), Scope: t.Scope, DoneCriteria: t.DoneCriteria, TargetBranch: t.TargetBranch,
		Interfaces: t.Interfaces, Issue: portIssueRef(it.Issue),
	}, nil
}

// fillTask sets the interface list versions, the declaration and the
// verification conclusions of task id.
func fillTask(v *port.TaskValues, id ids.ItemID, plans []ledger.ItemPlans, verdicts []ledger.TaskVerdict, events []ledger.EventRecord) error {
	i := slices.IndexFunc(plans, func(p ledger.ItemPlans) bool { return p.Item == id })
	j := slices.IndexFunc(verdicts, func(d ledger.TaskVerdict) bool { return d.Task == id })
	if i < 0 || j < 0 {
		return errors.New("the plans or the verdict of a task are missing")
	}
	var err error
	if v.Versions, err = portVersions(plans[i].Versions); err != nil {
		return err
	}
	v.Current, v.NoMoreUnits, v.UnitsEnded = plans[i].Current, verdicts[j].NoMoreUnits, verdicts[j].UnitsEnded
	v.Verification = verdicts[j].Verification
	for _, e := range events {
		switch p := e.Payload.(type) {
		case ledger.VerificationPassed:
			v.Verifications = append(v.Verifications, port.Verification{Event: e.ID, At: e.At, Passed: true, Grounds: p.Grounds})
		case ledger.VerificationFailed:
			v.Verifications = append(v.Verifications, port.Verification{Event: e.ID, At: e.At, Grounds: p.Grounds})
		}
	}
	return nil
}
