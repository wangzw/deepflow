package assembly

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// actionPageSize is the number of action records read per page.
const actionPageSize = 500

var _ reconcile.FlowSource = (*flowSource)(nil)

// flowSource is reconcile's FlowSource over flow's state queries, with the
// ledger giving the project, kind and parent of the items flow names by
// identifier only.
type flowSource struct {
	queries  flow.StateQueries
	ledger   ledger.Reader
	pageSize int
}

// newFlowSource returns a flow source over q and l.
func newFlowSource(q flow.StateQueries, l ledger.Reader) *flowSource {
	return &flowSource{queries: q, ledger: l, pageSize: actionPageSize}
}

// flowRead is what one call of Facts reads before it converts anything.
type flowRead struct {
	items     []flow.ItemView
	sessions  []flow.SessionWait
	actions   []flow.ActionRecord
	queues    flow.QueueView
	stalls    []flow.StallRecord
	projects  []flow.ProjectView
	positions flow.Positions
	known     map[ids.ItemID]ledger.Item
}

// Facts reads flow's current state and the items it names in tx. A failing
// query's error is returned unchanged; a record that cannot be converted
// fails the read with an error naming it, and a page of actions whose cursor
// does not advance fails it with fixed text.
func (s *flowSource) Facts(ctx context.Context, tx *gorm.DB) (reconcile.FlowFacts, error) {
	rd, err := s.read(ctx, tx)
	if err != nil {
		return reconcile.FlowFacts{}, err
	}
	return rd.facts()
}

func (s *flowSource) read(ctx context.Context, tx *gorm.DB) (flowRead, error) {
	var rd flowRead
	var err error
	if rd.items, err = s.queries.Items(ctx, tx, flow.ItemQuery{Open: true}); err != nil {
		return rd, err
	}
	if rd.sessions, err = s.queries.SessionWaits(ctx, tx, ""); err != nil {
		return rd, err
	}
	if rd.actions, err = s.openActions(ctx, tx); err != nil {
		return rd, err
	}
	if rd.queues, err = s.queries.Queues(ctx, tx, ""); err != nil {
		return rd, err
	}
	if rd.stalls, err = s.queries.Stalls(ctx, tx, flow.StallQuery{ServiceLevel: true}); err != nil {
		return rd, err
	}
	if rd.projects, err = s.queries.Projects(ctx, tx, ""); err != nil {
		return rd, err
	}
	if rd.positions, err = s.queries.Positions(ctx, tx); err != nil {
		return rd, err
	}
	rd.known, err = s.namedItems(ctx, tx, rd)
	return rd, err
}

func (s *flowSource) openActions(ctx context.Context, tx *gorm.DB) ([]flow.ActionRecord, error) {
	var out []flow.ActionRecord
	q := flow.ActionQuery{Open: true, Limit: s.pageSize}
	for {
		page, err := s.queries.Actions(ctx, tx, q)
		if err != nil {
			return nil, err
		}
		out = append(out, page.Actions...)
		if page.Next == "" {
			return out, nil
		}
		if page.Next == q.Cursor {
			return nil, refused("a page of the open actions did not advance the cursor")
		}
		q.Cursor = page.Next
	}
}

// namedItems reads from the ledger the counterparts of the item waits and the
// waiting items of the unmeetable dependencies.
func (s *flowSource) namedItems(ctx context.Context, tx *gorm.DB, rd flowRead) (map[ids.ItemID]ledger.Item, error) {
	var want []ids.ItemID
	addWaits := func(waits []flow.WaitRecord) {
		for _, w := range waits {
			if w.Edge == flow.EdgeItem {
				want = append(want, ids.ItemID(w.Counterpart))
			}
		}
	}
	for _, v := range rd.items {
		addWaits(v.Waits)
	}
	for _, sw := range rd.sessions {
		addWaits(sw.Waits)
	}
	for _, p := range rd.projects {
		for _, u := range p.Unmeetable {
			want = append(want, u.Ref.Waiting)
		}
	}
	if len(want) == 0 {
		return nil, nil
	}
	slices.Sort(want)
	items, err := s.ledger.Items(ctx, tx, slices.Compact(want))
	if err != nil {
		return nil, err
	}
	known := make(map[ids.ItemID]ledger.Item, len(items))
	for _, it := range items {
		known[it.ID] = it
	}
	return known, nil
}

func (rd flowRead) facts() (reconcile.FlowFacts, error) {
	c := waitConv{known: rd.known, owners: map[ids.SessionID]ids.ProjectID{}}
	for _, sw := range rd.sessions {
		c.owners[sw.Session] = sw.Owner.Project
	}
	var f reconcile.FlowFacts
	var err error
	if f.Items, err = convertAll(rd.items, c.item); err != nil {
		return reconcile.FlowFacts{}, err
	}
	if f.SessionWaits, err = convertAll(rd.sessions, c.session); err != nil {
		return reconcile.FlowFacts{}, err
	}
	if f.Actions, err = convertAll(rd.actions, flowAction); err != nil {
		return reconcile.FlowFacts{}, err
	}
	if f.QueueEntries, err = queueEntries(rd.queues.Architect); err != nil {
		return reconcile.FlowFacts{}, err
	}
	if f.Stalls, err = convertAll(rd.stalls, stallFact); err != nil {
		return reconcile.FlowFacts{}, err
	}
	for _, v := range rd.projects {
		if err = c.project(&f, v); err != nil {
			return reconcile.FlowFacts{}, err
		}
	}
	f.Positions = processingPositions(rd.positions)
	return f, nil
}

func convertAll[T, R any](in []T, conv func(T) (R, error)) ([]R, error) {
	var out []R
	for _, v := range in {
		r, err := conv(v)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

func refused(format string, args ...any) error {
	return fmt.Errorf("reconcile flow adapter: "+format, args...)
}

func (c waitConv) item(v flow.ItemView) (reconcile.FlowItem, error) {
	it := reconcile.FlowItem{Object: itemObject(v.Object.Project, ids.ItemID(v.Object.ID)), Since: v.Since, HoldOrPause: v.HoldOrPause}
	switch v.Kind {
	case flow.ItemTask:
		it.Kind, it.State = reconcile.ItemTask, string(v.TaskState)
	case flow.ItemUnit:
		it.Kind, it.State = reconcile.ItemUnit, string(v.UnitState)
		it.OnTrain = v.UnitState == flow.UnitOnTrain || v.UnitState == flow.UnitHandlingTrainReport
	default:
		return it, refused("item %s: unknown kind %q", v.Object.ID, v.Kind)
	}
	if v.Since.IsZero() {
		return it, refused("item %s: no time it entered its state", v.Object.ID)
	}
	var err error
	it.Waits, err = c.waits(it.Object, &v, v.Waits)
	return it, err
}

func (c waitConv) session(sw flow.SessionWait) (reconcile.SessionWaitFact, error) {
	f := reconcile.SessionWaitFact{Object: reconcile.Object{Project: sw.Owner.Project, Kind: reconcile.ObjectSession, ID: string(sw.Session)}}
	var err error
	f.Waits, err = c.waits(f.Object, nil, sw.Waits)
	return f, err
}

func flowAction(a flow.ActionRecord) (reconcile.FlowAction, error) {
	item, err := objectOf(a.Object)
	if err != nil {
		return reconcile.FlowAction{}, refused("action %s: %w", a.Key, err)
	}
	fa := reconcile.FlowAction{
		ID: string(a.Key), HandsToTrain: a.HandsToTrain, AtRetryLimit: a.AtRetryLimit, Item: item, CreatedAt: a.RecordedAt,
		StartsSession: a.StartsSession, NeedsPlatform: a.NeedsPlatform, NeedsSandbox: a.NeedsSandbox, Running: a.Step,
		Retrying: a.Retrying, LastError: a.LastError, CountsRetries: a.CountsRetries,
	}
	if a.Run != "" {
		fa.Running = string(a.Run)
	}
	if a.FirstFailureAt != nil {
		fa.FirstFailureAt = *a.FirstFailureAt
	}
	switch {
	case a.RecordedAt.IsZero():
		return fa, refused("action %s: no time it was recorded", a.Key)
	case a.Retrying && fa.FirstFailureAt.IsZero():
		return fa, refused("action %s: retrying without the time of its first failure", a.Key)
	case a.Cause == "":
		return fa, nil
	}
	cause, err := reconcile.ParseCauseKey(a.Cause)
	if err == nil && !cause.IsShared() {
		err = errors.New("not a shared marker")
	}
	if err != nil {
		return fa, refused("action %s: cause %q: %w", a.Key, a.Cause, err)
	}
	fa.Cause = &cause
	return fa, nil
}

func queueEntries(entries []flow.QueueEntry) ([]reconcile.QueueEntryFact, error) {
	var out []reconcile.QueueEntryFact
	for _, e := range entries {
		id := fmt.Sprintf("%s:%d", e.Session, e.Order)
		if e.Since.IsZero() {
			return nil, refused("queue entry %s: no time it was queued", id)
		}
		answers, err := dependencyRef(e.Dependency)
		if err != nil {
			return nil, refused("queue entry %s: %w", id, err)
		}
		f := reconcile.QueueEntryFact{
			Object:  reconcile.Object{Project: e.Project, Kind: reconcile.ObjectQueueEntry, ID: id},
			Session: e.Session, Origin: string(e.Origin), Answers: answers, Since: e.Since,
		}
		if len(e.Units) == 0 {
			out = append(out, f)
		}
		for _, u := range e.Units {
			f.Item = u
			out = append(out, f)
		}
	}
	return out, nil
}

var dependencyKinds = map[flow.DependencyKind]reconcile.DependencyKind{
	flow.DependencyKindDependency: reconcile.DependencyKindDependency,
	flow.DependencyKindWait:       reconcile.DependencyKindWait,
}

// dependencyRef converts r; nil gives the zero DependencyRef.
func dependencyRef(r *flow.DependencyRef) (reconcile.DependencyRef, error) {
	if r == nil {
		return reconcile.DependencyRef{}, nil
	}
	kind, ok := dependencyKinds[r.Kind]
	if !ok {
		return reconcile.DependencyRef{}, fmt.Errorf("unknown dependency kind %q", r.Kind)
	}
	return reconcile.DependencyRef{
		Kind: kind, Project: r.Project, Waiting: r.Waiting, Counterpart: r.Counterpart, Until: r.Until, Blocks: r.Blocks,
	}, nil
}

// project adds the pauses, stops of dispatch, limits and unmeetable
// dependencies of v to f.
func (c waitConv) project(f *reconcile.FlowFacts, v flow.ProjectView) error {
	for _, p := range v.Pauses {
		if p.Start.IsZero() {
			return refused("project %s: a pause without its start", v.Project)
		}
		f.Pauses = append(f.Pauses, reconcile.PauseFact{Project: v.Project, Since: p.Start, End: p.End})
	}
	for _, d := range v.DispatchStops {
		reason, err := dispatchMarker(d.Reason)
		if err == nil && d.Since.IsZero() {
			err = errors.New("no start")
		}
		if err != nil {
			return refused("project %s: dispatch stop %s: %w", v.Project, d.Reason, err)
		}
		f.DispatchStops = append(f.DispatchStops, reconcile.DispatchStopFact{Project: v.Project, Reason: reason, Since: d.Since, End: d.End})
	}
	if f.Limits == nil {
		f.Limits = map[ids.ProjectID]reconcile.Limits{}
	}
	f.Limits[v.Project] = limitsOf(v.Policy.Limits)
	for _, u := range v.Unmeetable {
		fact, err := c.unmeetable(u)
		if err != nil {
			return refused("project %s: unmeetable %s: %w", v.Project, u.Ref, err)
		}
		f.Unmeetable = append(f.Unmeetable, fact)
	}
	return nil
}

func (c waitConv) unmeetable(u flow.UnmeetableView) (reconcile.UnmeetableFact, error) {
	ref, err := dependencyRef(&u.Ref)
	if err != nil {
		return reconcile.UnmeetableFact{}, err
	}
	if u.Since.IsZero() {
		return reconcile.UnmeetableFact{}, errors.New("no time it was queued")
	}
	waiting := c.known[u.Ref.Waiting]
	unit := u.Ref.Waiting
	switch waiting.Kind {
	case ledger.ItemUnit:
	case ledger.ItemWorkItem:
		unit = waiting.Parent
	default:
		return reconcile.UnmeetableFact{}, fmt.Errorf("the waiting item is a %q, not a unit or a work item", waiting.Kind)
	}
	return reconcile.UnmeetableFact{Ref: ref, Since: u.Since, Unit: unit}, nil
}

func limitsOf(l flow.ReconcileLimits) reconcile.Limits {
	return reconcile.Limits{
		SilentFor:          reconcile.LimitSpec(l.SilentFor),
		StopGrace:          reconcile.LimitSpec(l.StopGrace),
		SegmentBuild:       reconcile.LimitSpec(l.SegmentBuild),
		SegmentCheck:       reconcile.LimitSpec(l.SegmentCheck),
		ActionBlocked:      reconcile.LimitSpec(l.ActionBlocked),
		Retrying:           reconcile.LimitSpec(l.Retrying),
		Mismatch:           reconcile.LimitSpec(l.Mismatch),
		PlatformUnreadable: reconcile.LimitSpec(l.PlatformUnreadable),
	}
}

func processingPositions(p flow.Positions) reconcile.ProcessingPositions {
	out := reconcile.ProcessingPositions{
		Ledger: reconcile.Positions{}, Agent: reconcile.Positions{}, Train: reconcile.Positions{}, External: reconcile.Positions{},
	}
	bySource := map[flow.InputSource]reconcile.Positions{
		flow.SourceLedger: out.Ledger, flow.SourceAgent: out.Agent, flow.SourceTrain: out.Train, flow.SourceExternal: out.External,
	}
	for project, sources := range p.Projects {
		for source, pos := range sources {
			if m, ok := bySource[source]; ok {
				m[project] = pos
			}
		}
	}
	return out
}
