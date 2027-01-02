package records

import (
	"maps"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// advanceObjects are the objects whose advancing actions a load reads: the
// items held, the project and the reports held.
func (r *reading) advanceObjects() []store.Object {
	objects := append(slices.Clone(r.objects), store.Object{Kind: string(flow.ObjectProject)})
	for id := range r.s.Reports {
		objects = append(objects, store.Object{Kind: string(flow.ObjectReport), ID: string(id)})
	}
	return objects
}

// advanceOf returns where the unfinished advancing action and the count of
// advancing actions of o, recorded in project p, go in the snapshot, nil for
// an object not held; a report and the project go there only when p is the
// snapshot's project.
func (r *reading) advanceOf(p ids.ProjectID, o store.Object) (**core.ActionRef, *int) {
	own := p == r.s.Project
	switch id := o.ID; core.ObjectKind(o.Kind) {
	case core.ObjectUnit:
		if u := r.s.Units[ids.ItemID(id)]; u != nil {
			return &u.Flow.Advancing, &u.Flow.Advanced
		}
	case core.ObjectTask:
		if t := r.s.Tasks[ids.ItemID(id)]; t != nil {
			return &t.Advancing, &t.Advanced
		}
	case core.ObjectReport:
		if v := r.s.Reports[ids.ReportID(id)]; v != nil && own {
			return &v.Advancing, &v.Advanced
		}
	case core.ObjectProject:
		if own {
			return &r.s.ProjectView.Advancing, &r.s.ProjectView.Advanced
		}
	}
	return nil, nil
}

// sequences fills the number of advancing actions ever recorded about each
// item and report held and about the project.
func (r *reading) sequences() error {
	stored, err := r.repo.ActionSequences(r.ctx, r.tx, store.SequenceFilter{Objects: r.advanceObjects()})
	if err != nil {
		return err
	}
	for _, q := range stored {
		if _, n := r.advanceOf(q.Project, q.Object); n != nil {
			*n = q.Count
		}
	}
	return nil
}

// sessions fills the sessions of the units, tasks and reports held, of the
// open entries of the dispatcher queue and of the scope, each with all its
// runs, and the project's open stall records; a session without a run is not
// filled. A session with a run in progress has not ended; agent says whether
// one without has. A session's runs without a valid result are counted back
// over its runs ended after the latest clearing of a no-valid-result stall
// record of one of them. A run's stop was asked when the stop-run action of
// the run is recorded. A session's plan versions are the ones its starts
// recorded and hand over (planVersions).
func (r *reading) sessions() error {
	runs, err := r.sessionRuns()
	if err != nil {
		return err
	}
	stalls, err := r.repo.Stalls(r.ctx, r.tx, store.StallFilter{Projects: []ids.ProjectID{r.s.Project}})
	if err != nil {
		return err
	}
	bySession, sessionOf := map[ids.SessionID][]port.RunInfo{}, map[ids.RunID]ids.SessionID{}
	for _, run := range runs {
		bySession[run.Session] = append(bySession[run.Session], run)
		sessionOf[run.ID] = run.Session
	}
	since := map[ids.SessionID]time.Time{}
	for _, st := range stalls {
		s, ok := sessionOf[st.Run]
		if ok && st.Kind == string(flow.StallNoValidResult) && st.ClearedAt != nil && st.ClearedAt.After(since[s]) {
			since[s] = *st.ClearedAt
		}
	}
	order := slices.Sorted(maps.Keys(bySession))
	stops, err := r.stops(order)
	if err != nil {
		return err
	}
	for _, id := range order {
		list := bySession[id]
		v, err := r.session(id, list, since[id])
		if err != nil {
			return err
		}
		r.s.Sessions[id] = v
		for _, run := range list {
			r.s.Runs[run.ID] = &core.RunView{
				ID: run.ID, Session: id, StartedAt: run.StartedAt, Ended: run.Outcome != nil,
				StopAsked: stops[core.StopRunAction(r.s.Project, id, run.ID).Key], Outcome: run.Outcome,
			}
		}
	}
	if err := r.planVersions(); err != nil {
		return err
	}
	return r.stalls(stalls, sessionOf)
}

// planVersions fills the plan versions of each session in the snapshot from
// the start actions of the objects the sessions work on. PlanVersion comes
// from the results of the done starts: the latest recorded one that names the
// session and records a version gives it. StartingPlanVersion comes from the
// brief of an unfinished start whose execution has begun (startingVersion). A
// done start with no result that decodes as a start result names no session.
func (r *reading) planVersions() error {
	var objects []store.Object
	for _, v := range r.s.Sessions {
		o := store.Object{Kind: string(v.Object.Kind), ID: v.Object.ID}
		if !slices.Contains(objects, o) {
			objects = append(objects, o)
		}
	}
	if len(objects) == 0 {
		return nil
	}
	var kinds []string
	for _, k := range core.ActionKind("").Values() {
		if k.Props().StartsSession {
			kinds = append(kinds, string(k))
		}
	}
	actions, err := r.repo.Actions(r.ctx, r.tx, store.ActionFilter{Projects: []ids.ProjectID{r.s.Project}, Objects: objects, Kinds: kinds})
	if err != nil {
		return err
	}
	named := map[ids.SessionID]bool{}
	var begun []store.Action
	for _, a := range actions {
		if a.FinishedAt == nil && a.Attempts > 0 {
			begun = append(begun, a)
		}
		if a.Status != string(core.StatusDone) {
			continue
		}
		st, err := core.DecodeSessionStarted(core.ActionOutcome{Status: core.StatusDone, Data: a.Result})
		if err != nil {
			continue
		}
		named[st.Session] = named[st.Session] || a.FinishedAt != nil
		if v := r.s.Sessions[st.Session]; v != nil && st.PlanVersion != 0 {
			v.PlanVersion = st.PlanVersion
		}
	}
	for _, a := range begun {
		r.startingVersion(a, named)
	}
	return nil
}

// startingVersion gives the plan version the brief of a, an unfinished start
// whose execution has begun, hands over to the session it resumes or, for a
// new session, to the sessions of its role on its object that no finished
// start names in named: the result of a session's start names it once done.
// A payload that does not decode gives nothing.
func (r *reading) startingVersion(a store.Action, named map[ids.SessionID]bool) {
	b, err := core.DecodeSessionBrief(core.Action{Kind: core.ActionKind(a.Kind), Payload: a.Payload})
	if err != nil {
		return
	}
	o := core.ObjectRef{Kind: core.ObjectKind(a.Object.Kind), ID: a.Object.ID}
	for id, v := range r.s.Sessions {
		if v.Object == o && v.Role == b.Purpose.Role() && (id == b.Session || b.Session == "" && !named[id]) {
			v.StartingPlanVersion = b.PlanVersion
		}
	}
}

// sessionRuns returns every run of the engineer, review and architect
// sessions of the items held, of the project's triage sessions of the reports
// held, of the dispatcher sessions of the open entries of the dispatcher
// queue and, each run once, of the sessions of the scope.
func (r *reading) sessionRuns() ([]port.RunInfo, error) {
	var dispatchers []ids.SessionID
	for _, e := range r.s.ProjectView.DispatcherQueue {
		if e.Session != "" {
			dispatchers = append(dispatchers, e.Session)
		}
	}
	all := func(port.RunInfo) bool { return true }
	var runs []port.RunInfo
	for _, c := range []struct {
		need bool
		q    port.RunQuery
		keep func(port.RunInfo) bool
	}{
		{len(r.items) > 0, port.RunQuery{
			Items: r.items, Kinds: []port.SessionKind{port.SessionKindEngineer, port.SessionKindReviewer, port.SessionKindArchitect},
		}, all},
		{len(r.s.Reports) > 0, port.RunQuery{Kinds: []port.SessionKind{port.SessionKindTriager}}, func(run port.RunInfo) bool {
			return run.Owner.Project == r.s.Project && r.s.Reports[run.Owner.Report] != nil
		}},
		{len(dispatchers) > 0, port.RunQuery{Sessions: dispatchers, Kinds: []port.SessionKind{port.SessionKindDispatcher}}, all},
	} {
		if !c.need {
			continue
		}
		c.q.Running, c.q.Ended = true, true
		got, err := r.agent.Runs(r.ctx, r.tx, c.q)
		if err != nil {
			return nil, err
		}
		for _, run := range got {
			if c.keep(run) {
				runs = append(runs, run)
			}
		}
	}
	read := map[ids.SessionID]bool{}
	for _, run := range runs {
		read[run.Session] = true
	}
	named := slices.DeleteFunc(slices.Clone(r.named), func(id ids.SessionID) bool { return read[id] })
	if len(named) == 0 {
		return runs, nil
	}
	got, err := r.agent.Runs(r.ctx, r.tx, port.RunQuery{Sessions: named, Running: true, Ended: true})
	if err != nil {
		return nil, err
	}
	return append(runs, got...), nil
}

// stops returns the keys of the stop-run actions recorded about sessions.
func (r *reading) stops(sessions []ids.SessionID) (map[ids.IdempotencyKey]bool, error) {
	keys := map[ids.IdempotencyKey]bool{}
	if len(sessions) == 0 {
		return keys, nil
	}
	objects := make([]store.Object, len(sessions))
	for i, id := range sessions {
		objects[i] = store.Object{Kind: string(flow.ObjectSession), ID: string(id)}
	}
	actions, err := r.repo.Actions(r.ctx, r.tx, store.ActionFilter{Objects: objects, Kinds: []string{string(core.ActionStopRun)}})
	for _, a := range actions {
		keys[a.Key] = true
	}
	return keys, err
}

// session returns the view of session id from runs, all its runs, counting
// those without a valid result ended after since; an architect's run that
// its task's record marks as not concluding its matter counts among them.
// Its latest run is the one that started last, equal starts going to the
// greater identifier, among those that confirmed their start: every run but
// one that did not start and one lost before confirming its start.
func (r *reading) session(id ids.SessionID, runs []port.RunInfo, since time.Time) (*core.SessionView, error) {
	first := runs[0]
	v := &core.SessionView{Role: first.Kind}
	var marks map[ids.RunID]bool
	switch first.Kind {
	case port.SessionKindArchitect:
		v.Object = core.ObjectRef{Kind: core.ObjectTask, ID: string(first.Owner.Item)}
		if t := r.s.Tasks[first.Owner.Item]; t != nil {
			marks = make(map[ids.RunID]bool, len(t.Unconcluded))
			for _, run := range t.Unconcluded {
				marks[run] = true
			}
		}
	case port.SessionKindTriager:
		v.Object = core.ObjectRef{Kind: core.ObjectReport, ID: string(first.Owner.Report)}
	case port.SessionKindDispatcher:
		v.Object = core.ObjectRef{Kind: core.ObjectProject}
	default:
		v.Object = core.ObjectRef{Kind: core.ObjectUnit, ID: string(first.Owner.Item)}
	}
	v.InvalidRuns = core.CountInvalidRuns(runs, since, marks)
	var latest *port.RunInfo
	running := false
	for i, run := range runs {
		o := run.Outcome
		running = running || o == nil
		if o != nil && (o.Kind == port.OutcomeNotStarted || o.Kind == port.OutcomeLost && o.NeverConfirmedStarted) {
			continue
		}
		if latest == nil || run.StartedAt.After(latest.StartedAt) || run.StartedAt.Equal(latest.StartedAt) && run.ID > latest.ID {
			latest = &runs[i]
		}
	}
	if latest != nil {
		v.Latest = latest.ID
	}
	if running {
		return v, nil
	}
	info, err := r.agent.Session(r.ctx, r.tx, id)
	if err != nil {
		return nil, err
	}
	v.Ended = info.State == port.SessionStateEnded
	return v, nil
}

// stalls fills the project's open stall records in the order they were
// written, the session of each run found in sessionOf or read from agent.
func (r *reading) stalls(stored []store.Stall, sessionOf map[ids.RunID]ids.SessionID) error {
	for _, st := range stored {
		if st.ClearedAt != nil {
			continue
		}
		v := core.StallView{
			Kind: flow.StallKind(st.Kind), Object: core.ObjectRef{Kind: core.ObjectKind(st.Object.Kind), ID: st.Object.ID},
			Run: st.Run, Since: st.RecordedAt,
		}
		if session, ok := sessionOf[st.Run]; ok {
			v.Session = session
		} else if st.Run != "" {
			run, err := r.agent.Run(r.ctx, r.tx, st.Run)
			if err != nil {
				return err
			}
			v.Session = run.Session
		}
		r.s.ProjectView.Stalls = append(r.s.ProjectView.Stalls, v)
	}
	return nil
}
