package modelcheck

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Agent is agent's record of the world's sessions and runs (design-flow
// "启动、恢复和结束会话"), without the runs that can no longer change what
// the snapshot shows (showSessions).
type Agent struct {
	Sessions map[ids.SessionID]AgentSession
	Runs     map[ids.RunID]AgentRun
}

// RunSessions records the session of every run the worlds of one
// exploration began, for the routing stage, which asks about runs the worlds
// no longer keep (showSessions) as the router asks agent about any run. A
// run's identifier comes from the key of the action that started it, and
// that action fixes the session, so a run has the same session in every
// world: the record is shared by a world and its copies and left out of the
// key.
type RunSessions struct{ runs map[ids.RunID]ids.SessionID }

// Session returns the session of run and whether the record holds run.
func (t *RunSessions) Session(run ids.RunID) (ids.SessionID, bool) {
	if t == nil {
		return "", false
	}
	s, ok := t.runs[run]
	return s, ok
}

// began records that run is a run of session, creating the record on the
// first run. It panics when the record holds run under another session,
// which would make the record unsound.
func (w *World) began(run ids.RunID, session ids.SessionID) {
	if w.Began == nil {
		w.Began = &RunSessions{}
	}
	if s, ok := w.Began.runs[run]; ok && s != session {
		panic(fmt.Sprintf("modelcheck: run %s began in session %s and in session %s", run, s, session))
	}
	put(&w.Began.runs, run, session)
}

// routing returns s as the routing stage reads it: each run the record holds
// that s does not, of a session s holds, is shown as an ended run of that
// session without an outcome. s itself is not changed.
func (w *World) routing(s *core.Snapshot) *core.Snapshot {
	var c *core.Snapshot
	for run, session := range w.Began.all() {
		if s.Runs[run] != nil || s.Sessions[session] == nil {
			continue
		}
		if c == nil {
			x := *s
			x.Runs = maps.Clone(s.Runs)
			if x.Runs == nil {
				x.Runs = map[ids.RunID]*core.RunView{}
			}
			c = &x
		}
		c.Runs[run] = &core.RunView{ID: run, Session: session, Ended: true}
	}
	if c == nil {
		return s
	}
	return c
}

// all returns the runs the record holds by identifier, nil for no record.
func (t *RunSessions) all() map[ids.RunID]ids.SessionID {
	if t == nil {
		return nil
	}
	return t.runs
}

// AgentSession is one session as agent records it.
type AgentSession struct {
	// Of is the session's role and object.
	Of Session
	// Ended says the session has ended.
	Ended bool
	// Runs are the session's runs the world keeps, in the order they began.
	Runs []ids.RunID
	// Counted are the runs of Runs its count of runs without a valid result
	// adds up, in the order they ended.
	Counted []ids.RunID
	// PlanVersion is the plan version the latest done start of the session
	// that recorded one handed it, 0 when none did.
	PlanVersion int
	// StartingPlanVersion is the plan version the brief of the unfinished
	// start that began the session's latest run hands over, from the
	// start's first execution until it finishes; 0 when there is none or
	// the brief carries none.
	StartingPlanVersion int
}

// AgentRun is one run as agent records it.
type AgentRun struct {
	Session ids.SessionID
	// Submission is the submission a review session's run judges, empty for
	// other runs.
	Submission ids.SubmissionID
	StartedAt  time.Time
	// Outcome is how the run ended, nil while it runs.
	Outcome *port.Outcome
	// StopAsked says a message to stop the run was sent.
	StopAsked bool
}

var sessionKinds = map[Role]port.SessionKind{
	RoleEngineer:   port.SessionKindEngineer,
	RoleReview:     port.SessionKindReviewer,
	RoleArchitect:  port.SessionKindArchitect,
	RoleDispatcher: port.SessionKindDispatcher,
	RoleTriage:     port.SessionKindTriager,
}

// SessionKind returns the kind agent gives a session of the role, empty for
// a role the engine does not manage.
func (r Role) SessionKind() port.SessionKind { return sessionKinds[r] }

func roleOf(k port.SessionKind) (Role, bool) {
	for r, kind := range sessionKinds {
		if kind == k {
			return r, true
		}
	}
	return "", false
}

// BeginRun records that agent began the run of session, a session of of,
// now: it registers the session the first time, records the run as started
// now and puts it in w.Runs, where it stays until its result is processed.
// submission is the submission a review session's run judges, empty for
// every other run. An ended session of an architect takes the run and stays
// ended, as agent resumes the architect of an ended task only to answer
// (design-agent "UML 图"). It returns an error for a role the engine does
// not manage, an ended session of another role, a session registered with
// another role or object, or a run identifier the world holds; the world is
// then unchanged.
// It records the run's session in w.Began and panics when w.Began holds the
// run under another session.
func (w *World) BeginRun(session ids.SessionID, of Session, run ids.RunID, submission ids.SubmissionID) error {
	rec, known := w.Agent.Sessions[session]
	if !known {
		rec = AgentSession{Of: of}
	}
	registered, started := w.Sessions[session]
	_, inUse := w.Agent.Runs[run]
	switch {
	case of.Role.SessionKind() == "":
		return fmt.Errorf("run %s of session %s of role %q", run, session, of.Role)
	case rec.Of != of || started && registered != of:
		return fmt.Errorf("session %s is not a %s session of %s %s", session, of.Role, of.Object.Kind, of.Object.ID)
	case rec.Ended && of.Role != RoleArchitect:
		return fmt.Errorf("session %s has ended", session)
	case inUse:
		return fmt.Errorf("run %s is in use", run)
	}
	w.began(run, session)
	rec.Runs = append(slices.Clip(rec.Runs), run)
	put(&w.Agent.Sessions, session, rec)
	put(&w.Agent.Runs, run, AgentRun{Session: session, Submission: submission, StartedAt: w.Snapshot.Now})
	put(&w.Sessions, session, of)
	put(&w.Runs, of, run)
	w.showSessions()
	return nil
}

// EndRun records that agent ended run now with o (design-flow
// "启动、恢复和结束会话", the outcome table): from now on the snapshot shows
// the run ended with o and its session's count takes it in, as agent records
// the end before the processing line reads it. The run stays in w.Runs until
// the input EndRun returns is processed: the run's result as the processing
// line reads it, o's result decoded with kinds.Decode, for the caller to
// make pending. It returns an error for a run the world does not hold or
// that has ended, and for a result kinds.Decode refuses; the world is then
// unchanged.
func (w *World) EndRun(run ids.RunID, o port.Outcome) (core.Input, error) {
	r, ok := w.Agent.Runs[run]
	switch {
	case !ok:
		return core.Input{}, fmt.Errorf("run %s is not the world's", run)
	case r.Outcome != nil:
		return core.Input{}, fmt.Errorf("run %s has ended", run)
	}
	p := core.RunInput{Run: run, Session: r.Session, Submission: r.Submission, Outcome: cloneOf(o)}
	if o.Result != nil {
		var err error
		if p.Result, err = kinds.Decode(o.Result.Raw); err != nil {
			return core.Input{}, fmt.Errorf("result of run %s: %w", run, err)
		}
	}
	in := core.Input{Kind: core.InputRunOutcome, Identity: p.Identity(), Project: w.Snapshot.Project, At: w.Snapshot.Now, Payload: p}
	if err := in.Validate(); err != nil {
		return core.Input{}, err
	}
	o = cloneOf(o)
	r.Outcome = &o
	w.Agent.Runs[run] = r
	rec := w.Agent.Sessions[r.Session]
	rec.Counted = w.counted(append(slices.Clip(rec.Counted), run))
	w.Agent.Sessions[r.Session] = rec
	w.showSessions()
	return in, nil
}

// EndSession records that agent ended session. It returns an error for a
// session the world does not hold.
func (w *World) EndSession(session ids.SessionID) error {
	rec, ok := w.Agent.Sessions[session]
	if !ok {
		return fmt.Errorf("session %s is not the world's", session)
	}
	rec.Ended = true
	w.Agent.Sessions[session] = rec
	w.showSessions()
	return nil
}

// StopAsked records that a message to stop run was sent (design-flow
// "停下来的办法"). It returns an error for a run the world does not hold.
func (w *World) StopAsked(run ids.RunID) error {
	r, ok := w.Agent.Runs[run]
	if !ok {
		return fmt.Errorf("run %s is not the world's", run)
	}
	r.StopAsked = true
	w.Agent.Runs[run] = r
	w.showSessions()
	return nil
}

// seedAgent takes the snapshot's sessions and runs as agent's records, each
// run's session also in w.Began. A run not ended is in progress and in
// w.Runs. A session's runs began in the order of their start times, its
// latest run last among equal ones and then by identifier, and its ended
// runs ended in that order. A session of a kind
// the engine does not manage, the assistant's, a run of a session the
// snapshot lacks, a run whose Ended and Outcome disagree and a second run in
// progress of one session are errors.
func (w *World) seedAgent() error {
	s := w.Snapshot
	for _, id := range slices.Sorted(maps.Keys(s.Sessions)) {
		v := s.Sessions[id]
		role, ok := roleOf(v.Role)
		if !ok {
			return fmt.Errorf("session %s of kind %q, which the engine does not manage", id, v.Role)
		}
		of := Session{Role: role, Object: v.Object}
		put(&w.Agent.Sessions, id, AgentSession{Of: of, Ended: v.Ended, PlanVersion: v.PlanVersion, StartingPlanVersion: v.StartingPlanVersion})
		put(&w.Sessions, id, of)
	}
	latest := func(r *core.RunView) int {
		if v := s.Sessions[r.Session]; v != nil && v.Latest == r.ID {
			return 1
		}
		return 0
	}
	runs := slices.SortedFunc(maps.Values(s.Runs), func(a, b *core.RunView) int {
		return cmp.Or(a.StartedAt.Compare(b.StartedAt), cmp.Compare(latest(a), latest(b)), strings.Compare(string(a.ID), string(b.ID)))
	})
	for _, r := range runs {
		rec, ok := w.Agent.Sessions[r.Session]
		switch {
		case !ok:
			return fmt.Errorf("run %s of session %s, which the snapshot lacks", r.ID, r.Session)
		case r.Ended != (r.Outcome != nil):
			return fmt.Errorf("run %s ended %v with outcome %v", r.ID, r.Ended, r.Outcome)
		}
		w.began(r.ID, r.Session)
		rec.Runs = append(rec.Runs, r.ID)
		put(&w.Agent.Runs, r.ID, AgentRun{Session: r.Session, StartedAt: r.StartedAt, Outcome: cloneOf(r.Outcome), StopAsked: r.StopAsked})
		if r.Ended {
			rec.Counted = append(rec.Counted, r.ID)
		} else {
			if _, busy := w.Runs[rec.Of]; busy {
				return fmt.Errorf("a second run %s in progress of the %s session of %s %s", r.ID, rec.Of.Role, rec.Of.Object.Kind, rec.Of.Object.ID)
			}
			put(&w.Runs, rec.Of, r.ID)
		}
		w.Agent.Sessions[r.Session] = rec
	}
	for id, rec := range w.Agent.Sessions {
		rec.Counted = w.counted(rec.Counted)
		w.Agent.Sessions[id] = rec
	}
	return nil
}

// sameSessions returns an error naming the first session of s whose latest
// run or count of runs without a valid result is not what its runs give.
func (w *World) sameSessions(s *core.Snapshot) error {
	for _, id := range slices.Sorted(maps.Keys(s.Sessions)) {
		want, got := s.Sessions[id], w.Snapshot.Sessions[id]
		if got.Latest != want.Latest || got.InvalidRuns != want.InvalidRuns {
			return fmt.Errorf("session %s shows the latest run %q and %d runs without a valid result, its runs give %q and %d",
				id, want.Latest, want.InvalidRuns, got.Latest, got.InvalidRuns)
		}
	}
	return nil
}

// showSessions drops the runs that can no longer change what the snapshot
// shows and fills the snapshot's Sessions and Runs from agent's records, as
// the loader fills them (IF-0351-3). A run is kept while it runs, until its
// result is processed, while it is its session's newest run, which the
// start that began it may still name and which orders the sessions of its
// object whatever its outcome (core.SessionOf), while it is the session's
// latest run or the newest ended one that confirmed its start, and while its
// session's count adds it up. Sessions show their latest run, the newest that
// confirmed its start, a run in progress included, their count and their plan
// versions. A run shows as asked to stop once a stop-run action of it is
// recorded, and the run on the object of a run in progress as stop-requested
// while one of the object's runs in progress is asked (showRunStates). A
// world without agent's records leaves the snapshot's sessions and runs as
// they are.
func (w *World) showSessions() {
	if len(w.Agent.Sessions) == 0 {
		return
	}
	s := w.Snapshot
	if s.Sessions == nil {
		s.Sessions = map[ids.SessionID]*core.SessionView{}
	}
	if s.Runs == nil {
		s.Runs = map[ids.RunID]*core.RunView{}
	}
	clear(s.Sessions)
	clear(s.Runs)
	asked := map[ids.RunID]bool{}
	for _, r := range w.Actions {
		if r.Action.Kind != core.ActionStopRun {
			continue
		}
		if p, err := core.DecodeStopRun(r.Action); err == nil {
			asked[p.Run] = true
		}
	}
	for id, rec := range w.Agent.Sessions {
		latest, ended := w.latest(rec)
		var kept []ids.RunID
		for i, run := range rec.Runs {
			r := w.Agent.Runs[run]
			newest := i == len(rec.Runs)-1
			if r.Outcome != nil && !newest && w.Runs[rec.Of] != run && run != latest && run != ended && !slices.Contains(rec.Counted, run) {
				delete(w.Agent.Runs, run)
				continue
			}
			kept = append(kept, run)
			s.Runs[run] = &core.RunView{
				ID: run, Session: id, StartedAt: r.StartedAt, Ended: r.Outcome != nil, StopAsked: r.StopAsked || asked[run], Outcome: cloneOf(r.Outcome),
			}
		}
		rec.Runs = kept
		w.Agent.Sessions[id] = rec
		s.Sessions[id] = &core.SessionView{
			Role: rec.Of.Role.SessionKind(), Object: rec.Of.Object, Ended: rec.Ended, Latest: latest, InvalidRuns: w.countOf(rec.Counted),
			PlanVersion: rec.PlanVersion, StartingPlanVersion: rec.StartingPlanVersion,
		}
	}
	w.showRunStates()
}

// showRunStates shows the run on the object of each run in progress and of
// each current run of a run record as the loader does: stop-requested while
// one of those runs of the object is asked to stop, otherwise running. An
// object that shows no run and has no current run is left as it is.
func (w *World) showRunStates() {
	asked := map[core.ObjectRef]bool{}
	for of, run := range w.Runs {
		r := w.Snapshot.Runs[run]
		asked[of.Object] = asked[of.Object] || r != nil && r.StopAsked
	}
	current := w.currentRuns()
	for o, runs := range current {
		for _, run := range runs {
			r := w.Snapshot.Runs[run]
			asked[o] = asked[o] || r != nil && r.StopAsked
		}
	}
	for o, stop := range asked {
		switch state := w.runState(o); {
		case state == nil || *state == flow.RunNone && len(current[o]) == 0:
		case stop:
			*state = flow.RunStopRequested
		default:
			*state = flow.RunRunning
		}
	}
}

// startedWith takes the plan version a done start's data o gives to its
// session; data that records no version or does not decode, or names a
// session the world does not hold, changes nothing.
func (w *World) startedWith(o core.ActionOutcome) {
	st, err := core.DecodeSessionStarted(o)
	rec, ok := w.Agent.Sessions[st.Session]
	if err != nil || !ok || st.PlanVersion == 0 {
		return
	}
	rec.PlanVersion = st.PlanVersion
	w.Agent.Sessions[st.Session] = rec
	w.showSessions()
}

// startingWith gives session, whose run the start a began, the plan version
// a's brief hands over; a brief that does not decode gives none.
func (w *World) startingWith(a core.Action, session ids.SessionID) {
	b, err := core.DecodeSessionBrief(a)
	rec, ok := w.Agent.Sessions[session]
	if err != nil || !ok {
		return
	}
	rec.StartingPlanVersion = b.PlanVersion
	w.Agent.Sessions[session] = rec
	w.showSessions()
}

// startFinished takes back the plan version the finished start a gave: from
// every session of its role on its object, as an object has one unfinished
// start at a time.
func (w *World) startFinished(a core.Action) {
	of, ok := SessionOf(a)
	if !ok {
		return
	}
	var changed bool
	for id, rec := range w.Agent.Sessions {
		if rec.Of == of && rec.StartingPlanVersion != 0 {
			rec.StartingPlanVersion, changed = 0, true
			w.Agent.Sessions[id] = rec
		}
	}
	if changed {
		w.showSessions()
	}
}

// latest returns the newest run of rec that confirmed its start, a run in
// progress included, and the newest ended one; a run that did not start and
// one lost before confirming its start confirmed nothing.
func (w *World) latest(rec AgentSession) (latest, ended ids.RunID) {
	for _, run := range slices.Backward(rec.Runs) {
		o := w.Agent.Runs[run].Outcome
		if o != nil && (o.Kind == port.OutcomeNotStarted || o.Kind == port.OutcomeLost && o.NeverConfirmedStarted) {
			continue
		}
		if latest == "" {
			latest = run
		}
		if o != nil {
			return latest, run
		}
	}
	return latest, ""
}

// counted returns the runs of ended, in the order they ended, whose removal
// lowers the count: the runs the count adds up. Runs a session ends later
// come before all of them in the count, so no other run of ended can change
// its count again (core.CountInvalidRuns).
func (w *World) counted(ended []ids.RunID) []ids.RunID {
	n := w.countOf(ended)
	var kept []ids.RunID
	for i, run := range ended {
		if w.countOf(slices.Delete(slices.Clone(ended), i, i+1)) < n {
			kept = append(kept, run)
		}
	}
	return kept
}

// countOf is core.CountInvalidRuns over the runs of ended, which ended in
// its order, with the unconcluded marks of unconcluded. The world's clock
// moves only with its timers, so runs end and stall records are cleared at
// equal times: each run ends at its place in ended, the order agent's clock
// gives, and the runs that ended before the latest clearing of the session's
// no-valid-result stall record are not in it (restartCount).
func (w *World) countOf(ended []ids.RunID) int {
	runs := make([]port.RunInfo, len(ended))
	for i, run := range ended {
		r := w.Agent.Runs[run]
		runs[i] = port.RunInfo{ID: run, Session: r.Session, StartedAt: r.StartedAt, EndedAt: time.Unix(int64(i+1), 0), Outcome: r.Outcome}
	}
	return core.CountInvalidRuns(runs, time.Time{}, w.unconcluded())
}

// unconcluded returns the runs with a valid result that the count takes as
// runs without one: the runs of the architects the records of the project's
// tasks mark as not concluding their matter. It is the one place the count
// gets them from.
func (w *World) unconcluded() map[ids.RunID]bool {
	var out map[ids.RunID]bool
	for _, t := range w.Snapshot.Tasks {
		for _, run := range t.Unconcluded {
			put(&out, run, true)
		}
	}
	return out
}

// recount takes the count of each session of o again after o's record
// changed its marks: the runs marked, which ended before their mark was
// written, join the runs the count adds up, and a cleared mark no longer
// counts.
func (w *World) recount(o core.ObjectRef, marked []ids.RunID) {
	for id, rec := range w.Agent.Sessions {
		if rec.Of.Object != o {
			continue
		}
		var ended []ids.RunID
		for _, run := range rec.Runs {
			if r := w.Agent.Runs[run]; r.Outcome != nil && (slices.Contains(rec.Counted, run) || slices.Contains(marked, run)) {
				ended = append(ended, run)
			}
		}
		rec.Counted = w.counted(ended)
		w.Agent.Sessions[id] = rec
	}
	w.showSessions()
}

// restartCount starts the count of session's runs without a valid result
// again, as clearing its no-valid-result stall record does.
func (w *World) restartCount(session ids.SessionID) {
	if rec, ok := w.Agent.Sessions[session]; ok {
		rec.Counted = nil
		w.Agent.Sessions[session] = rec
	}
}
