package modelcheck

import (
	"fmt"
	"maps"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// ActionModel is how the model executes the actions of one kind, in place of
// the kind's handler (core.Handler).
type ActionModel struct {
	// Begin applies to w what beginning an execution of r does, such as
	// starting the run of a session; nil does nothing. A run it puts in
	// w.Runs is then shown as running in the snapshot. r.Begun says an
	// execution under the same key began before and its end is not known,
	// so this one is a resend.
	Begin func(w *World, r ActionRecord) error
	// Outcomes returns the ways an execution of r may end on w, in a fixed
	// order; it does not change w. None means the execution never ends.
	Outcomes func(w *World, r ActionRecord) []Outcome
}

// Outcome is one way an execution may end.
type Outcome struct {
	// Outcome is what the handler returns. Its status is one a handler
	// returns: not retry-limit or not-executed, which the world records
	// itself. It is Uncounted only for a failure of a kind whose props say
	// RetriesByCause.
	Outcome core.ActionOutcome
	// Class is the outcome's budget class, "" for one that is not adverse.
	Class string
	// Effect applies to the world what the execution did besides its
	// outcome; nil does nothing.
	Effect func(w *World) error
}

var sessionRoles = map[core.ActionKind]Role{
	core.ActionStartEngineer:     RoleEngineer,
	core.ActionStartReview:       RoleReview,
	core.ActionExportAndCheckFix: RoleReview,
	core.ActionStartArchitect:    RoleArchitect,
	core.ActionStartDispatcher:   RoleDispatcher,
	core.ActionStartTriage:       RoleTriage,
}

// SessionOf returns the session an action that starts or resumes a session
// is for: the role its kind starts and the action's object (design-flow
// "启动、恢复和结束会话"). It returns false for an action of another kind.
func SessionOf(a core.Action) (Session, bool) {
	role, ok := sessionRoles[a.Kind]
	return Session{Role: role, Object: a.Object}, ok
}

// endRun records, when in is a run's result, that the run's outcome has been
// processed, as the processing line does (core.RunProcessed), and adds that
// write to out; then it ends the run when it is its session's run in
// progress. The snapshot then shows the run on the session's object as
// showRun says and keeps the run in its runs only as showSessions says.
func (w *World) endRun(in core.Input, out *Applied) error {
	if fw, ok := core.RunProcessed(w.Snapshot, in); ok {
		if err := w.flow(fw, out); err != nil {
			return err
		}
	}
	p, ok := in.Payload.(core.RunInput)
	if !ok {
		return nil
	}
	s, ok := w.Sessions[p.Session]
	if !ok || w.Runs[s] != p.Run {
		return nil
	}
	delete(w.Runs, s)
	w.showSessions()
	w.showRun(s.Object)
	return nil
}

// showRun shows the state of the run on o from its runs in progress and the
// current runs of its run records: stop-requested while one of them is asked
// to stop, running while there is one, none otherwise.
func (w *World) showRun(o core.ObjectRef) {
	state := w.runState(o)
	if state == nil {
		return
	}
	runs := w.currentRuns()[o]
	for of, run := range w.Runs {
		if of.Object == o {
			runs = append(runs, run)
		}
	}
	*state = flow.RunNone
	for _, run := range runs {
		if r := w.Snapshot.Runs[run]; r != nil && r.StopAsked {
			*state = flow.RunStopRequested
			return
		}
		*state = flow.RunRunning
	}
}

// currentRuns returns the current runs of the run records of the units,
// tasks and reports of the snapshot, by object.
func (w *World) currentRuns() map[core.ObjectRef][]ids.RunID {
	out := map[core.ObjectRef][]ids.RunID{}
	add := func(o core.ObjectRef, records map[port.SessionKind]core.RunRecord) {
		for _, r := range records {
			if r.Current != "" {
				out[o] = append(out[o], r.Current)
			}
		}
	}
	for id, u := range w.Snapshot.Units {
		add(core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)}, u.Flow.RunRecords)
	}
	for id, t := range w.Snapshot.Tasks {
		add(core.ObjectRef{Kind: core.ObjectTask, ID: string(id)}, t.RunRecords)
	}
	for id, r := range w.Snapshot.Reports {
		add(core.ObjectRef{Kind: core.ObjectReport, ID: string(id)}, r.RunRecords)
	}
	return out
}

// showRunsBegun shows each run in progress that before does not hold as
// running on its session's object, or stop-requested while another run in
// progress on it is asked to stop.
func (w *World) showRunsBegun(before map[Session]ids.RunID) {
	for s, run := range w.Runs {
		if state := w.runState(s.Object); state != nil && before[s] != run {
			*state = flow.RunRunning
		}
	}
	w.showRunStates()
}

// runState returns the snapshot field holding the state of the run on o
// (design-flow "现状的构成"): a unit's for its engineer and review sessions, a
// task's for its architect, a report's for its triage session; nil for the
// project, whose dispatcher run the rules record in ProjectView.DispatcherRun,
// and for an object the snapshot lacks.
func (w *World) runState(o core.ObjectRef) *flow.RunState {
	switch s := w.Snapshot; o.Kind {
	case core.ObjectUnit:
		if u := s.Units[ids.ItemID(o.ID)]; u != nil {
			return &u.Flow.Run
		}
	case core.ObjectTask:
		if t := s.Tasks[ids.ItemID(o.ID)]; t != nil {
			return &t.Run
		}
	case core.ObjectReport:
		if r := s.Reports[ids.ReportID(o.ID)]; r != nil {
			return &r.Run
		}
	}
	return nil
}

// finishResult finishes the action whose result in is when the outcome is
// done or not-executed and is the latest one recorded (design-flow
// "核心数据结构", row 动作记录), and adds it to out.
func (w *World) finishResult(in core.Input, out *Applied) {
	p, ok := in.Payload.(core.ActionResultInput)
	if !ok || p.Outcome.Status != core.StatusDone && p.Outcome.Status != core.StatusNotExecuted {
		return
	}
	i := w.action(p.Action.Key)
	if i < 0 || w.Actions[i].Phase == PhaseFinished || w.Actions[i].Tries != p.Try {
		return
	}
	w.finish(i)
	out.Actions = append(out.Actions, p.Action)
}

// endsExecution reports whether an action whose latest outcome has status s
// is no longer executed automatically.
func endsExecution(s core.ActionStatus) bool {
	return s == core.StatusDone || s == core.StatusNotExecuted || s == core.StatusRetryLimit
}

// executable reports whether the record at i may begin an execution now: it
// waits in PhaseRecorded, its latest outcome did not end automatic
// execution, its next try is due or it waits for a sandbox place, and a
// train operation is the first of its object's train operations whose
// outcome is neither done nor not-executed (design-flow "并发与事务边界").
func (w *World) executable(i int) bool {
	r := w.Actions[i]
	if r.Phase != PhaseRecorded || endsExecution(r.Status) ||
		r.Status != core.StatusNoSandboxPlace && r.NextTryAt.After(w.Snapshot.Now) {
		return false
	}
	if !r.Action.Kind.Props().TrainOperation {
		return true
	}
	for _, e := range w.Actions[:i] {
		if e.Phase != PhaseFinished && e.Action.Kind.Props().TrainOperation && e.Action.Project == r.Action.Project &&
			e.Action.Object == r.Action.Object && e.Status != core.StatusDone && e.Status != core.StatusNotExecuted {
			return false
		}
	}
	return true
}

// begin begins an execution of the record at i as the executor does
// (design-flow "处理一条输入"): a session start that is not a resend is
// re-checked first and, no longer due, ends as not executed; otherwise the
// kind's model applies its begin effects, and the session a start began a
// run of shows the plan version its brief hands over until the start
// finishes. A resend is an execution of a record still Begun, or a start
// whose outcome is unknown. begin returns the session whose start it began
// while that session had a run.
func (w *World) begin(st *Stages, am ActionModel, i int) (*Session, error) {
	r := w.Actions[i]
	resend := r.Begun || r.Status == core.StatusStartUnknown
	if r.Action.Kind.Props().StartsSession && !resend {
		if st.Recheck == nil {
			return nil, fmt.Errorf("no re-check stage for action %s of kind %s", r.Action.Key, r.Action.Kind)
		}
		due, err := st.Recheck(w.Snapshot, r.Action)
		if err != nil {
			return nil, fmt.Errorf("re-checking action %s: %w", r.Action.Key, err)
		}
		if !due {
			w.complete(i, core.ActionOutcome{Status: core.StatusNotExecuted})
			return nil, nil
		}
	}
	var running *Session
	if s, ok := SessionOf(r.Action); ok && !resend {
		if _, busy := w.Runs[s]; busy {
			running = &s
		}
	}
	before := maps.Clone(w.Runs)
	if am.Begin != nil {
		if err := am.Begin(w, r); err != nil {
			return nil, fmt.Errorf("beginning action %s: %w", r.Action.Key, err)
		}
	}
	if s, ok := SessionOf(r.Action); ok {
		if run := w.Runs[s]; run != "" && run != before[s] {
			w.startingWith(r.Action, w.Agent.Runs[run].Session)
		}
	}
	w.Actions[i].Phase, w.Actions[i].Begun, w.Actions[i].Resend = PhaseBegun, true, resend
	w.showRunsBegun(before)
	return running, nil
}

// end ends the execution of the record at i with o: it applies o's effect,
// then records its outcome. It returns an error for an outcome no handler
// returns: a status the world records itself, or Uncounted on an outcome
// other than a failure of a kind that retries by cause.
func (w *World) end(i int, o Outcome) error {
	kind := w.Actions[i].Action.Kind
	switch s := o.Outcome.Status; s {
	case core.StatusDone, core.StatusFailed, core.StatusNoSandboxPlace, core.StatusSandboxBackendUnreachable,
		core.StatusCredentialsMissing, core.StatusStartUnknown:
		if o.Outcome.Uncounted && (s != core.StatusFailed || !kind.Props().RetriesByCause) {
			return fmt.Errorf("uncounted outcome of status %s for action kind %s", s, kind)
		}
	default:
		return fmt.Errorf("outcome of status %q, which no handler returns", s)
	}
	if o.Effect != nil {
		if err := o.Effect(w); err != nil {
			return err
		}
	}
	w.complete(i, o.Outcome)
	return nil
}

// complete records the outcome o of the record at i as the executor does
// (design-flow "错误与失败语义") and queues its result; a done session start
// that handed a plan version gives it to its session. A failure adds to
// Failures and, unless uncounted, to Counted; a counted failure past the
// project's retry limit is recorded as retry-limit. A resend that o ended
// before the downstream call keeps Begun, so the next execution is a resend
// too. The next try is o's retry time when it is later than now, otherwise
// at once. The action stays unfinished until a result that finishes it is
// read.
func (w *World) complete(i int, o core.ActionOutcome) {
	r := &w.Actions[i]
	begun := r.Resend && reachedNothing(o)
	r.Tries++
	if o.Status == core.StatusFailed {
		r.Failures++
		if !o.Uncounted {
			r.Counted++
			if r.Counted > w.Snapshot.ProjectView.Policy.Loops.ActionRetries {
				o.Status = core.StatusRetryLimit
			}
		}
	}
	r.Phase, r.Status, r.Begun, r.Resend, r.NextTryAt = PhaseRecorded, o.Status, begun, false, time.Time{}
	if !endsExecution(o.Status) && o.RetryAt.After(w.Snapshot.Now) {
		r.NextTryAt = o.RetryAt
	}
	if o.Status == core.StatusDone && r.Action.Kind.Props().StartsSession {
		w.startedWith(o)
	}
	p := core.ActionResultInput{Action: r.Action.Ref(), Outcome: o, Try: r.Tries}
	w.Pending = append(w.Pending, core.Input{
		Kind: core.InputActionResult, Identity: p.Identity(), Project: r.Action.Project, At: w.Snapshot.Now, Payload: p,
	})
}

// reachedNothing reports whether the outcome o a handler returned ended its
// execution before the downstream call: a wait for a place, the backend or a
// credential, or a failure that started nothing.
func reachedNothing(o core.ActionOutcome) bool {
	switch o.Status {
	case core.StatusNoSandboxPlace, core.StatusSandboxBackendUnreachable, core.StatusCredentialsMissing:
		return true
	}
	return o.NothingStarted
}

// restart is a restart of the service: every begun execution goes back to
// PhaseRecorded and keeps Begun, so it is sent again under the same key
// without the re-check, and the whole project is decided again before the
// next input (design-flow "处理一条输入").
func (w *World) restart(st *Stages) (*Step, error) {
	for i := range w.Actions {
		if w.Actions[i].Phase == PhaseBegun {
			w.Actions[i].Phase, w.Actions[i].Resend = PhaseRecorded, false
		}
	}
	step := &Step{Objects: w.wholeObjects()}
	return step, w.nextStage(st, step)
}
