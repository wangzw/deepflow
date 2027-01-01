package runner

import (
	"context"
	"errors"
	"path"
	"sync"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/claudecode"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/results"
	"github.com/wangzw/deepflow/internal/agent/transcript"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// exitKilled is the exit code of a process killed by SIGKILL.
const exitKilled = 137

// sessionsDir holds the run directories, relative to a session's work
// directory.
const sessionsDir = ".workflow/sessions"

// runFile names a file of run's directory under the project root, or under
// the service-level fixed directory when project is empty.
func runFile(project ids.ProjectID, session ids.SessionID, run ids.RunID, name string) port.FileRef {
	return port.FileRef{Project: project, Path: path.Join(sessionsDir, string(session), string(run), name)}
}

// endRun is the end procedure of run, called once after its command's output
// ended, with the run's Follower, or with f nil for a run stopped before its
// command or whose command exec does not know; first is the text of the
// run's first input. Failed steps are retried at the retry interval until
// ctx ends; an outcome not recorded by then stays unrecorded. The run's
// cached live output position is dropped on return.
func (r *Runner) endRun(ctx context.Context, run ids.RunID, first string, f *claudecode.Follower) {
	defer r.live.drop(keyOf(ctx, run))
	var rs port.RunState
	if !r.retry(ctx, run, "read the run's state", func() (err error) {
		rs, err = r.cfg.Store.RunState(ctx, run)
		return err
	}) {
		return
	}
	var s claudecode.Summary
	if f != nil {
		s = f.Summary()
	}
	facts := claudecode.Facts{
		StopRequested: !rs.Run.StopRequestedAt.IsZero() || rs.Run.Interrupted || rs.Run.TerminatedByUser,
		Stream:        s,
	}
	command := rs.Run.CommandID != ""
	if command && !r.commandFacts(ctx, rs, &facts) {
		return
	}
	tr := r.readTranscript(ctx, rs, first)
	facts.TranscriptExists = tr.Location.Found
	if tr.Status == transcript.StatusRead {
		facts.Transcript = &claudecode.TranscriptTurn{Ended: tr.Turn.End == transcript.TurnEnded, ErrorCode: tr.Turn.ErrorCode}
	}
	in := port.OutcomeInput{
		Run: run, Outcome: claudecode.Judge(facts), EndedAt: r.cfg.Clock.Now(), Model: s.Model, SessionAfter: agent.SessionIdle,
	}
	in.Cumulative, in.EndValueMissing = endValue(command, s, tr)
	if rs.EndedArchitect == agent.EndedReplyOnly {
		in.SessionAfter = agent.SessionEnded
	}

	sandbox := rs.Session.SandboxID
	suspended := false
	if rs.Run.TerminatedByUser || facts.ExitCode == nil || *facts.ExitCode == exitKilled {
		if sandbox != "" && !r.retry(ctx, run, "suspend the sandbox", func() error {
			return r.cfg.Exec.SuspendSandbox(ctx, sandbox)
		}) {
			return
		}
		suspended = true
	}
	if !r.retry(ctx, run, "record the outcome", func() error { return r.cfg.Store.RecordOutcome(ctx, in) }) {
		return
	}
	r.log.InfoContext(ctx, "runner: run ended", "run", run, "session", rs.Session.ID, "outcome", string(in.Outcome.Kind))
	if err := r.deleteToken(ctx, run); err != nil {
		r.log.WarnContext(ctx, "runner: failed to delete the token credential", "run", run, "error", errorClass(err))
	}
	switch {
	case sandbox == "":
	case in.SessionAfter == agent.SessionEnded:
		r.destroySandbox(ctx, rs.Session.ID, sandbox)
	case suspended, judgement(rs.Session.Kind) && in.Outcome.Kind == agent.OutcomeValidResult:
	default:
		r.suspendIdle(ctx, run, rs.Session.ID)
	}
}

// commandFacts adds exec's report on the run's command and the check of its
// result file to facts; false means ctx ended first.
func (r *Runner) commandFacts(ctx context.Context, rs port.RunState, facts *claudecode.Facts) bool {
	run := rs.Run.ID
	if !r.retry(ctx, run, "read the command's state", func() error {
		st, err := r.cfg.Exec.Command(ctx, rs.Run.CommandID)
		switch {
		case errors.Is(err, port.ErrUnknownCommand):
			facts.Lost = true
		case err != nil:
			return err
		default:
			facts.Lost = st.EndReason == port.EndLost || st.EndReason == port.EndSandboxDestroyed
			facts.NeverConfirmedStarted, facts.ExitCode = st.NeverConfirmedStarted, st.ExitCode
		}
		return nil
	}) {
		return false
	}
	return r.retry(ctx, run, "read the result file", func() error {
		data, err := r.cfg.Exec.ReadFile(ctx, runFile(rs.Session.Owner.Project, rs.Session.ID, run, results.ResultFile))
		switch {
		case errors.Is(err, port.ErrFileNotFound):
			return nil
		case err != nil:
			return err
		}
		facts.ResultFile.Present = true
		res, problems, err := r.cfg.Results.Validate(rs.Run.AllowedKinds, data)
		switch {
		case err != nil:
			r.log.ErrorContext(ctx, "runner: failed to validate the result file", "run", run, "error", errorClass(err))
		case len(problems) > 0:
			facts.ResultFile.Problems = problems
		default:
			facts.ResultFile.Result = &res
		}
		return nil
	})
}

// readTranscript reads run's part of its session's transcript; a failure to
// read it, ctx's end included, reads as unreadable.
func (r *Runner) readTranscript(ctx context.Context, rs port.RunState, first string) transcript.Run {
	tr, err := transcript.ReadRun(ctx, r.cfg.Records, rs.Launch.WorkDir, rs.Session.ID, transcript.Mark{FirstInput: first})
	if err != nil {
		r.log.WarnContext(ctx, "runner: failed to read the transcript", "run", rs.Run.ID, "error", errorClass(err))
		return transcript.Run{Status: transcript.StatusUnreadable}
	}
	if tr.Location.Elsewhere {
		r.log.WarnContext(ctx, "runner: the transcript is not where the work directory puts it", "run", rs.Run.ID, "session", rs.Session.ID)
	}
	return tr
}

// endValue returns the run's end value, or why it has none.
func endValue(command bool, s claudecode.Summary, tr transcript.Run) (*agent.Usage, port.EndValueMissing) {
	switch v := claudecode.EndValue(s); {
	case !command:
		return nil, port.EndValueNotLeft
	case v != nil:
		return v, ""
	case tr.EndValue != nil:
		return tr.EndValue, ""
	case tr.Status == transcript.StatusUnreadable:
		return nil, port.EndValueUnreadable
	}
	return nil, port.EndValueNotLeft
}

// judgement reports whether sessions of kind k give one judgement.
func judgement(k agent.SessionKind) bool {
	return k == agent.KindReviewer || k == agent.KindTriager || k == agent.KindDispatcher
}

// suspendIdle suspends session's sandbox at the session's sandbox turn,
// unless the session runs again or has ended by then. A failed suspension is
// retried at the retry interval until ctx ends.
func (r *Runner) suspendIdle(ctx context.Context, run ids.RunID, session ids.SessionID) {
	r.retry(ctx, run, "suspend the sandbox", func() error {
		release, err := r.sandboxTurn(ctx, session)
		if err != nil {
			return err
		}
		defer release()
		s, err := r.cfg.Store.Session(ctx, nil, session)
		if err != nil || s.State != agent.SessionIdle || s.SandboxID == "" {
			return err
		}
		return r.cfg.Exec.SuspendSandbox(ctx, s.SandboxID)
	})
}

// destroySandbox destroys session's sandbox at the session's sandbox turn; a
// failure is only logged.
func (r *Runner) destroySandbox(ctx context.Context, session ids.SessionID, sandbox ids.SandboxID) {
	release, err := r.sandboxTurn(ctx, session)
	if err != nil {
		return
	}
	defer release()
	if err := r.cfg.Exec.DestroySandbox(ctx, sandbox); err != nil {
		r.log.WarnContext(ctx, "runner: failed to destroy the sandbox", "session", session, "error", errorClass(err))
	}
}

// retry calls fn until it returns nil, logging each failure by class and
// waiting the retry interval; false means ctx ended first.
func (r *Runner) retry(ctx context.Context, run ids.RunID, what string, fn func() error) bool {
	for ctx.Err() == nil {
		err := fn()
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			break
		}
		r.log.WarnContext(ctx, "runner: failed to "+what+"; retrying", "run", run, "error", errorClass(err))
		if !r.sleep(ctx) {
			break
		}
	}
	return false
}

// sessionTurns lets the sandbox steps of one session run one at a time in
// this process. The zero value is ready.
type sessionTurns struct {
	mu    sync.Mutex
	turns map[sessionKey]*sessionTurn
}

type sessionKey struct {
	tenant  tenant.ID
	session ids.SessionID
}

// sessionTurn is held while its channel holds a value; users counts the
// holder and the waiters.
type sessionTurn struct {
	held  chan struct{}
	users int
}

// sandboxTurn waits until no other sandbox step of session, in the tenant of
// ctx, runs in this process and returns the function that ends this step;
// ctx's error when ctx ends first.
func (r *Runner) sandboxTurn(ctx context.Context, session ids.SessionID) (func(), error) {
	t, _ := tenant.FromContext(ctx)
	key, s := sessionKey{t, session}, &r.turns
	s.mu.Lock()
	if s.turns == nil {
		s.turns = map[sessionKey]*sessionTurn{}
	}
	st := s.turns[key]
	if st == nil {
		st = &sessionTurn{held: make(chan struct{}, 1)}
		s.turns[key] = st
	}
	st.users++
	s.mu.Unlock()
	leave := func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if st.users--; st.users == 0 {
			delete(s.turns, key)
		}
	}
	select {
	case st.held <- struct{}{}:
		return func() { <-st.held; leave() }, nil
	case <-ctx.Done():
		leave()
		return nil, ctx.Err()
	}
}
