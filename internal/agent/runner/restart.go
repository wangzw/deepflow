package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/claudecode"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/results"
	"github.com/wangzw/deepflow/internal/agent/transcript"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Recover takes up, in the tenant of ctx, the runs a service restart left
// open and the sandbox suspensions it missed. Before it returns, each open
// run is classified with at most one exec call, and the redo of a run
// without a command has taken the run's launch guard; the rest runs on the
// runner's goroutines, where a failed step is retried at the retry interval.
// The error says that the open runs or the idle sessions could not be listed.
func (r *Runner) Recover(ctx context.Context) error {
	runs, err := r.cfg.Store.OpenRuns(ctx)
	if err != nil {
		return stepFailed("list the open runs", err)
	}
	for _, rs := range runs {
		r.recoverRun(ctx, rs)
	}
	idle, err := r.cfg.Store.Sessions(ctx, nil, agent.SessionQuery{States: []agent.SessionState{agent.SessionIdle}})
	if err != nil {
		return stepFailed("list the idle sessions", err)
	}
	for _, s := range idle {
		if s.SandboxID != "" && len(s.Runs) > 0 {
			r.background(ctx, func(ctx context.Context) { r.suspendMissed(ctx, s) })
		}
	}
	return nil
}

// background runs fn on the runner's goroutines, as a processing line under
// an identifier of its own, until fn returns or the runner closes; false
// means the runner is closed.
func (r *Runner) background(ctx context.Context, fn func(ctx context.Context)) bool {
	return r.startLine(ctx, ids.New[ids.RunID](), workerFunc(fn))
}

func (r *Runner) recoverRun(ctx context.Context, rs port.RunState) {
	if rs.Run.CommandID == "" {
		held := make(chan struct{})
		var once sync.Once
		hold := func() { once.Do(func() { close(held) }) }
		if r.background(ctx, func(ctx context.Context) { defer hold(); r.redo(ctx, rs.Run.ID, hold) }) {
			<-held
		}
		return
	}
	st, err := r.cfg.Exec.Command(ctx, rs.Run.CommandID)
	r.background(ctx, func(ctx context.Context) { r.takeUp(ctx, rs, st, err) })
}

// redo runs launch steps 2 to 5 of run again with the restart flag, under
// the launch guard a repeated Start with the same key waits on; hold is
// called once the guard is taken or was waited for. A launch that fails
// without a certain answer is retried; one that fails with
// agent.ErrInvalidRequest, which no retry changes, ends the run as a
// refusal does.
func (r *Runner) redo(ctx context.Context, run ids.RunID, hold func()) {
	r.retry(ctx, run, "redo the launch", func() error {
		_, err := r.launchOnce(ctx, run, func() (agent.Started, error) {
			hold()
			rs, err := r.cfg.Store.RunState(ctx, run)
			if err != nil {
				return agent.Started{}, stepFailed(fmt.Sprintf("read the state of run %s", run), err)
			}
			started, err := r.continueLaunch(ctx, rs, "", true)
			if !errors.Is(err, agent.ErrInvalidRequest) {
				return started, err
			}
			return r.redoRefused(ctx, run, err)
		})
		hold()
		if errors.As(err, new(*agent.NotStartedError)) {
			return nil
		}
		return err
	})
}

// redoRefused ends run, whose redo failed with cause before exec was asked
// for the command, as a certain refusal: stopped when a stop was recorded,
// otherwise not started with a fixed detail. The sandbox the redo may have
// made available is the one the session records.
func (r *Runner) redoRefused(ctx context.Context, run ids.RunID, cause error) (agent.Started, error) {
	r.log.WarnContext(ctx, "runner: the launch cannot be redone", "run", run, "error", errorClass(cause))
	rs, err := r.cfg.Store.RunState(ctx, run)
	if err != nil {
		return agent.Started{}, stepFailed(fmt.Sprintf("read the state of run %s", run), err)
	}
	rf := refusal{reason: agent.NotStartedSandboxUnavailable, detail: detailRedoRefused}
	return r.refused(ctx, rs, rf, rs.Session.SandboxID, true)
}

// refused ends rs's run, whose command certainly did not start: stopped when
// a redo after a restart finds a stop recorded, otherwise not started.
func (r *Runner) refused(ctx context.Context, rs port.RunState, rf refusal, sandbox ids.SandboxID, restart bool) (agent.Started, error) {
	if restart {
		rec, err := r.cfg.Store.Run(ctx, nil, rs.Run.ID)
		if err != nil {
			return agent.Started{}, stepFailed(fmt.Sprintf("read run %s", rs.Run.ID), err)
		}
		if stopRecorded(rec) {
			r.endWithoutCommand(ctx, rs)
			return agent.Started{Session: rs.Session.ID, Run: rs.Run.ID}, nil
		}
	}
	return agent.Started{}, r.notStarted(ctx, rs, rf, sandbox)
}

// takeUp goes on from exec's answer about rs's command; while exec cannot
// tell, it asks again at the retry interval.
func (r *Runner) takeUp(ctx context.Context, rs port.RunState, st port.CommandStatus, err error) {
	run, first := rs.Run.ID, firstInput(rs)
	for {
		switch {
		case errors.Is(err, port.ErrUnknownCommand):
			r.endRun(ctx, run, first.Text, nil)
			return
		case err != nil:
			r.log.WarnContext(ctx, "runner: failed to read the command's state; retrying", "run", run, "error", errorClass(err))
		case st.State == port.CommandEnded:
			if f, _, ok := r.replay(ctx, rs, true); ok {
				r.endRun(ctx, run, first.Text, f)
			}
			return
		case st.BackendReachable:
			r.resumeLine(ctx, rs, first)
			return
		}
		if !r.sleep(ctx) {
			return
		}
		st, err = r.cfg.Exec.Command(ctx, rs.Run.CommandID)
	}
}

// resumeLine hands rs's running command, replayed, to a resumed processing
// line, then delivers the stop levels the run has recorded, as a launch does
// once its line runs: the service may have stopped after recording a level
// and before delivering it, and the line writes the stop message only when
// it is not registered yet.
func (r *Runner) resumeLine(ctx context.Context, rs port.RunState, first port.Message) {
	f, from, ok := r.replay(ctx, rs, false)
	if !ok {
		return
	}
	run, cmd := rs.Run.ID, rs.Run.CommandID
	if !r.followRun(ctx, lineSpec{
		Run: run, Session: rs.Session.ID, Kind: rs.Session.Kind, Command: cmd, First: first, Follower: f,
		Resumed: true, From: from, Interrupted: rs.Run.Interrupted,
		Stopped: slices.ContainsFunc(rs.Messages, func(m port.MessageState) bool { return m.Purpose == agent.PurposeStop }),
		End:     func(ctx context.Context, f *claudecode.Follower) { r.endRun(ctx, run, first.Text, f) },
	}) {
		return
	}
	r.deliverLateStops(ctx, run, cmd)
}

// replay feeds the saved stdout of rs's command to a new Follower on which
// every message of rs is pending as an uncertain write, and returns it with
// the offset where a processing line goes on, the unfinished last line left
// unread unless final. A failed read replays again after the retry interval;
// false means ctx ended first.
func (r *Runner) replay(ctx context.Context, rs port.RunState, final bool) (*claudecode.Follower, int64, bool) {
	run := rs.Run.ID
	var (
		f         *claudecode.Follower
		from      int64
		gap       bool
		confirmed []agent.MessageID
	)
	if !r.retry(ctx, run, "replay the output", func() (err error) {
		f = claudecode.NewFollower()
		for _, m := range rs.Messages {
			f.Wrote(claudecode.Pending{ID: m.ID, UUID: claudecode.MessageUUID(run, m.ID), Purpose: m.Purpose, Uncertain: true})
		}
		from, gap, confirmed, err = r.readSaved(ctx, rs.Run.CommandID, f, final)
		if errors.Is(err, port.ErrUnknownCommand) {
			return nil
		}
		return err
	}) {
		return nil, 0, false
	}
	stored := map[agent.MessageID]bool{}
	for _, m := range rs.Messages {
		if !m.ConfirmedAt.IsZero() {
			stored[m.ID] = true
			f.Confirm(m.ID)
		}
	}
	for _, id := range confirmed {
		if !stored[id] {
			r.recordConfirmed(ctx, run, id)
		}
	}
	if gap {
		r.gapEvidence(ctx, rs, f)
	}
	return f, from, true
}

// readSaved feeds the saved stdout of cmd to f. It returns the offset where
// a processing line goes on, whether a gap came and the messages the lines
// confirmed; with final the unfinished last line is fed too.
func (r *Runner) readSaved(ctx context.Context, cmd ids.CommandID, f *claudecode.Follower, final bool) (int64, bool, []agent.MessageID, error) {
	rd, err := r.cfg.Exec.OpenOutput(ctx, cmd, agent.OutputStdout, 0, false)
	if err != nil {
		return 0, false, nil, err
	}
	defer func() { _ = rd.Close() }()
	s := splitter{max: maxLineSize}
	var (
		pos       int64
		gap       bool
		confirmed []agent.MessageID
	)
	feed := func(evs []outputEvent) {
		for _, ev := range evs {
			switch {
			case ev.gap:
				gap = true
				f.Gap()
			case ev.line != nil:
				if step, err := f.Line(ev.line); err == nil {
					confirmed = append(confirmed, step.Confirmed...)
				}
			}
		}
	}
	for {
		it, err := rd.Next(ctx)
		switch {
		case errors.Is(err, io.EOF):
			if final {
				feed(s.end())
			} else if start, ok := s.unfinished(); ok {
				pos = start
			}
			return pos, gap, confirmed, nil
		case err != nil:
			return 0, false, nil, err
		}
		pos = itemEnd(it)
		feed(s.push(it))
	}
}

// gapEvidence confirms on f the pending messages of rs's run that the
// session's transcript shows read, and ends f's turn when the transcript
// shows its last turn over or the result file passes the check. It returns
// the messages it confirmed.
func (r *Runner) gapEvidence(ctx context.Context, rs port.RunState, f *claudecode.Follower) []agent.MessageID {
	run := rs.Run.ID
	tr := r.readTranscript(ctx, rs, firstInput(rs).Text)
	var (
		confirmed []agent.MessageID
		later     []transcript.Message
		laterIDs  []agent.MessageID
	)
	confirm := func(id agent.MessageID) {
		if f.Confirm(id) {
			r.recordConfirmed(ctx, run, id)
			confirmed = append(confirmed, id)
		}
	}
	for _, m := range rs.Messages {
		switch {
		case m.Purpose != agent.PurposeFirstInput:
			later = append(later, transcript.Message{Text: m.Text, UUID: claudecode.MessageUUID(run, m.ID)})
			laterIDs = append(laterIDs, m.ID)
		case tr.Status == transcript.StatusRead:
			confirm(m.ID)
		}
	}
	for i, reading := range tr.Delivery(later) {
		if reading == transcript.ReadingRead {
			confirm(laterIDs[i])
		}
	}
	if turnOver(tr.Turn.End) || r.resultValid(ctx, rs) {
		f.EndTurn()
	}
	return confirmed
}

// turnOver reports whether end says that the transcript's last turn is over;
// a transcript that could not be read says nothing.
func turnOver(end transcript.TurnEnd) bool {
	return end == transcript.TurnEnded || end == transcript.TurnInterrupted || end == transcript.TurnAPIError
}

// resultValid reports whether rs's run has a result file that passes the
// check against the run's allowed kinds.
func (r *Runner) resultValid(ctx context.Context, rs port.RunState) bool {
	data, err := r.cfg.Exec.ReadFile(ctx, runFile(rs.Session.Owner.Project, rs.Session.ID, rs.Run.ID, results.ResultFile))
	if err != nil {
		if !errors.Is(err, port.ErrFileNotFound) {
			r.log.WarnContext(ctx, "runner: failed to read the result file", "run", rs.Run.ID, "error", errorClass(err))
		}
		return false
	}
	_, problems, err := r.cfg.Results.Validate(rs.Run.AllowedKinds, data)
	return err == nil && len(problems) == 0
}

func (r *Runner) recordConfirmed(ctx context.Context, run ids.RunID, msg agent.MessageID) {
	if err := r.cfg.Store.RecordMessageConfirmed(ctx, run, msg, r.cfg.Clock.Now()); err != nil {
		r.log.WarnContext(ctx, "runner: failed to record a confirmation", "run", run, "error", errorClass(err))
	}
}

// suspendMissed suspends the sandbox of the idle session s unless its latest
// run is a judgement session's valid result, whose sandbox is destroyed when
// the session ends.
func (r *Runner) suspendMissed(ctx context.Context, s agent.SessionRecord) {
	latest := s.Runs[len(s.Runs)-1]
	var rec agent.RunRecord
	if !r.retry(ctx, latest, "read the latest run", func() (err error) {
		rec, err = r.cfg.Store.Run(ctx, nil, latest)
		return err
	}) {
		return
	}
	if judgement(s.Kind) && rec.Outcome != nil && rec.Outcome.Kind == agent.OutcomeValidResult {
		return
	}
	r.suspendIdle(ctx, latest, s.ID)
}
