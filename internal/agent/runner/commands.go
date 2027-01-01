package runner

import (
	"context"
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/transcript"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// The reasons of an unreadable transcript, one per class. They carry no text
// of the records or of the source that read them.
const (
	reasonNoRecord   = "the host has no record of the run's session"
	reasonNoRun      = "the session's record has no part for the run"
	reasonUnreadable = "the session's record could not be read"
)

// RunCommands returns the commands of run's part of its session's transcript
// records, whole. A run whose part is not found has an empty list when it
// never started a command or its outcome says the session never began, and
// is unreadable otherwise.
func (r *Runner) RunCommands(ctx context.Context, run ids.RunID) (agent.TranscriptCommands, error) {
	rs, err := r.cfg.Store.RunState(ctx, run)
	if err != nil {
		return agent.TranscriptCommands{}, stepFailed(fmt.Sprintf("read the state of run %s", run), err, agent.ErrUnknownRun)
	}
	c, err := transcript.ReadCommands(ctx, r.cfg.Records, rs.Launch.WorkDir, rs.Session.ID, runMark(rs))
	out := agent.TranscriptCommands{Run: run}
	switch {
	case err != nil && ctx.Err() != nil:
		return agent.TranscriptCommands{}, stepFailed(fmt.Sprintf("read the transcript of run %s", run), err)
	case err != nil || c.Status == transcript.StatusUnreadable:
		out.Unreadable, out.Reason = true, reasonUnreadable
	case c.Status == transcript.StatusRead:
		out.Commands = c.List
	case rs.Run.CommandID == "" || rs.Run.Outcome != nil && rs.Run.Outcome.SessionNotBegun:
	case c.Status == transcript.StatusNoRecord:
		out.Unreadable, out.Reason = true, reasonNoRecord
	default:
		out.Unreadable, out.Reason = true, reasonNoRun
	}
	return out, nil
}

// runMark selects rs's run in its session's transcript by the run's first
// input and those of the session's later runs.
func runMark(rs port.RunState) transcript.Mark {
	m := transcript.Mark{FirstInput: firstInput(rs).Text}
	if i := slices.Index(rs.Session.Runs, rs.Run.ID); i >= 0 {
		for _, later := range rs.Session.Runs[i+1:] {
			m.Later = append(m.Later, firstInputText(messageFilePath(rs.Launch.WorkDir, rs.Session.ID, later)))
		}
	}
	return m
}
