package executor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/vislake/speed/pkg/log"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/port"
	"github.com/wangzw/deepflow/internal/train/steps"
)

const (
	outputChunk    = 1 << 20
	maxCheckOutput = 1 << 20
)

// stepEnd is how the command of a script step ended: with its result document, or, when lost is set, without one.
type stepEnd struct {
	doc steps.Document
	// lost is why the step ended without a document: lost, timed_out, never_started, output_gap, no_result or
	// invalid_request.
	lost         string
	neverStarted bool
}

// outcome is what the log and the last error say of e: the document's outcome or why there is none.
func (e stepEnd) outcome() string {
	if e.lost != "" {
		return e.lost
	}
	return string(e.doc.Outcome)
}

// runStep runs one try of r, a script step or a ref step: it follows the command r holds, or starts the step and
// writes its command into r first, and returns how the step ended. A request that cannot be made is logged as a
// defect and ends as the step's failure.
func (e *Executor) runStep(ctx context.Context, r store.ActionRecord, started func()) result {
	command := r.CommandID
	if command == "" {
		q, err := e.stepRequest(ctx, r)
		if errors.Is(err, errInvalidStep) {
			e.logStep(ctx, slog.LevelError, "script step request invalid", r, slog.String("error_class", "invalid"))
			return e.stepResult(ctx, r, "", stepEnd{lost: "invalid_request"})
		}
		if err == nil {
			command, err = e.startStep(ctx, r.Project, q)
		}
		if err != nil {
			res := blocked(r, err)
			if isRef(r.Kind) {
				res.input = nil
			}
			return res
		}
		if err = e.progress(ctx, r, command, "running"); err != nil {
			e.logStep(ctx, slog.LevelWarn, "command of a script step not recorded", r, slog.String("error_class", errorClass(err)))
		}
	}
	started()
	end, f := e.follow(ctx, stepNames[r.Kind], command)
	if f != nil {
		return result{outcome: outcome{failure: f}}
	}
	e.logStep(ctx, slog.LevelInfo, "script step ended", r,
		slog.String("outcome", end.outcome()), slog.String("reason", string(end.doc.Reason)))
	return e.stepResult(ctx, r, command, end)
}

func (e *Executor) logStep(ctx context.Context, level slog.Level, msg string, r store.ActionRecord, attrs ...slog.Attr) {
	attrs = append([]slog.Attr{
		slog.String("project", string(r.Project)), slog.String("key", string(r.Key)), slog.String("kind", string(r.Kind)),
	}, attrs...)
	log.FromContext(ctx).LogAttrs(ctx, level, msg, attrs...)
}

// startStep resumes the project sandbox and starts q in it, resuming once more when exec finds the sandbox suspended
// again, and returns the command. A start that lacks build credentials is a credentialsMissing error.
func (e *Executor) startStep(ctx context.Context, project ids.ProjectID, q port.StepRequest) (ids.CommandID, error) {
	var err error
	for range 2 {
		if err = e.exec.ResumeProjectSandbox(ctx, project); err != nil {
			return "", err
		}
		var s port.StepStart
		if s, err = e.exec.StartStep(ctx, q); err == nil && len(s.MissingCredentials) > 0 {
			return "", &credentialsMissing{names: s.MissingCredentials}
		}
		if !errors.Is(err, port.ErrSandboxSuspended) {
			return s.Command, err
		}
	}
	return "", err
}

// follow reads the standard output of command, a run of step name, to its end and then its state, and returns how
// the step ended, or the failure that keeps the record running while exec cannot tell.
func (e *Executor) follow(ctx context.Context, name steps.Name, command ids.CommandID) (stepEnd, *failure) {
	var stdout []byte
	gap, err := e.readOutput(ctx, command, port.Stdout, func(b []byte) { stdout = append(stdout, b...) })
	var st port.CommandStatus
	if err == nil {
		st, err = e.exec.Command(ctx, command)
	}
	switch {
	case errors.Is(err, port.ErrCommandNotFound):
		return stepEnd{lost: "lost"}, nil
	case err != nil:
		f := classify(err)
		return stepEnd{}, &f
	case st.State != port.CommandEnded:
		return stepEnd{}, &failure{class: train.BlockedSandboxBackend, lastError: "the sandbox backend cannot tell how the command ended"}
	case st.EndReason != port.EndExited && !st.ConfirmedStarted:
		return stepEnd{lost: "never_started", neverStarted: true}, nil
	case st.EndReason == port.EndTimeout:
		return stepEnd{lost: "timed_out"}, nil
	case st.EndReason != port.EndExited:
		return stepEnd{lost: "lost"}, nil
	case gap:
		return stepEnd{lost: "output_gap"}, nil
	}
	doc, err := steps.Decode(name, st.ExitCode, stdout)
	if err != nil {
		return stepEnd{lost: "no_result"}, nil
	}
	return stepEnd{doc: doc}, nil
}

// readOutput hands keep stream of command from its start to its end, following it while the command runs, and
// reports whether the output had a gap.
func (e *Executor) readOutput(ctx context.Context, command ids.CommandID, stream port.Stream, keep func([]byte)) (bool, error) {
	gap := false
	for offset := int64(0); ; {
		c, err := e.exec.ReadOutput(ctx, port.OutputRequest{Command: command, Stream: stream, Offset: offset, Limit: outputChunk, Follow: true})
		if err != nil {
			return gap, err
		}
		keep(c.Data)
		gap = gap || c.Next != offset+int64(len(c.Data))
		if c.Ended {
			return gap, nil
		}
		offset = c.Next
	}
}

// stepResult returns the result of r's step that ran command and ended as end: a fetch or a push that did not
// succeed carries a failure of the class other with its input, a ref step has no input and fails unless it
// succeeded, its next try starting the step again, and the other steps carry no failure.
func (e *Executor) stepResult(ctx context.Context, r store.ActionRecord, command ids.CommandID, end stepEnd) result {
	key, d := core.ActionKey(r.Key), end.doc
	ok := end.lost == "" && d.Outcome == steps.OutcomeOK
	failed := result{input: core.StepFailed{Key: key, NeverStarted: end.neverStarted}}
	unfinished := &failure{class: train.BlockedOther, lastError: strings.TrimSpace("the script step ended as " + end.outcome() + " " + string(d.Reason))}
	switch {
	case r.Kind == train.ActionFetch && ok:
		return result{input: core.FetchDone{Key: key, Tip: core.CommitRef(d.Fetch.Commit)}}
	case r.Kind == train.ActionPush && ok:
		return result{input: core.PushDone{Key: key, Branch: core.BranchRef(d.Push.Branch)}}
	case r.Kind == train.ActionFetch || r.Kind == train.ActionPush:
		failed.failure = unfinished
		return failed
	case isRef(r.Kind) && ok:
		return result{}
	case isRef(r.Kind):
		unfinished.commandEnded = true
		return result{outcome: outcome{failure: unfinished}}
	case end.lost != "":
		return failed
	}
	switch {
	case ok && r.Kind == train.ActionReplay:
		return result{input: core.ReplayDone{Key: key, Tip: core.CommitRef(d.Replay.Tip), ChangedFiles: d.Replay.Files}}
	case ok && r.Kind == train.ActionBasicCheck:
		return result{input: core.BasicCheckDone{Key: key}}
	case ok:
		return result{input: core.RestoreDone{Key: key, Restored: true}}
	case d.Outcome == steps.OutcomeConflict:
		return result{input: replayConflict(key, d.Replay.Conflict)}
	case d.Outcome == steps.OutcomeNoChange:
		return result{input: core.NoChange{Key: key}}
	case d.Outcome == steps.OutcomeCheckFailed:
		return e.checkFailed(ctx, key, command)
	case r.Kind == train.ActionRestore && d.Reason == steps.ReasonRestoreFailed:
		return result{input: core.RestoreDone{Key: key}}
	}
	return failed
}

func replayConflict(key core.ActionKey, c *steps.Conflict) core.ReplayConflict {
	in := core.ReplayConflict{Key: key}
	if c != nil {
		in.Commits = []core.CommitRef{core.CommitRef(c.Source)}
		for _, p := range c.Paths {
			in.Files = append(in.Files, p.Path)
		}
	}
	return in
}

// checkFailed returns the result of a basic check whose command failed, with the step's standard error as the
// output; a failed read keeps the record running, to read it again.
func (e *Executor) checkFailed(ctx context.Context, key core.ActionKey, command ids.CommandID) result {
	var out cappedOutput
	if _, err := e.readOutput(ctx, command, port.Stderr, out.add); err != nil {
		f := classify(err)
		return result{outcome: outcome{failure: &f}}
	}
	return result{input: core.BasicCheckFailed{Key: key, Output: out.text()}}
}

// cappedOutput keeps an output whole up to maxCheckOutput bytes and otherwise its first and last halves of that.
type cappedOutput struct {
	head, tail []byte
	total      int
}

func (o *cappedOutput) add(b []byte) {
	o.total += len(b)
	n := min(len(b), maxCheckOutput/2-len(o.head))
	o.head = append(o.head, b[:n]...)
	o.tail = append(o.tail, b[n:]...)
	if over := len(o.tail) - maxCheckOutput/2; over > 0 {
		o.tail = append(o.tail[:0], o.tail[over:]...)
	}
}

// text returns the output kept, saying how many bytes were cut between its halves, with every byte sequence that
// is not UTF-8 replaced.
func (o *cappedOutput) text() string {
	s := string(o.head)
	if cut := o.total - maxCheckOutput; cut > 0 {
		s += fmt.Sprintf("\n[... %d bytes cut ...]\n", cut)
	}
	return strings.ToValidUTF8(s+string(o.tail), "\uFFFD")
}

// resumeSandbox runs a try of r, the resume of the project sandbox before a yield.
func (e *Executor) resumeSandbox(ctx context.Context, r store.ActionRecord, started func()) result {
	started()
	if err := e.exec.ResumeProjectSandbox(ctx, r.Project); err != nil {
		return blocked(r, err)
	}
	return result{input: core.SandboxResumed{Key: core.ActionKey(r.Key)}}
}

// checkCredentials runs a try of r, the check that the build credentials its payload names can be obtained.
func (e *Executor) checkCredentials(ctx context.Context, r store.ActionRecord, started func()) result {
	started()
	var p credentialsPayload
	err := decodePayload(r, &p)
	var missing []string
	if err == nil {
		missing, err = e.exec.CheckCredentials(ctx, p.Credentials)
	}
	if err == nil && len(missing) > 0 {
		err = &credentialsMissing{names: missing}
	}
	if err != nil {
		return blocked(r, err)
	}
	return result{input: core.CredentialsPresent{Key: core.ActionKey(r.Key)}}
}

// blocked returns the result of r when err kept it from running: ActionBlocked with err's failure when err is a
// cause of the project sandbox the core knows, the failure alone otherwise.
func blocked(r store.ActionRecord, err error) result {
	f := classify(err)
	res := result{outcome: outcome{failure: &f}}
	in := core.ActionBlocked{Key: core.ActionKey(r.Key), Directory: f.directory, Credentials: f.credentials}
	switch f.class {
	case train.BlockedSandboxBackend, train.BlockedSandboxCapacity:
		in.Cause = core.BlockBackend
	case train.BlockedProjectSandbox:
		in.Cause = core.BlockMountRefused
	case train.BlockedCredential:
		in.Cause = core.BlockCredentialsMissing
	default:
		return res
	}
	res.input = in
	return res
}

func isRef(kind train.ActionKind) bool {
	return kind == train.ActionHoldRef || kind == train.ActionDropRefs || kind == train.ActionSweepRefs
}
