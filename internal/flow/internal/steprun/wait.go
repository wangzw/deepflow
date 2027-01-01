package steprun

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/clock"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/steps"
)

// The bounds of waiting for a command and of reading its output.
const (
	// pollStart is the first pause between two queries of a command; every pause of one
	// wait doubles it up to pollCap.
	pollStart = 100 * time.Millisecond
	pollCap   = 5 * time.Second
	// readChunk is the most bytes one ReadOutput call asks for.
	readChunk = 64 << 10
	// maxStdout is the most standard output a result may have (design-flow "执行和结局");
	// maxStderr the most standard error kept.
	maxStdout = 1 << 20
	maxStderr = 64 << 10
)

// waiter waits for one command of a script step and reads how it ended.
type waiter struct {
	exec    port.Exec
	clock   clock.Clock
	project ids.ProjectID
	step    steps.Name
	command ids.CommandID
}

// wait waits until cmd, the command of req's step, has finished and returns how it
// ended (design-flow "执行和结局"). It keeps asking while the command is queued, starting
// or running, while the sandbox backend cannot be asked and while exec fails a query, so
// only ctx ends the wait of a command that never finishes. An error is an answer exec
// never gives for a command it returned (ErrNoSuchCommand), an end reason it does not
// define, or the end of ctx (wrapping ctx.Err()).
func wait(ctx context.Context, e port.Exec, c clock.Clock, req Request, cmd ids.CommandID) (Result, error) {
	step, _ := stepName(req.Step.Args())
	w := waiter{exec: e, clock: c, project: req.Project, step: step, command: cmd}
	st, err := w.untilFinished(ctx)
	if err != nil {
		return Result{}, err
	}
	switch st.Reason {
	case port.EndReasonTimeout:
		return w.ended(EndTimeout, "exec ended the step when its timeout passed"), nil
	case port.EndReasonLost:
		if st.ConfirmedStarted {
			return w.ended(EndLost, "the command was lost after it started"), nil
		}
		return w.ended(EndLostNeverStarted, "the command was lost and never confirmed started"), nil
	case port.EndReasonSandboxDestroyed:
		if st.ConfirmedStarted {
			return w.ended(EndLost, "the sandbox was destroyed while the command ran"), nil
		}
		return w.ended(EndLostNeverStarted, "the sandbox was destroyed before the command was confirmed started"), nil
	case port.EndReasonCancelled:
		return w.ended(EndLost, "the command was cancelled"), nil
	case port.EndReasonExited:
		return w.exited(ctx, st, req.Stderr)
	default:
		return Result{}, fmt.Errorf("steprun: %s: exec reported end reason %q", step, st.Reason)
	}
}

func (w waiter) ended(ending Ending, what string) Result {
	return Result{
		Project: w.project, Step: w.step, Ending: ending, Command: w.command,
		Detail: endDetail(w.step, ending, what),
	}
}

func (w waiter) ctxError(ctx context.Context, doing string) error {
	return fmt.Errorf("steprun: %s: %s: %w", w.step, doing, ctx.Err())
}

// untilFinished polls the command until its state is finished.
func (w waiter) untilFinished(ctx context.Context) (port.CommandStatus, error) {
	pause := pollStart
	for {
		st, err := w.exec.Command(ctx, w.command)
		switch {
		case ctx.Err() != nil:
			return port.CommandStatus{}, w.ctxError(ctx, "waiting for the command")
		case errors.Is(err, port.ErrNoSuchCommand):
			return port.CommandStatus{}, fmt.Errorf("steprun: %s: exec has no command it returned: %w", w.step, err)
		case err == nil && st.State == port.CommandStateFinished:
			return st, nil
		}
		if err := w.sleep(ctx, pause, "waiting for the command"); err != nil {
			return port.CommandStatus{}, err
		}
		pause = min(pause*2, pollCap)
	}
}

// sleep waits d on the injected clock.
func (w waiter) sleep(ctx context.Context, d time.Duration, doing string) error {
	t := w.clock.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return w.ctxError(ctx, doing)
	case <-t.C():
		return nil
	}
}

// exited reads the output of a command that exited by itself and decodes the result.
func (w waiter) exited(ctx context.Context, st port.CommandStatus, wantStderr bool) (Result, error) {
	var r Result
	stdout, err := w.read(ctx, port.StreamStdout, maxStdout)
	if err != nil {
		return Result{}, err
	}
	switch {
	case st.ExitCode == nil:
		r = w.ended(EndNoResult, "the command exited without an exit code")
	case stdout.gap:
		r = w.ended(EndNoResult, "standard output has a gap")
	case stdout.cut:
		r = w.ended(EndNoResult, "standard output is over 1 MiB")
	default:
		doc, err := steps.Decode(w.step, *st.ExitCode, stdout.data)
		if err != nil {
			r = w.ended(EndNoResult, err.Error())
			break
		}
		r = w.ended(EndResult, documentDetail(doc))
		r.Document = &doc
	}
	if st.ExitCode != nil {
		code := *st.ExitCode
		r.ExitCode = &code
	}
	if wantStderr {
		stderr, err := w.read(ctx, port.StreamStderr, maxStderr)
		if err != nil {
			return Result{}, err
		}
		r.Stderr = stderr.data
		r.StderrCut = stderr.cut || stderr.gap
	}
	return r, nil
}

// documentDetail says what a document reports; only an error document has a reason and
// a detail of its own.
func documentDetail(d steps.Document) string {
	if d.Outcome != steps.OutcomeError {
		return "outcome " + string(d.Outcome)
	}
	return fmt.Sprintf("outcome %s, reason %s: %s", d.Outcome, d.Reason, d.Detail)
}

// output is what read got of a stream.
type output struct {
	data []byte
	// gap: exec held unsaved bytes in the range read; data ends before them.
	gap bool
	// cut: the stream held more than the limit; data is its first limit bytes.
	cut bool
}

// read reads a stream of the finished command from offset 0 to its saved end, or until
// it has more than limit bytes or a gap. While a chunk is empty and the end is not
// reached, and while exec fails a read, it waits on the clock and asks again.
func (w waiter) read(ctx context.Context, stream port.Stream, limit int) (output, error) {
	var out output
	var offset int64
	pause := pollStart
	for {
		chunk, err := w.exec.ReadOutput(ctx, port.OutputRequest{
			Command: w.command, Stream: stream, Offset: offset,
			Limit: min(readChunk, limit+1-len(out.data)),
		})
		switch {
		case ctx.Err() != nil:
			return output{}, w.ctxError(ctx, "reading "+string(stream))
		case errors.Is(err, port.ErrNoSuchCommand):
			return output{}, fmt.Errorf("steprun: %s: exec has no command it returned: %w", w.step, err)
		case err != nil:
			if err := w.sleep(ctx, pause, "reading "+string(stream)); err != nil {
				return output{}, err
			}
			pause = min(pause*2, pollCap)
			continue
		}
		out.data = append(out.data, chunk.Data...)
		offset = chunk.Next
		switch {
		case len(out.data) > limit:
			out.data, out.cut = out.data[:limit], true
			return out, nil
		case chunk.Gaps:
			out.gap = true
			return out, nil
		case chunk.End:
			return out, nil
		case len(chunk.Data) == 0:
			if err := w.sleep(ctx, pause, "reading "+string(stream)); err != nil {
				return output{}, err
			}
			pause = min(pause*2, pollCap)
		}
	}
}
