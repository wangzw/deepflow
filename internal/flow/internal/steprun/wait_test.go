package steprun

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
	"github.com/wangzw/deepflow/internal/flow/steps"
)

var waitStart = time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

// waitOnce runs wait for the change-size step of validRequest, moving the manual clock
// to each deadline the wait sets, and returns the outcome with the pauses it waited.
func waitOnce(ctx context.Context, e port.Exec, req Request) (Result, []time.Duration, error) {
	clk := clocktest.New(waitStart)
	type answer struct {
		r   Result
		err error
	}
	done := make(chan answer, 1)
	go func() {
		r, err := wait(ctx, e, clk, req, testCommand)
		done <- answer{r, err}
	}()
	var pauses []time.Duration
	for {
		select {
		case a := <-done:
			return a.r, pauses, a.err
		default:
		}
		if dl, ok := clk.NextDeadline(); ok {
			d := dl.Sub(clk.Now())
			pauses = append(pauses, d)
			clk.Advance(d)
		} else {
			runtime.Gosched()
		}
	}
}

func statusOf(state port.CommandState) port.CommandStatus {
	return port.CommandStatus{State: state, BackendReachable: true}
}

func endedWith(reason port.EndReason, confirmed bool) port.CommandStatus {
	return port.CommandStatus{
		State: port.CommandStateFinished, Reason: reason, ConfirmedStarted: confirmed, BackendReachable: true,
	}
}

func exitedWith(code int) port.CommandStatus {
	s := endedWith(port.EndReasonExited, true)
	s.ExitCode = &code
	return s
}

// statusAnswer is one answer of Command: a status or an error.
type statusAnswer struct {
	st  port.CommandStatus
	err error
}

// commandAnswers returns a CommandFunc that gives the answers in order and repeats the
// last one.
func commandAnswers(answers ...statusAnswer) func(context.Context, ids.CommandID) (port.CommandStatus, error) {
	var mu sync.Mutex
	var n int
	return func(context.Context, ids.CommandID) (port.CommandStatus, error) {
		mu.Lock()
		defer mu.Unlock()
		a := answers[min(n, len(answers)-1)]
		n++
		return a.st, a.err
	}
}

// serve returns a ReadOutputFunc that serves data in pieces of at most piece bytes and
// marks the end when the last byte is served.
func serve(data []byte, piece int) func(context.Context, port.OutputRequest) (port.OutputChunk, error) {
	return func(_ context.Context, req port.OutputRequest) (port.OutputChunk, error) {
		end := min(int(req.Offset)+min(piece, req.Limit), len(data))
		return port.OutputChunk{Data: data[req.Offset:end], Next: int64(end), End: end == len(data)}, nil
	}
}

// byStream serves stdout and stderr from their own functions.
func byStream(stdout, stderr func(context.Context, port.OutputRequest) (port.OutputChunk, error)) func(context.Context, port.OutputRequest) (port.OutputChunk, error) {
	return func(ctx context.Context, req port.OutputRequest) (port.OutputChunk, error) {
		if req.Stream == port.StreamStderr {
			return stderr(ctx, req)
		}
		return stdout(ctx, req)
	}
}

func noOutput(t *testing.T) func(context.Context, port.OutputRequest) (port.OutputChunk, error) {
	return func(_ context.Context, req port.OutputRequest) (port.OutputChunk, error) {
		t.Errorf("ReadOutput(%+v) called", req)
		return port.OutputChunk{}, errExecCause
	}
}

func sizeDocument(t *testing.T) []byte {
	return document(t, map[string]any{
		"schema": 1, "step": "flow-change-size", "outcome": "ok", "size": steps.Size{Files: 2, CodeAdded: 10},
	})
}

func document(t *testing.T, v map[string]any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return append(b, '\n')
}

func changeSizeRequest() Request { return validRequest(changeSizeStep()) }

// TestWaitUntilFinished checks what the wait takes as not yet ended and how the pauses
// between queries grow (design-exec "判断命令是否还在运行").
func TestWaitUntilFinished(t *testing.T) {
	t.Parallel()
	ctx := tenantContext(t)

	t.Run("keeps asking until finished", func(t *testing.T) {
		t.Parallel()
		unreachable := statusOf(port.CommandStateRunning)
		unreachable.BackendReachable = false
		e := &porttest.Exec{
			CommandFunc: commandAnswers(
				statusAnswer{st: statusOf(port.CommandStateQueued)},
				statusAnswer{st: statusOf(port.CommandStateStarting)},
				statusAnswer{st: statusOf(port.CommandStateRunning)},
				statusAnswer{st: unreachable},
				statusAnswer{err: errExecCause},
				statusAnswer{err: port.ErrBackendUnavailable},
				statusAnswer{st: endedWith(port.EndReasonTimeout, true)},
			),
			ReadOutputFunc: noOutput(t),
		}
		got, _, err := waitOnce(ctx, e, changeSizeRequest())
		if err != nil {
			t.Fatal(err)
		}
		if got.Ending != EndTimeout {
			t.Errorf("Ending = %s, want %s", got.Ending, EndTimeout)
		}
		if n := len(e.Calls()); n != 7 {
			t.Errorf("%d Command calls, want 7", n)
		}
	})

	t.Run("pauses grow to the cap", func(t *testing.T) {
		t.Parallel()
		answers := make([]statusAnswer, 0, 10)
		for range 9 {
			answers = append(answers, statusAnswer{st: statusOf(port.CommandStateRunning)})
		}
		answers = append(answers, statusAnswer{st: endedWith(port.EndReasonTimeout, true)})
		e := &porttest.Exec{CommandFunc: commandAnswers(answers...)}
		_, pauses, err := waitOnce(ctx, e, changeSizeRequest())
		if err != nil {
			t.Fatal(err)
		}
		want := []time.Duration{
			100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond,
			1600 * time.Millisecond, 3200 * time.Millisecond, 5 * time.Second, 5 * time.Second, 5 * time.Second,
		}
		if len(pauses) != len(want) {
			t.Fatalf("pauses = %v, want %v", pauses, want)
		}
		for i := range want {
			if pauses[i] != want[i] {
				t.Errorf("pauses = %v, want %v", pauses, want)
				break
			}
		}
	})

	t.Run("no such command is an error", func(t *testing.T) {
		t.Parallel()
		e := &porttest.Exec{CommandFunc: commandAnswers(statusAnswer{err: port.ErrNoSuchCommand})}
		got, _, err := waitOnce(ctx, e, changeSizeRequest())
		if !errors.Is(err, port.ErrNoSuchCommand) {
			t.Errorf("err = %v, want ErrNoSuchCommand", err)
		}
		if got.Ending != "" {
			t.Errorf("Result = %+v, want none", got)
		}
	})

	t.Run("ctx ending stops the wait", func(t *testing.T) {
		t.Parallel()
		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		e := &porttest.Exec{CommandFunc: func(context.Context, ids.CommandID) (port.CommandStatus, error) {
			cancel()
			return statusOf(port.CommandStateRunning), nil
		}}
		got, _, err := waitOnce(runCtx, e, changeSizeRequest())
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want context.Canceled", err)
		}
		if got.Ending != "" {
			t.Errorf("Result = %+v, want none", got)
		}
	})

	t.Run("ctx ending during a pause stops the wait", func(t *testing.T) {
		t.Parallel()
		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		clk := clocktest.New(waitStart)
		e := &porttest.Exec{CommandFunc: commandAnswers(statusAnswer{st: statusOf(port.CommandStateRunning)})}
		errc := make(chan error, 1)
		go func() {
			_, err := wait(runCtx, e, clk, changeSizeRequest(), testCommand)
			errc <- err
		}()
		for clk.Waiters() == 0 {
			runtime.Gosched()
		}
		cancel()
		if err := <-errc; !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v, want context.Canceled", err)
		}
	})
}

// TestWaitEndReasons checks how every end reason of a finished command maps to an
// ending, and that only an exit reads output (design-flow "执行和结局", design-exec
// "命令的结束原因").
func TestWaitEndReasons(t *testing.T) {
	t.Parallel()
	ctx := tenantContext(t)

	cases := []struct {
		name   string
		status port.CommandStatus
		want   Ending
	}{
		{"timeout", endedWith(port.EndReasonTimeout, true), EndTimeout},
		{"lost confirmed started", endedWith(port.EndReasonLost, true), EndLost},
		{"lost never confirmed started", endedWith(port.EndReasonLost, false), EndLostNeverStarted},
		{"sandbox destroyed", endedWith(port.EndReasonSandboxDestroyed, true), EndLost},
		{"sandbox destroyed never confirmed", endedWith(port.EndReasonSandboxDestroyed, false), EndLostNeverStarted},
		{"cancelled", endedWith(port.EndReasonCancelled, true), EndLost},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := &porttest.Exec{CommandFunc: commandAnswers(statusAnswer{st: tc.status}), ReadOutputFunc: noOutput(t)}
			got, _, err := waitOnce(ctx, e, validRequest(changeSizeStep()))
			if err != nil {
				t.Fatal(err)
			}
			want := Result{
				Project: testProject, Step: steps.ChangeSize, Ending: tc.want, Command: testCommand, Detail: got.Detail,
			}
			if !equalResults(got, want) {
				t.Errorf("Result = %+v, want %+v", got, want)
			}
			for _, part := range []string{string(steps.ChangeSize), string(tc.want)} {
				if !strings.Contains(got.Detail, part) {
					t.Errorf("Detail %q does not name %q", got.Detail, part)
				}
			}
		})
	}

	t.Run("an end reason exec does not define is an error", func(t *testing.T) {
		t.Parallel()
		e := &porttest.Exec{CommandFunc: commandAnswers(statusAnswer{st: endedWith("vanished", true)})}
		if _, _, err := waitOnce(ctx, e, changeSizeRequest()); err == nil {
			t.Error("err = nil")
		}
	})
}

func equalResults(a, b Result) bool {
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	return bytes.Equal(ja, jb)
}

// TestReadResult checks how the exit code and standard output of a finished command
// become a result or the ending "no result" (design-flow "脚本步骤" and "执行和结局").
func TestReadResult(t *testing.T) {
	t.Parallel()
	ctx := tenantContext(t)

	verify := validRequest(validSteps()[6])
	verifyFailed := document(t, map[string]any{
		"schema": 1, "step": "flow-verify-submission", "outcome": "check_failed",
		"branch": "unit/u-1", "start": testCommitA, "tip": testCommitB, "commits": 0,
		"problems": []string{"no-commits"}, "dirty": []string{}, "dirty_total": 0,
	})
	errorDoc := document(t, map[string]any{
		"schema": 1, "step": "flow-change-size", "outcome": "error", "reason": "object-error", "detail": "commit abc is absent",
	})
	huge := bytes.Repeat([]byte("x"), maxStdout+1)
	okDoc := sizeDocument(t)

	cases := []struct {
		name    string
		req     Request
		status  port.CommandStatus
		read    func(context.Context, port.OutputRequest) (port.OutputChunk, error)
		want    Ending
		done    bool
		counted bool
		detail  []string
	}{
		{"ok in one chunk", changeSizeRequest(), exitedWith(0), serve(okDoc, 1<<20), EndResult, true, false, []string{"outcome ok"}},
		{"ok over several chunks", changeSizeRequest(), exitedWith(0), serve(okDoc, 7), EndResult, true, false, nil},
		{
			"step error", changeSizeRequest(), exitedWith(1), serve(errorDoc, 16), EndResult, false, true,
			[]string{"object-error", "commit abc is absent"},
		},
		{"check failed", verify, exitedWith(12), serve(verifyFailed, 32), EndResult, true, false, nil},
		{"exit code outside the step's", changeSizeRequest(), exitedWith(12), serve(okDoc, 64), EndNoResult, false, true, nil},
		{"exit code 5", changeSizeRequest(), exitedWith(5), serve(okDoc, 64), EndNoResult, false, true, nil},
		{"not a document", changeSizeRequest(), exitedWith(0), serve([]byte("hello\n"), 64), EndNoResult, false, true, nil},
		{"no output", changeSizeRequest(), exitedWith(0), serve(nil, 64), EndNoResult, false, true, nil},
		{"exit code unknown", changeSizeRequest(), endedWith(port.EndReasonExited, true), serve(okDoc, 64), EndNoResult, false, true, nil},
		{
			"gap", changeSizeRequest(), exitedWith(0),
			func(context.Context, port.OutputRequest) (port.OutputChunk, error) {
				return port.OutputChunk{Data: okDoc[:5], Next: 40, Gaps: true}, nil
			},
			EndNoResult, false, true,
			[]string{"gap"},
		},
		{"over 1 MiB", changeSizeRequest(), exitedWith(0), serve(huge, readChunk), EndNoResult, false, true, []string{"1 MiB"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := &porttest.Exec{CommandFunc: commandAnswers(statusAnswer{st: tc.status}), ReadOutputFunc: tc.read}
			got, _, err := waitOnce(ctx, e, tc.req)
			if err != nil {
				t.Fatal(err)
			}
			if got.Ending != tc.want || got.Done() != tc.done || got.Counted() != tc.counted {
				t.Errorf("Ending %s Done %v Counted %v, want %s %v %v", got.Ending, got.Done(), got.Counted(), tc.want, tc.done, tc.counted)
			}
			if got.Command != testCommand || got.Project != testProject {
				t.Errorf("Command %q Project %q", got.Command, got.Project)
			}
			if (got.Document != nil) != (tc.want == EndResult) {
				t.Errorf("Document = %+v for ending %s", got.Document, got.Ending)
			}
			if tc.status.ExitCode != nil && (got.ExitCode == nil || *got.ExitCode != *tc.status.ExitCode) {
				t.Errorf("ExitCode = %v, want %d", got.ExitCode, *tc.status.ExitCode)
			}
			if tc.status.ExitCode == nil && got.ExitCode != nil {
				t.Errorf("ExitCode = %d, want nil", *got.ExitCode)
			}
			for _, part := range append([]string{string(got.Step)}, tc.detail...) {
				if !strings.Contains(got.Detail, part) {
					t.Errorf("Detail %q does not hold %q", got.Detail, part)
				}
			}
			for _, c := range e.Calls() {
				if c.Method != "ReadOutput" {
					continue
				}
				if r := c.Args[0].(port.OutputRequest); r.Command != testCommand || r.Stream != port.StreamStdout || r.Limit <= 0 || r.Limit > readChunk {
					t.Errorf("ReadOutput(%+v)", r)
				}
			}
		})
	}

	t.Run("document fields", func(t *testing.T) {
		t.Parallel()
		e := &porttest.Exec{CommandFunc: commandAnswers(statusAnswer{st: exitedWith(0)}), ReadOutputFunc: serve(okDoc, 9)}
		got, _, err := waitOnce(ctx, e, changeSizeRequest())
		if err != nil {
			t.Fatal(err)
		}
		if got.Document == nil || got.Document.ChangeSize == nil || got.Document.ChangeSize.Size.Files != 2 {
			t.Errorf("Document = %+v", got.Document)
		}
	})

	t.Run("output that is not saved yet is waited for", func(t *testing.T) {
		t.Parallel()
		var mu sync.Mutex
		var n int
		inner := serve(okDoc, 1<<20)
		read := func(ctx context.Context, req port.OutputRequest) (port.OutputChunk, error) {
			mu.Lock()
			n++
			step := n
			mu.Unlock()
			switch step {
			case 1:
				return port.OutputChunk{}, nil
			case 2:
				return port.OutputChunk{}, errExecCause
			}
			return inner(ctx, req)
		}
		e := &porttest.Exec{CommandFunc: commandAnswers(statusAnswer{st: exitedWith(0)}), ReadOutputFunc: read}
		got, pauses, err := waitOnce(ctx, e, changeSizeRequest())
		if err != nil {
			t.Fatal(err)
		}
		if got.Ending != EndResult {
			t.Errorf("Ending = %s", got.Ending)
		}
		if len(pauses) != 2 || pauses[0] != pollStart || pauses[1] != 2*pollStart {
			t.Errorf("pauses = %v, want two growing from %v", pauses, pollStart)
		}
	})

	t.Run("no such command while reading is an error", func(t *testing.T) {
		t.Parallel()
		read := func(context.Context, port.OutputRequest) (port.OutputChunk, error) {
			return port.OutputChunk{}, port.ErrNoSuchCommand
		}
		e := &porttest.Exec{CommandFunc: commandAnswers(statusAnswer{st: exitedWith(0)}), ReadOutputFunc: read}
		if _, _, err := waitOnce(ctx, e, changeSizeRequest()); !errors.Is(err, port.ErrNoSuchCommand) {
			t.Errorf("err = %v, want ErrNoSuchCommand", err)
		}
	})

	t.Run("reads stop soon after the bound", func(t *testing.T) {
		t.Parallel()
		e := &porttest.Exec{CommandFunc: commandAnswers(statusAnswer{st: exitedWith(0)}), ReadOutputFunc: serve(huge, readChunk)}
		if _, _, err := waitOnce(ctx, e, changeSizeRequest()); err != nil {
			t.Fatal(err)
		}
		if n := len(e.Calls()) - 1; n > maxStdout/readChunk+1 {
			t.Errorf("%d reads of %d-byte chunks for a bound of %d", n, readChunk, maxStdout)
		}
	})
}

// TestReadStderr checks that standard error is read only when the request asks, stops at
// 64 KiB and never reaches Detail (design-flow "执行和结局").
func TestReadStderr(t *testing.T) {
	t.Parallel()
	ctx := tenantContext(t)

	const secret = "fatal: could not read Username for secret-host"
	errorDoc := document(t, map[string]any{
		"schema": 1, "step": "flow-change-size", "outcome": "error", "reason": "object-error", "detail": "commit abc is absent",
	})
	stderrOf := func(n int) []byte {
		return append([]byte(secret), bytes.Repeat([]byte("e"), n-len(secret))...)
	}
	req := changeSizeRequest()
	asked := changeSizeRequest()
	asked.Stderr = true

	streams := func(e *porttest.Exec) map[port.Stream]int {
		got := map[port.Stream]int{}
		for _, c := range e.Calls() {
			if c.Method == "ReadOutput" {
				got[c.Args[0].(port.OutputRequest).Stream]++
			}
		}
		return got
	}

	t.Run("not asked", func(t *testing.T) {
		t.Parallel()
		e := &porttest.Exec{
			CommandFunc:    commandAnswers(statusAnswer{st: exitedWith(1)}),
			ReadOutputFunc: byStream(serve(errorDoc, 64), noOutput(t)),
		}
		got, _, err := waitOnce(ctx, e, req)
		if err != nil {
			t.Fatal(err)
		}
		if got.Stderr != nil || got.StderrCut || streams(e)[port.StreamStderr] != 0 {
			t.Errorf("Stderr %q cut %v, stderr reads %d", got.Stderr, got.StderrCut, streams(e)[port.StreamStderr])
		}
	})

	for _, tc := range []struct {
		name string
		size int
		cut  bool
		want int
	}{
		{"short", 200, false, 200},
		{"exactly the bound", maxStderr, false, maxStderr},
		{"one over the bound", maxStderr + 1, true, maxStderr},
		{"far over the bound", 5 * maxStderr, true, maxStderr},
	} {
		t.Run("asked, "+tc.name, func(t *testing.T) {
			t.Parallel()
			data := stderrOf(tc.size)
			e := &porttest.Exec{
				CommandFunc:    commandAnswers(statusAnswer{st: exitedWith(1)}),
				ReadOutputFunc: byStream(serve(errorDoc, 64), serve(data, 10000)),
			}
			got, _, err := waitOnce(ctx, e, asked)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got.Stderr, data[:tc.want]) || got.StderrCut != tc.cut {
				t.Errorf("Stderr %d bytes, cut %v; want %d bytes, cut %v", len(got.Stderr), got.StderrCut, tc.want, tc.cut)
			}
			if got.Ending != EndResult || strings.Contains(got.Detail, secret) || strings.Contains(got.Detail, "secret-host") {
				t.Errorf("Ending %s, Detail %q", got.Ending, got.Detail)
			}
		})
	}

	t.Run("asked, no result", func(t *testing.T) {
		t.Parallel()
		e := &porttest.Exec{
			CommandFunc:    commandAnswers(statusAnswer{st: exitedWith(128)}),
			ReadOutputFunc: byStream(serve(nil, 64), serve([]byte(secret), 64)),
		}
		got, _, err := waitOnce(ctx, e, asked)
		if err != nil {
			t.Fatal(err)
		}
		if got.Ending != EndNoResult || string(got.Stderr) != secret || strings.Contains(got.Detail, secret) {
			t.Errorf("Ending %s, Stderr %q, Detail %q", got.Ending, got.Stderr, got.Detail)
		}
	})

	t.Run("asked, a command that did not exit has none", func(t *testing.T) {
		t.Parallel()
		e := &porttest.Exec{
			CommandFunc:    commandAnswers(statusAnswer{st: endedWith(port.EndReasonTimeout, true)}),
			ReadOutputFunc: noOutput(t),
		}
		got, _, err := waitOnce(ctx, e, asked)
		if err != nil || got.Ending != EndTimeout || got.Stderr != nil {
			t.Errorf("Result %+v, err %v", got, err)
		}
	})

	t.Run("asked, a gap in standard error cuts it", func(t *testing.T) {
		t.Parallel()
		gap := func(context.Context, port.OutputRequest) (port.OutputChunk, error) {
			return port.OutputChunk{Data: []byte("abc"), Next: 9, Gaps: true}, nil
		}
		e := &porttest.Exec{
			CommandFunc:    commandAnswers(statusAnswer{st: exitedWith(1)}),
			ReadOutputFunc: byStream(serve(errorDoc, 64), gap),
		}
		got, _, err := waitOnce(ctx, e, asked)
		if err != nil {
			t.Fatal(err)
		}
		if got.Ending != EndResult || string(got.Stderr) != "abc" || !got.StderrCut {
			t.Errorf("Ending %s, Stderr %q, cut %v", got.Ending, got.Stderr, got.StderrCut)
		}
	})
}

// TestResultDetailBound checks that Result.Detail is cut to at most 64 KiB without
// splitting a character, whether the long text comes from an error document or from a
// decode error, and that a shorter Detail is kept whole.
func TestResultDetailBound(t *testing.T) {
	t.Parallel()
	ctx := tenantContext(t)
	const limit = 64 << 10
	const prefix = "script step flow-change-size: result: outcome error, reason object-error: "

	errorDoc := func(reason, detail string) []byte {
		return document(t, map[string]any{
			"schema": 1, "step": "flow-change-size", "outcome": "error", "reason": reason, "detail": detail,
		})
	}
	run := func(t *testing.T, stdout []byte) Result {
		t.Helper()
		e := &porttest.Exec{CommandFunc: commandAnswers(statusAnswer{st: exitedWith(1)}), ReadOutputFunc: serve(stdout, readChunk)}
		got, _, err := waitOnce(ctx, e, changeSizeRequest())
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	t.Run("under the bound", func(t *testing.T) {
		t.Parallel()
		got := run(t, errorDoc("object-error", "commit abc is absent"))
		if want := prefix + "commit abc is absent"; got.Detail != want {
			t.Errorf("Detail = %q, want %q", got.Detail, want)
		}
	})

	t.Run("a character across the bound", func(t *testing.T) {
		t.Parallel()
		kept := strings.Repeat("a", limit-len(prefix)-1)
		got := run(t, errorDoc("object-error", kept+"é"+strings.Repeat("b", 100)))
		if got.Ending != EndResult || len(got.Detail) > limit || !utf8.ValidString(got.Detail) {
			t.Errorf("Ending %s, Detail %d bytes, valid UTF-8 %v; want %s, at most %d bytes of valid UTF-8",
				got.Ending, len(got.Detail), utf8.ValidString(got.Detail), EndResult, limit)
		}
		if got.Detail != prefix+kept {
			t.Errorf("Detail is not the %d bytes before the split character", len(prefix+kept))
		}
	})

	t.Run("a long decode error", func(t *testing.T) {
		t.Parallel()
		got := run(t, errorDoc(strings.Repeat("é", limit), "x"))
		if got.Ending != EndNoResult || len(got.Detail) > limit || len(got.Detail) < limit-utf8.UTFMax || !utf8.ValidString(got.Detail) {
			t.Errorf("Ending %s, Detail %d bytes, valid UTF-8 %v; want %s, cut near %d bytes, valid UTF-8",
				got.Ending, len(got.Detail), utf8.ValidString(got.Detail), EndNoResult, limit)
		}
	})
}
