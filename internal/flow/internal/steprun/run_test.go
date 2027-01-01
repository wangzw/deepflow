package steprun

import (
	"context"
	"errors"
	"io"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

// runOn runs req through New with a manual clock, moving the clock to each deadline the
// run sets until Run returns.
func runOn(ctx context.Context, e port.Exec, req Request) (Result, error) {
	clk := clocktest.New(waitStart)
	type answer struct {
		r   Result
		err error
	}
	done := make(chan answer, 1)
	go func() {
		r, err := New(e, clk).Run(ctx, req)
		done <- answer{r, err}
	}()
	for {
		select {
		case a := <-done:
			return a.r, a.err
		default:
		}
		if dl, ok := clk.NextDeadline(); ok {
			clk.Advance(dl.Sub(clk.Now()))
		} else {
			runtime.Gosched()
		}
	}
}

// execTrace writes the calls as one letter each: R for ResumeProjectSandbox, S for
// StartStep, C for Command, O for ReadOutput, ? for any other method.
func execTrace(calls []porttest.Call) string {
	letters := map[string]byte{"ResumeProjectSandbox": 'R', "StartStep": 'S', "Command": 'C', "ReadOutput": 'O'}
	var b strings.Builder
	for _, c := range calls {
		if l, ok := letters[c.Method]; ok {
			b.WriteByte(l)
		} else {
			b.WriteByte('?')
		}
	}
	return b.String()
}

// rowExec returns an Exec with the answers of one case: Command is refused unless status
// holds answers, ReadOutput unless stdout is set, and both refusals end the run.
func rowExec(t *testing.T, resumes []error, starts []startAnswer, status []statusAnswer, stdout []byte) *porttest.Exec {
	e := scriptedExec(t, resumes, starts)
	e.CommandFunc = func(_ context.Context, id ids.CommandID) (port.CommandStatus, error) {
		t.Errorf("Command(%q) called", id)
		return port.CommandStatus{}, port.ErrNoSuchCommand
	}
	if len(status) > 0 {
		e.CommandFunc = commandAnswers(status...)
	}
	e.ReadOutputFunc = func(_ context.Context, req port.OutputRequest) (port.OutputChunk, error) {
		t.Errorf("ReadOutput(%+v) called", req)
		return port.OutputChunk{}, port.ErrNoSuchCommand
	}
	if stdout != nil {
		e.ReadOutputFunc = serve(stdout, 1<<20)
	}
	return e
}

// TestRunEveryEnding reaches each row of the table in design-flow "执行和结局" through New
// and checks the Result and the calls to exec; answers exec never gives end Run with an
// error and no Result.
func TestRunEveryEnding(t *testing.T) {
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
	size := changeSizeRequest()
	runThenExit := []statusAnswer{{st: statusOf(port.CommandStateRunning)}, {st: exitedWith(0)}}
	exited := func(code int) []statusAnswer { return []statusAnswer{{st: exitedWith(code)}} }
	ended := func(reason port.EndReason, confirmed bool) []statusAnswer {
		return []statusAnswer{{st: endedWith(reason, confirmed)}}
	}
	resumed, resumedThrice := []error{nil}, []error{nil, nil, nil}
	resumeFails := func(err error) []error { return []error{err} }
	once, unknownOnce := []startAnswer{started}, []startAnswer{startedUnknown}
	suspendedThrice := []startAnswer{stillSuspended, stillSuspended, stillSuspended}
	startFails := func(err error) []startAnswer { return []startAnswer{{err: err}} }
	mountRejected := &port.MountRejectedError{Dir: testRepo}

	cases := []struct {
		row     string // the design table's row
		name    string
		req     Request
		resumes []error
		starts  []startAnswer
		status  []statusAnswer // the answers of Command, the last repeated
		stdout  []byte
		ending  Ending
		done    bool
		counted bool
		cause   string
		trace   string // R resume, S start, C command, O output
	}{
		{"有结果", "ok after running", size, resumed, once, runThenExit, sizeDocument(t), EndResult, true, false, "", "RSCCO"},
		{"有结果", "check failed", verify, resumed, once, exited(12), verifyFailed, EndResult, true, false, "", "RSCO"},
		{"有结果", "step error", size, resumed, once, exited(1), errorDoc, EndResult, false, true, "", "RSCO"},
		{"没有结果", "exit code outside the step's", size, resumed, once, exited(5), sizeDocument(t), EndNoResult, false, true, "", "RSCO"},
		{"超时", "timeout", size, resumed, once, ended(port.EndReasonTimeout, true), nil, EndTimeout, false, true, "", "RSC"},
		{"丢失", "lost", size, resumed, once, ended(port.EndReasonLost, true), nil, EndLost, false, true, "", "RSC"},
		{"丢失", "lost, never confirmed started", size, resumed, once, ended(port.EndReasonLost, false), nil, EndLostNeverStarted, false, false, "", "RSC"},
		{"丢失", "sandbox destroyed while running", size, resumed, once, ended(port.EndReasonSandboxDestroyed, true), nil, EndLost, false, true, "", "RSC"},
		{"没有名额", "no quota", size, resumeFails(port.ErrNoQuota), nil, nil, nil, EndNoSandboxPlace, false, false, "sandbox-capacity", "R"},
		{"后端连不上", "at the resume", size, resumeFails(port.ErrBackendUnavailable), nil, nil, nil, EndBackendUnreachable, false, false, "sandbox-backend", "R"},
		{"后端连不上", "at the start", size, resumed, startFails(port.ErrBackendUnavailable), nil, nil, EndBackendUnreachable, false, false, "sandbox-backend", "RS"},
		{"启动的结果未知", "start unknown", size, resumed, unknownOnce, nil, nil, EndStartUnknown, false, false, "sandbox-backend", "RS"},
		{"专用沙箱不能用", "mount rejected", size, resumeFails(mountRejected), nil, nil, nil, EndSandboxUnusable, false, true, "project-sandbox:" + string(testProject), "R"},
		{"没有启动", "image unusable", size, resumeFails(port.ErrImageUnusable), nil, nil, nil, EndNotStarted, false, true, "", "R"},
		{"没有启动", "sandbox destroyed at the start", size, resumed, startFails(destroyed), nil, nil, EndNotStarted, false, true, "", "RS"},
		{"没有启动", "still suspended", size, resumedThrice, suspendedThrice, nil, nil, EndNotStarted, false, true, "", "RSRSRS"},
	}
	covered := map[Ending]bool{}
	for _, tc := range cases {
		covered[tc.ending] = true
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := rowExec(t, tc.resumes, tc.starts, tc.status, tc.stdout)
			got, err := runOn(ctx, e, tc.req)
			if err != nil {
				t.Fatalf("row %s: %v", tc.row, err)
			}
			step, _ := stepName(tc.req.Step.Args())
			if got.Project != testProject || got.Step != step {
				t.Errorf("row %s: Project %q Step %q", tc.row, got.Project, got.Step)
			}
			if got.Ending != tc.ending || got.Done() != tc.done || got.Counted() != tc.counted || got.Cause() != tc.cause {
				t.Errorf("row %s: Ending %s Done %v Counted %v Cause %q, want %s %v %v %q",
					tc.row, got.Ending, got.Done(), got.Counted(), got.Cause(), tc.ending, tc.done, tc.counted, tc.cause)
			}
			var command ids.CommandID
			if n := len(tc.starts); n > 0 && tc.starts[n-1].err == nil {
				command = tc.starts[n-1].start.Command
			}
			if got.Command != command {
				t.Errorf("row %s: Command %q, want %q", tc.row, got.Command, command)
			}
			if (got.Document != nil) != (tc.ending == EndResult) {
				t.Errorf("row %s: Document %+v for ending %s", tc.row, got.Document, got.Ending)
			}
			if trace := execTrace(e.Calls()); trace != tc.trace {
				t.Errorf("row %s: calls %s, want %s", tc.row, trace, tc.trace)
			}
		})
	}
	for _, e := range endings {
		if !covered[e] {
			t.Errorf("no case for ending %q", e)
		}
	}

	invalid := changeSizeRequest()
	invalid.Origin = ""
	errCases := []struct {
		name    string
		req     Request
		resumes []error
		starts  []startAnswer
		status  []statusAnswer
		err     error
		trace   string
	}{
		{"invalid request", invalid, nil, nil, nil, ErrInvalid, ""},
		{"credentials missing", size, resumed, startFails(noCreds), nil, port.ErrStepNotStarted, "RS"},
		{"idempotency conflict", size, resumed, startFails(port.ErrIdempotencyConflict), nil, port.ErrIdempotencyConflict, "RS"},
		{"no such command", size, resumed, once, []statusAnswer{{err: port.ErrNoSuchCommand}}, port.ErrNoSuchCommand, "RSC"},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := scriptedExec(t, tc.resumes, tc.starts)
			if tc.status != nil {
				e.CommandFunc = commandAnswers(tc.status...)
			}
			got, err := runOn(ctx, e, tc.req)
			if !errors.Is(err, tc.err) || !equalResults(got, Result{}) {
				t.Errorf("Run = %+v, %v, want no Result and an error matching %v", got, err, tc.err)
			}
			if trace := execTrace(e.Calls()); trace != tc.trace {
				t.Errorf("calls %s, want %s", trace, tc.trace)
			}
		})
	}
}

// TestRunSameKeyReattaches checks that a Run with the Key of an earlier one finds the
// command exec keeps under that key and ends as it did, without a second start, and that
// a new Key runs the step again (design-flow "执行和结局").
func TestRunSameKeyReattaches(t *testing.T) {
	t.Parallel()
	ctx := tenantContext(t)
	doc := sizeDocument(t)

	t.Run("after the command finished", func(t *testing.T) {
		t.Parallel()
		em := newEmulator(func(_ context.Context, _ []string, stdout, _ io.Writer) int {
			_, _ = stdout.Write(doc)
			return 0
		})
		first, err := runOn(ctx, em, changeSizeRequest())
		if err != nil || first.Ending != EndResult || first.Command == "" {
			t.Fatalf("first Run = %+v, %v", first, err)
		}
		again, err := runOn(ctx, em, changeSizeRequest())
		if err != nil || !equalResults(again, first) {
			t.Errorf("second Run = %+v, %v, want %+v", again, err, first)
		}
		if n := em.ran(); n != 1 {
			t.Errorf("%d commands ran for one key", n)
		}

		redo := changeSizeRequest()
		redo.Key = "action-1#1"
		third, err := runOn(ctx, em, redo)
		if err != nil || third.Ending != EndResult || third.Command == first.Command || em.ran() != 2 {
			t.Errorf("Run under a new key = %+v, %v; %d commands ran", third, err, em.ran())
		}
		reqs := startRequests(em.Calls())
		if len(reqs) != 3 || !reflect.DeepEqual(reqs[0], reqs[1]) || reqs[2].Key == reqs[0].Key {
			t.Errorf("StartStep requests %+v, want the first two equal and the third under another key", reqs)
		}
	})

	t.Run("after an unknown start", func(t *testing.T) {
		t.Parallel()
		existing := startAnswer{start: port.StepStart{Command: testCommand, State: port.CommandStateRunning}}
		e := rowExec(t, []error{nil, nil}, []startAnswer{startedUnknown, existing},
			[]statusAnswer{{st: statusOf(port.CommandStateRunning)}, {st: exitedWith(0)}}, doc)
		unknown, err := runOn(ctx, e, changeSizeRequest())
		if err != nil || unknown.Ending != EndStartUnknown || unknown.Command != testCommand {
			t.Fatalf("first Run = %+v, %v", unknown, err)
		}
		got, err := runOn(ctx, e, changeSizeRequest())
		if err != nil || got.Ending != EndResult || !got.Done() || got.Command != testCommand {
			t.Errorf("second Run = %+v, %v", got, err)
		}
		calls := e.Calls()
		if trace := execTrace(calls); trace != "RSRSCCO" {
			t.Errorf("calls %s, want RSRSCCO", trace)
		}
		if reqs := startRequests(calls); len(reqs) != 2 || !reflect.DeepEqual(reqs[0], reqs[1]) {
			t.Errorf("StartStep requests %+v, want two equal ones", reqs)
		}
	})
}

// TestRunContextCancelled checks that ctx ending while Run waits for the command ends Run
// with an error matching context.Canceled and no Result.
func TestRunContextCancelled(t *testing.T) {
	t.Parallel()
	runCtx, cancel := context.WithCancel(tenantContext(t))
	defer cancel()
	clk := clocktest.New(waitStart)
	e := rowExec(t, []error{nil}, []startAnswer{started}, []statusAnswer{{st: statusOf(port.CommandStateRunning)}}, nil)
	type answer struct {
		r   Result
		err error
	}
	done := make(chan answer, 1)
	go func() {
		r, err := New(e, clk).Run(runCtx, changeSizeRequest())
		done <- answer{r, err}
	}()
	for clk.Waiters() == 0 {
		select {
		case a := <-done:
			t.Fatalf("Run = %+v, %v before it waited", a.r, a.err)
		default:
			runtime.Gosched()
		}
	}
	cancel()
	a := <-done
	if !errors.Is(a.err, context.Canceled) || !equalResults(a.r, Result{}) {
		t.Errorf("Run = %+v, %v, want no Result and an error matching context.Canceled", a.r, a.err)
	}
	if trace := execTrace(e.Calls()); trace != "RSC" {
		t.Errorf("calls %s, want RSC", trace)
	}
}
