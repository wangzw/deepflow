package steprun

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
	"github.com/wangzw/deepflow/internal/flow/steps"
)

const testCommand ids.CommandID = "cmd-1"

// errExecCause is an error text exec might give; a Result never carries it.
var errExecCause = errors.New("exec-cause-text")

var (
	suspended = &port.StepNotStartedError{Reason: port.StepNotStartedReasonSandboxSuspended}
	destroyed = &port.StepNotStartedError{Reason: port.StepNotStartedReasonSandboxDestroyed}
	noCreds   = &port.StepNotStartedError{
		Reason:  port.StepNotStartedReasonCredentialsMissing,
		Missing: []port.MissingCredential{{Name: "build", Reason: port.MissingReasonAbsent}},
	}
)

func tenantContext(t *testing.T) context.Context {
	return tenanttest.Enter(t, t.Context(), "tenant-one")
}

func changeSizeStep() Step {
	return steps.ChangeSizeRequest{Repo: testRepo, Base: testCommitA, Tip: testCommitB}
}

// startAnswer is one answer of StartStep.
type startAnswer struct {
	start port.StepStart
	err   error
}

var (
	started        = startAnswer{start: port.StepStart{Command: testCommand, State: port.CommandStateStarting}}
	startedUnknown = startAnswer{start: port.StepStart{Command: testCommand, State: port.CommandStateStarting, Unknown: true}}
	stillSuspended = startAnswer{err: suspended}
)

// scriptedExec returns an Exec whose ResumeProjectSandbox and StartStep give the answers
// in order; a call past the last answer fails the test.
func scriptedExec(t *testing.T, resumes []error, starts []startAnswer) *porttest.Exec {
	var r, s int
	return &porttest.Exec{
		ResumeProjectSandboxFunc: func(context.Context, ids.ProjectID) error {
			if r == len(resumes) {
				t.Errorf("ResumeProjectSandbox call %d, %d scripted", r+1, len(resumes))
				return errExecCause
			}
			r++
			return resumes[r-1]
		},
		StartStepFunc: func(context.Context, port.StepRequest) (port.StepStart, error) {
			if s == len(starts) {
				t.Errorf("StartStep call %d, %d scripted", s+1, len(starts))
				return port.StepStart{}, errExecCause
			}
			s++
			return starts[s-1].start, starts[s-1].err
		},
	}
}

// callTrace writes the calls as one letter each: R for ResumeProjectSandbox, S for
// StartStep, ? for any other method.
func callTrace(calls []porttest.Call) string {
	var b strings.Builder
	for _, c := range calls {
		switch c.Method {
		case "ResumeProjectSandbox":
			b.WriteByte('R')
		case "StartStep":
			b.WriteByte('S')
		default:
			b.WriteByte('?')
		}
	}
	return b.String()
}

// startRequests returns the requests of the StartStep calls.
func startRequests(calls []porttest.Call) []port.StepRequest {
	var reqs []port.StepRequest
	for _, c := range calls {
		if c.Method == "StartStep" {
			reqs = append(reqs, c.Args[0].(port.StepRequest))
		}
	}
	return reqs
}

// checkEnded checks the Result start gave for the change-size step of validRequest.
func checkEnded(t *testing.T, got *Result, ending Ending, command ids.CommandID) {
	t.Helper()
	if got == nil {
		t.Fatalf("start gave no Result, want ending %s", ending)
	}
	want := Result{Project: testProject, Step: steps.ChangeSize, Ending: ending, Command: command, Detail: got.Detail}
	if !reflect.DeepEqual(*got, want) {
		t.Errorf("Result = %+v, want %+v", *got, want)
	}
	for _, part := range []string{string(steps.ChangeSize), string(ending)} {
		if !strings.Contains(got.Detail, part) {
			t.Errorf("Detail %q does not name %q", got.Detail, part)
		}
	}
	if strings.Contains(got.Detail, errExecCause.Error()) {
		t.Errorf("Detail %q holds exec's error text", got.Detail)
	}
}

// TestStartRequestToExec checks the resume before the start and the request that
// reaches exec (design-flow "执行和结局").
func TestStartRequestToExec(t *testing.T) {
	t.Parallel()
	ctx := tenantContext(t)

	const otherRepo = "/srv/q/main"
	cases := []struct {
		step Step
		repo string
	}{{steps.ChangeSizeRequest{Repo: otherRepo, Base: testCommitA, Tip: testCommitB}, otherRepo}}
	for _, step := range validSteps() {
		cases = append(cases, struct {
			step Step
			repo string
		}{step, testRepo})
	}
	keys := map[ids.IdempotencyKey]bool{}
	for _, tc := range cases {
		name := tc.step.Args()[0]
		e := scriptedExec(t, []error{nil}, []startAnswer{started})
		cmd, ended, err := start(ctx, e, validRequest(tc.step))
		if cmd != testCommand || ended != nil || err != nil {
			t.Errorf("%s: start = %q, %+v, %v, want the command %q", name, cmd, ended, err, testCommand)
		}
		calls := e.Calls()
		if got := callTrace(calls); got != "RS" {
			t.Fatalf("%s: calls %s, want RS", name, got)
		}
		if got := calls[0].Args; !reflect.DeepEqual(got, []any{testProject}) {
			t.Errorf("%s: ResumeProjectSandbox arguments %v, want %v", name, got, testProject)
		}
		want := port.StepRequest{
			Project:   testProject,
			Key:       ids.IdempotencyKey("action-1#0/" + name),
			Origin:    "action-1",
			Args:      tc.step.Args(),
			Dir:       tc.repo,
			Timeout:   10 * time.Minute,
			MainClone: tc.repo,
		}
		if got := startRequests(calls)[0]; !reflect.DeepEqual(got, want) {
			t.Errorf("%s: StartStep request\n%+v\nwant\n%+v", name, got, want)
		}
		if tc.repo == testRepo {
			keys[want.Key] = true
		}
	}
	if len(keys) != len(validSteps()) {
		t.Errorf("the ten steps of one execution got %d different keys", len(keys))
	}

	t.Run("same request twice", func(t *testing.T) {
		t.Parallel()
		e := scriptedExec(t, []error{nil, nil}, []startAnswer{started, started})
		for range 2 {
			if cmd, ended, err := start(ctx, e, validRequest(changeSizeStep())); cmd != testCommand || ended != nil || err != nil {
				t.Errorf("start = %q, %+v, %v, want the command %q", cmd, ended, err, testCommand)
			}
		}
		reqs := startRequests(e.Calls())
		if len(reqs) != 2 || !reflect.DeepEqual(reqs[0], reqs[1]) {
			t.Errorf("StartStep requests %+v, want two equal ones", reqs)
		}
	})

	t.Run("existing command in every state", func(t *testing.T) {
		t.Parallel()
		for _, state := range port.CommandState("").Values() {
			answer := startAnswer{start: port.StepStart{Command: testCommand, State: state}}
			e := scriptedExec(t, []error{nil}, []startAnswer{answer})
			if cmd, ended, err := start(ctx, e, validRequest(changeSizeStep())); cmd != testCommand || ended != nil || err != nil {
				t.Errorf("%s: start = %q, %+v, %v, want the command %q", state, cmd, ended, err, testCommand)
			}
		}
	})
}

// TestStartResumeFailures checks the ending of each failure to resume the project
// sandbox and that no start follows one.
func TestStartResumeFailures(t *testing.T) {
	t.Parallel()
	ctx := tenantContext(t)

	cases := []struct {
		name   string
		err    error
		ending Ending
	}{
		{"no quota", port.ErrNoQuota, EndNoSandboxPlace},
		{"no quota, wrapped", fmt.Errorf("exec: resume: %w", port.ErrNoQuota), EndNoSandboxPlace},
		{"backend unavailable", port.ErrBackendUnavailable, EndBackendUnreachable},
		{"mount rejected", &port.MountRejectedError{Dir: testRepo}, EndSandboxUnusable},
		{"mount rejected, no directory named", &port.MountRejectedError{}, EndSandboxUnusable},
		{"image unusable", port.ErrImageUnusable, EndNotStarted},
		{"preparation failed", &port.PrepareError{Step: port.PrepareStepTools, Err: errExecCause}, EndNotStarted},
		{"preparation failed with a backend cause", &port.PrepareError{
			Step: port.PrepareStepDelivery, Err: port.ErrBackendUnavailable,
		}, EndNotStarted},
		{"no such sandbox", port.ErrNoSuchSandbox, EndNotStarted},
		{"sandbox destroyed", port.ErrSandboxDestroyed, EndNotStarted},
		{"no such project", port.ErrNoSuchProject, EndNotStarted},
		{"another error", errExecCause, EndNotStarted},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := scriptedExec(t, []error{tc.err}, nil)
			cmd, ended, err := start(ctx, e, validRequest(changeSizeStep()))
			if cmd != "" || err != nil {
				t.Fatalf("start = %q, %+v, %v, want a Result", cmd, ended, err)
			}
			checkEnded(t, ended, tc.ending, "")
			if got := callTrace(e.Calls()); got != "R" {
				t.Errorf("calls %s, want R", got)
			}
		})
	}

	t.Run("ctx ends during the resume", func(t *testing.T) {
		t.Parallel()
		runCtx, cancel := context.WithCancel(ctx)
		e := &porttest.Exec{ResumeProjectSandboxFunc: func(ctx context.Context, _ ids.ProjectID) error {
			cancel()
			return ctx.Err()
		}}
		cmd, ended, err := start(runCtx, e, validRequest(changeSizeStep()))
		if cmd != "" || ended != nil || !errors.Is(err, context.Canceled) {
			t.Errorf("start = %q, %+v, %v, want an error matching context.Canceled", cmd, ended, err)
		}
		if got := callTrace(e.Calls()); got != "R" {
			t.Errorf("calls %s, want R", got)
		}
	})
}

// TestStartNotStarted checks the answers of StartStep that start nothing: the rounds of
// resuming a sandbox found suspended, the other endings and the answers exec never
// gives for a flow step.
func TestStartNotStarted(t *testing.T) {
	t.Parallel()
	ctx := tenantContext(t)

	cases := []struct {
		name    string
		resumes []error
		starts  []startAnswer
		trace   string
		ending  Ending // the Result's ending; empty when start gives the command or an error
		err     error  // matched by start's error
	}{
		{"suspended once", []error{nil, nil}, []startAnswer{stillSuspended, started}, "RSRS", "", nil},
		{"suspended twice", []error{nil, nil, nil}, []startAnswer{stillSuspended, stillSuspended, started}, "RSRSRS", "", nil},
		{"suspended three times", []error{nil, nil, nil}, []startAnswer{stillSuspended, stillSuspended, stillSuspended}, "RSRSRS", EndNotStarted, nil},
		{"suspended, then no quota", []error{nil, port.ErrNoQuota}, []startAnswer{stillSuspended}, "RSR", EndNoSandboxPlace, nil},
		{"suspended, then unknown", []error{nil, nil}, []startAnswer{stillSuspended, startedUnknown}, "RSRS", EndStartUnknown, nil},
		{"sandbox destroyed", []error{nil}, []startAnswer{{err: destroyed}}, "RS", EndNotStarted, nil},
		{"backend unreachable", []error{nil}, []startAnswer{{err: port.ErrBackendUnavailable}}, "RS", EndBackendUnreachable, nil},
		{"another error", []error{nil}, []startAnswer{{err: errExecCause}}, "RS", EndNotStarted, nil},
		{"credentials missing", []error{nil}, []startAnswer{{err: noCreds}}, "RS", "", port.ErrStepNotStarted},
		{"idempotency conflict", []error{nil}, []startAnswer{{err: port.ErrIdempotencyConflict}}, "RS", "", port.ErrIdempotencyConflict},
		{"no command id", []error{nil}, []startAnswer{{start: port.StepStart{State: port.CommandStateRunning}}}, "RS", "", errNoCommand},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := scriptedExec(t, tc.resumes, tc.starts)
			cmd, ended, err := start(ctx, e, validRequest(changeSizeStep()))
			switch {
			case tc.err != nil:
				if cmd != "" || ended != nil || !errors.Is(err, tc.err) {
					t.Errorf("start = %q, %+v, %v, want an error matching %v", cmd, ended, err, tc.err)
				}
			case tc.ending == "":
				if cmd != testCommand || ended != nil || err != nil {
					t.Errorf("start = %q, %+v, %v, want the command %q", cmd, ended, err, testCommand)
				}
			default:
				if cmd != "" || err != nil {
					t.Fatalf("start = %q, %+v, %v, want a Result", cmd, ended, err)
				}
				var command ids.CommandID
				if tc.ending == EndStartUnknown {
					command = testCommand
				}
				checkEnded(t, ended, tc.ending, command)
			}
			calls := e.Calls()
			if got := callTrace(calls); got != tc.trace {
				t.Errorf("calls %s, want %s", got, tc.trace)
			}
			reqs := startRequests(calls)
			for i := 1; i < len(reqs); i++ {
				if !reflect.DeepEqual(reqs[i], reqs[0]) {
					t.Errorf("StartStep request %+v differs from the first %+v", reqs[i], reqs[0])
				}
			}
		})
	}

	t.Run("ctx ends during the start", func(t *testing.T) {
		t.Parallel()
		runCtx, cancel := context.WithCancel(ctx)
		e := &porttest.Exec{
			ResumeProjectSandboxFunc: func(context.Context, ids.ProjectID) error { return nil },
			StartStepFunc: func(ctx context.Context, _ port.StepRequest) (port.StepStart, error) {
				cancel()
				return port.StepStart{}, ctx.Err()
			},
		}
		cmd, ended, err := start(runCtx, e, validRequest(changeSizeStep()))
		if cmd != "" || ended != nil || !errors.Is(err, context.Canceled) {
			t.Errorf("start = %q, %+v, %v, want an error matching context.Canceled", cmd, ended, err)
		}
		if got := callTrace(e.Calls()); got != "RS" {
			t.Errorf("calls %s, want RS", got)
		}
	})
}

// TestStartUnknown checks that a start whose outcome is unknown ends at once with the
// command id and is not started again.
func TestStartUnknown(t *testing.T) {
	t.Parallel()
	ctx := tenantContext(t)

	for _, state := range []port.CommandState{port.CommandStateQueued, port.CommandStateStarting} {
		answer := startAnswer{start: port.StepStart{
			Command: testCommand, State: state, Unknown: true, UnknownReason: "sandbox backend unavailable",
		}}
		e := scriptedExec(t, []error{nil}, []startAnswer{answer})
		cmd, ended, err := start(ctx, e, validRequest(changeSizeStep()))
		if cmd != "" || err != nil {
			t.Fatalf("%s: start = %q, %+v, %v, want a Result", state, cmd, ended, err)
		}
		checkEnded(t, ended, EndStartUnknown, testCommand)
		if got := ended.Cause(); got != "sandbox-backend" {
			t.Errorf("%s: Cause = %q, want sandbox-backend", state, got)
		}
		if got := callTrace(e.Calls()); got != "RS" {
			t.Errorf("%s: calls %s, want RS", state, got)
		}
	}
}
