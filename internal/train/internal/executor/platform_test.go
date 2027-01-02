package executor

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/port"
	"github.com/wangzw/deepflow/internal/train/port/porttest"
)

const checkLink = "https://forge.invalid/checks/1"

var checkRef = train.CheckRequestRef{Ref: "pr-1"}

// platformEnv is a stepEnv whose executor runs only the handlers of platformHandlers, on the platform ext.
type platformEnv struct {
	*stepEnv
	ext *porttest.External
	n   int
}

func newPlatformEnv(t *testing.T) *platformEnv {
	t.Helper()
	env := &platformEnv{stepEnv: newStepEnv(t), ext: &porttest.External{}}
	env.exec.external, env.exec.handlers = env.ext, env.exec.platformHandlers()
	return env
}

// try records an unfinished action of kind with payload under a new key, runs one try of it and returns the
// record, how the try ended and the calls the try made.
func (env *platformEnv) try(t *testing.T, kind train.ActionKind, payload any) (store.ActionRecord, result, []porttest.Call) {
	t.Helper()
	env.n++
	r := env.addStep(t, ids.IdempotencyKey(fmt.Sprintf("%s/%d", kind, env.n)), kind, payload)
	before := len(env.ext.Calls())
	res := env.exec.handlers[kind](env.ctx, r, func() {})
	return r, res, env.ext.Calls()[before:]
}

// run starts env's executor with line, stops it at the end of the test, and waits until it is idle.
func (env *platformEnv) run(t *testing.T, line Line) {
	t.Helper()
	if err := env.exec.Start(env.ctx, line); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(env.ctx), bound)
		defer cancel()
		if err := env.exec.Stop(ctx); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
	env.waitIdle(t, env.exec)
}

// TestPlatformActions checks each platform action's call, with the record's target and platform key, and the
// input it delivers or its finish without one: a started check, both retries, the cleanups, whose object already
// gone counts as done, and each fast-forward outcome, sent only after the record says a call is under way. Errors
// become failures of their class, and a payload that does not decode is a defect logged at error.
func TestPlatformActions(t *testing.T) {
	env := newPlatformEnv(t)
	var fail error
	var ffResult port.FastForwardResult
	var stepAtCall string
	env.ext.StartCheckFunc = func(context.Context, port.StartCheckRequest) (train.CheckRequestRef, error) {
		return train.CheckRequestRef{Ref: "pr-1", Link: checkLink}, fail
	}
	keyed := func(context.Context, ids.ProjectID, train.CheckRequestRef, ids.IdempotencyKey) error { return fail }
	env.ext.RetryCheckFunc, env.ext.CancelCheckFunc, env.ext.CloseCheckRequestFunc = keyed, keyed, keyed
	env.ext.RetryTipCheckFunc = func(context.Context, ids.ProjectID, string, train.Commit, ids.IdempotencyKey) error { return fail }
	env.ext.DeleteBranchFunc = func(context.Context, ids.ProjectID, string, ids.IdempotencyKey) error { return fail }
	env.ext.FastForwardFunc = func(_ context.Context, q port.FastForwardRequest) (port.FastForwardResult, error) {
		for _, r := range env.records(t) {
			if platformKey(r) == q.Key {
				stepAtCall = r.Step
			}
		}
		return ffResult, fail
	}

	r, res, calls := env.try(t, train.ActionStartCheck, startCheckPayload{Branch: "train/7", Tip: commitB})
	q := port.StartCheckRequest{Project: testProject, Branch: "train/7", Tip: commitB, Target: "main", Key: platformKey(r)}
	if want := (core.CheckStartDone{Key: core.ActionKey(r.Key), Request: "pr-1", Link: checkLink}); !reflect.DeepEqual(res.input, want) ||
		len(calls) != 1 || !reflect.DeepEqual(calls[0].Args, []any{q}) {
		t.Errorf("start-check: %+v after %+v; want %#v after StartCheck %+v", res, calls, want, q)
	}

	later := testStart.Add(time.Hour)
	onRequest := func(k ids.IdempotencyKey) []any { return []any{testProject, checkRef, k} }
	for _, c := range []struct {
		kind     train.ActionKind
		payload  any
		args     func(ids.IdempotencyKey) []any
		input    func(core.ActionKey) core.Input
		goneDone bool
	}{
		{train.ActionRetryCheck, requestPayload{Request: "pr-1"}, onRequest, func(k core.ActionKey) core.Input { return core.CheckRetried{Key: k} }, false},
		{train.ActionRetryTipCheck, retryTipPayload{Target: "main", Tip: commitB}, func(k ids.IdempotencyKey) []any {
			return []any{testProject, "main", train.Commit(commitB), k}
		}, nil, false},
		{train.ActionCancelCheck, requestPayload{Request: "pr-1"}, onRequest, nil, true},
		{train.ActionCloseCheckRequest, requestPayload{Request: "pr-1"}, onRequest, nil, true},
		{train.ActionDeleteBranch, branchPayload{Branch: "train/7"}, func(k ids.IdempotencyKey) []any {
			return []any{testProject, "train/7", k}
		}, nil, true},
	} {
		fail = nil
		r, res, calls := env.try(t, c.kind, c.payload)
		var want core.Input
		if c.input != nil {
			want = c.input(core.ActionKey(r.Key))
		}
		if args := c.args(platformKey(r)); !reflect.DeepEqual(res.input, want) || res.failure != nil || res.reissue ||
			len(calls) != 1 || !reflect.DeepEqual(calls[0].Args, args) {
			t.Errorf("%s: %+v after %+v; want input %#v after a call with %v", c.kind, res, calls, want, args)
		}
		fail = port.ErrNotFound
		if _, res, _ := env.try(t, c.kind, c.payload); (res.failure == nil && res.input == nil) != c.goneDone {
			t.Errorf("%s on an object already gone: %+v; want done %v", c.kind, res, c.goneDone)
		}
		fail = &port.RateLimitedError{RetryAt: later}
		if _, res, _ := env.try(t, c.kind, c.payload); res.input != nil || res.failure == nil ||
			res.failure.class != train.BlockedPlatformRateLimit || !res.failure.retryAt.Equal(later) {
			t.Errorf("%s rate limited: %+v; want a rate-limit failure until %v", c.kind, res, later)
		}
	}

	ff := fastForwardPayload{Target: "main", From: commitA, To: commitB}
	for _, c := range []struct {
		got  port.FastForwardResult
		err  error
		want core.FastForwardOutcome
	}{
		{port.FastForwardDone, nil, core.FastForwardSucceeded},
		{port.FastForwardTipMoved, nil, core.FastForwardTipMoved},
		{port.FastForwardProtected, nil, core.FastForwardProtected},
		{port.FastForwardUnknown, nil, core.FastForwardUnknown},
		{"", port.ErrUnknownResult, core.FastForwardUnknown},
	} {
		ffResult, fail, stepAtCall = c.got, c.err, ""
		r, res, calls := env.try(t, train.ActionFastForward, ff)
		q := port.FastForwardRequest{Project: testProject, Target: "main", From: commitA, To: commitB, Key: platformKey(r)}
		if want := (core.FastForwardDone{Key: core.ActionKey(r.Key), Outcome: c.want}); !reflect.DeepEqual(res.input, want) ||
			res.failure != nil || len(calls) != 1 || !reflect.DeepEqual(calls[0].Args, []any{q}) || stepAtCall != "running" {
			t.Errorf("fast-forward giving %q, %v: %+v after %+v, step %q at the call; want %#v after %+v, the step running",
				c.got, c.err, res, calls, stepAtCall, want, q)
		}
	}
	fail = port.ErrTokenInvalid
	if _, res, _ := env.try(t, train.ActionFastForward, ff); res.input != nil || res.failure == nil || res.failure.class != train.BlockedPlatformToken {
		t.Errorf("fast-forward with an invalid token: %+v; want a platform-token failure and no input", res)
	}

	env.logs.Reset()
	if _, res, calls := env.try(t, train.ActionFastForward, map[string]any{"target": 5}); res.input != nil || res.failure == nil ||
		len(calls) != 0 || !strings.Contains(env.logs.String(), `"level":"ERROR"`) {
		t.Errorf("fast-forward whose payload does not decode: %+v after %+v, log %s; want a failure, no call, an error logged",
			res, calls, env.logs.String())
	}
}

// TestConclusionMapping checks the input a read of a segment's conclusion delivers, after a read at the payload's
// tip on the record's target: pending; passed, also after the train closed the request, with the runs as checks;
// failed with each failed item, an unknown failure class as no class, the payload's changed files and the runs; a
// request closed outside the train; and a failed read keeping the record running.
func TestConclusionMapping(t *testing.T) {
	env := newPlatformEnv(t)
	at := testStart.Add(time.Minute)
	runs := []train.CheckRun{{Name: "build", Link: "https://forge.invalid/run/1", StartedAt: at, EndedAt: at.Add(time.Minute)}}
	checks := []core.Check{{Ref: "build", Link: "https://forge.invalid/run/1", Started: at, Finished: at.Add(time.Minute)}}
	failed := []train.FailedCheck{
		{Name: "build", Test: "TestA", Link: "https://forge.invalid/log/1", Class: train.FailureTestOrCode, Retryable: true, Files: []string{"a.go"}, FilesKnown: true},
		{Name: "lint", Class: train.FailureNotStarted},
		{Name: "e2e", Class: "flaky"},
	}
	failures := []core.CheckFailure{
		{Check: "build", Test: "TestA", Link: "https://forge.invalid/log/1", Class: core.FailureTestOrCode, Retryable: true, Files: []string{"a.go"}, FilesKnown: true},
		{Check: "lint", Class: core.FailureNotStarted},
		{Check: "e2e"},
	}
	var conclusion port.Conclusion
	var fail error
	env.ext.SegmentConclusionFunc = func(context.Context, ids.ProjectID, train.CheckRequestRef, train.Commit, string) (port.Conclusion, error) {
		return conclusion, fail
	}
	payload := conclusionPayload{Request: "pr-1", Tip: commitB, ChangedFiles: []string{"a.go", "b.go"}}
	args := []any{testProject, checkRef, train.Commit(commitB), "main"}
	for _, c := range []struct {
		what       string
		conclusion port.Conclusion
		want       func(core.ActionKey) core.Input
	}{
		{"pending", port.Conclusion{State: port.ConclusionPending, RequestOpen: true}, func(k core.ActionKey) core.Input {
			return core.CheckConcluded{Key: k, Conclusion: core.ConclusionPending}
		}},
		{"passed", port.Conclusion{State: port.ConclusionPassed, Runs: runs, RequestOpen: true}, func(k core.ActionKey) core.Input {
			return core.CheckConcluded{Key: k, Conclusion: core.ConclusionPassed, Checks: checks}
		}},
		{"passed and closed by the train", port.Conclusion{State: port.ConclusionPassed, Runs: runs, ClosedByTrain: true}, func(k core.ActionKey) core.Input {
			return core.CheckConcluded{Key: k, Conclusion: core.ConclusionPassed, Checks: checks}
		}},
		{"failed", port.Conclusion{State: port.ConclusionFailed, Runs: runs, Failures: failed, RequestOpen: true}, func(k core.ActionKey) core.Input {
			return core.CheckFailed{Key: k, Failures: failures, ChangedFiles: payload.ChangedFiles, Checks: checks}
		}},
		{"closed outside the train", port.Conclusion{State: port.ConclusionPending}, func(k core.ActionKey) core.Input {
			return core.CheckFailed{Key: k, ChangedFiles: payload.ChangedFiles, RequestClosed: true}
		}},
	} {
		conclusion = c.conclusion
		r, res, calls := env.try(t, train.ActionReadConclusion, payload)
		if want := c.want(core.ActionKey(r.Key)); !reflect.DeepEqual(res.input, want) || res.failure != nil ||
			len(calls) != 1 || !reflect.DeepEqual(calls[0].Args, args) {
			t.Errorf("%s: %+v after %+v; want %#v after reading the conclusion with %v", c.what, res, calls, want, args)
		}
	}
	fail = port.ErrUnreachable
	if _, res, _ := env.try(t, train.ActionReadConclusion, payload); res.input != nil || res.failure == nil ||
		res.failure.class != train.BlockedPlatformUnreadable {
		t.Errorf("unreachable platform: %+v; want a platform-unreadable failure", res)
	}
}

// TestReadConclusionSendsTipAndTarget checks that the record of a read of a segment's conclusion, encoded from the
// state a decision left, asks the platform about the tip of the segment holding the request, on the record's target
// branch.
func TestReadConclusionSendsTipAndTarget(t *testing.T) {
	env := newPlatformEnv(t)
	env.ext.SegmentConclusionFunc = func(context.Context, ids.ProjectID, train.CheckRequestRef, train.Commit, string) (port.Conclusion, error) {
		return port.Conclusion{State: port.ConclusionPending, RequestOpen: true}, nil
	}
	after := core.State{
		Branch:   core.TargetBranch{Name: "release"},
		Segments: []core.Segment{{ID: 6, Tip: commitA, CheckRequest: "pr-0"}, {ID: 7, Tip: commitB, CheckRequest: "pr-1"}},
	}
	specs, err := encodeAction(core.ReadConclusion{Request: "pr-1"}, after, testStart)
	if err != nil || len(specs) != 1 {
		t.Fatalf("encodeAction = %d records, %v; want one", len(specs), err)
	}
	var r store.ActionRecord
	env.commit(t, func(ctx context.Context, tx *gorm.DB) error {
		r, _, err = env.repo.AddAction(ctx, tx, store.ActionRecord{
			Project: testProject, Key: "conclusion/7", Kind: specs[0].kind, Target: "release", Entry: 4, Segment: 7,
			Payload: specs[0].payload, CreatedAt: testStart,
		})
		return err
	})
	before := len(env.ext.Calls())
	res := env.exec.handlers[train.ActionReadConclusion](env.ctx, r, func() {})
	calls := env.ext.Calls()[before:]
	want := []any{testProject, checkRef, train.Commit(commitB), "release"}
	if len(calls) != 1 || calls[0].Method != "SegmentConclusion" || !reflect.DeepEqual(calls[0].Args, want) || res.failure != nil {
		t.Errorf("read of the conclusion: %+v after %+v; want one SegmentConclusion with %v", res, calls, want)
	}
}

// TestRetryNotApplied checks both retries of checks: one the platform did not apply is renewed and sent again
// under a new platform key, and one that took effect, or left nothing to re-run, finishes.
func TestRetryNotApplied(t *testing.T) {
	env := newPlatformEnv(t)
	var mu sync.Mutex
	sent := map[string][]ids.IdempotencyKey{}
	send := func(method string, key ids.IdempotencyKey) error {
		mu.Lock()
		defer mu.Unlock()
		if sent[method] = append(sent[method], key); len(sent[method]) == 1 {
			return port.ErrNotApplied
		}
		return nil
	}
	env.ext.RetryCheckFunc = func(_ context.Context, _ ids.ProjectID, _ train.CheckRequestRef, key ids.IdempotencyKey) error {
		return send("RetryCheck", key)
	}
	env.ext.RetryTipCheckFunc = func(_ context.Context, _ ids.ProjectID, _ string, _ train.Commit, key ids.IdempotencyKey) error {
		return send("RetryTipCheck", key)
	}
	env.addStep(t, "retry/7/1", train.ActionRetryCheck, requestPayload{Request: "pr-1"})
	env.addStep(t, "retry-tip/c0/1", train.ActionRetryTipCheck, retryTipPayload{Target: "main", Tip: "c0"})
	line := &inputLine{repo: env.repo}
	env.run(t, line)
	mu.Lock()
	defer mu.Unlock()
	for _, method := range []string{"RetryCheck", "RetryTipCheck"} {
		if keys := sent[method]; len(keys) != 2 || keys[0] == keys[1] {
			t.Errorf("%s sent under %q; want twice, the second under a new key", method, keys)
		}
	}
	for _, key := range []ids.IdempotencyKey{"retry/7/1", "retry-tip/c0/1"} {
		if r := env.record(t, key); r.FinishedAt.IsZero() {
			t.Errorf("record %q after the second send: %+v; want it finished", key, r)
		}
	}
	line.mu.Lock()
	defer line.mu.Unlock()
	if want := []core.Input{core.CheckRetried{Key: "retry/7/1"}}; !reflect.DeepEqual(line.inputs, want) {
		t.Errorf("inputs %#v; want %#v", line.inputs, want)
	}
}

// TestResumeAfterRestartPlatform checks the platform actions left unfinished at a restart: a fast-forward whose try
// began, or whose outcome could not be delivered, answers unknown without calling the platform, while one no try
// began is sent; a retry of checks is resubmitted under its platform key; a started check and a cancel are sent
// again.
func TestResumeAfterRestartPlatform(t *testing.T) {
	env := newPlatformEnv(t)
	env.ext.FastForwardFunc = func(context.Context, port.FastForwardRequest) (port.FastForwardResult, error) {
		return port.FastForwardDone, nil
	}
	env.ext.StartCheckFunc = func(context.Context, port.StartCheckRequest) (train.CheckRequestRef, error) { return checkRef, nil }
	keyed := func(context.Context, ids.ProjectID, train.CheckRequestRef, ids.IdempotencyKey) error { return nil }
	env.ext.RetryCheckFunc, env.ext.CancelCheckFunc = keyed, keyed
	ff := fastForwardPayload{Target: "main", From: commitA, To: commitB}
	recs := map[ids.IdempotencyKey]store.ActionRecord{}
	for _, rec := range []struct {
		key             ids.IdempotencyKey
		kind            train.ActionKind
		payload         any
		step, lastError string
	}{
		{"ff/began", train.ActionFastForward, ff, "running", ""},
		{"ff/undelivered", train.ActionFastForward, ff, "", unrecorded.lastError},
		{"ff/new", train.ActionFastForward, ff, "", ""},
		{"retry/7/1", train.ActionRetryCheck, requestPayload{Request: "pr-1"}, "", ""},
		{"check/7", train.ActionStartCheck, startCheckPayload{Branch: "train/7", Tip: commitB}, "", ""},
		{"cancel/7", train.ActionCancelCheck, requestPayload{Request: "pr-1"}, "", ""},
	} {
		r := env.addStep(t, rec.key, rec.kind, rec.payload)
		r.Step, r.LastError = rec.step, rec.lastError
		if rec.lastError != "" {
			r.Attempts = 1
		}
		env.commit(t, func(ctx context.Context, tx *gorm.DB) error {
			_, err := env.repo.UpdateAction(ctx, tx, r)
			return err
		})
		recs[rec.key] = r
	}
	line := &inputLine{repo: env.repo}
	env.run(t, line)
	byText := func(a, b porttest.Call) int { return strings.Compare(fmt.Sprint(a), fmt.Sprint(b)) }
	want := slices.SortedFunc(slices.Values([]porttest.Call{
		{Method: "FastForward", Args: []any{port.FastForwardRequest{
			Project: testProject, Target: "main", From: commitA, To: commitB, Key: platformKey(recs["ff/new"]),
		}}},
		{Method: "RetryCheck", Args: []any{testProject, checkRef, platformKey(recs["retry/7/1"])}},
		{Method: "StartCheck", Args: []any{port.StartCheckRequest{
			Project: testProject, Branch: "train/7", Tip: commitB, Target: "main", Key: platformKey(recs["check/7"]),
		}}},
		{Method: "CancelCheck", Args: []any{testProject, checkRef, platformKey(recs["cancel/7"])}},
	}), byText)
	if got := slices.SortedFunc(slices.Values(env.ext.Calls()), byText); !reflect.DeepEqual(got, want) {
		t.Errorf("calls after the restart %+v; want %+v", got, want)
	}
	line.mu.Lock()
	defer line.mu.Unlock()
	for _, in := range []core.Input{
		core.FastForwardDone{Key: "ff/began", Outcome: core.FastForwardUnknown},
		core.FastForwardDone{Key: "ff/undelivered", Outcome: core.FastForwardUnknown},
		core.FastForwardDone{Key: "ff/new", Outcome: core.FastForwardSucceeded},
		core.CheckRetried{Key: "retry/7/1"},
		core.CheckStartDone{Key: "check/7", Request: "pr-1"},
	} {
		if !slices.ContainsFunc(line.inputs, func(got core.Input) bool { return reflect.DeepEqual(got, in) }) {
			t.Errorf("inputs %#v; want %#v among them", line.inputs, in)
		}
	}
	if r := env.record(t, "cancel/7"); r.FinishedAt.IsZero() {
		t.Errorf("cancel after the restart: %+v; want it finished", r)
	}
}
