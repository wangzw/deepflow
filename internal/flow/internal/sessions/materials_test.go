package sessions

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/planprep"
	"github.com/wangzw/deepflow/internal/flow/internal/steprun"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/steps"
)

type hookFunc func(ctx context.Context, a core.Action, execKey string, b core.SessionBrief) (Prepared, error)

func (f hookFunc) BeforeStart(ctx context.Context, a core.Action, execKey string, b core.SessionBrief) (Prepared, error) {
	return f(ctx, a, execKey, b)
}

type sourceFunc func(ctx context.Context, a core.Action, b core.SessionBrief) (Materials, error)

func (f sourceFunc) Materials(ctx context.Context, a core.Action, b core.SessionBrief) (Materials, error) {
	return f(ctx, a, b)
}

// grantsTakers are purposes whose sessions get the grants, one per role;
// judging are those whose sessions do not.
var (
	grantsTakers = []core.RunPurpose{core.PurposeEngineerImplement, core.PurposeArchitectWork, core.PurposeTriage}
	judging      = []core.RunPurpose{
		core.PurposeReview, core.PurposeReReview, core.PurposeFixCheck,
		core.PurposeDispatcherCollate, core.PurposeDispatcherInvestigate,
	}
)

// mustStart runs Start and fails the test unless a session started.
func mustStart(t *testing.T, e *env, b core.SessionBrief) core.SessionStarted {
	t.Helper()
	started, o, err := e.start(t, b)
	if err != nil || o != nil {
		t.Fatalf("Start = %+v, %v; want a session", o, err)
	}
	return started
}

// notStarted runs Start, expects an outcome of status with the given
// counting and cause, and checks agent was not called.
func notStarted(t *testing.T, e *env, b core.SessionBrief, status core.ActionStatus, uncounted bool, cause string) core.ActionOutcome {
	t.Helper()
	_, o, err := e.start(t, b)
	if err != nil || o == nil {
		t.Fatalf("Start = %+v, %v; want an outcome", o, err)
	}
	if o.Status != status || o.Uncounted != uncounted || o.Cause != cause {
		t.Errorf("outcome %+v, want status %s, uncounted %v, cause %q", *o, status, uncounted, cause)
	}
	if n := len(calls[port.StartSession](e.agent, "Start")) + len(calls[port.ResumeSession](e.agent, "Resume")); n != 0 {
		t.Errorf("agent started %d runs", n)
	}
	return *o
}

func mustContain(t *testing.T, msg string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if !strings.Contains(msg, p) {
			t.Errorf("message lacks %q:\n%s", p, msg)
		}
	}
}

func mustLack(t *testing.T, msg string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if strings.Contains(msg, p) {
			t.Errorf("message holds %q:\n%s", p, msg)
		}
	}
}

// TestGrantsAtExecution checks that the sessions of architects, engineers and
// triage get the grants in force when the start runs, and judging sessions
// none.
func TestGrantsAtExecution(t *testing.T) {
	now := t0.Add(time.Hour)
	expired, later := t0.Add(30*time.Minute), t0.Add(2*time.Hour)
	grants := []store.Grant{
		{Project: testProject, No: 1, Words: "may push release tags", Scope: "tags v*", Source: "user", GrantedAt: t0},
		{
			Project: testProject, No: 2, Words: "may deploy to staging", Scope: "staging", ExpiresAt: &later,
			Source: "pending", Pending: "pending-7", GrantedAt: t0,
		},
		{Project: testProject, No: 3, Words: "may close issues", Scope: "all", ExpiresAt: &expired, Source: "user", GrantedAt: t0},
		{Project: testProject, No: 4, Words: "may delete branches", Scope: "all", RevokedAt: &expired, Source: "user", GrantedAt: t0},
	}
	for _, p := range grantsTakers {
		t.Run(string(p), func(t *testing.T) {
			e := newEnv(t)
			e.clock, e.records.grants = clocktest.New(now), grants
			mustStart(t, e, core.SessionBrief{Purpose: p})
			msg := e.message(t)
			mustContainInOrder(t, msg, "## Grants", "replace any grant given before",
				"may push release tags", "Scope: tags v*", "until revoked", "Source: the user",
				"may deploy to staging", "Scope: staging", "until "+later.Format(time.RFC3339), "pending item `pending-7`")
			mustLack(t, msg, "may close issues", "may delete branches")
			got := e.records.called("Grants")
			if len(got) != 1 || got[0].tx != nil {
				t.Fatalf("Grants calls %+v, want one with no transaction", got)
			}
			f := got[0].filter.(store.GrantFilter)
			if f.ValidAt == nil || !f.ValidAt.Equal(now) || !slices.Equal(f.Projects, []ids.ProjectID{testProject}) {
				t.Errorf("filter %+v, want the project's grants valid at %v", f, now)
			}
		})
	}
	t.Run("none in force", func(t *testing.T) {
		e := newEnv(t)
		e.clock, e.records.grants = clocktest.New(now), grants[2:]
		mustStart(t, e, core.SessionBrief{Purpose: core.PurposeEngineerImplement})
		mustContain(t, e.message(t), "## Grants", "No grant of the project is in force now")
	})
	for _, p := range judging {
		t.Run(string(p), func(t *testing.T) {
			e := newEnv(t)
			e.records.grants = grants
			mustStart(t, e, core.SessionBrief{Purpose: p})
			mustLack(t, e.message(t), "## Grants", "may push release tags")
			if got := e.records.called("Grants"); len(got) != 0 {
				t.Errorf("grants read for a %s session", p)
			}
		})
	}
}

// TestDirectivesEverySession checks that every session gets every directive
// of the project, as replacing those given before.
func TestDirectivesEverySession(t *testing.T) {
	directives := []store.Directive{
		{Project: testProject, No: 1, Words: "Keep commits small."},
		{Project: testProject, No: 2, Words: "Read the migration notes first."},
	}
	for _, p := range core.RunPurpose("").Values() {
		t.Run(string(p), func(t *testing.T) {
			e := newEnv(t)
			e.records.directives = directives
			mustStart(t, e, core.SessionBrief{Purpose: p})
			mustContainInOrder(t, e.message(t), "## Directives", "replace any directive given before",
				"Keep commits small.", "Read the migration notes first.")
			got := e.records.called("Directives")
			if len(got) != 1 || got[0].tx != nil ||
				!reflect.DeepEqual(got[0].filter, store.DirectiveFilter{Projects: []ids.ProjectID{testProject}}) {
				t.Errorf("Directives calls %+v, want one for the project's directives not deleted", got)
			}
		})
	}
	t.Run("none", func(t *testing.T) {
		e := newEnv(t)
		mustStart(t, e, core.SessionBrief{Purpose: core.PurposeReview})
		mustContain(t, e.message(t), "## Directives", "The project has no directives now")
	})
}

// checkoutsOf returns the checkout requests the steps got, failing the test
// on another request.
func checkoutsOf(t *testing.T, e *env) []steprun.Request {
	t.Helper()
	reqs := e.steps.Calls()
	for _, r := range reqs {
		if _, ok := r.Step.(steps.CheckoutRequest); !ok {
			t.Fatalf("step request %+v is not a checkout", r)
		}
	}
	return reqs
}

func checkoutPath(target string) string { return testRoot + "/.workflow/checkouts/" + target }

// TestCheckout checks the flow-checkout steps of the runs that read code on a
// target branch: the request, which branches each purpose reads, the message
// and the start's data.
func TestCheckout(t *testing.T) {
	t.Run("request and message", func(t *testing.T) {
		e := newEnv(t)
		got := mustStart(t, e, core.SessionBrief{Purpose: core.PurposeEngineerImplement, Checkout: true})
		want := steprun.Request{
			Project: testProject, Key: execKey + "/1", Origin: "start/1", Timeout: testTimeout,
			Step: steps.CheckoutRequest{Repo: testRoot, URL: testRemote, Target: testTarget, Checkout: checkoutPath(testTarget)},
		}
		if reqs := checkoutsOf(t, e); len(reqs) != 1 || !reflect.DeepEqual(reqs[0], want) {
			t.Errorf("step requests %+v, want %+v", reqs, want)
		}
		msg := e.message(t)
		mustContain(t, msg, "`"+checkoutPath(testTarget)+"`", "`"+testCommit+"`")
		mustLack(t, msg, "could not be fetched")
		if got.CheckoutCommit != testCommit || !got.Fetched {
			t.Errorf("data %+v, want the checkout's commit, fetched", got)
		}
	})
	t.Run("no stored policy", func(t *testing.T) {
		e := newEnv(t)
		e.records.policies = nil
		mustStart(t, e, core.SessionBrief{Purpose: core.PurposeEngineerImplement, Checkout: true})
		if reqs := checkoutsOf(t, e); len(reqs) != 1 || reqs[0].Timeout != flow.DefaultStepTimeout {
			t.Errorf("step requests %+v, want the timeout %v", reqs, flow.DefaultStepTimeout)
		}
	})
	t.Run("not fetched", func(t *testing.T) {
		e := newEnv(t)
		e.steps.RunFunc = checkoutDone(false)
		got := mustStart(t, e, core.SessionBrief{Purpose: core.PurposeReview, Checkout: true})
		mustContain(t, e.message(t), "`"+testCommit+"`", "could not be fetched this time")
		if got.CheckoutCommit != testCommit || got.Fetched {
			t.Errorf("data %+v, want the checkout's commit, not fetched", got)
		}
	})
	taskA, taskB, taskC := ids.New[ids.ItemID](), ids.New[ids.ItemID](), ids.New[ids.ItemID]()
	for _, tc := range []struct {
		name    string
		brief   core.SessionBrief
		targets []string
	}{
		{"architect", core.SessionBrief{Purpose: core.PurposeArchitectWork, Checkout: true}, []string{testTarget}},
		{"triage", core.SessionBrief{Purpose: core.PurposeTriage, Checkout: true}, []string{testDefault}},
		{"collation", core.SessionBrief{
			Purpose: core.PurposeDispatcherCollate, Checkout: true, DispatcherKind: flow.DispatcherCollation, Batches: []int64{7, 8, 9},
		}, []string{"main", "release/1"}},
		{"investigation", core.SessionBrief{
			Purpose: core.PurposeDispatcherInvestigate, Checkout: true,
			Carried: []core.CarriedItem{{Kind: core.CarriedDispatcherEntry, No: 5}},
		}, []string{"release/2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.targets = map[ids.ItemID]string{testTask: testTarget, taskA: "main", taskB: "release/1", taskC: "other"}
			e.records.batches = []store.PlanBatch{
				{Project: testProject, No: 7, Task: taskA},
				{Project: testProject, No: 8, Task: taskB},
				{Project: testProject, No: 9, Task: taskA},
				{Project: testProject, No: 10, Task: taskC},
			}
			e.records.entries = []store.DispatchEntry{
				{Project: testProject, No: 4, TargetBranch: "other"}, {Project: testProject, No: 5, TargetBranch: "release/2"},
			}
			got := mustStart(t, e, tc.brief)
			reqs := checkoutsOf(t, e)
			if len(reqs) != len(tc.targets) {
				t.Fatalf("%d checkouts, want %v", len(reqs), tc.targets)
			}
			keys := map[ids.IdempotencyKey]bool{}
			for i, r := range reqs {
				q := r.Step.(steps.CheckoutRequest)
				wantKey := ids.IdempotencyKey(execKey + "/1")
				if len(reqs) > 1 {
					wantKey = ids.IdempotencyKey(fmt.Sprintf("%s/1/%d", execKey, i+1))
				}
				if q.Target != tc.targets[i] || q.Checkout != checkoutPath(tc.targets[i]) || r.Key != wantKey || keys[r.Key] {
					t.Errorf("checkout %d: %+v with key %s, want %s with key %s", i, q, r.Key, tc.targets[i], wantKey)
				}
				keys[r.Key] = true
				mustContain(t, e.message(t), "`"+checkoutPath(tc.targets[i])+"`")
			}
			if got.CheckoutCommit != testCommit {
				t.Errorf("data %+v, want the first checkout's commit", got)
			}
		})
	}
	t.Run("none for the fix check", func(t *testing.T) {
		e := newEnv(t)
		got := mustStart(t, e, core.SessionBrief{Purpose: core.PurposeFixCheck, Task: "check"})
		if n := len(e.steps.Calls()); n != 0 || got.CheckoutCommit != "" {
			t.Errorf("%d checkouts, data %+v; want none", n, got)
		}
	})
	t.Run("no target branch", func(t *testing.T) {
		e := newEnv(t)
		e.targets = map[ids.ItemID]string{}
		o := notStarted(t, e, core.SessionBrief{Purpose: core.PurposeArchitectWork, Checkout: true}, core.StatusFailed, false, "")
		if o.Detail == "" || len(e.steps.Calls()) != 0 {
			t.Errorf("outcome %+v after %d steps", o, len(e.steps.Calls()))
		}
	})
}

// TestCheckoutStepEndings checks the outcome of a start whose checkout did
// not give its result: one case per ending, the step's cause copied, a step
// whose start is unknown sent again under the same key, and nothing started
// only for a step that did not start and for a runner error, which is no
// ending of the step; a step that ran is redone under a new key.
func TestCheckoutStepEndings(t *testing.T) {
	const secret = "/var/lib/deepflow/secret"
	errorDoc := &steps.Document{
		Schema: 1, Step: steps.Checkout, Outcome: steps.OutcomeError, Reason: steps.ReasonTargetMissing, Detail: secret,
	}
	for _, tc := range []struct {
		ending         steprun.Ending
		doc            *steps.Document
		status         core.ActionStatus
		uncounted      bool
		nothingStarted bool
	}{
		{steprun.EndResult, errorDoc, core.StatusFailed, false, false},
		{steprun.EndNoResult, nil, core.StatusFailed, false, false},
		{steprun.EndTimeout, nil, core.StatusFailed, false, false},
		{steprun.EndLost, nil, core.StatusFailed, false, false},
		{steprun.EndLostNeverStarted, nil, core.StatusFailed, true, false},
		{steprun.EndNoSandboxPlace, nil, core.StatusNoSandboxPlace, false, false},
		{steprun.EndBackendUnreachable, nil, core.StatusSandboxBackendUnreachable, false, false},
		{steprun.EndStartUnknown, nil, core.StatusStartUnknown, false, false},
		{steprun.EndSandboxUnusable, nil, core.StatusFailed, false, true},
		{steprun.EndNotStarted, nil, core.StatusFailed, false, true},
	} {
		t.Run(string(tc.ending), func(t *testing.T) {
			e := newEnv(t)
			res := steprun.Result{Project: testProject, Step: steps.Checkout, Ending: tc.ending, Document: tc.doc, Detail: secret}
			e.steps.RunFunc = func(context.Context, steprun.Request) (steprun.Result, error) { return res, nil }
			o := notStarted(t, e, core.SessionBrief{Purpose: core.PurposeArchitectWork, Checkout: true}, tc.status, tc.uncounted, res.Cause())
			if strings.Contains(o.Detail, secret) || (tc.doc != nil && !strings.Contains(o.Detail, string(steps.ReasonTargetMissing))) {
				t.Errorf("Detail %q", o.Detail)
			}
			if o.NothingStarted != tc.nothingStarted {
				t.Errorf("NothingStarted %v, want %v", o.NothingStarted, tc.nothingStarted)
			}
		})
	}
	t.Run("runner error", func(t *testing.T) {
		e := newEnv(t)
		e.steps.RunFunc = func(context.Context, steprun.Request) (steprun.Result, error) {
			return steprun.Result{}, fmt.Errorf("steprun: checkout: starting the step: %w: %s", port.ErrIdempotencyConflict, secret)
		}
		o := notStarted(t, e, core.SessionBrief{Purpose: core.PurposeArchitectWork, Checkout: true}, core.StatusFailed, false, "")
		if strings.Contains(o.Detail, secret) || !strings.HasPrefix(o.Detail, "the checkout step failed: ") || !o.NothingStarted {
			t.Errorf("outcome %+v, want the error's class in the Detail and the key kept", o)
		}
	})
}

// TestCheckoutLast checks that the checkouts are taken last before agent: a
// start whose reads, material files or credentials fail runs no checkout
// step, so its retry under the same key checks out afresh.
func TestCheckoutLast(t *testing.T) {
	failing := errors.New("database is locked")
	for name, fail := range map[string]func(*env){
		"grants":     func(e *env) { e.records.err = map[string]error{"Grants": failing} },
		"directives": func(e *env) { e.records.err = map[string]error{"Directives": failing} },
		"worktree":   func(e *env) { e.records.err = map[string]error{"Worktrees": failing} },
		"material file": func(e *env) {
			e.files.WriteFileFunc = func(context.Context, port.FileRef, []byte) error { return failing }
		},
		"credentials": func(e *env) { e.creds.err = failing },
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.records.worktrees = []store.Worktree{{Project: testProject, Unit: testUnit, Path: testRoot + "/.workflow/worktrees/unit-1"}}
			fail(e)
			b := core.SessionBrief{
				Purpose: core.PurposeEngineerImplement, Checkout: true, Worktree: true,
				Materials: []core.Material{{Name: "notes.md", Text: "notes"}},
			}
			o := notStarted(t, e, b, core.StatusFailed, false, "")
			if n := len(e.steps.Calls()); !o.NothingStarted || n != 0 {
				t.Errorf("outcome %+v after %d checkout steps, want nothing started and none", o, n)
			}
		})
	}
}

// keyedSteps returns a step runner that, as exec does, runs one checkout per
// key, answers a key again with the same request by that checkout's result
// and refuses it with another request; runs counts the checkouts run.
func keyedSteps(runs *int) func(context.Context, steprun.Request) (steprun.Result, error) {
	held := map[ids.IdempotencyKey]steprun.Request{}
	done := checkoutDone(true)
	return func(ctx context.Context, req steprun.Request) (steprun.Result, error) {
		first, ok := held[req.Key]
		switch {
		case !ok:
			held[req.Key] = req
			*runs++
		case !reflect.DeepEqual(first, req):
			return steprun.Result{}, fmt.Errorf("steprun: checkout: starting the step: %w", port.ErrIdempotencyConflict)
		}
		return done(ctx, req)
	}
}

// TestCheckoutPerAttempt checks that every execution of a start takes its
// checkout afresh under "<execution key>/<attempt>", while agent gets the
// execution key: the retry after agent answered not started runs a new
// checkout step, also when the step timeout changed in between, where the
// first try's key would be refused on this retry and every later one until
// the stall.
func TestCheckoutPerAttempt(t *testing.T) {
	for name, change := range map[string]func(t *testing.T, e *env){
		"same policy": func(*testing.T, *env) {},
		"step timeout changed": func(t *testing.T, e *env) {
			doc, err := json.Marshal(flow.Policy{Image: testImage, StepTimeout: 2 * testTimeout})
			if err != nil {
				t.Fatal(err)
			}
			e.records.policies = []store.Policy{{Project: testProject, Document: doc}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			runs := 0
			e.steps.RunFunc = keyedSteps(&runs)
			answers := []error{&port.NotStartedError{Reason: port.NotStartedNoCapacity}, nil}
			e.agent.StartFunc = func(context.Context, port.StartSession) (port.SessionStarted, error) {
				err := answers[0]
				answers = answers[1:]
				if err != nil {
					return port.SessionStarted{}, err
				}
				return port.SessionStarted{Session: newSession, Run: newRun}, nil
			}
			b := core.SessionBrief{Purpose: core.PurposeEngineerImplement, Checkout: true}
			a, s := action(t, core.ActionStartEngineer, b), e.starter(t)
			_, o, err := s.Start(tenantCtx(t), a, core.Execution{Key: execKey, Attempt: 1}, b)
			if err != nil || o == nil || o.Status != core.StatusNoSandboxPlace {
				t.Fatalf("first try = %+v, %v; want no sandbox place", o, err)
			}
			change(t, e)
			if _, o, err = s.Start(tenantCtx(t), a, core.Execution{Key: execKey, Attempt: 2}, b); err != nil || o != nil {
				t.Fatalf("retry = %+v, %v; want a session", o, err)
			}
			var keys []ids.IdempotencyKey
			for _, r := range checkoutsOf(t, e) {
				keys = append(keys, r.Key)
			}
			if want := []ids.IdempotencyKey{execKey + "/1", execKey + "/2"}; !slices.Equal(keys, want) || runs != 2 {
				t.Errorf("checkout keys %q, %d run; want %q, each run", keys, runs, want)
			}
			for _, req := range calls[port.StartSession](e.agent, "Start") {
				if req.Key != execKey {
					t.Errorf("start under %s, want %s", req.Key, execKey)
				}
			}
		})
	}
}

// TestWorktreePath checks that the unit's worktree path is in the message of
// a run of a unit with a worktree.
func TestWorktreePath(t *testing.T) {
	const path = testRoot + "/.workflow/worktrees/unit-1"
	for _, b := range []core.SessionBrief{
		{Purpose: core.PurposeEngineerImplement, Worktree: true},
		{Purpose: core.PurposeReview, Worktree: true},
	} {
		t.Run(string(b.Purpose), func(t *testing.T) {
			e := newEnv(t)
			e.records.worktrees = []store.Worktree{{Project: testProject, Unit: testUnit, Path: path}}
			mustStart(t, e, b)
			mustContain(t, e.message(t), "`"+path+"`")
			got := e.records.called("Worktrees")
			want := store.UnitFilter{Projects: []ids.ProjectID{testProject}, Units: []ids.ItemID{testUnit}}
			if len(got) != 1 || got[0].tx != nil || !reflect.DeepEqual(got[0].filter, want) {
				t.Errorf("Worktrees calls %+v", got)
			}
		})
	}
	t.Run("no worktree recorded", func(t *testing.T) {
		e := newEnv(t)
		notStarted(t, e, core.SessionBrief{Purpose: core.PurposeEngineerImplement, Worktree: true}, core.StatusFailed, false, "")
	})
	t.Run("unit without a worktree", func(t *testing.T) {
		e := newEnv(t)
		mustStart(t, e, core.SessionBrief{Purpose: core.PurposeEngineerImplement})
		if got := e.records.called("Worktrees"); len(got) != 0 {
			t.Errorf("worktrees read for a unit without one")
		}
	})
}

// TestPlanCopyCheck checks the plan copy of an engineer's or a reviewer's
// run: a match is named in the message; a differing, missing, symlinked or
// disallowed copy is an uncounted mismatch; another read error is counted.
func TestPlanCopyCheck(t *testing.T) {
	for _, b := range []core.SessionBrief{
		{Purpose: core.PurposeEngineerImplement, PlanVersion: 2},
		{Purpose: core.PurposeReview, PlanVersion: 3},
	} {
		t.Run("match "+string(b.Purpose), func(t *testing.T) {
			e := newEnv(t)
			mustStart(t, e, b)
			p, _ := planCopy(b.PlanVersion)
			mustContain(t, e.message(t), "## Plan", fmt.Sprintf("version %d", b.PlanVersion), "`"+testRoot+"/"+p+"`")
			reads := e.files.Calls()
			if len(reads) != 1 || reads[0].Args[0] != (port.FileRef{Project: testProject, Path: p}) {
				t.Errorf("file calls %+v, want one read of the copy", reads)
			}
		})
	}
	const secret = "/var/lib/deepflow/secret"
	for name, tc := range map[string]struct {
		data      string
		err       error
		uncounted bool
	}{
		"differing digest": {data: "tampered", uncounted: true},
		"missing copy":     {err: port.ErrFileNotFound, uncounted: true},
		"symlink":          {err: fmt.Errorf("exec: %w", port.ErrSymlink), uncounted: true},
		"outside the root": {err: fmt.Errorf("exec: %w", port.ErrPathNotAllowed), uncounted: true},
		"other read error": {err: errors.New("read " + secret + ": i/o error")},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.files.ReadFileFunc = func(context.Context, port.FileRef) ([]byte, error) { return []byte(tc.data), tc.err }
			cause := ""
			if tc.uncounted {
				cause = planprep.CauseCopyMismatch
			}
			o := notStarted(t, e, core.SessionBrief{Purpose: core.PurposeEngineerImplement, PlanVersion: 2},
				core.StatusFailed, tc.uncounted, cause)
			if strings.Contains(o.Detail, secret) || (!tc.uncounted && !strings.HasSuffix(o.Detail, ": failed")) {
				t.Errorf("Detail %q", o.Detail)
			}
		})
	}
	t.Run("version the ledger lacks", func(t *testing.T) {
		e := newEnv(t)
		notStarted(t, e, core.SessionBrief{Purpose: core.PurposeEngineerImplement, PlanVersion: 9}, core.StatusFailed, false, "")
	})
	t.Run("unit the ledger lacks", func(t *testing.T) {
		e := newEnv(t)
		e.ledger.UnitsFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]port.UnitValues, error) { return nil, nil }
		o := notStarted(t, e, core.SessionBrief{Purpose: core.PurposeEngineerImplement, PlanVersion: 2}, core.StatusFailed, false, "")
		if want := "the unit is not in the ledger"; o.Detail != want {
			t.Errorf("Detail %q, want %q", o.Detail, want)
		}
	})
	t.Run("no check for a collation", func(t *testing.T) {
		e := newEnv(t)
		mustStart(t, e, core.SessionBrief{Purpose: core.PurposeDispatcherCollate, PlanVersion: 2})
		if n := len(e.files.Calls()); n != 0 {
			t.Errorf("%d file calls for a collation", n)
		}
	})
}

// TestStartHook checks the hook of a purpose: called first, its outcome ends
// the execution before agent, its start is echoed and its lines are in the
// message.
func TestStartHook(t *testing.T) {
	brief := core.SessionBrief{Purpose: core.PurposeEngineerImplement, PlanVersion: 2, Checkout: true}
	t.Run("outcome", func(t *testing.T) {
		e := newEnv(t)
		gone := &core.ActionOutcome{Status: core.StatusFailed, Detail: "work branch gone"}
		e.hooks = map[core.RunPurpose]StartHook{brief.Purpose: hookFunc(
			func(context.Context, core.Action, string, core.SessionBrief) (Prepared, error) {
				return Prepared{Outcome: gone}, nil
			},
		)}
		_, o, err := e.start(t, brief)
		if err != nil || !reflect.DeepEqual(o, gone) {
			t.Errorf("Start = %+v, %v; want the hook's outcome", o, err)
		}
		if n := len(e.agent.Calls()) + len(e.files.Calls()) + len(e.steps.Calls()); n != 0 {
			t.Errorf("%d calls after the hook's outcome", n)
		}
	})
	t.Run("start and lines", func(t *testing.T) {
		e := newEnv(t)
		start := &core.BranchStart{Commit: "abc123", Source: ids.New[ids.ItemID]()}
		var got []any
		e.hooks = map[core.RunPurpose]StartHook{
			brief.Purpose: hookFunc(func(_ context.Context, a core.Action, key string, b core.SessionBrief) (Prepared, error) {
				got = []any{a, key, b}
				return Prepared{Start: start, StartCommit: "def456", Lines: []string{"The work branch moved to its new start."}}, nil
			}),
			core.PurposeReview: hookFunc(func(context.Context, core.Action, string, core.SessionBrief) (Prepared, error) {
				t.Error("the hook of another purpose was called")
				return Prepared{}, nil
			}),
		}
		started := mustStart(t, e, brief)
		if !reflect.DeepEqual(got, []any{action(t, core.ActionStartEngineer, brief), execKey, brief}) {
			t.Errorf("hook got %+v", got)
		}
		if !reflect.DeepEqual(started.Start, start) || started.StartCommit != "def456" {
			t.Errorf("data %+v, want the hook's start", started)
		}
		mustContain(t, e.message(t), "The work branch moved to its new start.")
	})
	t.Run("error", func(t *testing.T) {
		e := newEnv(t)
		e.hooks = map[core.RunPurpose]StartHook{brief.Purpose: hookFunc(
			func(context.Context, core.Action, string, core.SessionBrief) (Prepared, error) {
				return Prepared{}, errors.New("open /var/lib/deepflow/secret")
			},
		)}
		o := notStarted(t, e, brief, core.StatusFailed, false, "")
		if strings.Contains(o.Detail, "/var/lib") || !o.NothingStarted {
			t.Errorf("outcome %+v, want a Detail without the path and nothing started", o)
		}
	})
}

func materialsDir(key string) string {
	sum := sha256.Sum256([]byte(key))
	return ".workflow/materials/" + hex.EncodeToString(sum[:])[:32]
}

// TestMaterialFiles checks that the brief's materials and the sources' files
// are written under the execution's materials directory and named in the
// message, with the named files and lines, and that a name that is not a
// plain file name is a defect.
func TestMaterialFiles(t *testing.T) {
	brief := core.SessionBrief{
		Purpose: core.PurposeReview, Task: "review", Materials: []core.Material{{Name: "review-brief.md", Text: "what to review"}},
	}
	withSource := func(e *env, files ...core.Material) {
		e.sources = map[core.RunPurpose][]MaterialSource{brief.Purpose: {sourceFunc(
			func(context.Context, core.Action, core.SessionBrief) (Materials, error) {
				return Materials{
					Files: files, Named: []NamedFile{{Path: ".workflow/versions/abc/plan.md", What: "the plan, version 3"}},
					Lines: []string{"The change touches three files."},
				}, nil
			},
		)}}
	}
	dir := materialsDir(execKey)
	e := newEnv(t)
	withSource(e, core.Material{Name: "changes.md", Text: "the changes"})
	mustStart(t, e, brief)
	want := map[string]string{dir + "/review-brief.md": "what to review", dir + "/changes.md": "the changes"}
	if got := e.writtenFiles(); !reflect.DeepEqual(got, want) {
		t.Errorf("written %v, want %v", got, want)
	}
	mustContainInOrder(t, e.message(t), "## Materials", "`"+testRoot+"/"+dir+"/review-brief.md`", "`"+testRoot+"/"+dir+"/changes.md`",
		"`"+testRoot+"/.workflow/versions/abc/plan.md`: the plan, version 3", "The change touches three files.")

	t.Run("same key same paths", func(t *testing.T) {
		again := newEnv(t)
		withSource(again, core.Material{Name: "changes.md", Text: "the changes"})
		mustStart(t, again, brief)
		if got := again.writtenFiles(); !slices.Equal(slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want))) {
			t.Errorf("written %v, want the paths %v", got, want)
		}
		other := newEnv(t)
		if _, o, err := other.starter(t).Start(tenantCtx(t), action(t, core.ActionStartReview, brief), core.Execution{Key: "start/1/1"}, brief); err != nil || o != nil {
			t.Fatalf("Start = %+v, %v", o, err)
		}
		if _, ok := other.writtenFiles()[materialsDir("start/1/1")+"/review-brief.md"]; !ok || materialsDir("start/1/1") == dir {
			t.Errorf("another key wrote %v", other.writtenFiles())
		}
	})
	for _, name := range []string{"", ".", "..", "../x.md", "a/b.md", `a\b.md`, "review-brief.md"} {
		t.Run(fmt.Sprintf("name %q", name), func(t *testing.T) {
			e := newEnv(t)
			withSource(e, core.Material{Name: name, Text: "x"})
			if _, o, err := e.start(t, brief); !errors.Is(err, ErrInvalid) || o != nil {
				t.Errorf("Start = %+v, %v; want ErrInvalid", o, err)
			}
			if n := len(e.writtenFiles()) + len(e.agent.Calls()); n != 0 {
				t.Errorf("%d writes and agent calls after a bad name", n)
			}
		})
	}
	t.Run("write error", func(t *testing.T) {
		e := newEnv(t)
		e.files.WriteFileFunc = func(context.Context, port.FileRef, []byte) error { return errors.New("write /var/lib/x") }
		o := notStarted(t, e, brief, core.StatusFailed, false, "")
		if strings.Contains(o.Detail, "/var/lib") {
			t.Errorf("Detail %q", o.Detail)
		}
	})
}

// TestMaterialSourceErrors checks that the sources of a purpose are called in
// order and that a copy mismatch is uncounted and any other error counted.
func TestMaterialSourceErrors(t *testing.T) {
	brief := core.SessionBrief{Purpose: core.PurposeDispatcherCollate, DispatcherKind: flow.DispatcherCollation, Batches: []int64{3}}
	var order []string
	source := func(name string, err error) MaterialSource {
		return sourceFunc(func(_ context.Context, a core.Action, b core.SessionBrief) (Materials, error) {
			if !reflect.DeepEqual(a, action(t, core.ActionStartDispatcher, brief)) || !reflect.DeepEqual(b, brief) {
				t.Errorf("source %s got %+v, %+v", name, a, b)
			}
			order = append(order, name)
			return Materials{Lines: []string{"from " + name}}, err
		})
	}
	e := newEnv(t)
	e.sources = map[core.RunPurpose][]MaterialSource{brief.Purpose: {source("first", nil), source("second", nil)}}
	mustStart(t, e, brief)
	if !slices.Equal(order, []string{"first", "second"}) {
		t.Errorf("sources called %v", order)
	}
	mustContainInOrder(t, e.message(t), "from first", "from second")

	for name, tc := range map[string]struct {
		err       error
		uncounted bool
		cause     string
	}{
		"copy mismatch": {fmt.Errorf("collation: %w", planprep.ErrCopyMismatch), true, planprep.CauseCopyMismatch},
		"symlink":       {fmt.Errorf("collation: %w", port.ErrSymlink), true, planprep.CauseCopyMismatch},
		"path outside":  {fmt.Errorf("collation: %w", port.ErrPathNotAllowed), true, planprep.CauseCopyMismatch},
		"other error":   {errors.New("open /var/lib/deepflow/secret: denied"), false, ""},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.sources = map[core.RunPurpose][]MaterialSource{brief.Purpose: {source("failing", tc.err), source("after", nil)}}
			order = nil
			o := notStarted(t, e, brief, core.StatusFailed, tc.uncounted, tc.cause)
			if strings.Contains(o.Detail, "/var/lib") || !slices.Equal(order, []string{"failing"}) {
				t.Errorf("Detail %q after sources %v", o.Detail, order)
			}
		})
	}
}

// TestEngineerCredentials checks that an engineer's run gets the names the
// source hands, that the withheld names are told and echoed, and that other
// roles get none.
func TestEngineerCredentials(t *testing.T) {
	now := t0.Add(time.Minute)
	hand, withheld := []string{"DEPLOY_TOKEN", "NPM_TOKEN"}, []string{"PYPI_TOKEN"}
	for _, session := range []ids.SessionID{"", ids.New[ids.SessionID]()} {
		t.Run(fmt.Sprintf("resume %v", session != ""), func(t *testing.T) {
			e := newEnv(t)
			e.clock, e.creds.hand, e.creds.withheld = clocktest.New(now), hand, withheld
			got := mustStart(t, e, core.SessionBrief{Purpose: core.PurposeEngineerImplement, Session: session})
			var sent []string
			if session == "" {
				sent = calls[port.StartSession](e.agent, "Start")[0].Credentials
			} else {
				sent = calls[port.ResumeSession](e.agent, "Resume")[0].Credentials
			}
			if !slices.Equal(sent, hand) || !slices.Equal(got.Withheld, withheld) {
				t.Errorf("sent %v, withheld %v; want %v, %v", sent, got.Withheld, hand, withheld)
			}
			mustContainInOrder(t, e.message(t), "## Credentials", "`PYPI_TOKEN`")
			if c := e.creds.called(); len(c) != 1 || c[0] != (credentialsCall{testProject, testUnit, now}) {
				t.Errorf("credential calls %+v", c)
			}
		})
	}
	for _, p := range []core.RunPurpose{core.PurposeReview, core.PurposeArchitectWork, core.PurposeTriage, core.PurposeDispatcherCollate} {
		t.Run(string(p), func(t *testing.T) {
			e := newEnv(t)
			e.creds.hand, e.creds.withheld = hand, withheld
			got := mustStart(t, e, core.SessionBrief{Purpose: p})
			if reqs := calls[port.StartSession](e.agent, "Start"); len(reqs) != 1 || reqs[0].Credentials != nil || got.Withheld != nil {
				t.Errorf("requests %+v, data %+v; want no credentials", reqs, got)
			}
			if n := len(e.creds.called()); n != 0 {
				t.Errorf("credentials compared for a %s session", p)
			}
		})
	}
	t.Run("source error", func(t *testing.T) {
		e := newEnv(t)
		e.creds.err = errors.New("read /var/lib/deepflow/credentials")
		o := notStarted(t, e, core.SessionBrief{Purpose: core.PurposeEngineerImplement}, core.StatusFailed, false, "")
		if strings.Contains(o.Detail, "/var/lib") {
			t.Errorf("Detail %q", o.Detail)
		}
	})
	t.Run("repeated name", func(t *testing.T) {
		e := newEnv(t)
		e.creds.hand = []string{"NPM_TOKEN", "NPM_TOKEN"}
		if _, o, err := e.start(t, core.SessionBrief{Purpose: core.PurposeEngineerImplement}); !errors.Is(err, ErrInvalid) || o != nil {
			t.Errorf("Start = %+v, %v; want ErrInvalid", o, err)
		}
		if n := len(e.agent.Calls()); n != 0 {
			t.Errorf("agent called %d times", n)
		}
	})
}

// TestReadsOutsideTransaction checks that every read a start makes opens no
// transaction of the caller's.
func TestReadsOutsideTransaction(t *testing.T) {
	for _, b := range []core.SessionBrief{
		{Purpose: core.PurposeEngineerImplement, Session: ids.New[ids.SessionID](), PlanVersion: 2, Checkout: true, Worktree: true},
		{Purpose: core.PurposeDispatcherCollate, Checkout: true, Batches: []int64{1}},
		{Purpose: core.PurposeDispatcherInvestigate, Checkout: true, Carried: []core.CarriedItem{{Kind: core.CarriedDispatcherEntry, No: 1}}},
	} {
		t.Run(string(b.Purpose), func(t *testing.T) {
			e := newEnv(t)
			e.records.worktrees = []store.Worktree{{Project: testProject, Unit: testUnit, Path: testRoot + "/wt"}}
			e.records.batches = []store.PlanBatch{{Project: testProject, No: 1, Task: testTask}}
			e.records.entries = []store.DispatchEntry{{Project: testProject, No: 1, TargetBranch: testTarget}}
			mustStart(t, e, b)
			var seen []string
			for _, c := range slices.Concat(e.agent.Calls(), e.ledger.Calls(), e.external.Calls()) {
				seen = append(seen, c.Method)
				if c.Tx != nil {
					t.Errorf("%s got a transaction", c.Method)
				}
			}
			e.records.mu.Lock()
			for _, c := range e.records.calls {
				seen = append(seen, c.method)
				if c.tx != nil {
					t.Errorf("%s got a transaction", c.method)
				}
			}
			e.records.mu.Unlock()
			want := []string{"Policies", "Directives", "Project", "RemoteURL"}
			switch b.Purpose {
			case core.PurposeEngineerImplement:
				want = append(want, "Runs", "Units", "Tasks", "Grants", "Worktrees")
			case core.PurposeDispatcherCollate:
				want = append(want, "PlanBatches", "Tasks")
			default:
				want = append(want, "DispatchEntries")
			}
			for _, m := range want {
				if !slices.Contains(seen, m) {
					t.Errorf("no %s read among %v", m, seen)
				}
			}
		})
	}
}
