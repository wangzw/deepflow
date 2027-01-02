package sessions

import (
	"context"
	"errors"
	"fmt"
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
	"github.com/wangzw/deepflow/internal/flow/port"
)

const execKey = "start/1/0"

func kindTexts(b core.SessionBrief) []string {
	var out []string
	for _, k := range core.AllowedKinds(b) {
		out = append(out, string(k))
	}
	return out
}

// execute runs the handler of kind on an action carrying b and returns its
// outcome, failing the test on an error.
func execute(t *testing.T, s *Starter, kind core.ActionKind, b core.SessionBrief) core.ActionOutcome {
	t.Helper()
	h, err := s.Handler(kind)
	if err != nil {
		t.Fatal(err)
	}
	o, err := h.Execute(tenantCtx(t), action(t, kind, b), core.Execution{Key: execKey})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	return o
}

func decodeStarted(t *testing.T, o core.ActionOutcome) core.SessionStarted {
	t.Helper()
	if o.Status != core.StatusDone {
		t.Fatalf("outcome %+v, want done", o)
	}
	got, err := core.DecodeSessionStarted(o)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// TestStartNewSession checks the start request of each start kind and that
// the done data echoes the brief.
func TestStartNewSession(t *testing.T) {
	submission := ids.New[ids.SubmissionID]()
	for _, tc := range []struct {
		kind  core.ActionKind
		brief core.SessionBrief
		owner port.Owner
	}{
		{core.ActionStartEngineer, core.SessionBrief{
			Purpose: core.PurposeEngineerImplement, PlanVersion: 2, Reason: "why", Task: "what",
			Carried: []core.CarriedItem{{Kind: core.CarriedEngineerItem, Engineer: flow.EngineerItemIssueList, Since: t0}},
		}, port.Owner{Project: testProject, Item: testUnit}},
		{
			core.ActionStartReview,
			core.SessionBrief{Purpose: core.PurposeReview, Submission: submission, PlanVersion: 3, Task: "review"},
			port.Owner{Project: testProject, Item: testUnit, Submission: submission},
		},
		{core.ActionStartArchitect, core.SessionBrief{
			Purpose: core.PurposeArchitectWork, Task: "decompose", First: true,
			Carried: []core.CarriedItem{{Kind: core.CarriedQueueEntry, No: 4}},
		}, port.Owner{Project: testProject, Item: testTask}},
		{core.ActionStartDispatcher, core.SessionBrief{
			Purpose: core.PurposeDispatcherCollate, DispatcherKind: flow.DispatcherCollation, Batches: []int64{7},
		}, port.Owner{Project: testProject}},
		{
			core.ActionStartTriage,
			core.SessionBrief{Purpose: core.PurposeTriage, Task: "assess"},
			port.Owner{Project: testProject, Report: testReport},
		},
	} {
		t.Run(string(tc.kind), func(t *testing.T) {
			agent := newAgent()
			got := decodeStarted(t, execute(t, newStarter(t, agent, clocktest.New(t0)), tc.kind, tc.brief))
			want := core.SessionStarted{
				Session: newSession, Run: newRun, Purpose: tc.brief.Purpose,
				PlanVersion: tc.brief.PlanVersion, Carried: tc.brief.Carried,
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("data %+v, want %+v", got, want)
			}
			reqs := calls[port.StartSession](agent, "Start")
			if len(reqs) != 1 {
				t.Fatalf("%d starts, want 1", len(reqs))
			}
			req := reqs[0]
			if req.Key != execKey || req.Kind != tc.brief.Purpose.Role() || req.Owner != tc.owner ||
				!slices.Equal(req.AllowedKinds, kindTexts(tc.brief)) || !strings.HasPrefix(req.Message, message(tc.brief, situation{}, nil)) {
				t.Errorf("request %+v", req)
			}
			if n := len(calls[port.RunQuery](agent, "Runs")); n != 0 {
				t.Errorf("a new session read the runs %d times", n)
			}
		})
	}
}

// TestResumeSession checks the resume request and the last run's situation
// the message states for each outcome kind.
func TestResumeSession(t *testing.T) {
	session := ids.New[ids.SessionID]()
	brief := core.SessionBrief{
		Purpose: core.PurposeArchitectWork, Session: session, EndedArchitect: port.EndedArchitectReopen, Task: "verify",
	}
	agent := newAgent()
	got := decodeStarted(t, execute(t, newStarter(t, agent, clocktest.New(t0)), core.ActionStartArchitect, brief))
	if got.Session != session || got.Run != newRun || got.Purpose != brief.Purpose {
		t.Errorf("data %+v", got)
	}
	if qs := calls[port.RunQuery](agent, "Runs"); len(qs) != 1 || !reflect.DeepEqual(qs[0], port.RunQuery{Sessions: []ids.SessionID{session}}) {
		t.Errorf("runs read with %+v", qs)
	}
	for _, c := range agent.Calls() {
		if c.Method == "Runs" && c.Tx != nil {
			t.Error("the runs were read in a transaction")
		}
	}
	reqs := calls[port.ResumeSession](agent, "Resume")
	if len(reqs) != 1 {
		t.Fatalf("%d resumes, want 1", len(reqs))
	}
	if req := reqs[0]; req.Key != execKey || req.Session != session || req.EndedArchitect != port.EndedArchitectReopen ||
		!slices.Equal(req.AllowedKinds, kindTexts(brief)) || !strings.Contains(req.Message, "verify") {
		t.Errorf("request %+v", req)
	}
	if n := len(calls[port.StartSession](agent, "Start")); n != 0 {
		t.Errorf("%d starts, want none", n)
	}

	wants := map[port.OutcomeKind][]string{
		port.OutcomeNotStarted:    {"did not start"},
		port.OutcomeStopped:       {"was stopped"},
		port.OutcomeLost:          {"was lost", "current state"},
		port.OutcomeLoginExpired:  {"login expired"},
		port.OutcomeRateLimited:   {"rate limit"},
		port.OutcomeServerError:   {"model server error"},
		port.OutcomeNoResult:      {"returned no result"},
		port.OutcomeInvalidResult: {"not valid", "field kind is missing", "reply to q1 is empty"},
		port.OutcomeValidResult:   nil,
	}
	for _, kind := range port.OutcomeKind("").Values() {
		t.Run(string(kind), func(t *testing.T) {
			want, ok := wants[kind]
			if !ok {
				t.Fatalf("no expectation for outcome %s", kind)
			}
			newest := ended(session, t0, kind)
			newest.Outcome.Problems = []string{"field kind is missing", "reply to q1 is empty"}
			running := port.RunInfo{ID: ids.New[ids.RunID](), Session: session, StartedAt: t0.Add(time.Minute)}
			agent := newAgent()
			agent.RunsFunc = func(context.Context, *gorm.DB, port.RunQuery) ([]port.RunInfo, error) {
				return []port.RunInfo{ended(session, t0.Add(-time.Hour), port.OutcomeLost), running, newest}, nil
			}
			execute(t, newStarter(t, agent, clocktest.New(t0.Add(time.Hour))), core.ActionStartArchitect, brief)
			msg := calls[port.ResumeSession](agent, "Resume")[0].Message
			for _, w := range want {
				if !strings.Contains(msg, w) {
					t.Errorf("message lacks %q:\n%s", w, msg)
				}
			}
			if want == nil && strings.Contains(msg, "previous run") {
				t.Errorf("message states a situation after a valid result:\n%s", msg)
			}
		})
	}
	t.Run("session not begun", func(t *testing.T) {
		newest := ended(session, t0, port.OutcomeLost)
		newest.Outcome.SessionNotBegun = true
		agent := newAgent()
		agent.RunsFunc = func(context.Context, *gorm.DB, port.RunQuery) ([]port.RunInfo, error) {
			return []port.RunInfo{newest}, nil
		}
		execute(t, newStarter(t, agent, clocktest.New(t0)), core.ActionStartArchitect, brief)
		msg := calls[port.ResumeSession](agent, "Resume")[0].Message
		for _, w := range []string{"has not begun", "was lost", "verify"} {
			if !strings.Contains(msg, w) {
				t.Errorf("message lacks %q:\n%s", w, msg)
			}
		}
	})
}

// TestResumeEndedStartsNew checks that a resume refused because the session
// ended starts a new session under a derived key, saying so in the message.
func TestResumeEndedStartsNew(t *testing.T) {
	session := ids.New[ids.SessionID]()
	brief := core.SessionBrief{
		Purpose: core.PurposeEngineerImplement, Session: session, Task: "implement",
		Carried: []core.CarriedItem{{Kind: core.CarriedEngineerItem, Engineer: flow.EngineerItemWorkUnfinished, Since: t0}},
	}
	agent := newAgent()
	agent.ResumeFunc = func(context.Context, port.ResumeSession) (port.SessionStarted, error) {
		return port.SessionStarted{}, fmt.Errorf("resume: %w", port.ErrSessionEnded)
	}
	got := decodeStarted(t, execute(t, newStarter(t, agent, clocktest.New(t0)), core.ActionStartEngineer, brief))
	if got.Session != newSession || got.Run != newRun || !reflect.DeepEqual(got.Carried, brief.Carried) {
		t.Errorf("data %+v", got)
	}
	reqs := calls[port.StartSession](agent, "Start")
	if len(reqs) != 1 {
		t.Fatalf("%d starts, want 1", len(reqs))
	}
	req := reqs[0]
	if req.Key != execKey+"/new" || req.Kind != port.SessionKindEngineer ||
		req.Owner != (port.Owner{Project: testProject, Item: testUnit}) || !slices.Equal(req.AllowedKinds, kindTexts(brief)) {
		t.Errorf("request %+v", req)
	}
	for _, w := range []string{"has ended", "implement", "not finished"} {
		if !strings.Contains(req.Message, w) {
			t.Errorf("message lacks %q:\n%s", w, req.Message)
		}
	}

	// An invalid request is a defect even when it also says the session ended.
	agent = newAgent()
	agent.ResumeFunc = func(context.Context, port.ResumeSession) (port.SessionStarted, error) {
		return port.SessionStarted{}, errors.Join(port.ErrSessionEnded, port.ErrInvalidRequest)
	}
	h, err := newStarter(t, agent, clocktest.New(t0)).Handler(core.ActionStartEngineer)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Execute(tenantCtx(t), action(t, core.ActionStartEngineer, brief), core.Execution{Key: execKey}); !errors.Is(err, port.ErrInvalidRequest) {
		t.Errorf("Execute = %v, want a defect matching ErrInvalidRequest", err)
	}
	if n := len(calls[port.StartSession](agent, "Start")); n != 0 {
		t.Errorf("%d starts after an invalid request, want none", n)
	}
}

// TestServerErrorDelay checks that a resume after model server errors in a
// row waits RetryMin doubled per error, at most RetryMax, as an uncounted
// failure that started nothing, and that a new session never waits.
func TestServerErrorDelay(t *testing.T) {
	session := ids.New[ids.SessionID]()
	brief := core.SessionBrief{Purpose: core.PurposeTriage, Session: session}
	serverErrors := func(n int) []port.RunInfo {
		var runs []port.RunInfo
		for i := range n {
			runs = append(runs, ended(session, t0.Add(-time.Duration(i)*time.Minute), port.OutcomeServerError))
		}
		return runs
	}
	for _, tc := range []struct {
		name string
		runs []port.RunInfo
		now  time.Time
		wait time.Duration // 0: the resume goes ahead
	}{
		{"one", serverErrors(1), t0.Add(5 * time.Second), retryMin},
		{"two", serverErrors(2), t0.Add(5 * time.Second), 2 * retryMin},
		{"three", serverErrors(3), t0.Add(5 * time.Second), 4 * retryMin},
		{"capped", serverErrors(5), t0.Add(5 * time.Second), retryMax},
		{"broken row", []port.RunInfo{
			ended(session, t0, port.OutcomeServerError), ended(session, t0.Add(-time.Minute), port.OutcomeStopped),
			ended(session, t0.Add(-2*time.Minute), port.OutcomeServerError),
		}, t0.Add(5 * time.Second), retryMin},
		{"newest not a server error", []port.RunInfo{
			ended(session, t0, port.OutcomeNoResult), ended(session, t0.Add(-time.Minute), port.OutcomeServerError),
		}, t0, 0},
		{"due time reached", serverErrors(2), t0.Add(2 * retryMin), 0},
		{"due time passed", serverErrors(1), t0.Add(time.Hour), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			agent := newAgent()
			agent.RunsFunc = func(context.Context, *gorm.DB, port.RunQuery) ([]port.RunInfo, error) { return tc.runs, nil }
			o := execute(t, newStarter(t, agent, clocktest.New(tc.now)), core.ActionStartTriage, brief)
			resumes := len(calls[port.ResumeSession](agent, "Resume"))
			if tc.wait == 0 {
				if o.Status != core.StatusDone || resumes != 1 {
					t.Errorf("outcome %+v after %d resumes, want done after 1", o, resumes)
				}
				return
			}
			want := core.ActionOutcome{
				Status: core.StatusFailed, Detail: o.Detail, RetryAt: t0.Add(tc.wait),
				Cause: "model-server-error", Uncounted: true, NothingStarted: true,
			}
			if !reflect.DeepEqual(o, want) || o.Detail == "" || resumes != 0 {
				t.Errorf("outcome %+v after %d resumes, want %+v with a Detail and no resume", o, resumes, want)
			}
		})
	}
	t.Run("new session", func(t *testing.T) {
		agent := newAgent()
		agent.RunsFunc = func(context.Context, *gorm.DB, port.RunQuery) ([]port.RunInfo, error) { return serverErrors(3), nil }
		o := execute(t, newStarter(t, agent, clocktest.New(t0)), core.ActionStartTriage, core.SessionBrief{Purpose: core.PurposeTriage})
		if o.Status != core.StatusDone || len(calls[port.StartSession](agent, "Start")) != 1 {
			t.Errorf("outcome %+v, want done after one start", o)
		}
	})
}

// TestRecheckDelegates checks that every start handler's Recheck returns what
// Config.Recheck returns for the same snapshot and action.
func TestRecheckDelegates(t *testing.T) {
	snap := new(core.Snapshot)
	boom := errors.New("boom")
	for _, tc := range []struct {
		due bool
		err error
	}{{true, nil}, {false, nil}, {false, boom}} {
		var gotSnap *core.Snapshot
		var gotAction core.Action
		cfg := newEnv(t).config()
		cfg.Recheck = func(s *core.Snapshot, a core.Action) (bool, error) {
			gotSnap, gotAction = s, a
			return tc.due, tc.err
		}
		s, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		for _, kind := range startKinds {
			h, err := s.Handler(kind)
			if err != nil {
				t.Fatal(err)
			}
			if h.Kind() != kind {
				t.Errorf("handler of %s has kind %s", kind, h.Kind())
			}
			a := action(t, kind, core.SessionBrief{})
			due, err := h.Recheck(snap, a)
			if due != tc.due || !errors.Is(err, tc.err) || (tc.err == nil && err != nil) || gotSnap != snap || !reflect.DeepEqual(gotAction, a) {
				t.Errorf("%s: Recheck = %v, %v with %p, %+v; want %v, %v with %p, %+v", kind, due, err, gotSnap, gotAction, tc.due, tc.err, snap, a)
			}
		}
	}
}

// TestExportedStart checks Start as other units call it: the fix check's
// purpose, the outcome when no session started, and the refusals.
func TestExportedStart(t *testing.T) {
	submission := ids.New[ids.SubmissionID]()
	brief := core.SessionBrief{Purpose: core.PurposeFixCheck, Submission: submission, Task: "check the fix"}
	fix := action(t, core.ActionExportAndCheckFix, brief)

	agent := newAgent()
	s := newStarter(t, agent, clocktest.New(t0))
	started, o, err := s.Start(tenantCtx(t), fix, core.Execution{Key: execKey}, brief)
	want := core.SessionStarted{Session: newSession, Run: newRun, Purpose: core.PurposeFixCheck}
	if err != nil || o != nil || !reflect.DeepEqual(started, want) {
		t.Errorf("Start = %+v, %+v, %v; want %+v, nil, nil", started, o, err, want)
	}
	reqs := calls[port.StartSession](agent, "Start")
	if len(reqs) != 1 || reqs[0].Kind != port.SessionKindReviewer ||
		reqs[0].Owner != (port.Owner{Project: testProject, Item: testUnit, Submission: submission}) ||
		!slices.Equal(reqs[0].AllowedKinds, kindTexts(brief)) {
		t.Errorf("requests %+v", reqs)
	}

	agent = newAgent()
	agent.StartFunc = func(context.Context, port.StartSession) (port.SessionStarted, error) {
		return port.SessionStarted{}, &port.NotStartedError{Reason: port.NotStartedNoCapacity}
	}
	started, o, err = newStarter(t, agent, clocktest.New(t0)).Start(tenantCtx(t), fix, core.Execution{Key: execKey}, brief)
	if err != nil || o == nil || o.Status != core.StatusNoSandboxPlace || !reflect.DeepEqual(started, core.SessionStarted{}) {
		t.Errorf("Start without a session = %+v, %+v, %v; want an outcome", started, o, err)
	}

	for _, kind := range []core.ActionKind{core.ActionExportAndCheckFix, core.ActionStopRun, core.ActionEndSession, "nope"} {
		if _, err := s.Handler(kind); !errors.Is(err, ErrInvalid) {
			t.Errorf("Handler(%s) = %v, want ErrInvalid", kind, err)
		}
	}

	agent = newAgent()
	s = newStarter(t, agent, clocktest.New(t0))
	review := core.SessionBrief{Purpose: core.PurposeReview, Submission: submission}
	for name, b := range map[string]core.SessionBrief{
		"purpose of another kind": review,
		"not valid":               {Purpose: core.PurposeFixCheck, PlanVersion: 2},
	} {
		if _, o, err := s.Start(tenantCtx(t), fix, core.Execution{Key: execKey}, b); !errors.Is(err, ErrInvalid) || o != nil {
			t.Errorf("%s: Start = %+v, %v; want ErrInvalid", name, o, err)
		}
	}
	if n := len(agent.Calls()); n != 0 {
		t.Errorf("agent called %d times for briefs that do not fit", n)
	}
}

// TestNewConfig checks that New names every invalid field of its Config.
func TestNewConfig(t *testing.T) {
	_, err := New(Config{RetryMin: -time.Second, RetryMax: -2 * time.Second})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("New = %v, want ErrInvalid", err)
	}
	for _, field := range []string{
		"Agent", "Clock", "Recheck", "RetryMin", "RetryMax", "Files", "Ledger", "External", "Records", "Steps", "Credentials",
	} {
		if !strings.Contains(err.Error(), field) {
			t.Errorf("error %q does not name %s", err, field)
		}
	}
	cfg := newEnv(t).config()
	cfg.RetryMax = retryMin
	if _, err := New(cfg); err != nil {
		t.Errorf("New with equal bounds = %v", err)
	}
	cfg = newEnv(t).config()
	cfg.Hooks = map[core.RunPurpose]StartHook{core.PurposeReview: nil}
	if _, err := New(cfg); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "Hooks") {
		t.Errorf("New with a nil hook = %v, want ErrInvalid naming Hooks", err)
	}
	cfg = newEnv(t).config()
	cfg.Materials = map[core.RunPurpose][]MaterialSource{core.PurposeReview: {nil}}
	if _, err := New(cfg); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "Materials") {
		t.Errorf("New with a nil material source = %v, want ErrInvalid naming Materials", err)
	}
}

// TestFailureBeforeAgentKeepsKey checks that a start or resume that fails
// before agent is called, resent after a crash or not, reports its failure,
// counted as on any execution, as one that started nothing, so the retry
// under the same key gets the run agent already started and no second one.
func TestFailureBeforeAgentKeepsKey(t *testing.T) {
	// after returns the execution the executor makes after the outcome o: a
	// failure that started something replaces the key, an unknown start
	// keeps it as a resend.
	after := func(o core.ActionOutcome) core.Execution {
		if o.Status == core.StatusFailed && !o.NothingStarted {
			return core.Execution{Key: "start/1/1"}
		}
		return core.Execution{Key: execKey, Resend: o.Status == core.StatusStartUnknown}
	}
	run := func(t *testing.T, e *env, b core.SessionBrief, ex core.Execution) core.ActionOutcome {
		t.Helper()
		h, err := e.starter(t).Handler(core.ActionStartEngineer)
		if err != nil {
			t.Fatal(err)
		}
		o, err := h.Execute(tenantCtx(t), action(t, core.ActionStartEngineer, b), ex)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		return o
	}
	readFails := map[string]error{"Grants": errors.New("database is locked")}

	t.Run("start meets a failing read", func(t *testing.T) {
		e := newEnv(t)
		k := newKeyedAgent(func() []port.RunInfo { return nil })
		e.agent = k.Agent
		b := core.SessionBrief{Purpose: core.PurposeEngineerImplement, PlanVersion: 3, Task: "implement"}

		first := decodeStarted(t, run(t, e, b, core.Execution{Key: execKey}))
		e.records.err = readFails
		resent := run(t, e, b, core.Execution{Key: execKey, Resend: true})
		e.records.err = nil
		if resent.Status != core.StatusFailed || resent.Detail == "" || resent.Cause != "" || resent.Uncounted || !resent.NothingStarted {
			t.Errorf("resend outcome %+v, want a counted failure with a Detail that started nothing", resent)
		}
		retried := decodeStarted(t, run(t, e, b, after(resent)))
		if retried.Session != first.Session || retried.Run != first.Run {
			t.Errorf("retry started %s/%s, want the held %s/%s", retried.Session, retried.Run, first.Session, first.Run)
		}
		if n := k.started(); n != 1 {
			t.Errorf("%d sessions started, want 1", n)
		}
		for _, req := range calls[port.StartSession](k.Agent, "Start") {
			if req.Key != execKey {
				t.Errorf("start under %s, want %s", req.Key, execKey)
			}
		}
	})

	t.Run("resume after a model server error", func(t *testing.T) {
		session := ids.New[ids.SessionID]()
		var runs []port.RunInfo
		e := newEnv(t)
		k := newKeyedAgent(func() []port.RunInfo { return runs })
		e.agent = k.Agent
		b := core.SessionBrief{Purpose: core.PurposeEngineerImplement, Session: session, PlanVersion: 3, Task: "go on"}

		first := decodeStarted(t, run(t, e, b, core.Execution{Key: execKey}))
		runs = []port.RunInfo{ended(session, t0, port.OutcomeServerError)}
		e.clock.Set(t0.Add(5 * time.Second))
		resent := run(t, e, b, core.Execution{Key: execKey, Resend: true})
		if resent.Status != core.StatusFailed || resent.RetryAt != t0.Add(retryMin) || !resent.NothingStarted {
			t.Errorf("resend outcome %+v, want a failure that started nothing retried at %s", resent, t0.Add(retryMin))
		}
		e.clock.Set(resent.RetryAt)
		retried := decodeStarted(t, run(t, e, b, after(resent)))
		if retried.Session != session || retried.Run != first.Run {
			t.Errorf("retry resumed %s/%s, want the held %s/%s", retried.Session, retried.Run, session, first.Run)
		}
		if n := k.started(); n != 1 {
			t.Errorf("%d runs started, want 1", n)
		}
		for _, req := range calls[port.ResumeSession](k.Agent, "Resume") {
			if req.Key != execKey {
				t.Errorf("resume under %s, want %s", req.Key, execKey)
			}
		}
	})

	t.Run("first execution", func(t *testing.T) {
		for name, fail := range map[string]func(*env) core.SessionBrief{
			"material read": func(e *env) core.SessionBrief {
				e.records.err = readFails
				return core.SessionBrief{Purpose: core.PurposeEngineerImplement, PlanVersion: 3, Task: "implement"}
			},
			"runs read": func(e *env) core.SessionBrief {
				e.agent.RunsFunc = func(context.Context, *gorm.DB, port.RunQuery) ([]port.RunInfo, error) {
					return nil, errors.New("database is locked")
				}
				return core.SessionBrief{Purpose: core.PurposeEngineerImplement, Session: ids.New[ids.SessionID](), PlanVersion: 3, Task: "go on"}
			},
		} {
			t.Run(name, func(t *testing.T) {
				e := newEnv(t)
				b := fail(e)
				o := run(t, e, b, core.Execution{Key: execKey})
				if o.Status != core.StatusFailed || o.Uncounted || !o.NothingStarted || after(o).Key != execKey {
					t.Errorf("outcome %+v, want a counted failure that started nothing, retried under %s", o, execKey)
				}
				if n := len(calls[port.StartSession](e.agent, "Start")) + len(calls[port.ResumeSession](e.agent, "Resume")); n != 0 {
					t.Errorf("%d runs started, want none", n)
				}
			})
		}
	})
}
