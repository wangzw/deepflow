package executor

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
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
	"github.com/wangzw/deepflow/internal/train/steps"
)

const (
	commitA   = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	commitB   = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	mainClone = "/srv/main"
	remote    = "https://git.example.invalid/o/r.git"
)

// stepPayloads are valid payloads of the actions that run in the project sandbox, for entry 4's build of segment 7.
var stepPayloads = map[train.ActionKind]any{
	train.ActionFetch: fetchPayload{Location: "/loc", Target: "main"},
	train.ActionReplay: replayPayload{
		Location: "/loc", Base: commitA, From: commitA, To: commitB, CommitterTime: testStart,
	},
	train.ActionBasicCheck: basicCheckPayload{
		Location: "/loc", Tip: commitB, Command: "make check", Credentials: []string{"NPM_TOKEN"},
	},
	train.ActionRestore:          locationPayload{Location: "/loc"},
	train.ActionPush:             pushPayload{Location: "/loc", Tip: commitB, Branch: "train/7"},
	train.ActionHoldRef:          holdPayload{Entry: 4, Commit: commitB},
	train.ActionDropRefs:         refsPayload{Build: 7},
	train.ActionSweepRefs:        refsPayload{Build: 7},
	train.ActionResumeSandbox:    struct{}{},
	train.ActionCheckCredentials: credentialsPayload{Credentials: []string{"NPM_TOKEN"}},
}

// fakeEnd is how a command of fakeSandbox ends. A command with hold set runs until hold is closed; a gone one is
// started but unknown to exec afterwards.
type fakeEnd struct {
	status         port.CommandStatus
	stdout, stderr []byte
	gap, gone      bool
	hold           chan struct{}
}

// exited returns the end of step name exiting with a document of outcome o, with reason for an error, carrying
// fields as its result. Its detail and stderr hold text that no log may carry.
func exited(name steps.Name, o steps.Outcome, reason steps.Reason, fields map[string]any) fakeEnd {
	doc := map[string]any{"schema": 1, "step": name, "outcome": o, "build": "7"}
	if o == steps.OutcomeError {
		doc["reason"], doc["detail"] = reason, "SECRET-DETAIL"
	}
	maps.Copy(doc, fields)
	stdout, err := json.Marshal(doc)
	if err != nil {
		panic(err)
	}
	codes := map[steps.Outcome]int{
		steps.OutcomeOK: 0, steps.OutcomeError: 1, steps.OutcomeConflict: 10, steps.OutcomeNoChange: 11, steps.OutcomeCheckFailed: 12,
	}
	return fakeEnd{
		status: port.CommandStatus{
			State: port.CommandEnded, EndReason: port.EndExited, ExitCode: codes[o], ConfirmedStarted: true, BackendReachable: true,
		},
		stdout: stdout, stderr: []byte("SECRET-STDERR"),
	}
}

// resultFields returns result fields of a document of step name with outcome o.
func resultFields(name steps.Name, o steps.Outcome) map[string]any {
	switch {
	case name == steps.Fetch:
		return map[string]any{"commit": commitA}
	case name == steps.Replay && o == steps.OutcomeConflict:
		return map[string]any{"conflict": map[string]any{"source": commitB, "paths": []map[string]string{{"path": "a.go"}}}}
	case name == steps.Replay:
		return map[string]any{"tip": commitA, "files": []string{"a.go"}}
	case name == steps.BasicCheck:
		return map[string]any{"command_exit": 1}
	case name == steps.Restore:
		return map[string]any{"restored": true}
	case name == steps.Push:
		return map[string]any{"branch": "train/7", "commit": commitA}
	}
	return map[string]any{"deleted_total": 0}
}

func okEnd(name steps.Name) fakeEnd {
	return exited(name, steps.OutcomeOK, "", resultFields(name, steps.OutcomeOK))
}

// fakeSandbox is a porttest.Exec whose StartStep starts, once per exec key, a command that ends as ends gives for
// its request, and whose Command and ReadOutput answer from the ends of its commands, honouring the read limit.
// script holds, by method, the next calls' answers: an error, or the names of unavailable build credentials.
type fakeSandbox struct {
	porttest.Exec
	mu     sync.Mutex
	cmds   map[ids.CommandID]fakeEnd
	ends   func(q port.StepRequest) fakeEnd
	script map[string][]any
}

func newSandbox() *fakeSandbox {
	b := &fakeSandbox{
		cmds: map[ids.CommandID]fakeEnd{}, script: map[string][]any{},
		ends: func(q port.StepRequest) fakeEnd { return okEnd(steps.Name(q.Args[0])) },
	}
	b.ResumeProjectSandboxFunc = func(context.Context, ids.ProjectID) error {
		_, err := b.next("ResumeProjectSandbox")
		return err
	}
	b.CheckCredentialsFunc = func(context.Context, []string) ([]string, error) { return b.next("CheckCredentials") }
	b.StartStepFunc = func(_ context.Context, q port.StepRequest) (port.StepStart, error) {
		if names, err := b.next("StartStep"); err != nil || names != nil {
			return port.StepStart{MissingCredentials: names}, err
		}
		id := ids.CommandID("cmd/" + string(q.Key))
		b.mu.Lock()
		defer b.mu.Unlock()
		if _, ok := b.cmds[id]; !ok {
			b.cmds[id] = b.ends(q)
		}
		return port.StepStart{Command: id}, nil
	}
	b.CommandFunc = func(_ context.Context, id ids.CommandID) (port.CommandStatus, error) {
		end, err := b.end(id)
		return end.status, err
	}
	b.ReadOutputFunc = func(ctx context.Context, q port.OutputRequest) (port.OutputChunk, error) {
		end, err := b.end(q.Command)
		if err != nil {
			return port.OutputChunk{}, err
		}
		data := end.stderr
		if q.Stream == port.Stdout {
			data = end.stdout
			if end.hold != nil {
				select {
				case <-end.hold:
				case <-ctx.Done():
					return port.OutputChunk{}, ctx.Err()
				}
			}
		}
		rest := data[min(q.Offset, int64(len(data))):]
		n := min(len(rest), q.Limit)
		c := port.OutputChunk{Data: rest[:n], Next: q.Offset + int64(n), Ended: n == len(rest)}
		if end.gap {
			c.Next++
		}
		return c, nil
	}
	return b
}

func (b *fakeSandbox) next(method string) ([]string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	answers := b.script[method]
	if len(answers) == 0 {
		return nil, nil
	}
	b.script[method] = answers[1:]
	switch a := answers[0].(type) {
	case error:
		return nil, a
	case []string:
		return a, nil
	}
	return nil, nil
}

func (b *fakeSandbox) end(id ids.CommandID) (fakeEnd, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	end, ok := b.cmds[id]
	if !ok || end.gone {
		return fakeEnd{}, port.ErrCommandNotFound
	}
	return end, nil
}

func (b *fakeSandbox) set(id ids.CommandID, end fakeEnd) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cmds[id] = end
}

// starts returns the requests of every StartStep call so far.
func (b *fakeSandbox) starts() []port.StepRequest {
	var qs []port.StepRequest
	for _, c := range b.Calls() {
		if c.Method == "StartStep" {
			qs = append(qs, c.Args[0].(port.StepRequest))
		}
	}
	return qs
}

// stepEnv is a runEnv whose executor runs only the handlers of stepHandlers, in a fakeSandbox, for projects whose
// main clone and remote are mainClone and remote.
type stepEnv struct {
	*runEnv
	box *fakeSandbox
}

func newStepEnv(t *testing.T) *stepEnv {
	t.Helper()
	env := &stepEnv{runEnv: newRunEnv(t), box: newSandbox()}
	env.exec.exec = env.box
	env.exec.external = &porttest.External{
		ProjectFunc: func(context.Context, *gorm.DB, ids.ProjectID) (port.ProjectInfo, error) {
			return port.ProjectInfo{MainClone: mainClone, Remote: remote}, nil
		},
	}
	env.exec.handlers = env.exec.stepHandlers()
	return env
}

// addStep records an unfinished action of kind under key for entry 4 and segment 7, with payload or, when it is
// nil, its payload from stepPayloads, and returns it as stored.
func (env *stepEnv) addStep(t *testing.T, key ids.IdempotencyKey, kind train.ActionKind, payload any) store.ActionRecord {
	t.Helper()
	data, err := json.Marshal(cmp.Or(payload, stepPayloads[kind]))
	if err != nil {
		t.Fatalf("encode the payload of %q: %v", key, err)
	}
	var r store.ActionRecord
	env.commit(t, func(ctx context.Context, tx *gorm.DB) error {
		r, _, err = env.repo.AddAction(ctx, tx, store.ActionRecord{
			Project: testProject, Key: key, Kind: kind, Target: "main", Entry: 4, Segment: 7, Payload: data, CreatedAt: testStart,
		})
		return err
	})
	return r
}

// hexLine returns env's line for main with the recorded tip commitA, and hexSubmit a unit whose commits run from
// commitA to commitB, so that the steps of their builds pass validation.
func hexLine(t *testing.T, env *testEnv) *memLine {
	t.Helper()
	line := env.line(t)
	main := line.state["main"]
	main.Branch.RecordedTip = commitA
	line.state["main"] = main
	return line
}

func hexSubmit() core.Submit {
	s := submit()
	s.Commits = core.CommitRange{From: commitA, To: commitB}
	return s
}

// inputLine is a line that finishes the record of each delivery in a transaction of repo and keeps its input.
type inputLine struct {
	repo   store.Repository
	mu     sync.Mutex
	inputs []core.Input
}

func (l *inputLine) Deliver(ctx context.Context, _ ids.ProjectID, _ string, in core.Input,
	finish func(ctx context.Context, tx *gorm.DB) error,
) error {
	l.mu.Lock()
	l.inputs = append(l.inputs, in)
	l.mu.Unlock()
	return l.repo.Transact(ctx, finish)
}

func (*inputLine) Wake(context.Context, ids.ProjectID) {}

// TestStepRequests checks the request each script step starts with: arguments from the record's payload and
// segment and the project's main clone and remote; the main clone declared by every step but the basic check, which
// runs in the build location with the build credentials; the project's step timeout, the exec key of the try and
// the record's source; a push to its build's segment branch; a replay whose committer and committer time stay the
// same when the core emits it again later; and an invalid request reported as a defect.
func TestStepRequests(t *testing.T) {
	env := newStepEnv(t)
	params := train.DefaultParams()
	params.StepTimeout = 45 * time.Minute
	env.commit(t, func(ctx context.Context, tx *gorm.DB) error { return env.repo.PutParams(ctx, tx, testProject, params) })
	fixed := replayPayload{
		Location: "/loc", Base: commitA, From: commitA, To: commitB, CommitterTime: testStart,
		Fix: &fixPayload{Base: commitB, Tip: commitA, Fixes: []core.CommitRef{commitA}},
	}
	onBase := basicCheckPayload{Location: "/loc", Tip: commitA, Command: "make check", Credentials: []string{"NPM_TOKEN"}, Base: true}
	creds := []string{"NPM_TOKEN"}
	cases := []struct {
		kind    train.ActionKind
		payload any
		args    []string
		workDir string
		creds   []string
	}{
		{train.ActionFetch, nil, steps.FetchRequest{Repo: mainClone, URL: remote, Target: "main", Build: "7"}.Args(), mainClone, nil},
		{train.ActionReplay, fixed, steps.ReplayRequest{
			Repo: mainClone, Location: "/loc", Build: "7", Base: commitA, Start: commitA, End: commitB,
			CommitterName: "deepflow merge train", CommitterEmail: "merge-train@deepflow.invalid", CommitterTime: testStart,
			FixedBase: commitB, FixedTip: commitA, Fixes: []string{commitA},
		}.Args(), mainClone, nil},
		{train.ActionBasicCheck, nil, steps.BasicCheckRequest{Location: "/loc", Build: "7", Commit: commitB, Command: "make check"}.Args(), "/loc", creds},
		{train.ActionBasicCheck, onBase, steps.BasicCheckRequest{Location: "/loc", Build: "7", Commit: commitA, Command: "make check"}.Args(), "/loc", creds},
		{train.ActionRestore, nil, steps.RestoreRequest{Location: "/loc", Build: "7"}.Args(), mainClone, nil},
		{train.ActionPush, nil, steps.PushRequest{
			Repo: mainClone, URL: remote, Commit: commitB, Branch: steps.SegmentBranch("7"), Build: "7",
		}.Args(), mainClone, nil},
		{train.ActionHoldRef, nil, steps.HoldRequest{Repo: mainClone, Entry: "4", Commit: commitB}.Args(), mainClone, nil},
		{train.ActionDropRefs, nil, steps.DropRequest{Repo: mainClone, Builds: []string{"7"}}.Args(), mainClone, nil},
		{train.ActionDropRefs, refsPayload{Entry: 4}, steps.DropRequest{Repo: mainClone, Entries: []string{"4"}}.Args(), mainClone, nil},
	}
	for i, c := range cases {
		data, err := json.Marshal(cmp.Or(c.payload, stepPayloads[c.kind]))
		if err != nil {
			t.Fatalf("encode case %d: %v", i, err)
		}
		r := store.ActionRecord{Project: testProject, Key: "k", Seq: int64(10 + i), Attempts: 2, Kind: c.kind, Entry: 4, Segment: 7, Payload: data}
		want := port.StepRequest{
			Project: testProject, Key: ids.IdempotencyKey(fmt.Sprintf("train/%s/%d/2", testProject, r.Seq)),
			Source: fmt.Sprintf("train/%s/%d", testProject, r.Seq), Args: c.args, WorkDir: c.workDir, Timeout: 45 * time.Minute,
			MainClone: mainClone, Credentials: c.creds,
		}
		if c.kind == train.ActionBasicCheck {
			want.MainClone = ""
		}
		if got, err := env.exec.stepRequest(env.ctx, r); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("request of case %d (%s): %+v, %v; want %+v", i, c.kind, got, err, want)
		}
	}
	bad := store.ActionRecord{Project: testProject, Key: "k", Seq: 1, Kind: train.ActionFetch, Segment: 7, Payload: json.RawMessage(`{"target":"a..b"}`)}
	if _, err := env.exec.stepRequest(env.ctx, bad); !errors.Is(err, errInvalidStep) {
		t.Errorf("request of a fetch of an invalid branch: %v, want errInvalidStep", err)
	}

	line := hexLine(t, env.testEnv)
	deliver(t, env.testEnv, line, hexSubmit(), nil)
	deliver(t, env.testEnv, line, core.FetchDone{Key: "fetch/4/7", Tip: commitA}, nil)
	first := env.record(t, "replay/4/7")
	line.now = testStart.Add(time.Hour)
	backend := classify(port.ErrBackendUnreachable)
	blockedIn := core.ActionBlocked{Key: "replay/4/7", Cause: core.BlockBackend}
	deliver(t, env.testEnv, line, blockedIn, env.exec.finish(first, outcome{failure: &backend}, line.now))
	again := env.record(t, "replay/4/7")
	q1, err1 := env.exec.stepRequest(env.ctx, first)
	q2, err2 := env.exec.stepRequest(env.ctx, again)
	date := fmt.Sprintf("--committer-date=%d", testStart.Unix())
	if err1 != nil || err2 != nil || again.Seq <= first.Seq || !slices.Contains(q1.Args, date) || !slices.Equal(q1.Args, q2.Args) ||
		q1.Key == q2.Key {
		t.Errorf("replay emitted again an hour later: %v, %v; args %q, then %q under keys %q, %q; want the same args with %s under a new key",
			err1, err2, q1.Args, q2.Args, q1.Key, q2.Key, date)
	}
}

// stepColumns are the outcomes and error reasons of each script step's documents (IF-0063-3).
var stepColumns = []struct {
	kind     train.ActionKind
	name     steps.Name
	outcomes []steps.Outcome
	reasons  []steps.Reason
}{
	{train.ActionFetch, steps.Fetch, []steps.Outcome{steps.OutcomeOK}, []steps.Reason{
		steps.ReasonUsage, steps.ReasonUnsafeConfig, steps.ReasonTargetMissing, steps.ReasonFetchFailed,
	}},
	{train.ActionReplay, steps.Replay, []steps.Outcome{steps.OutcomeOK, steps.OutcomeConflict, steps.OutcomeNoChange}, []steps.Reason{
		steps.ReasonUsage, steps.ReasonUnsafeConfig, steps.ReasonObjectError, steps.ReasonRangeNotAncestor,
		steps.ReasonFixedSegmentInvalid, steps.ReasonFixNotInSegment, steps.ReasonRootCommit, steps.ReasonMergeFailed,
		steps.ReasonCommitFailed, steps.ReasonRefUpdateFailed,
	}},
	{train.ActionBasicCheck, steps.BasicCheck, []steps.Outcome{steps.OutcomeOK, steps.OutcomeCheckFailed}, []steps.Reason{
		steps.ReasonUsage, steps.ReasonUnsafeConfig, steps.ReasonLocationMissing, steps.ReasonLocationInvalid,
		steps.ReasonLocationDirty, steps.ReasonLocationLocked, steps.ReasonObjectError, steps.ReasonSwitchFailed,
		steps.ReasonStatusFailed, steps.ReasonRestoreFailed, steps.ReasonCommandNotRun, steps.ReasonCommandKilled,
	}},
	{train.ActionRestore, steps.Restore, []steps.Outcome{steps.OutcomeOK}, []steps.Reason{
		steps.ReasonUsage, steps.ReasonUnsafeConfig, steps.ReasonLocationMissing, steps.ReasonLocationInvalid,
		steps.ReasonRestoreFailed,
	}},
	{train.ActionPush, steps.Push, []steps.Outcome{steps.OutcomeOK}, []steps.Reason{
		steps.ReasonUsage, steps.ReasonUnsafeConfig, steps.ReasonBranchExists, steps.ReasonPushFailed,
		steps.ReasonRemoteUnreachable, steps.ReasonObjectError,
	}},
	{train.ActionHoldRef, steps.Hold, []steps.Outcome{steps.OutcomeOK}, []steps.Reason{
		steps.ReasonUsage, steps.ReasonUnsafeConfig, steps.ReasonObjectError, steps.ReasonRefUpdateFailed,
	}},
	{train.ActionDropRefs, steps.Drop, []steps.Outcome{steps.OutcomeOK}, []steps.Reason{steps.ReasonUsage, steps.ReasonUnsafeConfig, steps.ReasonRefDeleteFailed}},
	{train.ActionSweepRefs, steps.Sweep, []steps.Outcome{steps.OutcomeOK}, []steps.Reason{steps.ReasonUsage, steps.ReasonUnsafeConfig, steps.ReasonRefDeleteFailed}},
}

// wantStep returns the input a script step of kind ends with when its document has outcome o and reason, o empty
// for a step that ended without a document, and whether its result carries a failure.
func wantStep(kind train.ActionKind, key core.ActionKey, o steps.Outcome, reason steps.Reason, neverStarted bool) (core.Input, bool) {
	failed := core.StepFailed{Key: key, NeverStarted: neverStarted}
	switch {
	case kind == train.ActionFetch && o == steps.OutcomeOK:
		return core.FetchDone{Key: key, Tip: commitA}, false
	case kind == train.ActionPush && o == steps.OutcomeOK:
		return core.PushDone{Key: key, Branch: "train/7"}, false
	case kind == train.ActionFetch || kind == train.ActionPush:
		return failed, true
	case kind == train.ActionHoldRef || kind == train.ActionDropRefs || kind == train.ActionSweepRefs:
		return nil, o != steps.OutcomeOK
	}
	switch o {
	case steps.OutcomeOK:
		return map[train.ActionKind]core.Input{
			train.ActionReplay:     core.ReplayDone{Key: key, Tip: commitA, ChangedFiles: []string{"a.go"}},
			train.ActionBasicCheck: core.BasicCheckDone{Key: key},
			train.ActionRestore:    core.RestoreDone{Key: key, Restored: true},
		}[kind], false
	case steps.OutcomeConflict:
		return core.ReplayConflict{Key: key, Commits: []core.CommitRef{commitB}, Files: []string{"a.go"}}, false
	case steps.OutcomeNoChange:
		return core.NoChange{Key: key}, false
	case steps.OutcomeCheckFailed:
		return core.BasicCheckFailed{Key: key, Output: "SECRET-STDERR"}, false
	}
	if kind == train.ActionRestore && reason == steps.ReasonRestoreFailed {
		return core.RestoreDone{Key: key}, false
	}
	return failed, false
}

// TestStepOutcomeMapping checks the input and failure of every outcome and reason of each script step, and of a
// step lost, timed out, never started, with a gap in its output, without a document or unknown to exec, each logged
// with its outcome and never its output; that a command whose end exec cannot tell yet keeps the record running;
// that an invalid request is logged as a defect and ends as the step's failure without a start; the inputs of the
// two sandbox actions of a yield preparation; and that a start finding the sandbox suspended resumes it once more.
func TestStepOutcomeMapping(t *testing.T) {
	env := newStepEnv(t)
	run := func(kind train.ActionKind, what string, end fakeEnd, o steps.Outcome, reason steps.Reason, logged string) {
		t.Helper()
		key := ids.IdempotencyKey(string(kind) + "/" + what)
		want, fails := wantStep(kind, core.ActionKey(key), o, reason, logged == "never_started")
		env.box.ends = func(port.StepRequest) fakeEnd { return end }
		env.logs.Reset()
		res := env.exec.runStep(env.ctx, env.addStep(t, key, kind, nil), func() {})
		if !reflect.DeepEqual(res.input, want) || (res.failure != nil) != fails {
			t.Errorf("%s: input %#v, failure %+v; want %#v, a failure %v", key, res.input, res.failure, want, fails)
		}
		if logs := env.logs.String(); !strings.Contains(logs, `"msg":"script step ended"`) ||
			!strings.Contains(logs, `"outcome":"`+logged+`"`) || !strings.Contains(logs, `"reason":"`+string(reason)+`"`) ||
			strings.Contains(logs, "SECRET") {
			t.Errorf("%s: log %s; want the end logged with outcome %q and reason %q, without output", key, logs, logged, reason)
		}
	}
	for _, c := range stepColumns {
		for _, o := range c.outcomes {
			run(c.kind, string(o), exited(c.name, o, "", resultFields(c.name, o)), o, "", string(o))
		}
		for _, reason := range c.reasons {
			var fields map[string]any
			if reason == steps.ReasonCommandNotRun || reason == steps.ReasonCommandKilled {
				fields = resultFields(c.name, steps.OutcomeError)
			}
			run(c.kind, string(reason), exited(c.name, steps.OutcomeError, reason, fields), steps.OutcomeError, reason, "error")
		}
		ok := okEnd(c.name)
		lost := fakeEnd{status: port.CommandStatus{State: port.CommandEnded, EndReason: port.EndLost, ConfirmedStarted: true}}
		timedOut, never, gap, empty, gone := lost, lost, ok, ok, ok
		timedOut.status.EndReason, never.status.ConfirmedStarted = port.EndTimeout, false
		gap.gap, empty.stdout, gone.gone = true, nil, true
		for what, end := range map[string]fakeEnd{"lost": lost, "timed_out": timedOut, "never_started": never, "output_gap": gap, "no_result": empty} {
			run(c.kind, what, end, "", "", what)
		}
		run(c.kind, "gone", gone, "", "", "lost")
	}

	running := okEnd(steps.Fetch)
	running.status.State = port.CommandRunning
	env.box.ends = func(port.StepRequest) fakeEnd { return running }
	env.logs.Reset()
	res := env.exec.runStep(env.ctx, env.addStep(t, "fetch/running", train.ActionFetch, nil), func() {})
	if res.input != nil || res.failure == nil || res.failure.class != train.BlockedSandboxBackend || strings.Contains(env.logs.String(), "script step ended") {
		t.Errorf("step whose end exec cannot tell: input %#v, failure %+v, log %s; want a sandbox-backend failure and no end", res.input, res.failure, env.logs.String())
	}

	env.logs.Reset()
	startsBefore := len(env.box.starts())
	res = env.exec.runStep(env.ctx, env.addStep(t, "fetch/invalid", train.ActionFetch, fetchPayload{Target: "a..b"}), func() {})
	if !reflect.DeepEqual(res.input, core.StepFailed{Key: "fetch/invalid"}) || res.failure == nil || len(env.box.starts()) != startsBefore ||
		!strings.Contains(env.logs.String(), `"level":"ERROR"`) {
		t.Errorf("fetch with an invalid request: input %#v, failure %+v, log %s; want StepFailed with a failure, no start, an error logged",
			res.input, res.failure, env.logs.String())
	}

	resumed := env.exec.resumeSandbox(env.ctx, env.addStep(t, "yield_resume/4/7", train.ActionResumeSandbox, nil), func() {})
	present := env.exec.checkCredentials(env.ctx, env.addStep(t, "yield_credentials/4/7", train.ActionCheckCredentials, nil), func() {})
	checked := slices.ContainsFunc(env.box.Calls(), func(c porttest.Call) bool {
		return c.Method == "CheckCredentials" && reflect.DeepEqual(c.Args, []any{[]string{"NPM_TOKEN"}})
	})
	if !reflect.DeepEqual(resumed.input, core.SandboxResumed{Key: "yield_resume/4/7"}) ||
		!reflect.DeepEqual(present.input, core.CredentialsPresent{Key: "yield_credentials/4/7"}) || !checked {
		t.Errorf("sandbox actions: %#v, %#v, credentials checked %v; want SandboxResumed, CredentialsPresent, NPM_TOKEN checked",
			resumed.input, present.input, checked)
	}

	env.box.ends = func(q port.StepRequest) fakeEnd { return okEnd(steps.Name(q.Args[0])) }
	for _, c := range []struct {
		suspended int
		want      core.Input
	}{{1, core.FetchDone{Key: "fetch/suspended-1", Tip: commitA}}, {2, nil}} {
		env.box.script["StartStep"] = slices.Repeat([]any{port.ErrSandboxSuspended}, c.suspended)
		calls := len(env.box.Calls())
		key := ids.IdempotencyKey(fmt.Sprintf("fetch/suspended-%d", c.suspended))
		res := env.exec.runStep(env.ctx, env.addStep(t, key, train.ActionFetch, nil), func() {})
		resumes := 0
		for _, call := range env.box.Calls()[calls:] {
			if call.Method == "ResumeProjectSandbox" {
				resumes++
			}
		}
		if !reflect.DeepEqual(res.input, c.want) || (res.failure == nil) != (c.want != nil) || resumes != 2 {
			t.Errorf("%s: input %#v, failure %+v after %d resumes; want %#v after 2", key, res.input, res.failure, resumes, c.want)
		}
	}
}

// TestStepBlockedBySandbox checks each cause that keeps an action from running in the project sandbox: the backend
// unreachable or without capacity at the resume or the start, a refused mount, and build credentials missing at the
// check or at the launch. Each is delivered as ActionBlocked with its failure, so the action the core emits again
// under the same key is tried again after growing delays; a try that succeeds clears the blocked fields.
func TestStepBlockedBySandbox(t *testing.T) {
	env := newStepEnv(t)
	for _, c := range []struct {
		err  error
		want core.ActionBlocked
	}{
		{port.ErrBackendUnreachable, core.ActionBlocked{Key: "yield_resume/4/7", Cause: core.BlockBackend}},
		{port.ErrNoCapacity, core.ActionBlocked{Key: "yield_resume/4/7", Cause: core.BlockBackend}},
		{&port.MountRejectedError{Directory: mainClone}, core.ActionBlocked{Key: "yield_resume/4/7", Cause: core.BlockMountRefused, Directory: mainClone}},
	} {
		env.box.script["ResumeProjectSandbox"] = []any{c.err}
		r := store.ActionRecord{Project: testProject, Key: "yield_resume/4/7", Kind: train.ActionResumeSandbox}
		if res := env.exec.resumeSandbox(env.ctx, r, func() {}); !reflect.DeepEqual(res.input, c.want) || res.failure == nil {
			t.Errorf("resume failing with %v: %#v, failure %+v; want %#v with a failure", c.err, res.input, res.failure, c.want)
		}
	}

	env.ln.mem = hexLine(t, env.testEnv)
	env.deliver(t, hexSubmit())
	// The sweep at the build's start would take answers scripted for the build's steps.
	delete(env.exec.handlers, train.ActionSweepRefs)
	env.box.script = map[string][]any{
		"ResumeProjectSandbox": {port.ErrBackendUnreachable, nil, &port.MountRejectedError{Directory: mainClone}},
		"StartStep":            {port.ErrNoCapacity, nil, nil, []string{"NPM_TOKEN"}},
		"CheckCredentials":     {[]string{"NPM_TOKEN"}},
	}
	var seq int64
	blocked := func(key ids.IdempotencyKey, attempts int, class train.BlockedClass, delay time.Duration) {
		t.Helper()
		r := env.record(t, key)
		if !r.FinishedAt.IsZero() || r.Seq <= seq || r.Attempts != attempts || r.BlockedClass != class ||
			!r.NextTryAt.Equal(env.clk.Now().Add(delay)) {
			t.Errorf("%s: %+v; want it emitted again above Seq %d after %d attempts, %s, due in %v", key, r, seq, attempts, class, delay)
		}
		seq = r.Seq
	}
	cleared := func(key ids.IdempotencyKey) {
		t.Helper()
		if r := env.record(t, key); r.FinishedAt.IsZero() || r.BlockedClass != "" || !r.FirstFailedAt.IsZero() ||
			r.BlockedDirectory != "" || r.BlockedCredentials != nil || r.LastError != "" {
			t.Errorf("%s after a try succeeded: %+v; want it finished with the blocked fields cleared", key, r)
		}
	}
	env.start(t, env.exec)
	env.waitIdle(t, env.exec)
	blocked("fetch/4/7", 1, train.BlockedSandboxBackend, 5*time.Second)
	env.clk.Advance(5 * time.Second)
	env.waitIdle(t, env.exec)
	blocked("fetch/4/7", 2, train.BlockedSandboxCapacity, 10*time.Second)
	env.clk.Advance(10 * time.Second)
	env.waitIdle(t, env.exec)
	blocked("fetch/4/7", 3, train.BlockedProjectSandbox, 20*time.Second)
	if r := env.record(t, "fetch/4/7"); r.BlockedDirectory != mainClone {
		t.Errorf("fetch after a refused mount: directory %q, want %q", r.BlockedDirectory, mainClone)
	}
	env.clk.Advance(20 * time.Second)
	env.waitIdle(t, env.exec)
	cleared("fetch/4/7")
	seq = 0
	blocked("credentials/4/7", 1, train.BlockedCredential, 5*time.Second)
	env.clk.Advance(5 * time.Second)
	env.waitIdle(t, env.exec)
	cleared("credentials/4/7")
	seq = 0
	blocked("basic_check/4/7", 1, train.BlockedCredential, 5*time.Second)
	if r := env.record(t, "basic_check/4/7"); !slices.Equal(r.BlockedCredentials, []string{"NPM_TOKEN"}) {
		t.Errorf("basic check blocked at the launch: credentials %q, want NPM_TOKEN", r.BlockedCredentials)
	}
	env.clk.Advance(5 * time.Second)
	env.waitIdle(t, env.exec)
	cleared("basic_check/4/7")
	cleared("push/4/7")
}

// TestBasicCheckReissuedCredentials checks that a basic check blocked by missing build credentials at the launch is
// started again with the credential names of the action the core emits again, which replace the recorded ones.
func TestBasicCheckReissuedCredentials(t *testing.T) {
	env := newStepEnv(t)
	line := hexLine(t, env.testEnv)
	main := line.state["main"]
	main.Params.BuildCredentials = []string{"NPM_TOKEN", "GH_TOKEN"}
	line.state["main"] = main
	for _, in := range []core.Input{
		hexSubmit(),
		core.FetchDone{Key: "fetch/4/7", Tip: commitA},
		core.ReplayDone{Key: "replay/4/7", Tip: commitB},
		core.CredentialsPresent{Key: "credentials/4/7"},
	} {
		deliver(t, env.testEnv, line, in, nil)
	}
	first := env.record(t, "basic_check/4/7")
	env.box.script["StartStep"] = []any{[]string{"GH_TOKEN"}}
	res := env.exec.runStep(env.ctx, first, func() {})
	main = line.state["main"]
	main.Params.BuildCredentials = []string{"NPM_TOKEN"}
	line.state["main"] = main
	deliver(t, env.testEnv, line, res.input, env.exec.finish(first, res.outcome, testStart))
	again := env.record(t, "basic_check/4/7")
	env.exec.runStep(env.ctx, again, func() {})
	starts := env.box.starts()
	if len(starts) != 2 || !slices.Equal(starts[0].Credentials, []string{"NPM_TOKEN", "GH_TOKEN"}) ||
		!slices.Equal(starts[1].Credentials, []string{"NPM_TOKEN"}) || again.Attempts != 1 {
		t.Errorf("starts %+v, record emitted again %+v; want the second start with NPM_TOKEN alone, one attempt kept", starts, again)
	}
}

// TestBasicCheckOutputCapped checks that the output of a failed basic check, the step's standard error, is kept
// whole up to 1 MiB, that a longer one keeps its first and last 512 KiB and says how many bytes it cut between
// them, and that bytes that are not UTF-8 are replaced.
func TestBasicCheckOutputCapped(t *testing.T) {
	env := newStepEnv(t)
	head, tail := strings.Repeat("h", 512<<10), strings.Repeat("t", 512<<10)
	for i, c := range []struct{ stderr, want string }{
		{"FAIL a_test.go:12", "FAIL a_test.go:12"},
		{head + tail, head + tail},
		{head + strings.Repeat("m", 1000) + tail, head + "\n[... 1000 bytes cut ...]\n" + tail},
		{"bad \xff byte", "bad \uFFFD byte"},
	} {
		end := exited(steps.BasicCheck, steps.OutcomeCheckFailed, "", resultFields(steps.BasicCheck, steps.OutcomeCheckFailed))
		end.stderr = []byte(c.stderr)
		env.box.ends = func(port.StepRequest) fakeEnd { return end }
		key := ids.IdempotencyKey(fmt.Sprintf("basic_check/4/%d", i))
		res := env.exec.runStep(env.ctx, env.addStep(t, key, train.ActionBasicCheck, nil), func() {})
		if in, ok := res.input.(core.BasicCheckFailed); !ok || in.Output != c.want {
			t.Errorf("case %d: input %T with output of %d bytes; want BasicCheckFailed with %d bytes", i, res.input, len(in.Output), len(c.want))
		}
	}
}

// TestResumeAfterRestartSteps checks how an executor takes up the script steps a stopped service left unfinished:
// a command still running is followed and an ended one read, neither started again; a lost one gives StepFailed; a
// step recorded without a command is started again under the exec key of the same try; and a basic check whose
// build credentials are missing at that start gives ActionBlocked.
func TestResumeAfterRestartSteps(t *testing.T) {
	env := newStepEnv(t)
	release := make(chan struct{})
	running := okEnd(steps.Fetch)
	running.hold = release
	env.box.set("cmd-running", running)
	env.box.set("cmd-ended", okEnd(steps.Replay))
	env.box.set("cmd-lost", fakeEnd{status: port.CommandStatus{State: port.CommandEnded, EndReason: port.EndLost, ConfirmedStarted: true}})
	for _, rec := range []struct {
		key      ids.IdempotencyKey
		kind     train.ActionKind
		command  ids.CommandID
		attempts int
	}{
		{"fetch/4/7", train.ActionFetch, "cmd-running", 1},
		{"replay/5/8", train.ActionReplay, "cmd-ended", 0},
		{"replay/6/9", train.ActionReplay, "cmd-lost", 0},
		{"push/7/10", train.ActionPush, "", 2},
		{"basic_check/8/11", train.ActionBasicCheck, "", 0},
	} {
		r := env.addStep(t, rec.key, rec.kind, nil)
		r.CommandID, r.Attempts = rec.command, rec.attempts
		env.commit(t, func(ctx context.Context, tx *gorm.DB) error {
			_, err := env.repo.UpdateAction(ctx, tx, r)
			return err
		})
	}
	push := env.record(t, "push/7/10")
	env.box.script["StartStep"] = []any{nil, []string{"NPM_TOKEN"}}
	line := &inputLine{repo: env.repo}
	tried := make(chan ids.IdempotencyKey, 16)
	env.exec.afterTry = func(key ids.IdempotencyKey) { tried <- key }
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
	waitTries := func(n int) {
		t.Helper()
		for range n {
			select {
			case <-tried:
			case <-time.After(bound):
				t.Fatal("the recorded steps were not tried")
			}
		}
	}
	waitTries(5)
	starts := env.box.starts()
	if len(starts) != 3 || starts[0].Key != ids.IdempotencyKey(fmt.Sprintf("train/%s/%d/2", testProject, push.Seq)) {
		t.Errorf("starts %+v; want the push under the exec key of its try, the basic check and the start sweep alone", starts)
	}
	close(release)
	waitTries(1)
	line.mu.Lock()
	defer line.mu.Unlock()
	for _, want := range []core.Input{
		core.FetchDone{Key: "fetch/4/7", Tip: commitA},
		core.ReplayDone{Key: "replay/5/8", Tip: commitA, ChangedFiles: []string{"a.go"}},
		core.StepFailed{Key: "replay/6/9"},
		core.PushDone{Key: "push/7/10", Branch: "train/7"},
		core.ActionBlocked{Key: "basic_check/8/11", Cause: core.BlockCredentialsMissing, Credentials: []string{"NPM_TOKEN"}},
	} {
		if !slices.ContainsFunc(line.inputs, func(in core.Input) bool { return reflect.DeepEqual(in, want) }) {
			t.Errorf("inputs %#v; want %#v among them", line.inputs, want)
		}
	}
}
