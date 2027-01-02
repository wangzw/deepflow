package handlers_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/internal/executor"
	"github.com/wangzw/deepflow/internal/flow/internal/handlers"
	"github.com/wangzw/deepflow/internal/flow/internal/steprun"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/steps"
)

const (
	requirementDoc    = "docs/design/export.md"
	requirementBranch = "release/2"
	requirementLeak   = "open /home/someone/repo/.git/config: token=abc permission denied"
)

type requirementRunner struct {
	runs   []handlers.CheckTargetRun
	result steprun.Result
	err    error
}

func (f *requirementRunner) CheckTarget(_ context.Context, run handlers.CheckTargetRun) (steprun.Result, error) {
	f.runs = append(f.runs, run)
	return f.result, f.err
}

type requirementProjects struct {
	asked  []ids.ProjectID
	branch string
	err    error
}

func (f *requirementProjects) DefaultBranch(_ context.Context, p ids.ProjectID) (string, error) {
	f.asked = append(f.asked, p)
	return f.branch, f.err
}

func requirementRequest(branch, doc string) task.CheckRequest {
	return task.CheckRequest{
		Spec: flow.SubmitRequirement{
			Project: project, Statement: "Add a CSV export\nto the report page", DesignDocument: doc,
			TargetBranch: branch, CompletionCriteria: "the export opens in a spreadsheet",
		},
		Words: "please add a CSV export", Control: "control-1", Conversation: "0190a0b2-0000-7000-8000-000000000c01",
	}
}

// requirementFound is a run of flow-check-target that answered for the
// branch and the document.
func requirementFound(exists, pathExists bool) steprun.Result {
	return steprun.Result{
		Project: project, Step: steps.CheckTarget, Ending: steprun.EndResult,
		Document: &steps.Document{Step: steps.CheckTarget, Outcome: steps.OutcomeOK, CheckTarget: &steps.CheckTargetResult{
			Target: requirementBranch, Exists: exists, Path: requirementDoc, PathExists: pathExists,
		}},
	}
}

func requirementData(t *testing.T, out core.ActionOutcome) task.CheckData {
	t.Helper()
	if out.Status != core.StatusDone || out.Detail != "" {
		t.Fatalf("outcome %+v, want done without a detail", out)
	}
	d, err := task.DecodeCheckData(out)
	if err != nil {
		t.Fatalf("data %s: %v", out.Data, err)
	}
	return d
}

// TestCheckRequirementRunsStep checks that a requirement with a design
// document runs flow-check-target once for the spec's branch and the
// document's path, under the execution key with the action as origin, without
// reading the project, and that the done outcome echoes the request with
// what the step found.
func TestCheckRequirementRunsStep(t *testing.T) {
	req := requirementRequest(requirementBranch, requirementDoc)
	a := task.CheckAction(project, req)
	for _, tc := range []struct {
		name               string
		exists, pathExists bool
	}{
		{"found", true, true},
		{"branch missing", false, false},
		{"document missing", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runner := &requirementRunner{result: requirementFound(tc.exists, tc.pathExists)}
			projects := &requirementProjects{branch: "main"}
			h := handlers.NewCheckRequirement(runner, projects)
			if h.Kind() != core.ActionCheckRequirement {
				t.Errorf("kind %s", h.Kind())
			}
			if ok, err := h.Recheck(&core.Snapshot{}, a); !ok || err != nil {
				t.Errorf("Recheck = %v, %v, want true", ok, err)
			}
			out, err := h.Execute(t.Context(), a, core.Execution{Key: "exec-1"})
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			want := handlers.CheckTargetRun{Project: project, Key: "exec-1", Origin: string(a.Key), Target: requirementBranch, Path: requirementDoc}
			if len(runner.runs) != 1 || runner.runs[0] != want {
				t.Errorf("runs %+v, want one %+v", runner.runs, want)
			}
			if len(projects.asked) != 0 {
				t.Errorf("the default branch of %v read for a spec that names its branch", projects.asked)
			}
			got := requirementData(t, out)
			if want := (task.CheckData{
				Request: req, TargetBranch: requirementBranch, BranchChecked: true, BranchExists: tc.exists, DocumentExists: tc.pathExists,
			}); got != want {
				t.Errorf("data %+v, want %+v", got, want)
			}
		})
	}
}

// TestCheckRequirementNoDocument checks that a requirement without a design
// document runs no step and is done at once, the branch not checked: on the
// project's default branch when the spec names none, on the spec's branch
// without reading the project otherwise.
func TestCheckRequirementNoDocument(t *testing.T) {
	for _, tc := range []struct {
		name, branch, want string
		read               bool
	}{
		{"default branch", "", "trunk", true},
		{"spec's branch", requirementBranch, requirementBranch, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := requirementRequest(tc.branch, "")
			runner := &requirementRunner{result: requirementFound(true, true)}
			projects := &requirementProjects{branch: "trunk"}
			out, err := handlers.NewCheckRequirement(runner, projects).Execute(t.Context(), task.CheckAction(project, req), core.Execution{Key: "exec-1"})
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if len(runner.runs) != 0 {
				t.Errorf("runs %+v, want none", runner.runs)
			}
			if read := len(projects.asked) == 1 && projects.asked[0] == project; read != tc.read || len(projects.asked) > 1 {
				t.Errorf("projects read %v, want the project read %v", projects.asked, tc.read)
			}
			if got, want := requirementData(t, out), (task.CheckData{Request: req, TargetBranch: tc.want}); got != want {
				t.Errorf("data %+v, want %+v", got, want)
			}
		})
	}
}

// TestCheckRequirementMalformed checks that a target branch or a design
// document path flow-check-target would refuse is done at once with the
// malformed one marked, running no step: the target branch, the spec's or the
// project's default, always; the path only when one is given.
func TestCheckRequirementMalformed(t *testing.T) {
	for _, tc := range []struct {
		name, branch, doc, target string
		branchBad, pathBad        bool
	}{
		{"path with a dot element", requirementBranch, "./docs/x.md", requirementBranch, false, true},
		{"absolute path", requirementBranch, "/docs/x.md", requirementBranch, false, true},
		{"path with a parent element", requirementBranch, "a/../b", requirementBranch, false, true},
		{"invalid branch", "release..2", requirementDoc, "release..2", true, false},
		{"invalid branch without a document", "-release", "", "-release", true, false},
		{"blank branch", " ", requirementDoc, " ", true, false},
		{"invalid default branch", "", requirementDoc, "trunk..1", true, false},
		{"invalid branch and path", "release..2", "/docs/x.md", "release..2", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := requirementRequest(tc.branch, tc.doc)
			runner := &requirementRunner{result: requirementFound(true, true)}
			projects := &requirementProjects{branch: "trunk..1"}
			out, err := handlers.NewCheckRequirement(runner, projects).Execute(t.Context(), task.CheckAction(project, req), core.Execution{Key: "exec-1"})
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if len(runner.runs) != 0 {
				t.Errorf("runs %+v, want none", runner.runs)
			}
			if got, want := requirementData(t, out), (task.CheckData{
				Request: req, TargetBranch: tc.target, BranchMalformed: tc.branchBad, PathMalformed: tc.pathBad,
			}); got != want {
				t.Errorf("data %+v, want %+v", got, want)
			}
		})
	}
}

// TestCheckRequirementDefaultBranch checks that a spec without a target
// branch checks the document on the project's default branch, and that a
// project whose default branch cannot be had is a failure that runs no step
// and started nothing: unknown, with the class of the reader's error; known,
// without a default branch.
func TestCheckRequirementDefaultBranch(t *testing.T) {
	req := requirementRequest("", requirementDoc)
	a := task.CheckAction(project, req)
	runner := &requirementRunner{result: requirementFound(true, true)}
	out, err := handlers.NewCheckRequirement(runner, &requirementProjects{branch: "trunk"}).Execute(t.Context(), a, core.Execution{Key: "exec-1"})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(runner.runs) != 1 || runner.runs[0].Target != "trunk" || runner.runs[0].Path != requirementDoc {
		t.Errorf("runs %+v, want one of the document on trunk", runner.runs)
	}
	if got, want := requirementData(t, out), (task.CheckData{
		Request: req, TargetBranch: "trunk", BranchChecked: true, BranchExists: true, DocumentExists: true,
	}); got != want {
		t.Errorf("data %+v, want %+v", got, want)
	}

	for _, tc := range []struct {
		name     string
		projects *requirementProjects
		detail   string
	}{
		{"unknown project", &requirementProjects{err: fmt.Errorf("external: %w", port.ErrProjectNotFound)}, "reading the project's default branch: project-not-found"},
		{"no default branch", &requirementProjects{branch: " "}, "the project has no default branch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runner := &requirementRunner{result: requirementFound(true, true)}
			out, err := handlers.NewCheckRequirement(runner, tc.projects).Execute(t.Context(), a, core.Execution{Key: "exec-1"})
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if out.Status != core.StatusFailed || out.Detail != tc.detail || out.Uncounted || !out.NothingStarted || out.Cause != "" || len(out.Data) != 0 {
				t.Errorf("outcome %+v, want a counted failure %q that started nothing", out, tc.detail)
			}
			if len(runner.runs) != 0 {
				t.Errorf("runs %+v, want none", runner.runs)
			}
		})
	}
}

// TestCheckRequirementEndings checks the outcome of every ending of a step
// that gave no answer: its status, cause, whether it counts, whether nothing
// started, no data, and a detail that names the step and holds nothing of the
// step's own words.
func TestCheckRequirementEndings(t *testing.T) {
	errDoc := &steps.Document{Step: steps.CheckTarget, Outcome: steps.OutcomeError, Reason: steps.ReasonFetchFailed, Detail: requirementLeak}
	cases := []struct {
		ending         steprun.Ending
		doc            *steps.Document
		status         core.ActionStatus
		cause          string
		uncounted      bool
		nothingStarted bool
	}{
		{steprun.EndResult, errDoc, core.StatusFailed, "", false, false},
		{steprun.EndNoResult, nil, core.StatusFailed, "", false, false},
		{steprun.EndTimeout, nil, core.StatusFailed, "", false, false},
		{steprun.EndLost, nil, core.StatusFailed, "", false, false},
		{steprun.EndLostNeverStarted, nil, core.StatusFailed, "", true, false},
		{steprun.EndNoSandboxPlace, nil, core.StatusNoSandboxPlace, "sandbox-capacity", false, false},
		{steprun.EndBackendUnreachable, nil, core.StatusSandboxBackendUnreachable, "sandbox-backend", false, false},
		{steprun.EndStartUnknown, nil, core.StatusStartUnknown, "sandbox-backend", false, false},
		{steprun.EndSandboxUnusable, nil, core.StatusFailed, "project-sandbox:" + string(project), false, true},
		{steprun.EndNotStarted, nil, core.StatusFailed, "", false, true},
	}
	covered := map[steprun.Ending]bool{}
	a := task.CheckAction(project, requirementRequest(requirementBranch, requirementDoc))
	for _, tc := range cases {
		covered[tc.ending] = true
		t.Run(tc.ending.String(), func(t *testing.T) {
			res := steprun.Result{Project: project, Step: steps.CheckTarget, Ending: tc.ending, Document: tc.doc, Detail: requirementLeak}
			out, err := handlers.NewCheckRequirement(&requirementRunner{result: res}, &requirementProjects{}).Execute(t.Context(), a, core.Execution{Key: "exec-1"})
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if out.Status != tc.status || out.Cause != tc.cause || out.Uncounted != tc.uncounted ||
				out.NothingStarted != tc.nothingStarted || len(out.Data) != 0 {
				t.Errorf("outcome %+v, want status %s cause %q uncounted %v nothing started %v and no data",
					out, tc.status, tc.cause, tc.uncounted, tc.nothingStarted)
			}
			if !strings.Contains(out.Detail, string(steps.CheckTarget)) || strings.Contains(out.Detail, "token") || strings.Contains(out.Detail, "/home") {
				t.Errorf("detail %q, want the step named without its words", out.Detail)
			}
		})
	}
	for _, e := range steprun.Ending("").Values() {
		if !covered[e] {
			t.Errorf("ending %s has no case", e)
		}
	}
}

// TestCheckRequirementClassifiesErrors checks that no error's text reaches an
// outcome or a returned error: a reader error carrying a path is a failure
// whose detail is its class; a run the runner refuses is a defect returned
// without the runner's text; a context that ended is returned wrapping its
// error; an action that carries no check is a defect that runs nothing.
func TestCheckRequirementClassifiesErrors(t *testing.T) {
	ex := core.Execution{Key: "exec-1"}
	onDefault := task.CheckAction(project, requirementRequest("", requirementDoc))
	out, err := handlers.NewCheckRequirement(&requirementRunner{}, &requirementProjects{err: errors.New(requirementLeak)}).Execute(t.Context(), onDefault, ex)
	if err != nil || out.Status != core.StatusFailed || out.Detail != "reading the project's default branch: failed" {
		t.Errorf("reader error: outcome %+v, %v, want a failure with the error's class", out, err)
	}

	a := task.CheckAction(project, requirementRequest(requirementBranch, requirementDoc))
	refused := &requirementRunner{err: fmt.Errorf("%w: Step: %s", steprun.ErrInvalid, requirementLeak)}
	if _, err := handlers.NewCheckRequirement(refused, &requirementProjects{}).Execute(t.Context(), a, ex); err == nil ||
		strings.Contains(err.Error(), "token") || strings.Contains(err.Error(), "/home") {
		t.Errorf("refused run: error %v, want one without the runner's text", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	ended := &requirementRunner{err: fmt.Errorf("steprun: waiting: %w", context.Canceled)}
	if _, err := handlers.NewCheckRequirement(ended, &requirementProjects{}).Execute(ctx, a, ex); !errors.Is(err, context.Canceled) {
		t.Errorf("ended context: error %v, want context.Canceled", err)
	}

	for name, payload := range map[string]json.RawMessage{"not json": json.RawMessage(`{`), "no control": json.RawMessage(`{"spec":{}}`)} {
		bad := a
		bad.Payload = payload
		runner, projects := &requirementRunner{}, &requirementProjects{}
		if _, err := handlers.NewCheckRequirement(runner, projects).Execute(t.Context(), bad, ex); err == nil {
			t.Errorf("%s: executed", name)
		}
		if len(runner.runs) != 0 || len(projects.asked) != 0 {
			t.Errorf("%s: runs %v, projects read %v, want none", name, runner.runs, projects.asked)
		}
	}
}

// TestCheckRequirementKeyFits checks that the handler passes the execution
// key on unchanged, so that the longest key the executor gives still leaves
// room for the step's name in a request steprun accepts.
func TestCheckRequirementKeyFits(t *testing.T) {
	key := executor.ExecKey(ids.IdempotencyKey(strings.Repeat("k", 300)), 7)
	if len(key) != executor.MaxExecKeyLen {
		t.Fatalf("key of %d bytes, want the longest, %d", len(key), executor.MaxExecKeyLen)
	}
	runner := &requirementRunner{result: requirementFound(true, true)}
	a := task.CheckAction(project, requirementRequest(requirementBranch, requirementDoc))
	if _, err := handlers.NewCheckRequirement(runner, &requirementProjects{}).Execute(t.Context(), a, core.Execution{Key: string(key)}); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(runner.runs) != 1 || runner.runs[0].Key != key {
		t.Fatalf("runs %+v, want one under the execution key", runner.runs)
	}
	run := runner.runs[0]
	req := steprun.Request{
		Project: run.Project, Key: run.Key, Origin: run.Origin, Timeout: time.Minute,
		Step: steps.CheckTargetRequest{Repo: "/srv/p/main", URL: "https://git.example.invalid/o/r.git", Target: run.Target, Path: run.Path},
	}
	if err := req.Validate(); err != nil {
		t.Errorf("steprun refuses the run: %v", err)
	}
}
