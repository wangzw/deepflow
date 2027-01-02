package assembly_test

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/exectest"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/stepkit"
	"github.com/wangzw/deepflow/internal/train/steps"
)

// stepProgram is the program every script step runs.
const stepProgram = exec.ProgramBinDir + "/" + stepkit.ProgramName

// world plays the step program and the platform around one project. It answers each deepflow-step command in
// exectest as soon as the command runs, by its subcommand, with the document and exit code of package steps; a
// command of a gated step stays running until the test releases it. A push creates its branch in externaltest.
type world struct {
	t       *testing.T
	ctx     context.Context
	project ids.ProjectID
	x       *exectest.Fake
	ext     *externaltest.Fake

	mu       sync.Mutex
	answered map[ids.CommandID]bool
	gated    map[steps.Name]bool
	// starts counts the start requests by key.
	starts map[ids.IdempotencyKey]int
	// tips holds, by build location, the tips the location's next replays give.
	tips map[string][]string
	// files holds the files the replays of a build location change.
	files map[string][]string
	// failing holds, by build location and commit, the output of a basic check that fails there.
	failing map[[2]string]string
}

func newWorld(t *testing.T, ctx context.Context, project ids.ProjectID, x *exectest.Fake, ext *externaltest.Fake) *world {
	return &world{
		t: t, ctx: ctx, project: project, x: x, ext: ext, answered: map[ids.CommandID]bool{}, gated: map[steps.Name]bool{},
		starts: map[ids.IdempotencyKey]int{}, tips: map[string][]string{}, files: map[string][]string{}, failing: map[[2]string]string{},
	}
}

// started returns how many start requests with key exectest received.
func (w *world) started(key ids.IdempotencyKey) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.starts[key]
}

// stepCall is the subcommand of a command and the value of each of its flags, the last one of a repeated flag.
type stepCall struct {
	step steps.Name
	args map[string]string
}

func callOf(argv []string) stepCall {
	c := stepCall{args: map[string]string{}}
	if len(argv) > 1 {
		c.step = steps.Name(argv[1])
	}
	for _, a := range argv[min(len(argv), 2):] {
		if k, v, ok := strings.Cut(strings.TrimPrefix(a, "--"), "="); ok {
			c.args[k] = v
		}
	}
	return c
}

// gate keeps the commands of the steps running until release answers them.
func (w *world) gate(names ...steps.Name) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, n := range names {
		w.gated[n] = true
	}
}

// replays makes the next replays in location give tips, in order, each changing files.
func (w *world) replays(location string, files []string, tips ...string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.tips[location] = append(w.tips[location], tips...)
	w.files[location] = files
}

// failCheck makes the basic check of commit in location fail with output.
func (w *world) failCheck(location, commit, output string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.failing[[2]string{location, commit}] = output
}

// release answers the oldest running command of step, gated or not, for which match holds, and returns it; it fails
// the test when there is none.
func (w *world) release(step steps.Name, match func(stepCall) bool) exectest.CommandRecord {
	w.t.Helper()
	w.mu.Lock()
	for _, c := range w.x.CommandRecords() {
		call := callOf(c.Request.Argv)
		if c.Info.State == exec.CommandRunning && !w.answered[c.Info.ID] && call.step == step && (match == nil || match(call)) {
			w.answerLocked(c, call)
			w.mu.Unlock()
			w.pump()
			return c
		}
	}
	w.mu.Unlock()
	w.t.Fatalf("no running %s command to release", step)
	return exectest.CommandRecord{}
}

// running returns the oldest running command of step that is not answered yet.
func (w *world) running(step steps.Name) (stepCall, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, c := range w.x.CommandRecords() {
		if call := callOf(c.Request.Argv); c.Info.State == exec.CommandRunning && !w.answered[c.Info.ID] && call.step == step {
			return call, true
		}
	}
	return stepCall{}, false
}

// pump answers every running command that is not gated, over and over, since an end starts a command queued on the
// same main clone.
func (w *world) pump() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for more := true; more; {
		more = false
		for _, c := range w.x.CommandRecords() {
			call := callOf(c.Request.Argv)
			if c.Info.State == exec.CommandRunning && !w.answered[c.Info.ID] && !w.gated[call.step] {
				w.answerLocked(c, call)
				more = true
			}
		}
	}
}

// answerLocked writes the document of c's step on its standard output and ends it with the step's exit code; the
// caller holds w.mu.
func (w *world) answerLocked(c exectest.CommandRecord, call stepCall) {
	w.answered[c.Info.ID] = true
	outcome, code := steps.OutcomeOK, stepkit.ExitOK
	var result any
	switch a := call.args; call.step {
	case steps.Fetch:
		head, err := w.ext.Head(w.ctx, w.project, a["target"])
		if err != nil {
			w.t.Errorf("read the head of %s: %v", a["target"], err)
		}
		result = steps.FetchResult{Ref: "refs/remotes/origin/" + a["target"], Commit: head.Head, Changed: true}
	case steps.Replay:
		loc := a["location"]
		if len(w.tips[loc]) == 0 {
			w.t.Errorf("replay in %s with no tip to give", loc)
			return
		}
		tip := w.tips[loc][0]
		w.tips[loc] = w.tips[loc][1:]
		start, end, _ := strings.Cut(a["range"], "..")
		order := "approved"
		if a["fixed-base"] == a["base"] {
			order = "order1"
		}
		result = steps.ReplayResult{
			Base: a["base"], Tip: tip, Order: order, Range: steps.CommitRange{Start: start, End: end},
			Files: slices.Clone(w.files[loc]), Ref: &steps.RefUpdate{Name: steps.BuildRef(a["build"]), New: tip},
		}
	case steps.BasicCheck:
		r := steps.BasicCheckResult{}
		if out, ok := w.failing[[2]string{a["location"], a["commit"]}]; ok {
			outcome, code, r.CommandExit = steps.OutcomeCheckFailed, stepkit.ExitCheckFailed, 1
			w.write(c, exec.Stderr, []byte(out))
		}
		result = r
	case steps.Restore:
		result = steps.RestoreResult{}
	case steps.Push:
		w.ext.SetHead(w.project, a["branch"], external.BranchHead{Head: a["commit"], Exists: true})
		result = steps.PushResult{Branch: a["branch"], Commit: a["commit"]}
	default:
		result = steps.RefsResult{}
	}
	doc := map[string]any{}
	data, err := json.Marshal(result)
	if err == nil {
		err = json.Unmarshal(data, &doc)
	}
	if err != nil {
		w.t.Errorf("encode the %s result: %v", call.step, err)
	}
	maps.Copy(doc, map[string]any{"schema": 1, "step": call.step, "outcome": outcome, "build": call.args["build"]})
	if data, err = json.Marshal(doc); err != nil {
		w.t.Errorf("encode the %s document: %v", call.step, err)
	}
	w.write(c, exec.Stdout, data)
	if err = w.x.Finish(c.Info.ID, int(code)); err != nil {
		w.t.Errorf("finish the %s command: %v", call.step, err)
	}
}

func (w *world) write(c exectest.CommandRecord, s exec.Stream, data []byte) {
	if err := w.x.AppendOutput(c.Info.ID, s, data); err != nil {
		w.t.Errorf("write the output of the %s command: %v", callOf(c.Request.Argv).step, err)
	}
}

// worldCommands is exec.Commands of exectest with the world answering each command it starts. A start also checks
// the request: the step program, the main clone of every step but the basic check, which runs in its build location
// and declares none, and no other command unfinished in the same build location (property 9, in part).
type worldCommands struct {
	exec.Commands
	w         *world
	mainClone string
}

func (c worldCommands) Start(ctx context.Context, r exec.StartRequest) (exec.StartResult, error) {
	t, call := c.w.t, callOf(r.Argv)
	switch {
	case len(r.Argv) < 2 || r.Argv[0] != stepProgram:
		t.Errorf("command %q, want the step program %s", r.Argv, stepProgram)
	case call.step == steps.BasicCheck && (r.MainClone != "" || r.Dir != call.args["location"]):
		t.Errorf("basic check with main clone %q in %q, want none in its build location %q", r.MainClone, r.Dir, call.args["location"])
	case call.step != steps.BasicCheck && r.MainClone != c.mainClone:
		t.Errorf("%s with main clone %q, want %q", call.step, r.MainClone, c.mainClone)
	}
	if loc := call.args["location"]; loc != "" {
		for _, o := range c.w.x.CommandRecords() {
			if o.Info.State != exec.CommandFinished && o.Request.Key != r.Key && callOf(o.Request.Argv).args["location"] == loc {
				t.Errorf("%s starts in %s while %s runs there", call.step, loc, callOf(o.Request.Argv).step)
			}
		}
	}
	c.w.mu.Lock()
	c.w.starts[r.Key]++
	c.w.mu.Unlock()
	res, err := c.Commands.Start(ctx, r)
	c.w.pump()
	return res, err
}
