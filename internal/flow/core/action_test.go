package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

var kebabCase = regexp.MustCompile(`^[a-z]+(-[a-z]+)*$`)

// declaredConstants returns the texts of the constants of the named type
// declared in file, in source order.
func declaredConstants(t *testing.T, file, typeName string) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", file, err)
	}
	var texts []string
	for _, decl := range f.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			if id, ok := vs.Type.(*ast.Ident); !ok || id.Name != typeName {
				continue
			}
			for _, v := range vs.Values {
				lit, ok := v.(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					t.Fatalf("%s constant with a non-literal value", typeName)
				}
				s, err := strconv.Unquote(lit.Value)
				if err != nil {
					t.Fatalf("unquote %s: %v", lit.Value, err)
				}
				texts = append(texts, s)
			}
		}
	}
	return texts
}

// checkTexts checks that an enumeration's texts are unique kebab-case and
// that parsing accepts exactly them.
func checkTexts[T ~string](t *testing.T, values []T, parse func(string) (T, error)) {
	t.Helper()
	seen := make(map[T]bool, len(values))
	for _, v := range values {
		if seen[v] {
			t.Errorf("text %q appears twice", v)
		}
		seen[v] = true
		if !kebabCase.MatchString(string(v)) {
			t.Errorf("text %q is not kebab-case", v)
		}
		if got, err := parse(string(v)); err != nil || got != v {
			t.Errorf("parse %q = %q, %v", v, got, err)
		}
	}
	for _, s := range []string{"", "Unknown", "no-such-value"} {
		if _, err := parse(s); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("parse %q: err %v, want ErrInvalid", s, err)
		}
	}
}

// TestActionKindProperties checks that the properties table covers every
// action kind once, that the advancing kinds are the design's and that the
// implications between the properties hold.
func TestActionKindProperties(t *testing.T) {
	kinds := core.ActionKind("").Values()

	t.Run("total", func(t *testing.T) {
		declared := declaredConstants(t, "action.go", "ActionKind")
		got := make([]string, len(kinds))
		for i, k := range kinds {
			got[i] = string(k)
		}
		if !slices.Equal(got, declared) {
			t.Fatalf("table kinds %v, declared constants %v", got, declared)
		}
		for _, k := range kinds {
			if !k.Props().Object.Valid() {
				t.Errorf("%s: object kind %q", k, k.Props().Object)
			}
		}
		if (core.ActionKind("").Props() != core.ActionProps{}) {
			t.Error("the zero kind has properties")
		}
	})

	t.Run("advancing", func(t *testing.T) {
		// design-flow "现状的构成", rows 单元上没做完的推进动作 and
		// 其他对象上没做完的推进动作.
		design := []core.ActionKind{
			core.ActionPrepareWorktree,       // 备 worktree
			core.ActionStartEngineer,         // 启动或恢复 engineer
			core.ActionCheckSubmission,       // 核对送审
			core.ActionStartReview,           // 启动评审，包括重审
			core.ActionOpenUnitIssue,         // 补开单元的 issue
			core.ActionHandOver,              // 交来单元
			core.ActionExportAndCheckFix,     // 导出并核对修正
			core.ActionAnswerReport,          // 答复报告
			core.ActionUnboardForRework,      // 为返工下车
			core.ActionUnboardToWait,         // 为等待下车
			core.ActionCheckRequirement,      // 需求：核对
			core.ActionStartArchitect,        // 任务：启动或恢复 architect
			core.ActionStartDispatcher,       // 项目：启动或恢复调度会话
			core.ActionStartTriage,           // 跨项目的报告：启动或恢复受理会话
			core.ActionCheckTriageConclusion, // 跨项目的报告：核对受理或建议受理的结论
		}
		var got []core.ActionKind
		for _, k := range kinds {
			if k.Props().Advancing {
				got = append(got, k)
			}
		}
		if !slices.Equal(got, design) {
			t.Fatalf("advancing kinds %v, want %v", got, design)
		}
	})

	t.Run("implications", func(t *testing.T) {
		// design-reconcile "运行和动作", row 交给 `train`.
		handsToTrain := []core.ActionKind{
			core.ActionHandOver, core.ActionAnswerReport,
			core.ActionUnboardForRework, core.ActionUnboardToWait,
		}
		// Session restarts the design lists as non-advancing: none.
		var nonAdvancingRestarts []core.ActionKind
		for _, k := range kinds {
			p := k.Props()
			if p.HandsToTrain != slices.Contains(handsToTrain, k) {
				t.Errorf("%s: HandsToTrain %v", k, p.HandsToTrain)
			}
			if p.HandsToTrain && !p.Advancing {
				t.Errorf("%s hands to train without advancing", k)
			}
			if p.StartsSession && !p.Advancing && !slices.Contains(nonAdvancingRestarts, k) {
				t.Errorf("%s starts a session without advancing", k)
			}
			// design-flow "错误与失败语义": the failures not counted are those
			// of the platform, the sandbox and the session start.
			if want := p.NeedsPlatform || p.NeedsSandbox || p.StartsSession; p.RetriesByCause != want {
				t.Errorf("%s: RetriesByCause %v, want %v", k, p.RetriesByCause, want)
			}
		}
	})

	t.Run("train operations", func(t *testing.T) {
		// design-flow "与合并列车交界的判定表", the table of the engine's
		// operations on `train`.
		design := []core.ActionKind{
			core.ActionHandOver,             // 交来单元
			core.ActionAnswerReport,         // 答复
			core.ActionUnboardForRework,     // 下车，为返工
			core.ActionUnboardToWait,        // 下车，为等待
			core.ActionHoldOnTrain,          // 搁置一个单元
			core.ActionReleaseOnTrain,       // 解除一个单元
			core.ActionUpdateHandedUnit,     // 更新单元
			core.ActionUnboardForCancel,     // 下车，为撤销
			core.ActionPauseProjectOnTrain,  // 暂停一个项目
			core.ActionResumeProjectOnTrain, // 恢复一个项目
			core.ActionSetTrainParams,       // 设定列车参数
		}
		var got []core.ActionKind
		for _, k := range kinds {
			p := k.Props()
			if p.HandsToTrain && !p.TrainOperation {
				t.Errorf("%s hands to train without being a train operation", k)
			}
			if !p.TrainOperation {
				continue
			}
			got = append(got, k)
			if p.Object != core.ObjectUnit && p.Object != core.ObjectProject {
				t.Errorf("train operation %s is about a %s", k, p.Object)
			}
		}
		if !slices.Equal(got, design) {
			t.Fatalf("train operations %v, want %v", got, design)
		}
	})

	t.Run("answer-question", func(t *testing.T) {
		// design-flow "输入的清单", row 动作的结果: the engine answers a
		// question without starting a session.
		want := core.ActionProps{Object: core.ObjectTask}
		if k := core.ActionAnswerQuestion; !k.Valid() || k.Props() != want || string(k) != "answer-question" {
			t.Errorf("answer-question valid %v, props %+v, want %+v", k.Valid(), k.Props(), want)
		}
	})

	t.Run("fetching", func(t *testing.T) {
		// design-flow "脚本步骤": both run flow-fetch; design-reconcile
		// "运行和动作" puts script steps under the sandbox, not the platform.
		// The timed fetch is about the project, whose target branches it
		// fetches; an update of the remote-tracking refs is about one branch
		// ("启动、恢复和结束会话").
		fetch, update := core.ActionFetchTargetBranch.Props(), core.ActionUpdateRemoteRefs.Props()
		if fetch.Object != core.ObjectProject || update.Object != core.ObjectTargetBranch {
			t.Errorf("objects: fetch-target-branch %s, update-remote-refs %s; want project, target branch", fetch.Object, update.Object)
		}
		fetch.Object = update.Object
		if fetch != update || fetch.NeedsPlatform {
			t.Errorf("fetch-target-branch %+v, update-remote-refs %+v; want equal but for the object, without the platform", fetch, update)
		}
	})

	t.Run("observation", func(t *testing.T) {
		// design-flow "上限和策略参数": the engine hands the observation
		// interval to external; it reaches neither the platform nor a
		// sandbox, so every failure counts.
		if got, want := core.ActionSetObservation.Props(), (core.ActionProps{Object: core.ObjectProject}); got != want {
			t.Errorf("set-observation %+v, want %+v", got, want)
		}
	})

	t.Run("check-credentials", func(t *testing.T) {
		// design-flow "输入的清单", row 动作的结果: the credential directory
		// read again after the user answered that the credentials are placed.
		want := core.ActionProps{Object: core.ObjectProject}
		if got := core.ActionCheckCredentials.Props(); got != want {
			t.Errorf("check-credentials %+v, want %+v", got, want)
		}
	})

	t.Run("texts", func(t *testing.T) {
		checkTexts(t, kinds, core.ParseActionKind)
		checkTexts(t, core.ActionStatus("").Values(), core.ParseActionStatus)
		objects := core.ObjectKind("").Values()
		checkTexts(t, objects, core.ParseObjectKind)
		for _, o := range objects {
			if !flow.ObjectKind(o).Valid() {
				t.Errorf("object kind %q is not a flow.ObjectKind", o)
			}
		}
	})
}

const (
	testProject = ids.ProjectID("0190a0b2-0000-7000-8000-000000000001")
	testUnit    = "0190a0b2-0000-7000-8000-000000000002"
	testSession = "0190a0b2-0000-7000-8000-000000000003"
)

// TestActionValidate checks which actions Validate accepts and that it
// refuses each missing or malformed field with ErrInvalid.
func TestActionValidate(t *testing.T) {
	valid := core.Action{
		Kind:    core.ActionStartEngineer,
		Project: testProject,
		Object:  core.ObjectRef{Kind: core.ObjectUnit, ID: testUnit},
		Key:     "start-engineer:unit-1:plan-3",
		For:     "plan-3",
		Payload: json.RawMessage(`{"resume":true}`),
	}
	with := func(change func(a *core.Action)) core.Action {
		a := valid
		change(&a)
		return a
	}
	cases := []struct {
		name string
		a    core.Action
		ok   bool
	}{
		{"valid", valid, true},
		{"service-level session action without project", with(func(a *core.Action) {
			a.Kind, a.Project = core.ActionTerminateRun, ""
			a.Object = core.ObjectRef{Kind: core.ObjectSession, ID: testSession}
		}), true},
		{"project object", with(func(a *core.Action) {
			a.Kind, a.Object = core.ActionStartDispatcher, core.ObjectRef{Kind: core.ObjectProject}
		}), true},
		{"answer the question of a task", with(func(a *core.Action) {
			a.Kind, a.Object = core.ActionAnswerQuestion, core.ObjectRef{Kind: core.ObjectTask, ID: testUnit}
		}), true},
		{"answer the question of a unit", with(func(a *core.Action) {
			a.Kind = core.ActionAnswerQuestion
		}), false},
		{"no payload", with(func(a *core.Action) { a.Payload = nil }), true},
		{"missing key", with(func(a *core.Action) { a.Key = "" }), false},
		{"key with a blank", with(func(a *core.Action) { a.Key = "start engineer" }), false},
		{"zero kind", with(func(a *core.Action) { a.Kind = "" }), false},
		{"unknown kind", with(func(a *core.Action) { a.Kind = "start-everything" }), false},
		{"missing object", with(func(a *core.Action) { a.Object = core.ObjectRef{} }), false},
		{"object of another kind", with(func(a *core.Action) { a.Object.Kind = core.ObjectTask }), false},
		{"missing object id", with(func(a *core.Action) { a.Object.ID = "" }), false},
		{"project object with an id", with(func(a *core.Action) {
			a.Kind, a.Object = core.ActionStartDispatcher, core.ObjectRef{Kind: core.ObjectProject, ID: "p"}
		}), false},
		{"missing project", with(func(a *core.Action) { a.Project = "" }), false},
		{"malformed project", with(func(a *core.Action) { a.Project = "project-1" }), false},
		{"payload not JSON", with(func(a *core.Action) { a.Payload = json.RawMessage(`{`) }), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.a.Validate()
			switch {
			case c.ok && err != nil:
				t.Fatalf("Validate: %v", err)
			case !c.ok && !errors.Is(err, core.ErrInvalid):
				t.Fatalf("Validate: err %v, want ErrInvalid", err)
			}
		})
	}
}

type fakeHandler struct{ kind core.ActionKind }

func (h fakeHandler) Kind() core.ActionKind { return h.kind }

func (fakeHandler) Recheck(*core.Snapshot, core.Action) (bool, error) { return true, nil }

func (fakeHandler) Execute(context.Context, core.Action, core.Execution) (core.ActionOutcome, error) {
	return core.ActionOutcome{Status: core.StatusDone}, nil
}

// TestHandlersRegistry checks adding, looking up and listing the missing
// handlers, and that a second handler for one kind is refused.
func TestHandlersRegistry(t *testing.T) {
	all := core.ActionKind("").Values()
	var hs core.Handlers
	if got := hs.Missing(); !slices.Equal(got, all) {
		t.Fatalf("empty registry: Missing %v, want every kind", got)
	}
	if _, ok := hs.Lookup(core.ActionStartEngineer); ok {
		t.Fatal("empty registry: Lookup found a handler")
	}

	engineer := fakeHandler{kind: core.ActionStartEngineer}
	if err := hs.Add(engineer); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if h, ok := hs.Lookup(core.ActionStartEngineer); !ok || h != engineer {
		t.Fatalf("Lookup = %v, %v", h, ok)
	}
	if _, ok := hs.Lookup(core.ActionStartReview); ok {
		t.Fatal("Lookup found a handler for a kind never added")
	}
	if err := hs.Add(fakeHandler{kind: core.ActionStartEngineer}); !errors.Is(err, core.ErrDuplicate) {
		t.Fatalf("second Add: err %v, want ErrDuplicate", err)
	}
	if err := hs.Add(fakeHandler{kind: "start-everything"}); !errors.Is(err, core.ErrInvalid) {
		t.Fatalf("Add of an unknown kind: err %v, want ErrInvalid", err)
	}
	if err := hs.Add(nil); !errors.Is(err, core.ErrInvalid) {
		t.Fatalf("Add(nil): err %v, want ErrInvalid", err)
	}
	want := slices.DeleteFunc(slices.Clone(all), func(k core.ActionKind) bool { return k == core.ActionStartEngineer })
	if got := hs.Missing(); !slices.Equal(got, want) {
		t.Fatalf("Missing %v, want %v", got, want)
	}

	for _, k := range want {
		if err := hs.Add(fakeHandler{kind: k}); err != nil {
			t.Fatalf("Add %s: %v", k, err)
		}
	}
	if got := hs.Missing(); len(got) != 0 {
		t.Fatalf("full registry: Missing %v", got)
	}
	if _, ok := hs.Lookup(core.ActionCheckCredentials); !ok {
		t.Error("full registry: no handler for check-credentials")
	}
}

// TestHandlerExecutionKeyAndUncounted checks that Execute receives the key of
// the execution after the action, and that only a failed execution's outcome
// can say it does not count toward the retry limit.
func TestHandlerExecutionKeyAndUncounted(t *testing.T) {
	execute, _ := reflect.TypeFor[core.Handler]().MethodByName("Execute")
	if ft := execute.Type; ft.NumIn() != 3 || ft.In(1) != reflect.TypeFor[core.Action]() || ft.In(2) != reflect.TypeFor[core.Execution]() {
		t.Errorf("Execute takes %v, want the context, the action and the execution", ft)
	}

	action := validInputs()["action"]
	for _, c := range []struct {
		status core.ActionStatus
		ok     bool
	}{
		{core.StatusFailed, true},
		{core.StatusDone, false},
		{core.StatusRetryLimit, false},
		{core.StatusNoSandboxPlace, false},
		{core.StatusStartUnknown, false},
	} {
		t.Run(string(c.status), func(t *testing.T) {
			in := action
			p := in.Payload.(core.ActionResultInput)
			p.Outcome = core.ActionOutcome{Status: c.status, Detail: "lost before it started", Uncounted: true}
			in.Payload = p
			err := in.Validate()
			switch {
			case c.ok && err != nil:
				t.Fatalf("uncounted %s outcome: Validate: %v", c.status, err)
			case !c.ok && !errors.Is(err, core.ErrInvalid):
				t.Fatalf("uncounted %s outcome: err %v, want ErrInvalid", c.status, err)
			}
		})
	}
}
