package flow_test

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
)

var kebabCase = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

type enumType interface {
	~string
	Valid() bool
	String() string
}

type enumCheck func(t *testing.T, texts []string)

func enum[T enumType](parse func(string) (T, error)) enumCheck {
	return func(t *testing.T, texts []string) {
		t.Helper()
		var zero T
		if zero.Valid() {
			t.Error("the zero value is valid")
		}
		if _, err := parse(""); !errors.Is(err, flow.ErrInvalidRequest) {
			t.Errorf("parse of the empty text: got %v, want ErrInvalidRequest", err)
		}
		if len(texts) == 0 {
			t.Error("no constants")
		}
		seen := map[string]bool{}
		for _, s := range texts {
			if !kebabCase.MatchString(s) {
				t.Errorf("%q is not kebab-case", s)
			}
			if seen[s] {
				t.Errorf("%q is the text of two constants", s)
			}
			seen[s] = true
			v, err := parse(s)
			if err != nil {
				t.Errorf("parse %q: %v", s, err)
				continue
			}
			if !v.Valid() || v.String() != s {
				t.Errorf("parse %q gave %q, valid %v", s, v.String(), v.Valid())
			}
			if _, err := parse(strings.ToUpper(s)); !errors.Is(err, flow.ErrInvalidRequest) {
				t.Errorf("parse %q: got %v, want ErrInvalidRequest", strings.ToUpper(s), err)
			}
		}
	}
}

// enums holds a check for every enum type of the root package.
var enums = map[string]enumCheck{
	"ObjectKind":          enum(flow.ParseObjectKind),
	"ItemKind":            enum(flow.ParseItemKind),
	"UnitState":           enum(flow.ParseUnitState),
	"TaskState":           enum(flow.ParseTaskState),
	"ReportProgress":      enum(flow.ParseReportProgress),
	"RequirementProgress": enum(flow.ParseRequirementProgress),
	"RunState":            enum(flow.ParseRunState),
	"HoldReason":          enum(flow.ParseHoldReason),
	"Priority":            enum(flow.ParsePriority),
	"DispatchStopReason":  enum(flow.ParseDispatchStopReason),
	"StallKind":           enum(flow.ParseStallKind),
	"InputSource":         enum(flow.ParseInputSource),
	"QueueOrigin":         enum(flow.ParseQueueOrigin),
	"HeldBackKind":        enum(flow.ParseHeldBackKind),
	"MailboxKind":         enum(flow.ParseMailboxKind),
	"EngineerItemKind":    enum(flow.ParseEngineerItemKind),
	"WaitEdge":            enum(flow.ParseWaitEdge),
	"WaitCause":           enum(flow.ParseWaitCause),
	"DependencyKind":      enum(flow.ParseDependencyKind),
}

// constantTexts returns, by type name, the texts of the string constants the
// package's non-test files declare with an explicit type.
func constantTexts(t *testing.T) map[string][]string {
	t.Helper()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]string{}
	fset := token.NewFileSet()
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			g, ok := d.(*ast.GenDecl)
			if !ok || g.Tok != token.CONST {
				continue
			}
			for _, s := range g.Specs {
				v, ok := s.(*ast.ValueSpec)
				if !ok {
					continue
				}
				typ, ok := v.Type.(*ast.Ident)
				if !ok {
					continue
				}
				for _, val := range v.Values {
					lit, ok := val.(*ast.BasicLit)
					if !ok || lit.Kind != token.STRING {
						continue
					}
					text, err := strconv.Unquote(lit.Value)
					if err != nil {
						t.Fatal(err)
					}
					out[typ.Name] = append(out[typ.Name], text)
				}
			}
		}
	}
	return out
}

// TestVocabularyEnums checks every enum of the root package against the
// convention, and the enums whose texts other modules fix against those texts.
func TestVocabularyEnums(t *testing.T) {
	texts := constantTexts(t)
	for _, name := range slices.Sorted(maps.Keys(texts)) {
		if enums[name] == nil {
			t.Errorf("type %s has string constants but no enum check", name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(enums)) {
		t.Run(name, func(t *testing.T) { enums[name](t, texts[name]) })
	}

	exact := map[string][]string{
		"DispatchStopReason": {"login-expired", "usage-limit", "platform-token", "sandbox-backend"},
		"WaitEdge": {
			"item", "session", "run", "action", "entry", "segment", "instant", "quota", "user-reply", "none",
		},
		"WaitCause": {
			"pending-matter-reply", "hold-without-counterpart", "user-pause", "stop-dispatch", "resume-at",
			"engineer-quota", "check-capacity", "target-branch-fault", "engine-stall-record",
		},
		"Priority": {"high", "normal"},
		"MailboxKind": {
			"approved", "returned", "landed", "pending-answer", "undelivered-answer", "withheld-credential",
			"issue-comment", "size-exceeded", "base-check-failing", "unmeetable",
		},
	}
	for name, want := range exact {
		if got := texts[name]; !slices.Equal(got, want) {
			t.Errorf("%s texts: got %q, want %q", name, got, want)
		}
	}
}

// designHoldReasons maps each hold reason of design-flow "停下来的办法" to its
// HoldReason.
var designHoldReasons = map[string]flow.HoldReason{
	"已叫停，等新计划":       flow.HoldHalted,
	"等重审":            flow.HoldAwaitingReReview,
	"用户暂停":           flow.HoldUserPause,
	"定义冲突未决":         flow.HoldDefinitionConflict,
	"等 architect 处理": flow.HoldAwaitingArchitect,
	"迭代到上限":          flow.HoldIterationLimit,
	"等待定事项":          flow.HoldAwaitingPending,
}

// tableAfter returns the first column of the body of the table that follows
// the line containing marker.
func tableAfter(t *testing.T, lines []string, marker string) []string {
	t.Helper()
	i := slices.IndexFunc(lines, func(l string) bool { return strings.Contains(l, marker) })
	if i < 0 {
		t.Fatalf("design-flow has no line with %q", marker)
	}
	i++
	for i < len(lines) && !strings.HasPrefix(lines[i], "|") {
		i++
	}
	var out []string
	for row := 0; i < len(lines) && strings.HasPrefix(lines[i], "|"); i, row = i+1, row+1 {
		if row < 2 {
			continue
		}
		out = append(out, strings.TrimSpace(strings.Split(lines[i], "|")[1]))
	}
	return out
}

// TestHoldReasonsCoverDesign checks that each hold reason of design-flow maps
// to one HoldReason and each HoldReason to a reason of the design, and that a
// task's reasons are the three its doc comment names.
func TestHoldReasonsCoverDesign(t *testing.T) {
	doc, err := os.ReadFile("../../docs/design/modules/design-flow.md")
	if err != nil {
		t.Fatal(err)
	}
	text := string(doc)
	unit := tableAfter(t, strings.Split(text, "\n"), "单元上的原因只有下列这些")

	const taskMarker = "任务上的搁置，原因只有"
	start := strings.Index(text, taskMarker)
	if start < 0 {
		t.Fatalf("design-flow has no sentence %q", taskMarker)
	}
	sentence, _, _ := strings.Cut(text[start+len(taskMarker):], "。")
	task := strings.Split(strings.ReplaceAll(sentence, "和", "、"), "、")

	if len(unit) != 7 || len(task) != 3 {
		t.Fatalf("read %d unit reasons %q and %d task reasons %q, want 7 and 3", len(unit), unit, len(task), task)
	}
	mapped := map[flow.HoldReason]bool{}
	for _, reason := range append(slices.Clone(unit), task...) {
		r, ok := designHoldReasons[reason]
		if !ok {
			t.Errorf("design reason %q maps to no HoldReason", reason)
			continue
		}
		mapped[r] = true
	}
	for reason := range designHoldReasons {
		if !slices.Contains(unit, reason) && !slices.Contains(task, reason) {
			t.Errorf("mapped reason %q is not a reason of the design", reason)
		}
	}
	for _, s := range constantTexts(t)["HoldReason"] {
		if !mapped[flow.HoldReason(s)] {
			t.Errorf("HoldReason %q is no reason of the design", s)
		}
	}
	var taskReasons []flow.HoldReason
	for _, reason := range task {
		taskReasons = append(taskReasons, designHoldReasons[reason])
	}
	want := []flow.HoldReason{flow.HoldUserPause, flow.HoldIterationLimit, flow.HoldAwaitingPending}
	if !slices.Equal(taskReasons, want) {
		t.Errorf("task reasons: got %q, want %q", taskReasons, want)
	}
}

const (
	project = ids.ProjectID("0b9e8f2a-3c4d-4e5f-8a6b-7c8d9e0f1a2b")
	unitA   = ids.ItemID("1c2d3e4f-5a6b-4c7d-8e9f-0a1b2c3d4e5f")
	unitB   = ids.ItemID("2d3e4f5a-6b7c-4d8e-9f0a-1b2c3d4e5f6a")
)

// TestDependencyRefWriting checks the two writings of a DependencyRef, IsZero,
// and each refusal of Validate.
func TestDependencyRefWriting(t *testing.T) {
	dep := flow.DependencyRef{
		Kind: flow.DependencyKindDependency, Project: project,
		Waiting: unitA, Counterpart: unitB, Until: "approved", Blocks: "start",
	}
	wait := flow.DependencyRef{Kind: flow.DependencyKindWait, Project: project, Waiting: unitA, Counterpart: unitB}

	if got, want := dep.String(), "dependency:"+string(unitA)+":"+string(unitB)+":approved:start"; got != want {
		t.Errorf("dependency: got %q, want %q", got, want)
	}
	if got, want := wait.String(), "wait:"+string(unitA)+":"+string(unitB); got != want {
		t.Errorf("wait: got %q, want %q", got, want)
	}
	for _, r := range []flow.DependencyRef{dep, wait} {
		if err := r.Validate(); err != nil {
			t.Errorf("Validate %s: %v", r, err)
		}
		if r.IsZero() {
			t.Errorf("%s is zero", r)
		}
	}
	if !(flow.DependencyRef{}).IsZero() {
		t.Error("the zero DependencyRef is not zero")
	}

	refusals := []struct {
		name  string
		edit  func(*flow.DependencyRef)
		field string
	}{
		{"unknown kind", func(r *flow.DependencyRef) { r.Kind = "constraint" }, "kind"},
		{"no kind", func(r *flow.DependencyRef) { r.Kind = "" }, "kind"},
		{"bad project", func(r *flow.DependencyRef) { r.Project = "p1" }, "project"},
		{"bad waiting", func(r *flow.DependencyRef) { r.Waiting = "a:b" }, "waiting"},
		{"bad counterpart", func(r *flow.DependencyRef) { r.Counterpart = "" }, "counterpart"},
		{"waits for itself", func(r *flow.DependencyRef) { r.Counterpart = r.Waiting }, "counterpart"},
		{"dependency without until", func(r *flow.DependencyRef) { r.Until = "" }, "until"},
		{"unknown until", func(r *flow.DependencyRef) { r.Until = "reviewed" }, "until"},
		{"dependency without blocks", func(r *flow.DependencyRef) { r.Blocks = "" }, "blocks"},
		{"unknown blocks", func(r *flow.DependencyRef) { r.Blocks = "land" }, "blocks"},
		{"wait with until", func(r *flow.DependencyRef) { *r = wait; r.Until = "landed" }, "until"},
		{"wait with blocks", func(r *flow.DependencyRef) { *r = wait; r.Blocks = "start" }, "blocks"},
	}
	for _, c := range refusals {
		t.Run(c.name, func(t *testing.T) {
			r := dep
			c.edit(&r)
			err := r.Validate()
			if !errors.Is(err, flow.ErrInvalidRequest) {
				t.Fatalf("got %v, want ErrInvalidRequest", err)
			}
			if !strings.Contains(err.Error(), c.field) {
				t.Errorf("error %q does not name %s", err, c.field)
			}
		})
	}
}

// TestStallKindTexts checks that the stall kinds are exactly the design's and
// that every text fits reconcile's marker stall-<kind>:<object>.
func TestStallKindTexts(t *testing.T) {
	want := []string{
		"dispatch-stop", "run-silent", "run-not-stopping", "assistant-invalid", "deferred-input",
		"retry-limit", "no-valid-result", "impossible", "train-refused", "plan-copy-mismatch",
		"sandbox-rebuild-failed",
	}
	got := constantTexts(t)["StallKind"]
	if !slices.Equal(got, want) {
		t.Errorf("stall kinds: got %q, want %q", got, want)
	}
	for _, s := range got {
		if !kebabCase.MatchString(s) {
			t.Errorf("%q is not lowercase letters, digits and hyphens", s)
		}
		k, err := flow.ParseStallKind(s)
		if err != nil || k.String() != s {
			t.Errorf("parse %q: %q, %v", s, k, err)
		}
	}
}

// TestGrantAndInstructionIDs checks that grant and instruction identifiers
// accept canonical UUID text only.
func TestGrantAndInstructionIDs(t *testing.T) {
	const id = "3e4f5a6b-7c8d-4e9f-8a1b-2c3d4e5f6a7b"
	if g, err := flow.ParseGrantID(id); err != nil || string(g) != id {
		t.Errorf("ParseGrantID: %q, %v", g, err)
	}
	if i, err := flow.ParseInstructionID(id); err != nil || string(i) != id {
		t.Errorf("ParseInstructionID: %q, %v", i, err)
	}
	for _, bad := range []string{"", strings.ToUpper(id), id + "0"} {
		if _, err := flow.ParseGrantID(bad); !errors.Is(err, flow.ErrInvalidRequest) || !errors.Is(err, ids.ErrInvalid) {
			t.Errorf("ParseGrantID %q: got %v", bad, err)
		}
		if _, err := flow.ParseInstructionID(bad); !errors.Is(err, flow.ErrInvalidRequest) || !errors.Is(err, ids.ErrInvalid) {
			t.Errorf("ParseInstructionID %q: got %v", bad, err)
		}
	}
}
