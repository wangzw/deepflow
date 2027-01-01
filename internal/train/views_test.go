package train

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode"
)

type declaredConst struct {
	name, value string
}

func declaredConsts(t *testing.T, typeName string) []declaredConst {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var consts []declaredConst
	fset := token.NewFileSet()
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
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
				if typ, ok := vs.Type.(*ast.Ident); !ok || typ.Name != typeName {
					continue
				}
				for i, v := range vs.Values {
					lit, ok := v.(*ast.BasicLit)
					if !ok || lit.Kind != token.STRING {
						t.Fatalf("%s: %s is not a string literal", file, vs.Names[i].Name)
					}
					value, err := strconv.Unquote(lit.Value)
					if err != nil {
						t.Fatal(err)
					}
					consts = append(consts, declaredConst{vs.Names[i].Name, value})
				}
			}
		}
	}
	return consts
}

func kebab(name string) string {
	var b strings.Builder
	for i, r := range name {
		if unicode.IsUpper(r) {
			if i > 0 {
				b.WriteByte('-')
			}
			r = unicode.ToLower(r)
		}
		b.WriteRune(r)
	}
	return b.String()
}

// TestWaitOnNames checks that the declared WaitOn values are the thirteen
// listed, each the kebab-case of its name without the prefix and each once.
func TestWaitOnNames(t *testing.T) {
	want := []string{
		"unit-ahead", "dependency", "held-in-base", "own-unit", "segment", "action",
		"build", "check", "check-capacity", "target-broken", "target-missing", "paused",
		"project-sandbox",
	}
	var got []string
	for _, c := range declaredConsts(t, "WaitOn") {
		if name, ok := strings.CutPrefix(c.name, "WaitOn"); !ok || kebab(name) != c.value {
			t.Errorf("%s = %q, want the kebab-case of its name without WaitOn", c.name, c.value)
		}
		got = append(got, c.value)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("WaitOn values = %q, want %q", got, want)
	}
}

// TestActionKindsClassified checks that ActionKinds lists every declared
// action kind and that each kind has its stage and needs, unknown kinds
// counting as other without platform or sandbox.
func TestActionKindsClassified(t *testing.T) {
	type class struct {
		kind              ActionKind
		stage             ActionStage
		platform, sandbox bool
	}
	want := []class{
		{ActionFetch, StageBuild, true, true},
		{ActionReplay, StageBuild, false, true},
		{ActionBasicCheck, StageBuild, false, true},
		{ActionPush, StageBuild, true, true},
		{ActionRestore, StageBuild, false, true},
		{ActionResumeSandbox, StageBuild, false, true},
		{ActionCheckCredentials, StageBuild, false, false},
		{ActionStartCheck, StageOther, true, false},
		{ActionReadConclusion, StageOther, true, false},
		{ActionRetryCheck, StageOther, true, false},
		{ActionCancelCheck, StageOther, true, false},
		{ActionCloseCheckRequest, StageOther, true, false},
		{ActionReadTip, StageOther, true, false},
		{ActionReadTipConclusion, StageOther, true, false},
		{ActionCheckContains, StageOther, true, false},
		{ActionReadCapacity, StageOther, true, false},
		{ActionFastForward, StageLand, true, false},
		{ActionDeleteBranch, StageOther, true, false},
		{ActionHoldRef, StageOther, false, true},
		{ActionDropRefs, StageOther, false, true},
		{ActionSweepRefs, StageOther, false, true},
		{ActionCheckLanded, StageOther, true, false},
		{ActionRetryTipCheck, StageOther, true, false},
	}
	if got := []string{string(StageBuild), string(StageLand), string(StageOther)}; !slices.Equal(got, []string{"build", "land", "other"}) {
		t.Fatalf("stages = %q", got)
	}

	kinds := ActionKinds()
	var declared []ActionKind
	for _, c := range declaredConsts(t, "ActionKind") {
		declared = append(declared, ActionKind(c.value))
	}
	if !slices.Equal(kinds, declared) {
		t.Fatalf("ActionKinds() = %q, want the declared kinds %q", kinds, declared)
	}
	if len(want) != len(kinds) {
		t.Fatalf("%d kinds classified here, ActionKinds has %d", len(want), len(kinds))
	}
	for _, w := range want {
		if got := (class{w.kind, w.kind.Stage(), w.kind.UsesPlatform(), w.kind.UsesSandbox()}); got != w {
			t.Errorf("%s: got %+v, want %+v", w.kind, got, w)
		}
	}
	for _, k := range kinds {
		switch k.Stage() {
		case StageBuild, StageLand, StageOther:
		default:
			t.Errorf("%s: stage %q is not declared", k, k.Stage())
		}
	}

	unknown := ActionKind("no-such-kind")
	if unknown.Stage() != StageOther || unknown.UsesPlatform() || unknown.UsesSandbox() {
		t.Errorf("unknown kind: %q, %v, %v; want other, false, false",
			unknown.Stage(), unknown.UsesPlatform(), unknown.UsesSandbox())
	}

	kinds[0] = unknown
	if ActionKinds()[0] == unknown {
		t.Error("ActionKinds returned a slice it keeps")
	}
}

func TestBlockedClassNames(t *testing.T) {
	got := []BlockedClass{
		BlockedPlatformToken, BlockedPlatformRateLimit, BlockedPlatformUnreadable,
		BlockedSandboxBackend, BlockedSandboxCapacity, BlockedProjectSandbox,
		BlockedCredential, BlockedOther,
	}
	want := []string{
		"platform-token", "platform-rate-limit", "platform-unreadable",
		"sandbox-backend", "sandbox-capacity", "project-sandbox",
		"credential", "other",
	}
	if len(got) != len(want) {
		t.Fatalf("%d classes, want %d", len(got), len(want))
	}
	for i := range want {
		if string(got[i]) != want[i] {
			t.Errorf("class %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestViewEnumsMatchDesign(t *testing.T) {
	check := func(name string, got []string, want ...string) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: %d values, want %d", name, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("%s[%d] = %q, want %q", name, i, got[i], want[i])
			}
		}
	}
	check("WaitingKind", []string{
		string(WaitingHead), string(WaitingTrainFull), string(WaitingFailedSegment),
		string(WaitingTargetBroken), string(WaitingTargetMissing), string(WaitingHeld),
		string(WaitingPaused), string(WaitingDependency), string(WaitingAnswer),
		string(WaitingBaseLanding), string(WaitingProjectSandbox),
	}, "head", "train-full", "failed-segment", "target-broken", "target-missing",
		"held", "paused", "dependency", "answer", "base-landing", "project-sandbox")
	check("BlockerPlace", []string{
		string(BlockerQueueHead), string(BlockerBuildSlot), string(BlockerOnTrain),
	}, "queue-head", "build-slot", "on-train")
	check("UnavailableReason", []string{
		string(UnavailableBroken), string(UnavailableFull),
		string(UnavailablePaused), string(UnavailableMissing),
	}, "broken", "full", "paused", "missing")
	check("ActionKind", []string{
		string(ActionFetch), string(ActionReplay), string(ActionBasicCheck), string(ActionPush),
		string(ActionRestore), string(ActionResumeSandbox), string(ActionCheckCredentials),
		string(ActionStartCheck), string(ActionReadConclusion), string(ActionRetryCheck),
		string(ActionCancelCheck), string(ActionCloseCheckRequest), string(ActionReadTip),
		string(ActionReadTipConclusion), string(ActionCheckContains), string(ActionReadCapacity),
		string(ActionFastForward), string(ActionDeleteBranch), string(ActionHoldRef),
		string(ActionDropRefs), string(ActionSweepRefs), string(ActionCheckLanded),
		string(ActionRetryTipCheck),
	}, "fetch", "replay", "basic-check", "push", "restore", "resume-sandbox",
		"check-credentials", "start-check", "read-conclusion", "retry-check",
		"cancel-check", "close-check-request", "read-tip", "read-tip-conclusion",
		"check-contains", "read-capacity", "fast-forward", "delete-branch",
		"hold-ref", "drop-refs", "sweep-refs", "check-landed", "retry-tip-check")
}
