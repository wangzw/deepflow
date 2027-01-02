package unitwork_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/unitwork"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	project ids.ProjectID = "0190a0b2-0000-7000-8000-000000000a01"
	foreign ids.ProjectID = "0190a0b2-0000-7000-8000-000000000a02"
	task    ids.ItemID    = "0190a0b2-0000-7000-8000-000000000b01"
	unitA   ids.ItemID    = "0190a0b2-0000-7000-8000-000000000c01"
	unitB   ids.ItemID    = "0190a0b2-0000-7000-8000-000000000c02"
	unitC   ids.ItemID    = "0190a0b2-0000-7000-8000-000000000c03"
	unitD   ids.ItemID    = "0190a0b2-0000-7000-8000-000000000c04"
	unitX   ids.ItemID    = "0190a0b2-0000-7000-8000-000000000c05"
)

var now = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

func at(d time.Duration) *time.Time { t := now.Add(d); return &t }

func places(n int) coretest.Option {
	return coretest.WithProjectView(func(p *core.ProjectView) { p.Policy.Engineers = n })
}

func startable(since time.Duration) coretest.UnitEdit {
	return func(u *core.UnitView) { u.Ledger.StartableAt = at(since) }
}

// waiting adds a unit in 待开工 whose start conditions hold.
func waiting(id ids.ItemID, edits ...coretest.UnitEdit) coretest.Option {
	return coretest.WithUnit(id, flow.UnitAwaitingStart, append([]coretest.UnitEdit{coretest.OfTask(task), startable(-time.Hour)}, edits...)...)
}

func snap(opts ...coretest.Option) *core.Snapshot {
	return coretest.NewSnapshot(project, now, append([]coretest.Option{
		coretest.WithTask(task, flow.TaskAwaitingUnits), places(8),
	}, opts...)...)
}

func unitRef(id ids.ItemID) core.ObjectRef {
	return core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)}
}

func crossProjectDependency(arranged *time.Time) coretest.UnitEdit {
	return func(u *core.UnitView) {
		u.Ledger.Dependencies = append(u.Ledger.Dependencies, port.DependencyValue{
			Dependency: port.Dependency{
				Kind: port.ConstraintKindDependency, Waiting: u.Ledger.ID, Counterpart: unitX,
				Until: port.UntilApproved, Blocks: port.BlocksStart,
			},
			Value: port.ConstraintValueMet, CounterpartKind: port.ItemKindUnit, CounterpartProject: foreign,
			ArrangedAt: arranged,
		})
	}
}

func userPause(released bool) func(*core.TaskView) {
	return func(t *core.TaskView) {
		h := port.Hold{ID: "pause", Reason: string(flow.HoldUserPause)}
		if released {
			h.ReleasedAt = at(-time.Minute)
		}
		t.Ledger.Holds = append(t.Ledger.Holds, h)
	}
}

func equal(t *testing.T, got, want []ids.ItemID) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestStartConditions(t *testing.T) {
	stop := coretest.WithProjectView(func(p *core.ProjectView) {
		p.DispatchStops = []core.DispatchStop{{Reason: flow.DispatchStopLoginExpired, Since: now}}
	})
	paused := coretest.WithProjectView(func(p *core.ProjectView) { p.PausedSince = at(-time.Hour) })
	busy := coretest.WithUnit(unitB, flow.UnitImplementing, coretest.OfTask(task), coretest.Advancing(core.ActionStartEngineer))
	tests := []struct {
		name string
		opts []coretest.Option
		want []ids.ItemID
	}{
		{"all conditions hold", []coretest.Option{waiting(unitA)}, []ids.ItemID{unitA}},
		{"not startable", []coretest.Option{waiting(unitA, func(u *core.UnitView) { u.Ledger.StartableAt = nil })}, nil},
		{"cross-project dependency not arranged", []coretest.Option{waiting(unitA, crossProjectDependency(nil))}, nil},
		{"cross-project dependency arranged", []coretest.Option{waiting(unitA, crossProjectDependency(at(-time.Minute)))}, []ids.ItemID{unitA}},
		{"task paused by the user", []coretest.Option{coretest.WithTask(task, flow.TaskAwaitingUnits, userPause(false)), waiting(unitA)}, nil},
		{"released user pause", []coretest.Option{coretest.WithTask(task, flow.TaskAwaitingUnits, userPause(true)), waiting(unitA)}, []ids.ItemID{unitA}},
		{"project paused", []coretest.Option{paused, waiting(unitA)}, nil},
		{"dispatch stopped", []coretest.Option{stop, waiting(unitA)}, nil},
		{"no free place", []coretest.Option{places(1), busy, waiting(unitA)}, nil},
		{"already implementing", []coretest.Option{coretest.WithUnit(unitA, flow.UnitImplementing, coretest.OfTask(task), startable(-time.Hour))}, nil},
		{"unit of another project", []coretest.Option{waiting(unitA, coretest.OfProject(foreign))}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			equal(t, unitwork.StartOrder(snap(tt.opts...)), tt.want)
		})
	}
}

func TestStartOrder(t *testing.T) {
	s := snap(
		waiting(unitA, startable(-time.Hour)),
		waiting(unitB, startable(-2*time.Hour)),
		waiting(unitC, startable(-3*time.Hour), crossProjectDependency(at(-30*time.Minute))),
		waiting(unitD, startable(-time.Minute), coretest.WithPriority(port.PriorityHigh)),
		waiting(unitX, startable(-time.Hour)),
	)
	// unitD has priority; unitC is startable first but its dependency was
	// arranged last, so it goes last; unitA and unitX are startable together
	// and go by identifier.
	equal(t, unitwork.StartOrder(s), []ids.ItemID{unitD, unitB, unitA, unitX, unitC})
}

func TestRunningEngineers(t *testing.T) {
	engineer := func(object ids.ItemID) []coretest.Option {
		return []coretest.Option{
			coretest.WithSession("engineer", port.SessionKindEngineer, unitRef(object)),
			coretest.WithSessionRun("engineer", "run-1"),
		}
	}
	reviewer := []coretest.Option{
		coretest.WithSession("reviewer", port.SessionKindReviewer, unitRef(unitB)),
		coretest.WithSessionRun("reviewer", "run-2"),
	}
	stalled := coretest.WithTask("0190a0b2-0000-7000-8000-000000000b02", flow.TaskAwaitingUnits, userPause(false))
	tests := []struct {
		name string
		opts []coretest.Option
		want []ids.ItemID
	}{
		{"nothing running", nil, []ids.ItemID{unitA}},
		{"an engineer being started", []coretest.Option{
			coretest.WithUnit(unitB, flow.UnitImplementing, coretest.OfTask(task), coretest.Advancing(core.ActionStartEngineer)),
		}, nil},
		{"a worktree being prepared before the start", []coretest.Option{
			waiting(unitB, coretest.Advancing(core.ActionPrepareWorktree)),
		}, nil},
		{"a worktree being prepared after the start", []coretest.Option{
			coretest.WithUnit(unitB, flow.UnitImplementing, coretest.OfTask(task), coretest.Advancing(core.ActionPrepareWorktree)),
		}, []ids.ItemID{unitA}},
		{"a worktree being prepared whose conditions broke", []coretest.Option{
			stalled,
			waiting(unitB, coretest.OfTask("0190a0b2-0000-7000-8000-000000000b02"), coretest.Advancing(core.ActionPrepareWorktree)),
		}, []ids.ItemID{unitA}},
		{"an engineer run", append([]coretest.Option{
			coretest.WithUnit(unitB, flow.UnitImplementing, coretest.OfTask(task), coretest.WithRun(flow.RunRunning)),
		}, engineer(unitB)...), nil},
		{"an engineer run that ended", []coretest.Option{
			coretest.WithUnit(unitB, flow.UnitImplementing, coretest.OfTask(task)),
			coretest.WithSession("engineer", port.SessionKindEngineer, unitRef(unitB)),
			coretest.WithSessionRun("engineer", "run-1", func(r *core.RunView) { r.Ended = true }),
		}, []ids.ItemID{unitA}},
		{"a review run", append([]coretest.Option{
			coretest.WithUnit(unitB, flow.UnitInReview, coretest.OfTask(task), coretest.WithRun(flow.RunRunning)),
		}, reviewer...), []ids.ItemID{unitA}},
		{"a review being started", []coretest.Option{
			coretest.WithUnit(unitB, flow.UnitInReview, coretest.OfTask(task), coretest.Advancing(core.ActionStartReview)),
		}, []ids.ItemID{unitA}},
		{"an engineer of another project", []coretest.Option{
			coretest.WithUnit(unitB, flow.UnitImplementing, coretest.OfTask(task), coretest.OfProject(foreign), coretest.Advancing(core.ActionStartEngineer)),
		}, []ids.ItemID{unitA}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := snap(append([]coretest.Option{places(1), waiting(unitA)}, tt.opts...)...)
			equal(t, filter(unitwork.StartOrder(s), unitA), tt.want)
		})
	}
}

// filter keeps only unit of the identifiers in order.
func filter(order []ids.ItemID, keep ...ids.ItemID) []ids.ItemID {
	var out []ids.ItemID
	for _, id := range order {
		if slices.Contains(keep, id) {
			out = append(out, id)
		}
	}
	return out
}

func TestPriorityIgnoresQuota(t *testing.T) {
	busy := coretest.WithUnit(unitX, flow.UnitImplementing, coretest.OfTask(task), coretest.Advancing(core.ActionStartEngineer))
	s := snap(places(1), busy,
		waiting(unitA, coretest.WithPriority(port.PriorityHigh)),
		waiting(unitB),
	)
	equal(t, unitwork.StartOrder(s), []ids.ItemID{unitA})

	// A priority unit takes the last place too, so a regular unit after it
	// does not start.
	s = snap(places(1),
		waiting(unitA),
		waiting(unitB, coretest.WithPriority(port.PriorityHigh)),
	)
	equal(t, unitwork.StartOrder(s), []ids.ItemID{unitB})
}

func TestLastPlaceGoesFirst(t *testing.T) {
	t.Run("one place, two units", func(t *testing.T) {
		s := snap(places(1), waiting(unitA, startable(-time.Hour)), waiting(unitB, startable(-2*time.Hour)))
		equal(t, unitwork.StartOrder(s), []ids.ItemID{unitB})
	})
	t.Run("two places, one running", func(t *testing.T) {
		busy := coretest.WithUnit(unitX, flow.UnitImplementing, coretest.OfTask(task), coretest.Advancing(core.ActionStartEngineer))
		s := snap(places(2), busy, waiting(unitA, startable(-time.Hour)), waiting(unitB, startable(-2*time.Hour)))
		equal(t, unitwork.StartOrder(s), []ids.ItemID{unitB})
	})
	t.Run("a preparing unit keeps its place", func(t *testing.T) {
		s := snap(places(1),
			waiting(unitA, startable(-time.Hour), coretest.Advancing(core.ActionPrepareWorktree)),
			waiting(unitB, startable(-2*time.Hour)),
		)
		equal(t, unitwork.StartOrder(s), []ids.ItemID{unitA})
	})
	t.Run("a worktree ready in this step keeps the place it took", func(t *testing.T) {
		ready := core.WorktreeRecord{Needed: true, ChangesCode: true, Ready: true, PreparedAt: at(0)}
		s := snap(places(1),
			waiting(unitA, startable(-time.Hour), coretest.WithWorktree(ready)),
			waiting(unitB, startable(-2*time.Hour)),
		)
		equal(t, unitwork.StartOrder(s), []ids.ItemID{unitA})
	})
	t.Run("a worktree ready earlier takes a place like any unit", func(t *testing.T) {
		ready := core.WorktreeRecord{Needed: true, ChangesCode: true, Ready: true, PreparedAt: at(-time.Minute)}
		s := snap(places(1),
			waiting(unitA, startable(-time.Hour), coretest.WithWorktree(ready)),
			waiting(unitB, startable(-2*time.Hour)),
		)
		equal(t, unitwork.StartOrder(s), []ids.ItemID{unitB})
	})
}

func TestAwaitingAnswers(t *testing.T) {
	const engineerRun ids.RunID = "run-e"
	pending := func(p port.PendingValue) coretest.UnitEdit {
		return func(u *core.UnitView) { u.Ledger.Pendings = append(u.Ledger.Pendings, p) }
	}
	delivery := func(d ...core.Delivery) coretest.UnitEdit {
		return func(u *core.UnitView) { u.Flow.Deliveries = append(u.Flow.Deliveries, d...) }
	}
	forEngineer := func(k flow.EngineerItemKind) coretest.UnitEdit {
		return func(u *core.UnitView) {
			u.Flow.ForEngineer = append(u.Flow.ForEngineer, core.EngineerItem{Kind: k, Since: now})
		}
	}
	session := []coretest.Option{
		coretest.WithSession("engineer", port.SessionKindEngineer, unitRef(unitA)),
		coretest.WithSession("reviewer", port.SessionKindReviewer, unitRef(unitA)),
		coretest.WithSessionRun("engineer", engineerRun),
	}
	question := core.Delivery{Kind: core.DeliveryQuestion, Ref: "q1", Session: "engineer", Delivered: true}
	answer := core.Delivery{Kind: core.DeliveryAnswer, Ref: "q1", Session: "engineer"}
	tests := []struct {
		name string
		edit coretest.UnitEdit
		want bool
	}{
		{"nothing asked", delivery(), false},
		{"a question without an answer", delivery(question), true},
		{"an answer not delivered", delivery(question, answer), true},
		{"an answer delivered", delivery(question, core.Delivery{Kind: core.DeliveryAnswer, Ref: "q1", Session: "engineer", Delivered: true}), false},
		{"a question of a judging session", delivery(core.Delivery{Kind: core.DeliveryQuestion, Ref: "q2", Session: "reviewer", Delivered: true}), false},
		{"words are not questions", delivery(core.Delivery{Kind: core.DeliveryWords, Ref: "w1", Session: "engineer", Delivered: true}), false},
		{"a pending item of the engineer", pending(port.PendingValue{ID: "p1", Raiser: engineerRun}), true},
		{"a pending item of the engine", pending(port.PendingValue{ID: "p1"}), false},
		{"a withdrawn pending item", pending(port.PendingValue{ID: "p1", Raiser: engineerRun, Withdrawn: true}), false},
		{"an answered pending item not handed over", func(u *core.UnitView) {
			pending(port.PendingValue{ID: "p1", Raiser: engineerRun, Answered: true})(u)
			forEngineer(flow.EngineerItemAnswers)(u)
		}, true},
		{"an answered pending item handed over", pending(port.PendingValue{ID: "p1", Raiser: engineerRun, Answered: true}), false},
		{"another thing for the engineer", forEngineer(flow.EngineerItemWorkUnfinished), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := append([]coretest.Option{coretest.WithUnit(unitA, flow.UnitImplementing, coretest.OfTask(task), tt.edit)}, session...)
			if got := unitwork.AwaitingAnswers(snap(opts...), unitA); got != tt.want {
				t.Errorf("AwaitingAnswers = %v, want %v", got, tt.want)
			}
		})
	}
	t.Run("unknown unit", func(t *testing.T) {
		if unitwork.AwaitingAnswers(snap(), unitA) {
			t.Error("AwaitingAnswers of a unit the snapshot lacks is true")
		}
	})
}

// allowedImports are the packages the package's non-test code may import: the
// standard packages the core allows, which do no I/O, and the core's own
// contracts.
var allowedImports = []string{
	"cmp", "encoding/json", "errors", "maps", "slices", "sort", "strconv", "strings", "time",
	"github.com/wangzw/deepflow/internal/agent/results/kinds",
	"github.com/wangzw/deepflow/internal/base/ids",
	"github.com/wangzw/deepflow/internal/flow",
	"github.com/wangzw/deepflow/internal/flow/core",
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch",
	"github.com/wangzw/deepflow/internal/flow/decide/loops",
	"github.com/wangzw/deepflow/internal/flow/port",
}

var impureCalls = map[string][]string{
	"time": {"LoadLocation", "Now", "Since", "Until", "Sleep", "After", "AfterFunc", "Tick", "NewTicker", "NewTimer"},
}

// breaches returns what in f breaks the package's purity.
func breaches(fset *token.FileSet, f *ast.File) []string {
	var found []string
	report := func(n ast.Node, what string) { found = append(found, fset.Position(n.Pos()).String()+": "+what) }
	byName := map[string]string{}
	for _, imp := range f.Imports {
		path, _ := strconv.Unquote(imp.Path.Value)
		if !slices.Contains(allowedImports, path) {
			report(imp, "imports "+path)
		}
		byName[path[strings.LastIndex(path, "/")+1:]] = path
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.GoStmt:
			report(n, "starts a goroutine")
		case *ast.SelectorExpr:
			if id, ok := n.X.(*ast.Ident); ok && slices.Contains(impureCalls[byName[id.Name]], n.Sel.Name) {
				report(n, "calls "+id.Name+"."+n.Sel.Name)
			}
		}
		return true
	})
	return found
}

func TestPackagePure(t *testing.T) {
	fset := token.NewFileSet()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read the package directory: %v", err)
	}
	checked := 0
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, perr := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if perr != nil {
			t.Fatalf("parse %s: %v", name, perr)
		}
		checked++
		for _, v := range breaches(fset, f) {
			t.Error(v)
		}
	}
	if checked == 0 {
		t.Fatal("no non-test file found")
	}

	const src = `package unitwork

import (
	"os"
	"time"
)

func run() { go run(); _ = os.Args; _ = time.Now() }
`
	f, err := parser.ParseFile(fset, "breach.go", src, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	got := strings.Join(breaches(fset, f), "\n")
	for _, want := range []string{"imports os", "starts a goroutine", "calls time.Now"} {
		if !strings.Contains(got, want) {
			t.Errorf("%q not reported; reported:\n%s", want, got)
		}
	}
}
