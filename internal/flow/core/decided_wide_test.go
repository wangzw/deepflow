package core_test

import (
	"reflect"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
)

const (
	wideIdle     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000f1")
	wideReady    = ids.ItemID("0190a0b2-0000-7000-8000-0000000000f2")
	widePlan     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000f3")
	wideDone     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000f4")
	wideFar      = ids.ItemID("0190a0b2-0000-7000-8000-0000000000f5")
	wideTask     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000f6")
	wideTaskDone = ids.ItemID("0190a0b2-0000-7000-8000-0000000000f7")
	wideRun      = ids.ItemID("0190a0b2-0000-7000-8000-0000000000f8")
	widePrep     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000f9")
	wideStart    = ids.ItemID("0190a0b2-0000-7000-8000-0000000000fa")
	wideCheck    = ids.ItemID("0190a0b2-0000-7000-8000-0000000000fb")
	wideUrgent   = ids.ItemID("0190a0b2-0000-7000-8000-0000000000fc")
	wideChain    = ids.ItemID("0190a0b2-0000-7000-8000-0000000000fd")
	wideRoot     = ids.ItemID("0190a0b2-0000-7000-8000-0000000000fe")
	wideR        = ids.ReportID("0190a0b2-0000-7000-8000-0000000000ff")
)

// wideOpen are the open units and tasks of wideBase; wideRegistered its
// units with the ledger status registered.
var (
	wideOpen       = []ids.ItemID{wideIdle, wideReady, widePlan, wideTask}
	wideRegistered = []ids.ItemID{wideReady, widePlan}
)

// wideBase is a project with a started unit, two registered units, an ended
// unit, a registered unit of another project, an open and an ended task and
// a report, plus extra.
func wideBase(extra ...coretest.Option) *core.Snapshot {
	return coretest.NewSnapshot(testProject, stateNow, append([]coretest.Option{
		coretest.WithUnit(wideIdle, flow.UnitImplementing),
		coretest.WithUnit(wideReady, flow.UnitAwaitingStart),
		coretest.WithUnit(widePlan, flow.UnitAwaitingPlan),
		coretest.WithUnit(wideDone, flow.UnitEnded),
		coretest.WithUnit(wideFar, flow.UnitAwaitingStart, coretest.OfProject(decFarP)),
		coretest.WithTask(wideTask, flow.TaskDecomposing),
		coretest.WithTask(wideTaskDone, flow.TaskEnded),
		coretest.WithReport(wideR, flow.ReportTriaging),
	}, extra...)...)
}

// wideCase is one input over a state; want are the items re-decided, and
// whole says the whole project is.
type wideCase struct {
	name    string
	s       *core.Snapshot
	in      core.Input
	objects []core.ObjectRef
	reg     core.Registered
	want    []ids.ItemID
	whole   bool
}

func (c wideCase) decide() core.Decided {
	return core.DecidedSet(c.s, c.in, c.objects, c.reg, core.RelationsOf(c.s))
}

func runCases(t *testing.T, cases []wideCase) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := c.decide()
			checkItems(t, d, c.want...)
			var reports []ids.ReportID
			if c.whole {
				reports = []ids.ReportID{wideR}
			}
			if d.Whole != c.whole || d.Dispatcher != c.whole || !slices.Equal(d.Reports, reports) {
				t.Errorf("Whole = %v, Dispatcher = %v, Reports = %v; want %v, %v, %v", d.Whole, d.Dispatcher, d.Reports, c.whole, c.whole, reports)
			}
		})
	}
}

func wideInput(kind core.InputKind) core.Input {
	return core.Input{Kind: kind, Project: testProject, At: stateNow}
}

func plus(items []ids.ItemID, more ...ids.ItemID) []ids.ItemID {
	return slices.Concat(items, more)
}

func slotFreedCases() []wideCase {
	ended := func(name string, run flow.RunState, want ...ids.ItemID) wideCase {
		return wideCase{
			name: name, s: wideBase(coretest.WithUnit(wideRun, flow.UnitImplementing, coretest.WithRun(run))),
			in: wideInput(core.InputRunOutcome), objects: []core.ObjectRef{unitRef(wideRun)}, want: want,
		}
	}
	return []wideCase{
		ended("running", flow.RunRunning, plus(wideRegistered, wideRun)...),
		ended("stop requested", flow.RunStopRequested, plus(wideRegistered, wideRun)...),
		ended("no run", flow.RunNone, wideRun),
	}
}

// TestDecidedQuotaSlotFreed checks class 5 when an engineer run ends and
// registration writes nothing: every registered unit of the project is
// re-decided, since one of them may now start.
func TestDecidedQuotaSlotFreed(t *testing.T) {
	runCases(t, slotFreedCases())
}

func quotaRaisedCase() wideCase {
	return wideCase{
		name: "policy", s: wideBase(), in: wideInput(core.InputControlSetPolicy),
		reg: core.Registered{Flow: []core.FlowWrite{core.PolicyWrite{}}}, want: wideOpen, whole: true,
	}
}

// TestDecidedQuotaRaised checks that a policy change re-decides every
// registered unit; it re-decides the whole project too (class 7).
func TestDecidedQuotaRaised(t *testing.T) {
	runCases(t, []wideCase{quotaRaisedCase()})
}

func urgentCases() []wideCase {
	chain := func(name string, reg core.Registered, want []ids.ItemID, whole bool, extra ...coretest.Option) wideCase {
		s := wideBase(append([]coretest.Option{
			coretest.WithUnit(wideUrgent, flow.UnitOnTrain, coretest.UrgentOn("main"), coretest.DependsOn(wideChain)),
			coretest.WithUnit(wideChain, flow.UnitImplementing, coretest.DependsOn(wideRoot)),
			coretest.WithUnit(wideRoot, flow.UnitImplementing),
			coretest.WithUrgent("main", wideUrgent),
		}, extra...)...)
		reg.Changed = []ids.ItemID{wideRoot}
		return wideCase{name: name, s: s, in: wideInput(core.InputLedgerEvent), reg: reg, want: want, whole: whole}
	}
	fault := core.FaultWrite{Branch: "main", Record: core.FaultRecord{Step: core.FaultInvestigating}}
	return []wideCase{
		chain("no fault", core.Registered{}, []ids.ItemID{wideRoot, wideChain}, false),
		chain("fault", core.Registered{}, []ids.ItemID{wideRoot, wideChain, wideUrgent}, false,
			coretest.WithFault("main", core.FaultInvestigating)),
		chain("fault of another branch", core.Registered{}, []ids.ItemID{wideRoot, wideChain}, false,
			coretest.WithFault("release", core.FaultAwaitingRepair)),
		chain("fault step none", core.Registered{}, []ids.ItemID{wideRoot, wideChain}, false,
			coretest.WithFault("main", core.FaultNone)),
		chain("plan starts a fault", core.Registered{Flow: []core.FlowWrite{fault}},
			plus(wideOpen, wideRoot, wideChain, wideUrgent), true),
	}
}

// TestDecidedUrgentChainDuringFault checks class 6: a change two links down
// an urgent unit's chain reaches the urgent unit only while its target
// branch is in fault, because class 3 follows one link.
func TestDecidedUrgentChainDuringFault(t *testing.T) {
	runCases(t, urgentCases())
}

func preparationCases() []wideCase {
	s := wideBase(
		coretest.WithUnit(widePrep, flow.UnitAwaitingStart, coretest.Advancing(core.ActionPrepareWorktree)),
		coretest.WithUnit(wideStart, flow.UnitAwaitingStart, coretest.Advancing(core.ActionStartEngineer)),
		coretest.WithUnit(wideCheck, flow.UnitInReview, coretest.Advancing(core.ActionCheckSubmission)),
	)
	registered := plus(wideRegistered, widePrep, wideStart)
	about := func(name string, object ids.ItemID, reg core.Registered, want ...ids.ItemID) wideCase {
		return wideCase{name: name, s: s, in: wideInput(core.InputActionResult), objects: []core.ObjectRef{unitRef(object)}, reg: reg, want: want}
	}
	recorded := core.ActionRef{Kind: core.ActionPrepareWorktree, Object: unitRef(wideReady)}
	return []wideCase{
		about("preparation ends", widePrep, core.Registered{}, registered...),
		about("start ends", wideStart, core.Registered{}, registered...),
		about("worktree of a preparing unit", wideIdle, core.Registered{Flow: []core.FlowWrite{core.WorktreeWrite{Unit: widePrep}}},
			plus(registered, wideIdle)...),
		about("preparation recorded", wideIdle, core.Registered{Actions: []core.ActionRef{recorded}}, plus(registered, wideIdle)...),
		about("other advancing action", wideCheck, core.Registered{}, wideCheck),
		about("preparing unit not touched", wideIdle, core.Registered{}, wideIdle),
	}
}

// TestDecidedWorktreePreparationCounts checks that a unit preparing a
// worktree for a start counts as a running engineer in class 5, like a unit
// starting one, and that a counting unit the input does not touch does not
// fire the class.
func TestDecidedWorktreePreparationCounts(t *testing.T) {
	runCases(t, preparationCases())
}

var wholeKinds = []core.InputKind{
	core.InputControlPauseProject, core.InputControlResumeProject, core.InputControlSetPolicy,
	core.InputTimerDispatchRetry, core.InputTrainTargetBroken, core.InputTrainTargetRecovered,
}

func wholeCases() []wideCase {
	var cases []wideCase
	for _, k := range wholeKinds {
		cases = append(cases, wideCase{name: string(k), s: wideBase(), in: wideInput(k), want: wideOpen, whole: true})
	}
	for _, w := range []core.FlowWrite{
		core.PauseWrite{},
		core.DispatchStopWrite{},
		core.PolicyWrite{},
		core.FaultWrite{Branch: "main"},
		core.RequirementWrite{},
		core.StallWrite{Object: core.ObjectRef{Kind: core.ObjectSession, ID: "session-1"}},
	} {
		cases = append(cases, wideCase{
			name: reflect.TypeOf(w).Name(), s: wideBase(), in: wideInput(core.InputActionResult),
			reg: core.Registered{Flow: []core.FlowWrite{w}}, want: wideOpen, whole: true,
		})
	}
	return append(cases,
		wideCase{
			name: "control result", s: wideBase(), in: wideInput(core.InputControlTellSession),
			reg: core.Registered{Flow: []core.FlowWrite{core.ControlResultWrite{}}},
		},
		wideCase{
			name: "ledger input", s: wideBase(), in: wideInput(core.InputLedgerEvent),
			reg: core.Registered{Changed: []ids.ItemID{wideIdle}}, want: []ids.ItemID{wideIdle},
		},
	)
}

// TestDecidedWholeProjectInputs checks class 7: the input kinds of
// WholeProjectInput, and the writes that change the project's own state,
// re-decide every open item, every report and the dispatcher queue; other
// inputs do not.
func TestDecidedWholeProjectInputs(t *testing.T) {
	for _, k := range core.InputKind("").Values() {
		if got := core.WholeProjectInput(k); got != slices.Contains(wholeKinds, k) {
			t.Errorf("WholeProjectInput(%s) = %v", k, got)
		}
	}
	runCases(t, wholeCases())
}

// TestWholeProjectAtStartup checks the start-up pass: every open unit and
// task of the project, every report and the dispatcher queue, asking for the
// open items until they are read.
func TestWholeProjectAtStartup(t *testing.T) {
	s := wideBase()
	want := core.Decided{Items: slices.Sorted(slices.Values(wideOpen)), Reports: []ids.ReportID{wideR}, Dispatcher: true, Whole: true}
	if got := core.WholeProject(s, core.RelationsOf(s)); !reflect.DeepEqual(got, want) {
		t.Errorf("WholeProject = %+v, want %+v", got, want)
	}
	var rel core.Relations
	unread := core.Decided{Reports: []ids.ReportID{wideR}, Dispatcher: true, Whole: true, Need: core.Need{Open: true}}
	if got := core.WholeProject(s, rel); !reflect.DeepEqual(got, unread) {
		t.Errorf("WholeProject without open items = %+v, want %+v", got, unread)
	}
	rel.AddOpen(core.RelationsOf(s).Open)
	if got := core.WholeProject(s, rel); !reflect.DeepEqual(got, want) {
		t.Errorf("WholeProject after reading open items = %+v, want %+v", got, want)
	}
}

// settle calls DecidedSet from no relations, adding what each Need lists as
// the caller reads it, and fails unless the set is complete after at most
// three rounds and equals the set over the complete relations.
func settle(t *testing.T, c wideCase) core.Decided {
	t.Helper()
	full := core.RelationsOf(c.s)
	var rel core.Relations
	for round := 0; ; round++ {
		d := core.DecidedSet(c.s, c.in, c.objects, c.reg, rel)
		if d.Need.Empty() {
			if complete := c.decide(); !reflect.DeepEqual(d, complete) {
				t.Errorf("after %d rounds %+v, over the complete relations %+v", round, d, complete)
			}
			return d
		}
		if round == 3 {
			t.Fatalf("Need = %+v after three rounds", d.Need)
		}
		answer(full, d.Need, &rel)
	}
}

func subset[T comparable](sub, set []T) bool {
	for _, v := range sub {
		if !slices.Contains(set, v) {
			return false
		}
	}
	return true
}

// TestDecidedIsSubsetOfWhole checks, over the states of the tests above and
// some of classes 1 to 4, that the decided set completes within three rounds
// of reading what Need lists, and lies within the whole project over the
// same relations: every item in it is open.
func TestDecidedIsSubsetOfWhole(t *testing.T) {
	related := wideBase(
		coretest.WithUnit(wideChain, flow.UnitAwaitingStart, coretest.OfTask(wideTask), coretest.WaitsOn(wideIdle)),
		coretest.WithUnit(wideRoot, flow.UnitImplementing, coretest.HoldNaming(wideIdle, false)),
	)
	cases := slices.Concat(slotFreedCases(), []wideCase{quotaRaisedCase()}, urgentCases(), preparationCases(), wholeCases(), []wideCase{
		{name: "relations", s: related, in: wideInput(core.InputActionResult), objects: []core.ObjectRef{unitRef(wideIdle)}},
		{name: "task", s: related, in: wideInput(core.InputActionResult), reg: core.Registered{Flow: []core.FlowWrite{core.TaskRecordWrite{Task: wideTask}}}},
		{
			name: "report and dispatcher", s: related, in: wideInput(core.InputActionResult),
			objects: []core.ObjectRef{{Kind: core.ObjectReport, ID: string(wideR)}},
			reg:     core.Registered{Flow: []core.FlowWrite{core.DispatcherWrite{}}},
		},
	})
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := settle(t, c)
			w := core.WholeProject(c.s, core.RelationsOf(c.s))
			if !subset(d.Items, w.Items) || !subset(d.Reports, w.Reports) || d.Dispatcher && !w.Dispatcher {
				t.Errorf("decided %+v is not within the whole project %+v", d, w)
			}
			if d.Whole && !reflect.DeepEqual(d, w) {
				t.Errorf("decided %+v is whole but differs from %+v", d, w)
			}
		})
	}
}
