package assembly

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

const flowSecret = "pq: flow_records secret-host:5432 refused"

// The projects of the tests; flow takes only identifiers as a project.
const (
	flowPr1 ids.ProjectID = "11111111-1111-4111-8111-111111111111"
	flowPr2 ids.ProjectID = "22222222-2222-4222-8222-222222222222"
	flowPr3 ids.ProjectID = "33333333-3333-4333-8333-333333333333"
	flowPr9 ids.ProjectID = "99999999-9999-4999-8999-999999999999"
)

func flowTime(minute int) time.Time { return time.Date(2027, 1, 2, 10, minute, 0, 0, time.UTC) }

// flowPaged is a flow that answers the paged reads with at most two records a
// page and keeps the page size each read asked for.
type flowPaged struct {
	*flowtest.Fake
	limits []int
}

func (p *flowPaged) Requirements(ctx context.Context, tx *gorm.DB, q flow.RequirementQuery) (flow.RequirementPage, error) {
	p.limits = append(p.limits, q.Limit)
	q.Limit = min(q.Limit, 2)
	return p.Fake.Requirements(ctx, tx, q)
}

func (p *flowPaged) Reports(ctx context.Context, tx *gorm.DB, q flow.ReportQuery) (flow.ReportPage, error) {
	p.limits = append(p.limits, q.Limit)
	q.Limit = min(q.Limit, 2)
	return p.Fake.Reports(ctx, tx, q)
}

func (p *flowPaged) Actions(ctx context.Context, tx *gorm.DB, q flow.ActionQuery) (flow.ActionPage, error) {
	p.limits = append(p.limits, q.Limit)
	q.Limit = min(q.Limit, 2)
	return p.Fake.Actions(ctx, tx, q)
}

// flowCalls returns how many calls of method f has had, and fails the test
// unless each of them passed a nil transaction as wantNilTx says.
func flowCalls(t *testing.T, f *flowtest.Fake, method string, wantNilTx bool) int {
	t.Helper()
	n := 0
	for _, c := range f.Calls() {
		if c.Method != method {
			continue
		}
		n++
		if c.TxNil != wantNilTx {
			t.Errorf("%s call %d: nil transaction = %v, want %v", method, n, c.TxNil, wantNilTx)
		}
	}
	return n
}

// flowCallerKey keys the value a test's caller puts into its ctx.
type flowCallerKey struct{}

type flowSeenCall struct {
	method string
	tenant tenant.ID
	caller any
}

// flowSeen wraps the fake of flow and keeps, for each read the adapters make,
// the tenant and the caller's value of the ctx it received; flowtest.Fake
// reads neither.
type flowSeen struct {
	*flowtest.Fake
	calls []flowSeenCall
}

func (f *flowSeen) see(ctx context.Context, method string) {
	id, _ := tenant.FromContext(ctx)
	f.calls = append(f.calls, flowSeenCall{method: method, tenant: id, caller: ctx.Value(flowCallerKey{})})
}

func (f *flowSeen) Projects(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]flow.ProjectView, error) {
	f.see(ctx, "Projects")
	return f.Fake.Projects(ctx, tx, project)
}

func (f *flowSeen) Actions(ctx context.Context, tx *gorm.DB, q flow.ActionQuery) (flow.ActionPage, error) {
	f.see(ctx, "Actions")
	return f.Fake.Actions(ctx, tx, q)
}

func (f *flowSeen) Items(ctx context.Context, tx *gorm.DB, q flow.ItemQuery) ([]flow.ItemView, error) {
	f.see(ctx, "Items")
	return f.Fake.Items(ctx, tx, q)
}

func (f *flowSeen) Requirements(ctx context.Context, tx *gorm.DB, q flow.RequirementQuery) (flow.RequirementPage, error) {
	f.see(ctx, "Requirements")
	return f.Fake.Requirements(ctx, tx, q)
}

func (f *flowSeen) Reports(ctx context.Context, tx *gorm.DB, q flow.ReportQuery) (flow.ReportPage, error) {
	f.see(ctx, "Reports")
	return f.Fake.Reports(ctx, tx, q)
}

func (f *flowSeen) TrainBlockers(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]flow.TrainBlocker, error) {
	f.see(ctx, "TrainBlockers")
	return f.Fake.TrainBlockers(ctx, tx, project)
}

func (f *flowSeen) ControlTail(ctx context.Context, tx *gorm.DB) (uint64, error) {
	f.see(ctx, "ControlTail")
	return f.Fake.ControlTail(ctx, tx)
}

func (f *flowSeen) ControlRecords(ctx context.Context, tx *gorm.DB, after uint64, limit int) (flow.ControlRecordPage, error) {
	f.see(ctx, "ControlRecords")
	return f.Fake.ControlRecords(ctx, tx, after, limit)
}

// flowConstants returns, by type name, the texts of the string constants that
// package flow's non-test files declare with an explicit type.
func flowConstants(t *testing.T) map[string][]string {
	t.Helper()
	dir := filepath.Join("..", "..", "flow")
	entries, err := os.ReadDir(dir)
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
		f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.SkipObjectResolution)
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

// flowTableIs checks table against want entry by entry, and want against the
// values flow declares, and that a value the table does not know fails with a
// fixed text.
func flowTableIs[K ~string, V comparable](t *testing.T, table flowTable[K, V], declared []string, want map[K]V) {
	t.Helper()
	if len(declared) == 0 || len(declared) != len(want) || len(table.values) != len(want) {
		t.Errorf("%s: flow declares %d values, the table maps %d, the test %d", table.field, len(declared), len(table.values), len(want))
	}
	for _, d := range declared {
		if _, ok := want[K(d)]; !ok {
			t.Errorf("%s %q: declared by flow, not in the test", table.field, d)
		}
	}
	for k, v := range want {
		if got, err := table.of(k); err != nil || got != v {
			t.Errorf("%s %q = %v, %v; want %v", table.field, k, got, err, v)
		}
	}
	_, err := table.of(K("secret-value"))
	if !errors.Is(err, errUnknownValue) || err.Error() != "dashboard: flow: map "+table.field || strings.Contains(err.Error(), "secret") {
		t.Errorf("unknown %s: %v; want a fixed text that unwraps to errUnknownValue", table.field, err)
	}
}

// TestFlowEnumsMapped checks every table of flow's values against a literal
// table and against the values flow declares, and that a value a table does
// not know fails the call without showing it.
func TestFlowEnumsMapped(t *testing.T) {
	declared := flowConstants(t)
	flowTableIs(t, flowUnitStatuses, declared["UnitState"], map[flow.UnitState]dashboard.UnitStatus{
		flow.UnitAwaitingPlan:        dashboard.StatusPlanning,
		flow.UnitPlanPending:         dashboard.StatusPlanPending,
		flow.UnitAwaitingStart:       dashboard.StatusToStart,
		flow.UnitImplementing:        dashboard.StatusImplementing,
		flow.UnitInReview:            dashboard.StatusInReview,
		flow.UnitApproved:            dashboard.StatusApproved,
		flow.UnitOnTrain:             dashboard.StatusOnTrain,
		flow.UnitHandlingTrainReport: dashboard.StatusBoardingProblem,
		flow.UnitEnded:               dashboard.StatusEnded,
	})
	flowTableIs(t, flowStopReasons, declared["DispatchStopReason"], map[flow.DispatchStopReason]dashboard.DispatchStopReason{
		flow.DispatchStopLoginExpired:   dashboard.DispatchStopLoginExpired,
		flow.DispatchStopUsageLimit:     dashboard.DispatchStopUsageLimit,
		flow.DispatchStopPlatformToken:  dashboard.DispatchStopPlatformToken,
		flow.DispatchStopSandboxBackend: dashboard.DispatchStopSandboxBackend,
	})
	flowTableIs(t, flowRequirementStates, declared["RequirementProgress"], map[flow.RequirementProgress]dashboard.DemandState{
		flow.RequirementInProgress: dashboard.DemandOpen,
		flow.RequirementDone:       dashboard.DemandDone,
		flow.RequirementWithdrawn:  dashboard.DemandWithdrawn,
	})
	flowTableIs(t, flowReportStates, declared["ReportProgress"], map[flow.ReportProgress]dashboard.DemandState{
		flow.ReportAccepted:     dashboard.DemandOpen,
		flow.ReportCompleted:    dashboard.DemandDone,
		flow.ReportTriaging:     "",
		flow.ReportAwaitingUser: "",
		flow.ReportExistingItem: "",
		flow.ReportDeclined:     "",
		flow.ReportWithdrawn:    "",
	})
	flowTableIs(t, flowTaskTexts, declared["TaskState"], map[flow.TaskState]string{
		flow.TaskEnded:         "ended",
		flow.TaskWithdrawing:   "open",
		flow.TaskDecomposing:   "open",
		flow.TaskAwaitingUnits: "open",
		flow.TaskVerifying:     "open",
	})

	fake := &flowtest.Fake{}
	fake.SetProjects([]flow.ProjectView{{Project: flowPr1, DispatchStops: []flow.DispatchStopView{{Reason: "secret-reason", Since: flowTime(1)}}}})
	got, err := newDispatchStops(fake).DispatchStops(context.Background(), nil, flowPr1)
	if !errors.Is(err, errUnknownValue) || err.Error() != "dashboard: flow: map dispatch stop reason" || got != nil {
		t.Errorf("unknown dispatch stop reason = %+v, %v; want a fixed text that unwraps to errUnknownValue", got, err)
	}
}

// TestFlowDemandTitles checks the title of a demand: the first non-empty line
// of its text, white space folded, cut to 80 characters.
func TestFlowDemandTitles(t *testing.T) {
	latin := strings.Repeat("a", 80)
	han := strings.Repeat("需", 80)
	for _, c := range []struct{ name, text, want string }{
		{"first non-empty line", "\n \t\r\n  Fix the login page\nand the logout page", "Fix the login page"},
		{"white space folded", "Fix\t the \u3000 login\u00a0page \r\nmore", "Fix the login page"},
		{"80 characters kept", latin + "\nmore", latin},
		{"81 characters cut", latin + "b", latin + "…"},
		{"folding before cutting", strings.Repeat("a ", 40) + "b", strings.Repeat("a ", 40) + "…"},
		{"multi-byte characters kept", han, han},
		{"multi-byte characters cut", han + "求", han + "…"},
		{"blank", " \n\t\r\n ", ""},
		{"empty", "", ""},
	} {
		if got := flowDemandTitle(c.text); got != c.want {
			t.Errorf("%s: title of %q = %q, want %q", c.name, c.text, got, c.want)
		}
	}
}

// TestFlowRecordPages checks that the requirements and reports of a project,
// or of every project, are read to the last page in flow's order, and that
// the task index names the requirement or report each task originates in.
func TestFlowRecordPages(t *testing.T) {
	requirements := []flow.RequirementView{
		{ID: "req-1", Project: flowPr1, Statement: "\nAdd login\nwith details", Tasks: []ids.ItemID{"task-1", "task-2"}},
		{ID: "req-2", Project: flowPr2, Statement: "Add search", Tasks: []ids.ItemID{"task-3"}},
		{ID: "req-3", Project: flowPr1, Statement: "Add logout"},
		{ID: "req-4", Project: flowPr1, Statement: "Fix  caching", Tasks: []ids.ItemID{"task-4"}},
		{ID: "req-5", Project: flowPr1, Statement: "Fix paging", Tasks: []ids.ItemID{"task-5"}},
	}
	reports := []flow.ReportView{
		{ID: "rep-1", Project: flowPr1, From: flowPr2, Content: "The API\tis slow\nbecause", Tasks: []ids.ItemID{"task-6"}},
		{ID: "rep-2", Project: flowPr3, From: flowPr1, Content: "Broken link", Tasks: []ids.ItemID{"task-7"}},
		{ID: "rep-3", Project: flowPr2, From: flowPr3, Content: "Typo"},
		{ID: "rep-4", Project: flowPr1, From: flowPr3, Content: "Crash on start"},
	}
	fake := &flowtest.Fake{}
	fake.SetRequirements(requirements)
	fake.SetReports(reports)
	paged := &flowPaged{Fake: fake}
	ctx := context.Background()

	got, err := flowRequirements(ctx, nil, paged, flowPr1)
	want := []flow.RequirementView{requirements[0], requirements[2], requirements[3], requirements[4]}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("requirements of project 1 = %+v, %v; want %+v", got, err, want)
	}
	allRequirements, err := flowRequirements(ctx, nil, paged, "")
	if err != nil || !reflect.DeepEqual(allRequirements, requirements) {
		t.Errorf("every requirement = %+v, %v; want %+v", allRequirements, err, requirements)
	}
	if n := flowCalls(t, fake, "Requirements", true); n != 5 {
		t.Errorf("%d requirement reads, want 5 pages of two", n)
	}

	gotReports, err := flowReports(ctx, nil, paged, flowPr1)
	wantReports := []flow.ReportView{reports[0], reports[1], reports[3]}
	if err != nil || !reflect.DeepEqual(gotReports, wantReports) {
		t.Errorf("reports of project 1 = %+v, %v; want %+v", gotReports, err, wantReports)
	}
	allReports, err := flowReports(ctx, nil, paged, "")
	if err != nil || !reflect.DeepEqual(allReports, reports) {
		t.Errorf("every report = %+v, %v; want %+v", allReports, err, reports)
	}
	if n := flowCalls(t, fake, "Reports", true); n != 4 {
		t.Errorf("%d report reads, want 4 pages of two", n)
	}
	for _, limit := range paged.limits {
		if limit != flowPage {
			t.Errorf("page sizes asked = %v, want %d each", paged.limits, flowPage)
			break
		}
	}

	requirement := func(id string, project ids.ProjectID, title string) dashboard.DemandLabel {
		return dashboard.DemandLabel{Kind: dashboard.DemandRequirement, ID: id, Project: project, Title: title}
	}
	report := func(id string, project ids.ProjectID, title string) dashboard.DemandLabel {
		return dashboard.DemandLabel{Kind: dashboard.DemandReport, ID: id, Project: project, Title: title}
	}
	index := flowTaskDemands(allRequirements, allReports)
	wantIndex := map[ids.ItemID]dashboard.DemandLabel{
		"task-1": requirement("req-1", flowPr1, "Add login"),
		"task-2": requirement("req-1", flowPr1, "Add login"),
		"task-3": requirement("req-2", flowPr2, "Add search"),
		"task-4": requirement("req-4", flowPr1, "Fix caching"),
		"task-5": requirement("req-5", flowPr1, "Fix paging"),
		"task-6": report("rep-1", flowPr1, "The API is slow"),
		"task-7": report("rep-2", flowPr3, "Broken link"),
	}
	if !reflect.DeepEqual(index, wantIndex) {
		t.Errorf("task index = %+v, want %+v", index, wantIndex)
	}
	if got, want := flowReportLabel(reports[3]), report("rep-4", flowPr1, "Crash on start"); got != want {
		t.Errorf("label of a report without tasks = %+v, want %+v", got, want)
	}
	if got, want := flowRequirementLabel(requirements[2]), requirement("req-3", flowPr1, "Add logout"); got != want {
		t.Errorf("label of a requirement without tasks = %+v, want %+v", got, want)
	}
}

// TestFlowPassCallerContext checks that every flow adapter reads flow, and
// the units adapter the ledger, with the caller's ctx and so in the caller's
// tenant.
func TestFlowPassCallerContext(t *testing.T) {
	const caller tenant.ID = "t_caller"
	const mark = "the caller's ctx"
	ctx := context.WithValue(tenanttest.Enter(t, context.Background(), caller), flowCallerKey{}, mark)
	plans := flowPlans(map[ids.ItemID][]ledger.Submission{usageUnit1: nil})
	for _, c := range []struct {
		adapter string
		methods []string
		read    func(f *flowSeen) error
	}{
		{"dispatch stops", []string{"Projects"}, func(f *flowSeen) error {
			_, err := newDispatchStops(f).DispatchStops(ctx, nil, flowPr1)
			return err
		}},
		{"action owners", []string{"Actions"}, func(f *flowSeen) error {
			_, err := newActionOwners(f).ActionOwners(ctx, nil, []string{"start/unit-1"})
			return err
		}},
		{"recent", []string{"ControlRecords", "ControlTail", "Requirements"}, func(f *flowSeen) error {
			_, err := newRecentFlow(f).RecentFlow(ctx, nil, flowPr1, 5)
			return err
		}},
		{"demands", []string{"Items", "Reports", "Requirements"}, func(f *flowSeen) error {
			_, err := newDemandsFlow(f).Demands(ctx, nil, flowPr1)
			return err
		}},
		{"units", []string{"Items", "Plans", "Reports", "Requirements"}, func(f *flowSeen) error {
			led := &ledgertest.Fake{PlansFunc: func(ctx context.Context, tx *gorm.DB, units []ids.ItemID) ([]ledger.ItemPlans, error) {
				f.see(ctx, "Plans")
				return plans(ctx, tx, units)
			}}
			_, err := newUnitsFlow(f, led).Units(ctx, nil, dashboard.UnitsQuery{Project: flowPr1})
			return err
		}},
		{"train", []string{"TrainBlockers"}, func(f *flowSeen) error {
			_, err := newTrainFlow(f).Blockers(ctx, nil, flowPr1)
			return err
		}},
		{"usage", []string{"Items"}, func(f *flowSeen) error {
			_, err := newUsageFlow(f).Statuses(ctx, nil, []ids.ItemID{usageUnit1})
			return err
		}},
	} {
		fake := &flowtest.Fake{}
		fake.SetItems([]flow.ItemView{
			flowTaskItem(usageTask1, flowPr1, flow.TaskAwaitingUnits, 1),
			flowUnitItem(usageUnit1, usageTask1, flowPr1, flow.UnitImplementing, 2),
		})
		flowPause(t, fake, "c1", flowPr1)
		before := len(fake.Calls())
		seen := &flowSeen{Fake: fake}
		if err := c.read(seen); err != nil {
			t.Errorf("%s: %v", c.adapter, err)
		}
		var methods, flowReads []string
		for _, s := range seen.calls {
			if s.tenant != caller || s.caller != mark {
				t.Errorf("%s: %s got tenant %q and caller value %v; want the caller's ctx in tenant %q", c.adapter, s.method, s.tenant, s.caller, caller)
			}
			methods = append(methods, s.method)
			if s.method != "Plans" {
				flowReads = append(flowReads, s.method)
			}
		}
		var reached []string
		for _, call := range fake.Calls()[before:] {
			reached = append(reached, call.Method)
		}
		if !slices.Equal(reached, flowReads) {
			t.Errorf("%s: flow got the reads %q, the recorder saw %q", c.adapter, reached, flowReads)
		}
		slices.Sort(methods)
		if methods = slices.Compact(methods); !slices.Equal(methods, c.methods) {
			t.Errorf("%s read %q, want %q", c.adapter, methods, c.methods)
		}
	}
}
