package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var _ DemandsFlow = (*demandsFlowFake)(nil)

// demandsFlowFake returns all its demands whatever the project, so that the
// reader's own filtering is visible.
type demandsFlowFake struct {
	fakeLabelLog
	demands []DemandFact
}

func (f *demandsFlowFake) Demands(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]DemandFact, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, []string{string(project)}); err != nil {
		return nil, err
	}
	return slices.Clone(f.demands), nil
}

func demandsReaderOf(t *testing.T, flow *demandsFlowFake, items *fakeLabelItems, loc *time.Location) BlockReader {
	t.Helper()
	r, err := NewDemandsReader(DemandsOptions{DB: sqlitetest.Open(t).DB(), Location: loc, Flow: flow, Items: items})
	if err != nil {
		t.Fatalf("NewDemandsReader: %v", err)
	}
	return r
}

func demandsRead(t *testing.T, r BlockReader, tx *gorm.DB, project ids.ProjectID) DemandsBlock {
	t.Helper()
	v, err := r.Read(inTenant(t), tx, ReadRequest{Project: project, Now: unitsNow})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	b, ok := v.(DemandsBlock)
	if !ok {
		t.Fatalf("Read returned %T, want DemandsBlock", v)
	}
	return b
}

func demandsIDs(b DemandsBlock) []string {
	out := []string{}
	for _, d := range b.Demands {
		out = append(out, d.Demand.ID)
	}
	return out
}

func demandsReq(id string, state DemandState, at *time.Time, tasks ...DemandTaskFact) DemandFact {
	return DemandFact{
		Label: DemandLabel{Kind: DemandRequirement, ID: id, Project: "p1", Title: "Requirement " + id},
		State: state, StateAt: at, Tasks: tasks,
	}
}

func demandsUnit(id string, status UnitStatus) DemandUnitFact {
	f := DemandUnitFact{ID: ids.ItemID(id), Status: status}
	if status == StatusEnded {
		f.EndedAt = new(unitsDay(7, 20))
	}
	return f
}

// demandsAllStatuses is one unit per status, ids 1 to 9, the ended unit last.
func demandsAllStatuses() []DemandUnitFact {
	var out []DemandUnitFact
	for i, s := range []UnitStatus{
		StatusPlanning, StatusPlanPending, StatusToStart, StatusImplementing, StatusInReview,
		StatusApproved, StatusOnTrain, StatusBoardingProblem, StatusEnded,
	} {
		out = append(out, demandsUnit(strconv.Itoa(i+1), s))
	}
	return out
}

func TestDemandBlockRetention(t *testing.T) {
	newFlow := func() *demandsFlowFake {
		return &demandsFlowFake{demands: []DemandFact{
			demandsReq("r1", DemandOpen, nil),
			demandsReq("r2", DemandDone, new(unitsDay(8, 1))),
			// 2027-01-02 00:00 in unitsZone, the first day of the window.
			demandsReq("r3", DemandWithdrawn, new(time.Date(2027, 1, 1, 16, 0, 0, 0, time.UTC))),
			// One second earlier: the seventh day back.
			demandsReq("r4", DemandDone, new(time.Date(2027, 1, 1, 15, 59, 59, 0, time.UTC))),
			demandsReq("r5", DemandDone, new(unitsDay(2, 12))),
		}}
	}

	t.Run("local zone", func(t *testing.T) {
		got := demandsRead(t, demandsReaderOf(t, newFlow(), &fakeLabelItems{}, unitsZone), nil, "")
		checkShape(t, "demands", got)
		if want := []string{"r1", "r2", "r3", "r5"}; !slices.Equal(demandsIDs(got), want) {
			t.Fatalf("demands = %v, want %v", demandsIDs(got), want)
		}
		wantDay := map[string]*Date{"r1": nil, "r2": new(Date("2027-01-08")), "r3": new(Date("2027-01-02")), "r5": new(Date("2027-01-02"))}
		wantState := map[string]DemandState{"r1": DemandOpen, "r2": DemandDone, "r3": DemandWithdrawn, "r5": DemandDone}
		for _, d := range got.Demands {
			if !reflect.DeepEqual(d.StateDay, wantDay[d.Demand.ID]) || d.State != wantState[d.Demand.ID] {
				t.Errorf("demand %s: state %s on %v, want %s on %v", d.Demand.ID, d.State, d.StateDay, wantState[d.Demand.ID], wantDay[d.Demand.ID])
			}
		}
	})

	t.Run("other zone", func(t *testing.T) {
		got := demandsRead(t, demandsReaderOf(t, newFlow(), &fakeLabelItems{}, time.UTC), nil, "")
		if want := []string{"r1", "r2", "r5"}; !slices.Equal(demandsIDs(got), want) {
			t.Errorf("demands = %v, want %v: the window follows the zone", demandsIDs(got), want)
		}
	})
}

func TestDemandStageCounts(t *testing.T) {
	old := demandsUnit("30", StatusEnded)
	old.EndedAt = new(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	units := demandsAllStatuses()
	slices.Reverse(units)
	flow := &demandsFlowFake{demands: []DemandFact{demandsReq("1", DemandOpen, nil,
		DemandTaskFact{ID: "12"},
		DemandTaskFact{ID: "11", Ended: true, Units: []DemandUnitFact{old, demandsUnit("21", StatusImplementing)}},
		DemandTaskFact{ID: "10", Units: append(units, old)},
	)}}
	got := demandsRead(t, demandsReaderOf(t, flow, &fakeLabelItems{}, unitsZone), nil, "")
	checkShape(t, "demands", got)
	if len(got.Demands) != 1 {
		t.Fatalf("%d demands, want 1", len(got.Demands))
	}
	d := got.Demands[0]
	want := []TaskProgress{
		{
			Task: ItemLabel{ID: "10", Kind: ItemTask, Project: "p1"}, Stages: StageCounts{Queued: 3, InProgress: 1, InReview: 1, Ready: 3, Done: 2},
			UnitsTotal: 10, UnitsEnded: 2, Units: []ids.ItemID{"1", "2", "3", "4", "5", "6", "7", "8", "9"},
		},
		{
			Task: ItemLabel{ID: "11", Kind: ItemTask, Project: "p1"}, Ended: true, Stages: StageCounts{InProgress: 1, Done: 1},
			UnitsTotal: 2, UnitsEnded: 1, Units: []ids.ItemID{"21"},
		},
		{Task: ItemLabel{ID: "12", Kind: ItemTask, Project: "p1"}, Units: []ids.ItemID{}},
	}
	if !reflect.DeepEqual(d.Tasks, want) {
		t.Errorf("tasks = %+v\nwant %+v", d.Tasks, want)
	}
	if wantStages := (StageCounts{Queued: 3, InProgress: 2, InReview: 1, Ready: 3, Done: 3}); d.Stages != wantStages || d.UnitsTotal != 12 || d.UnitsEnded != 3 {
		t.Errorf("demand: stages %+v, total %d, ended %d; want %+v, 12, 3", d.Stages, d.UnitsTotal, d.UnitsEnded, wantStages)
	}
}

func demandsJoinFacts() []DemandFact {
	report := DemandFact{
		Label: DemandLabel{Kind: DemandReport, ID: "1", Project: "p1", Title: "Report one"}, State: DemandOpen,
		Tasks: []DemandTaskFact{{ID: "12", Units: []DemandUnitFact{demandsUnit("5", StatusInReview)}}},
	}
	other := demandsReq("3", DemandOpen, nil)
	other.Label.Project = "p2"
	return []DemandFact{
		report,
		demandsReq("10", DemandOpen, nil),
		demandsReq("9", DemandOpen, nil, DemandTaskFact{ID: "11", Ended: true, Units: []DemandUnitFact{demandsUnit("4", StatusEnded)}}),
		demandsReq("4", DemandDone, new(unitsDay(7, 5)), DemandTaskFact{ID: "13"}),
		other,
	}
}

func TestDemandsReaderJoinsSources(t *testing.T) {
	newReader := func(t *testing.T) (BlockReader, *demandsFlowFake, *fakeLabelItems) {
		flow := &demandsFlowFake{demands: demandsJoinFacts()}
		items := &fakeLabelItems{items: []ItemLabel{{ID: "11", Kind: ItemTask, Project: "p1", Issue: unitsRef("11"), Title: "Task eleven"}}}
		return demandsReaderOf(t, flow, items, unitsZone), flow, items
	}

	t.Run("joined", func(t *testing.T) {
		r, flow, items := newReader(t)
		got := demandsRead(t, r, nil, "")
		checkShape(t, "demands", got)
		if want := []string{"3", "9", "10", "1", "4"}; !slices.Equal(demandsIDs(got), want) {
			t.Fatalf("demands = %v, want %v", demandsIDs(got), want)
		}
		var d9 DemandProgress
		for _, d := range got.Demands {
			if d.Demand.ID == "9" {
				d9 = d
			}
		}
		wantTask := ItemLabel{ID: "11", Kind: ItemTask, Project: "p1", Issue: unitsRef("11"), Title: "Task eleven"}
		if len(d9.Tasks) != 1 || !reflect.DeepEqual(d9.Tasks[0].Task, wantTask) {
			t.Errorf("task of demand 9 = %+v, want the label %+v", d9.Tasks, wantTask)
		}
		for _, d := range got.Demands {
			if d.Demand.ID == "1" && !reflect.DeepEqual(d.Tasks[0].Task, ItemLabel{ID: "12", Kind: ItemTask, Project: "p1"}) {
				t.Errorf("task 12 = %+v, want the label built from the fact", d.Tasks[0].Task)
			}
		}
		if c := flow.calls(); len(c) != 1 || !reflect.DeepEqual(c[0].Args, [][]string{{""}}) {
			t.Errorf("flow calls = %+v, want one for all projects", c)
		}
		if c := items.calls(); len(c) != 1 || !reflect.DeepEqual(c[0].Args, [][]string{{"11", "12", "13"}}) {
			t.Errorf("item calls = %+v, want one with the tasks of the demands shown", c)
		}

		raw, err := json.Marshal(got)
		if err != nil {
			t.Fatal(err)
		}
		var decoded DemandsBlock
		if err = strictDecode(raw, &decoded); err != nil {
			t.Fatalf("the block does not decode strictly: %v", err)
		}
		want := map[string]bool{"DemandProgress": true, "TaskProgress": true}
		seen := map[string]bool{}
		present(got, seen)
		for _, key := range memberKeys(reachable([]reflect.Type{reflect.TypeFor[DemandsBlock]()})) {
			if typ, _, _ := strings.Cut(key, "."); want[typ] && !seen[key] {
				t.Errorf("no demand of the scenario gives %s a value", key)
			}
		}
		slices.Reverse(flow.demands)
		for i := range flow.demands {
			slices.Reverse(flow.demands[i].Tasks)
		}
		again, err := json.Marshal(demandsRead(t, r, nil, ""))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(raw, again) {
			t.Errorf("the block depends on the order of the facts:\n%s\n%s", raw, again)
		}
	})

	t.Run("project", func(t *testing.T) {
		r, flow, _ := newReader(t)
		got := demandsRead(t, r, nil, "p1")
		if want := []string{"9", "10", "1", "4"}; !slices.Equal(demandsIDs(got), want) {
			t.Errorf("demands = %v, want %v without the demand of p2", demandsIDs(got), want)
		}
		if c := flow.calls(); len(c) != 1 || !reflect.DeepEqual(c[0].Args, [][]string{{"p1"}}) {
			t.Errorf("flow calls = %+v, want one for p1", c)
		}
	})

	t.Run("caller transaction", func(t *testing.T) {
		flow := &demandsFlowFake{demands: demandsJoinFacts()}
		items := &fakeLabelItems{}
		handle := sqlitetest.Open(t).DB()
		r, err := NewDemandsReader(DemandsOptions{DB: handle, Flow: flow, Items: items})
		if err != nil {
			t.Fatal(err)
		}
		err = db.Transact(inTenant(t), handle, func(ctx context.Context, caller *gorm.DB) error {
			if _, rerr := r.Read(ctx, caller, ReadRequest{Now: unitsNow}); rerr != nil {
				return rerr
			}
			for _, tx := range []*gorm.DB{flow.calls()[0].Tx, items.calls()[0].Tx} {
				if tx == nil || tx.Statement.ConnPool != caller.Statement.ConnPool {
					t.Errorf("a port was not given the caller's transaction: %v", tx)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("Transact: %v", err)
		}
	})

	t.Run("own transaction", func(t *testing.T) {
		r, flow, items := newReader(t)
		demandsRead(t, r, nil, "")
		a, b := flow.calls()[0].Tx, items.calls()[0].Tx
		if a == nil || b == nil || a.Statement.ConnPool != b.Statement.ConnPool {
			t.Fatal("the ports were not given one transaction")
		}
		if _, ok := a.Statement.ConnPool.(gorm.TxCommitter); !ok {
			t.Error("the ports were not given a transaction")
		}
	})

	t.Run("failures", func(t *testing.T) {
		read := func(flow *demandsFlowFake, items *fakeLabelItems) error {
			_, err := demandsReaderOf(t, flow, items, unitsZone).Read(inTenant(t), nil, ReadRequest{Now: unitsNow})
			return err
		}
		_, err := demandsReaderOf(t, &demandsFlowFake{}, &fakeLabelItems{}, unitsZone).Read(context.Background(), nil, ReadRequest{Now: unitsNow})
		if !errors.Is(err, tenant.ErrNoTenantInContext) || errors.Unwrap(err) != nil {
			t.Errorf("error = %v, want tenant.ErrNoTenantInContext itself", err)
		}
		cause := errors.New("lower module down")
		flow := &demandsFlowFake{demands: demandsJoinFacts()}
		flow.fail = cause
		if err = read(flow, &fakeLabelItems{}); !errors.Is(err, cause) || !strings.Contains(err.Error(), string(BlockDemands)) || strings.Contains(err.Error(), cause.Error()) {
			t.Errorf("flow error = %v, want the port's error wrapped with the block name and not its text", err)
		}
		items := &fakeLabelItems{}
		items.fail = cause
		if err = read(&demandsFlowFake{demands: demandsJoinFacts()}, items); !errors.Is(err, cause) {
			t.Errorf("items error = %v, want the port's error", err)
		}

		for name, c := range map[string]struct {
			change func(*DemandFact)
			want   string
		}{
			"unknown state":       {func(d *DemandFact) { d.State = "bogus" }, "demand 7"},
			"done without moment": {func(d *DemandFact) { d.State = DemandDone }, "demand 7"},
			"unknown status":      {func(d *DemandFact) { d.Tasks[0].Units[0].Status = "bogus" }, "unit 1"},
			"ended without time":  {func(d *DemandFact) { d.Tasks[0].Units[0].Status = StatusEnded }, "unit 1"},
			"unfinished with end": {func(d *DemandFact) { d.Tasks[0].Units[0].EndedAt = new(unitsDay(7, 0)) }, "unit 1"},
		} {
			f := demandsReq("7", DemandOpen, nil, DemandTaskFact{ID: "2", Units: []DemandUnitFact{demandsUnit("1", StatusPlanning)}})
			c.change(&f)
			if err = read(&demandsFlowFake{demands: []DemandFact{f}}, &fakeLabelItems{}); err == nil || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error(), "bogus") {
				t.Errorf("%s: error = %v, want one naming %q and no value of a port", name, err, c.want)
			}
		}
		twice := demandsReq("7", DemandOpen, nil)
		if err = read(&demandsFlowFake{demands: []DemandFact{twice, twice}}, &fakeLabelItems{}); err == nil || !strings.Contains(err.Error(), "demand") {
			t.Errorf("two facts of one demand: error = %v, want one", err)
		}
	})

	t.Run("constructor", func(t *testing.T) {
		handle := sqlitetest.Open(t).DB()
		for name, change := range map[string]func(*DemandsOptions){
			"DB":    func(o *DemandsOptions) { o.DB = nil },
			"Flow":  func(o *DemandsOptions) { o.Flow = nil },
			"Items": func(o *DemandsOptions) { o.Items = nil },
		} {
			o := DemandsOptions{DB: handle, Flow: &demandsFlowFake{}, Items: &fakeLabelItems{}}
			change(&o)
			if r, err := NewDemandsReader(o); err == nil || r != nil || !strings.Contains(err.Error(), "nil "+name) {
				t.Errorf("without %s: reader %v, error %v; want an error naming it", name, r, err)
			}
		}
		o := DemandsOptions{DB: handle, Flow: &demandsFlowFake{}, Items: &fakeLabelItems{}}
		if r, err := NewDemandsReader(o); err != nil || r.Name() != BlockDemands {
			t.Errorf("a nil Location: reader %v, error %v; want a reader of the demands block", r, err)
		}
	})
}

// TestDemandStagesAgreeWithUnits builds both readers over one set of facts:
// every unit counts in exactly one stage of the demands block and is in that
// stage in the units block.
func TestDemandStagesAgreeWithUnits(t *testing.T) {
	p := newUnitsPorts()
	unitsScenario(p)
	loc := unitsZone

	tasks := map[ids.ItemID][]DemandUnitFact{}
	for _, s := range p.flow.states {
		rec := unitsRecord(p, string(s.ID))
		tasks[rec.Task] = append(tasks[rec.Task], DemandUnitFact{ID: s.ID, Status: s.Status, EndedAt: rec.EndedAt})
	}
	// A second task holds units 10 and 11, both ended.
	for _, id := range []string{"10", "11"} {
		rec := unitsRecord(p, id)
		rec.Task = "21"
		tasks["21"] = append(tasks["21"], DemandUnitFact{ID: ids.ItemID(id), Status: StatusEnded, EndedAt: rec.EndedAt})
	}
	tasks["20"] = slices.DeleteFunc(tasks["20"], func(u DemandUnitFact) bool { return u.ID == "10" || u.ID == "11" })
	demand := demandsReq("1", DemandOpen, nil)
	for id, units := range tasks {
		demand.Tasks = append(demand.Tasks, DemandTaskFact{ID: id, Units: units})
	}

	dr := demandsReaderOf(t, &demandsFlowFake{demands: []DemandFact{demand}}, p.items, loc)
	demands := demandsRead(t, dr, nil, "")
	units := unitsRead(t, p.reader(t, loc), nil, "")

	byStage := map[ids.ItemID]map[Stage]int{}
	listed := map[ids.ItemID][]ids.ItemID{}
	for _, u := range units.Units {
		task := unitsRecord(p, string(u.ID)).Task
		if byStage[task] == nil {
			byStage[task] = map[Stage]int{}
		}
		byStage[task][u.Stage]++
		listed[task] = append(listed[task], u.ID)
	}
	if len(demands.Demands) != 1 {
		t.Fatalf("%d demands, want 1", len(demands.Demands))
	}
	for _, task := range demands.Demands[0].Tasks {
		tally := byStage[task.Task.ID]
		outside := task.UnitsTotal - len(listed[task.Task.ID])
		got := map[Stage]int{
			StageQueued: task.Stages.Queued, StageInProgress: task.Stages.InProgress, StageInReview: task.Stages.InReview,
			StageReady: task.Stages.Ready, StageDone: task.Stages.Done,
		}
		sum := 0
		for stage, n := range got {
			want := tally[stage]
			if stage == StageDone {
				want += outside
			}
			if n != want {
				t.Errorf("task %s, stage %s: demands count %d, units block gives %d", task.Task.ID, stage, n, want)
			}
			sum += n
		}
		if sum != task.UnitsTotal {
			t.Errorf("task %s: stages add up to %d, units_total is %d", task.Task.ID, sum, task.UnitsTotal)
		}
		want := slices.Clone(listed[task.Task.ID])
		slices.SortFunc(want, workItemCompare)
		if !slices.Equal(task.Units, want) {
			t.Errorf("task %s lists %v, the units block holds %v", task.Task.ID, task.Units, want)
		}
	}
	if total := demands.Demands[0].UnitsTotal; total != len(p.flow.states) {
		t.Errorf("units_total = %d, want every unit of the facts (%d)", total, len(p.flow.states))
	}
}

// TestDemandsReaderNullMembers checks that every nullable member of the block
// is null for some input of the ports, and that the null reaches the encoded
// block: an open demand has no state_day, a task the ledger does not know has
// no issue.
func TestDemandsReaderNullMembers(t *testing.T) {
	flow := &demandsFlowFake{demands: demandsJoinFacts()}
	items := &fakeLabelItems{items: []ItemLabel{{ID: "11", Kind: ItemTask, Project: "p1", Issue: unitsRef("11"), Title: "Task eleven"}}}
	got := demandsRead(t, demandsReaderOf(t, flow, items, unitsZone), nil, "")

	byID := map[string]DemandProgress{}
	for _, d := range got.Demands {
		byID[d.Demand.ID] = d
	}
	if d := byID["10"]; d.State != DemandOpen || d.StateDay != nil {
		t.Errorf("open demand 10 = state %q, state_day %v; want open and null", d.State, d.StateDay)
	}
	if d := byID["4"]; d.StateDay == nil || *d.StateDay != "2027-01-07" {
		t.Errorf("done demand 4 state_day = %v, want 2027-01-07", d.StateDay)
	}
	if tk := byID["4"].Tasks[0].Task; tk.Issue != nil {
		t.Errorf("task 13, unknown to the ledger, has issue %v, want null", tk.Issue)
	}

	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range []string{"state_day", "issue"} {
		if !bytes.Contains(raw, []byte(`"`+member+`":null`)) {
			t.Errorf("the encoded block has no null %s", member)
		}
	}

	seen := map[string]bool{}
	workNull(got, seen)
	workCheckNulls(t, reflect.TypeFor[DemandsBlock](), seen, nil)
}
