package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
)

var (
	_ UsageStats = (*usageStatsFake)(nil)
	_ UsageFlow  = (*usageFlowFake)(nil)
)

// usageStatsFake answers each query with fn; the calls record the project and
// the two dates.
type usageStatsFake struct {
	fakeLabelLog
	fn func(q UsageQuery) UsageFact
}

func (f *usageStatsFake) Usage(ctx context.Context, tx *gorm.DB, q UsageQuery) (UsageFact, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, []string{string(q.Project)}, []string{string(q.From)}, []string{string(q.To)}); err != nil {
		return UsageFact{}, err
	}
	return f.fn(q), nil
}

// usageFlowFake returns the statuses in statuses of the items that were asked
// for.
type usageFlowFake struct {
	fakeLabelLog
	statuses map[ids.ItemID]string
}

func (f *usageFlowFake) Statuses(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, fakeLabelStrings(items)); err != nil {
		return nil, err
	}
	out := map[ids.ItemID]string{}
	for _, id := range items {
		if s, ok := f.statuses[id]; ok {
			out[id] = s
		}
	}
	return out, nil
}

type usagePorts struct {
	stats *usageStatsFake
	flow  *usageFlowFake
	items *fakeLabelItems
}

func newUsagePorts(fn func(q UsageQuery) UsageFact) *usagePorts {
	return &usagePorts{stats: &usageStatsFake{fn: fn}, flow: &usageFlowFake{}, items: &fakeLabelItems{}}
}

func (p *usagePorts) options(handle *gorm.DB, loc *time.Location) UsageOptions {
	return UsageOptions{DB: handle, Location: loc, Stats: p.stats, Flow: p.flow, Items: p.items}
}

func (p *usagePorts) reader(t *testing.T, loc *time.Location) BlockReader {
	t.Helper()
	r, err := NewUsageReader(p.options(sqlitetest.Open(t).DB(), loc))
	if err != nil {
		t.Fatalf("NewUsageReader: %v", err)
	}
	return r
}

func usageRead(t *testing.T, r BlockReader, tx *gorm.DB, project ids.ProjectID, now time.Time) UsageBlock {
	t.Helper()
	v, err := r.Read(inTenant(t), tx, ReadRequest{Project: project, Now: now})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	b, ok := v.(UsageBlock)
	if !ok {
		t.Fatalf("Read returned %T, want UsageBlock", v)
	}
	return b
}

func usageOf(tokens, cost int64) Usage {
	return Usage{Tokens: TokenCounts{Input: tokens}, CostMicroUSD: money.MicroUSD(cost), Runs: 2, DurationMS: 30}
}

func usageCats(base int64) []CategoryUsage {
	out := []CategoryUsage{}
	for i, c := range usageCategories {
		out = append(out, CategoryUsage{Category: c, Usage: usageOf(base+int64(i), base), Share: Share{Tokens: 0.25, Cost: 0.25}})
	}
	return out
}

func usageSummary() UsageSummary {
	return UsageSummary{
		Total: usageOf(1000, 50), Categories: usageCats(10),
		PerDay: []DayUsage{
			{Date: "2027-01-07", Categories: usageCats(3)},
			{Date: "2027-01-05", Categories: usageCats(1)},
			{Date: "2027-01-06", Categories: usageCats(2)},
		},
		InProgress: &InProgressUsage{Runs: 2, Provisional: usageOf(5, 1)}, WithoutUsage: 3, BackFilled: 2,
	}
}

func usageParts3() []PartUsage {
	out := []PartUsage{}
	for i, p := range usageParts {
		out = append(out, PartUsage{Part: p, Usage: usageOf(100*int64(i+1), 7), Categories: usageCats(int64(i))})
	}
	return out
}

func usageUnit(id string, tokens, cost int64) UsageUnitFact {
	return UsageUnitFact{ID: ids.ItemID(id), Title: "Title of " + id, Total: usageOf(tokens, cost)}
}

func usageTask(id string, tokens, cost int64, units ...UsageUnitFact) UsageTaskFact {
	return UsageTaskFact{ID: ids.ItemID(id), Title: "Title of " + id, Total: usageOf(tokens, cost), UnitsTotal: len(units) + 1, UnitsEnded: len(units), Units: units}
}

// usageProjectFact is a project range with tied and shuffled tasks and units.
func usageProjectFact() UsageFact {
	return UsageFact{
		Summary: usageSummary(),
		Project: &UsageProjectFact{
			Parts: usageParts3(), TasksEnded: 3, UnitsEnded: 4, AveragePerEndedUnit: &AverageUsage{Tokens: 12.5, CostMicroUSD: 7},
			Tasks: []UsageTaskFact{
				usageTask("13", 300, 10),
				usageTask("12", 300, 10, usageUnit("24", 100, 5)),
				usageTask("11", 300, 30, usageUnit("23", 300, 30)),
				usageTask("10", 500, 20, usageUnit("22", 100, 5), usageUnit("21", 400, 15)),
			},
		},
	}
}

func usageServiceFact() UsageFact {
	return UsageFact{
		Summary: usageSummary(),
		Service: &ServiceUsage{
			Projects: []ProjectUsageLine{
				{Project: "p3", Name: "beta", Total: usageOf(3, 1)},
				{Project: "p2", Name: "beta", Total: usageOf(2, 1)},
				{Project: "p1", Name: "gamma", Total: usageOf(1, 1)},
				{Project: "p4", Name: "alpha", Total: usageOf(4, 1)},
			},
			GlobalAssistant: usageOf(9, 2),
		},
	}
}

func usageFacts(q UsageQuery) UsageFact {
	if q.Project == "" {
		return usageServiceFact()
	}
	return usageProjectFact()
}

func usageStatuses() map[ids.ItemID]string {
	return map[ids.ItemID]string{
		"10": "in progress", "11": "done",
		"21": string(StatusEnded), "22": string(StatusImplementing), "23": string(StatusPlanning), "24": string(StatusOnTrain),
	}
}

func TestUsageBlockRanges(t *testing.T) {
	// 23:59:59 and 00:00:00 in unitsZone (UTC+8).
	before := time.Date(2027, 1, 8, 15, 59, 59, 0, time.UTC)
	after := time.Date(2027, 1, 8, 16, 0, 0, 0, time.UTC)
	type span struct{ from, to string }
	for name, c := range map[string]struct {
		now     time.Time
		project ids.ProjectID
		want    []span
	}{
		"service before midnight": {before, "", []span{{"2027-01-08", "2027-01-08"}, {"2027-01-02", "2027-01-08"}, {"2026-12-10", "2027-01-08"}}},
		"service after midnight":  {after, "", []span{{"2027-01-09", "2027-01-09"}, {"2027-01-03", "2027-01-09"}, {"2026-12-11", "2027-01-09"}}},
		"project before midnight": {before, "p1", []span{{"2027-01-08", "2027-01-08"}, {"2027-01-02", "2027-01-08"}, {"2026-12-10", "2027-01-08"}}},
		"project after midnight":  {after, "p1", []span{{"2027-01-09", "2027-01-09"}, {"2027-01-03", "2027-01-09"}, {"2026-12-11", "2027-01-09"}}},
	} {
		t.Run(name, func(t *testing.T) {
			p := newUsagePorts(usageFacts)
			p.flow.statuses = usageStatuses()
			got := usageRead(t, p.reader(t, unitsZone), nil, c.project, c.now)
			checkShape(t, "usage", got)
			checkUsage(t, "usage", &got)
			calls := p.stats.calls()
			if len(calls) != 3 || len(got.Ranges) != 3 {
				t.Fatalf("%d stats calls and %d ranges, want 3 and 3", len(calls), len(got.Ranges))
			}
			for i, days := range usageDays {
				r := got.Ranges[i]
				wantArgs := [][]string{{string(c.project)}, {c.want[i].from}, {c.want[i].to}}
				if !reflect.DeepEqual(calls[i].Args, wantArgs) {
					t.Errorf("call %d = %v, want %v", i, calls[i].Args, wantArgs)
				}
				if r.Days != days || string(r.From) != c.want[i].from || string(r.To) != c.want[i].to {
					t.Errorf("range %d = %d days %s to %s, want %d days %v", i, r.Days, r.From, r.To, days, c.want[i])
				}
				if (c.project == "") != (r.Service != nil) || (c.project != "") != (r.Project != nil) {
					t.Errorf("range %d: service set %v, project set %v, for project %q", i, r.Service != nil, r.Project != nil, c.project)
				}
			}
		})
	}

	t.Run("service without tasks asks neither flow nor ledger", func(t *testing.T) {
		p := newUsagePorts(usageFacts)
		usageRead(t, p.reader(t, unitsZone), nil, "", unitsNow)
		if n := len(p.flow.calls()) + len(p.items.calls()); n != 0 {
			t.Errorf("%d calls to flow and the ledger, want none", n)
		}
	})

	t.Run("wrong member set", func(t *testing.T) {
		both := usageServiceFact()
		both.Project = usageProjectFact().Project
		for name, c := range map[string]struct {
			project ids.ProjectID
			fact    UsageFact
		}{
			"project fact for a service request": {"", usageProjectFact()},
			"service fact for a project request": {"p1", usageServiceFact()},
			"both":                               {"p1", func() UsageFact { b := both; return b }()},
			"neither":                            {"", UsageFact{Summary: usageSummary()}},
		} {
			p := newUsagePorts(func(UsageQuery) UsageFact { return c.fact })
			_, err := p.reader(t, unitsZone).Read(inTenant(t), nil, ReadRequest{Project: c.project, Now: unitsNow})
			if err == nil || !strings.Contains(err.Error(), string(BlockUsage)) {
				t.Errorf("%s: error = %v, want one naming the block", name, err)
			}
		}
	})
}

func TestUsageBlockOrder(t *testing.T) {
	read := func(t *testing.T, project ids.ProjectID, fact UsageFact) UsageBlock {
		p := newUsagePorts(func(UsageQuery) UsageFact { return fact })
		p.flow.statuses = usageStatuses()
		got := usageRead(t, p.reader(t, unitsZone), nil, project, unitsNow)
		checkShape(t, "usage", got)
		return got
	}

	t.Run("service projects and days", func(t *testing.T) {
		fact := usageServiceFact()
		got := read(t, "", fact).Ranges[0]
		ps := []ids.ProjectID{}
		for _, l := range got.Service.Projects {
			ps = append(ps, l.Project)
		}
		if want := []ids.ProjectID{"p4", "p2", "p3", "p1"}; !slices.Equal(ps, want) {
			t.Errorf("projects = %v, want %v: name, then id", ps, want)
		}
		days := []Date{}
		for _, d := range got.Summary.PerDay {
			days = append(days, d.Date)
		}
		if want := []Date{"2027-01-05", "2027-01-06", "2027-01-07"}; !slices.Equal(days, want) {
			t.Errorf("days = %v, want %v", days, want)
		}
		if fact.Service.Projects[0].Project != "p3" || fact.Summary.PerDay[0].Date != "2027-01-07" {
			t.Error("the reader changed the order of the fact's own lists")
		}
	})

	t.Run("tasks and units", func(t *testing.T) {
		got := read(t, "p1", usageProjectFact()).Ranges[0].Project
		tasks := []ids.ItemID{}
		for _, task := range got.Tasks {
			tasks = append(tasks, task.Task.ID)
		}
		if want := []ids.ItemID{"10", "11", "12", "13"}; !slices.Equal(tasks, want) {
			t.Errorf("tasks = %v, want %v: tokens, then cost, then id", tasks, want)
		}
		units := []ids.ItemID{}
		for _, u := range got.Tasks[0].Units {
			units = append(units, u.Unit.ID)
		}
		if want := []ids.ItemID{"21", "22"}; !slices.Equal(units, want) {
			t.Errorf("units of task 10 = %v, want %v", units, want)
		}
	})

	t.Run("ties end on the id and numbers count", func(t *testing.T) {
		fact := usageProjectFact()
		fact.Project.Tasks = []UsageTaskFact{usageTask("9", 1, 1), usageTask("10", 1, 1), usageTask("010", 1, 1)}
		got := read(t, "p1", fact).Ranges[0].Project
		ids2 := []ids.ItemID{}
		for _, task := range got.Tasks {
			ids2 = append(ids2, task.Task.ID)
		}
		if want := []ids.ItemID{"9", "010", "10"}; !slices.Equal(ids2, want) {
			t.Errorf("tasks = %v, want %v", ids2, want)
		}
	})

	t.Run("the total counts the four kinds of tokens", func(t *testing.T) {
		fact := usageProjectFact()
		a := usageTask("1", 0, 1)
		a.Total.Tokens = TokenCounts{Input: 1, Output: 1, CacheRead: 1, CacheWrite: 1}
		b := usageTask("2", 3, 1)
		fact.Project.Tasks = []UsageTaskFact{b, a}
		got := read(t, "p1", fact).Ranges[0].Project
		if got.Tasks[0].Task.ID != "1" {
			t.Errorf("first task = %s, want 1 (four tokens against three)", got.Tasks[0].Task.ID)
		}
	})
}

func usageRich(t *testing.T) (*usagePorts, BlockReader) {
	p := newUsagePorts(usageFacts)
	p.flow.statuses = usageStatuses()
	p.items.items = []ItemLabel{
		{ID: "10", Kind: ItemTask, Project: "p1", Issue: unitsRef("10"), Title: "Ledger title of ten"},
		{ID: "21", Kind: ItemUnit, Project: "p1", Issue: unitsRef("21"), Title: "Ledger title of 21"},
	}
	return p, p.reader(t, unitsZone)
}

func TestUsageReaderJoinsSources(t *testing.T) {
	t.Run("joined", func(t *testing.T) {
		p, r := usageRich(t)
		got := usageRead(t, r, nil, "p1", unitsNow)
		svc := usageRead(t, r, nil, "", unitsNow)
		checkShape(t, "usage", got)
		checkUsage(t, "usage", &got)

		fact := usageProjectFact()
		for i, rg := range got.Ranges {
			if !reflect.DeepEqual(rg.Summary.Total, fact.Summary.Total) || !reflect.DeepEqual(rg.Summary.Categories, fact.Summary.Categories) ||
				!reflect.DeepEqual(rg.Summary.InProgress, fact.Summary.InProgress) || rg.Summary.WithoutUsage != 3 || rg.Summary.BackFilled != 2 {
				t.Errorf("range %d: summary %+v, want the fact's", i, rg.Summary)
			}
			pr := rg.Project
			if !reflect.DeepEqual(pr.Parts, fact.Project.Parts) || pr.TasksEnded != 3 || pr.UnitsEnded != 4 ||
				!reflect.DeepEqual(pr.AveragePerEndedUnit, fact.Project.AveragePerEndedUnit) {
				t.Errorf("range %d: project %+v, want the fact's parts, counts and average", i, pr)
			}
		}
		rg := got.Ranges[0]
		if len(rg.Summary.PerDay) != 3 || !reflect.DeepEqual(rg.Summary.PerDay[0], fact.Summary.PerDay[1]) {
			t.Errorf("per day = %+v, want the facts' days, earliest first, unchanged", rg.Summary.PerDay)
		}

		task10 := rg.Project.Tasks[0]
		wantTask := ItemLabel{ID: "10", Kind: ItemTask, Project: "p1", Issue: unitsRef("10"), Title: "Ledger title of ten"}
		if !reflect.DeepEqual(task10.Task, wantTask) || task10.Status != "in progress" || task10.Total != usageOf(500, 20) || task10.UnitsTotal != 3 || task10.UnitsEnded != 2 {
			t.Errorf("task 10 = %+v, want %+v with status in progress", task10, wantTask)
		}
		if u := task10.Units[0]; u.Unit.Title != "Ledger title of 21" || u.Status != StatusEnded || u.Total != usageOf(400, 15) {
			t.Errorf("unit 21 = %+v, want the ledger's label and status ended", u)
		}
		if u := task10.Units[1]; !reflect.DeepEqual(u.Unit, ItemLabel{ID: "22", Kind: ItemUnit, Project: "p1", Title: "Title of 22"}) || u.Status != StatusImplementing {
			t.Errorf("unit 22 = %+v, want the label built from the fact", u)
		}
		if task := rg.Project.Tasks[2]; task.Task.ID != "12" || task.Status != "" || task.Task.Title != "Title of 12" {
			t.Errorf("task 12 = %+v, want an empty status and the fact's title", task)
		}
		if task := rg.Project.Tasks[3]; task.Units == nil || len(task.Units) != 0 {
			t.Errorf("task 13 units = %v, want []", task.Units)
		}

		if c := p.flow.calls(); len(c) != 1 || !reflect.DeepEqual(c[0].Args, [][]string{{"10", "11", "12", "13", "21", "22", "23", "24"}}) {
			t.Errorf("flow calls = %+v, want one with every task and unit once", c)
		}
		if c := p.items.calls(); len(c) != 1 || !reflect.DeepEqual(c[0].Args, [][]string{{"10", "11", "12", "13", "21", "22", "23", "24"}}) {
			t.Errorf("item calls = %+v, want one with every task and unit once", c)
		}

		raw, err := json.Marshal([]UsageBlock{got, svc})
		if err != nil {
			t.Fatal(err)
		}
		var decoded []UsageBlock
		if err = strictDecode(raw, &decoded); err != nil {
			t.Fatalf("the blocks do not decode strictly: %v", err)
		}
		want := map[string]bool{"UsageRange": true, "UsageSummary": true, "ProjectUsage": true, "TaskUsage": true, "UnitUsage": true}
		seen := map[string]bool{}
		present(got, seen)
		present(svc, seen)
		for _, key := range memberKeys(reachable([]reflect.Type{reflect.TypeFor[UsageBlock]()})) {
			if typ, _, _ := strings.Cut(key, "."); want[typ] && !seen[key] {
				t.Errorf("no range of the scenario gives %s a value", key)
			}
		}

		// The reader does not depend on the order of what the ports return.
		reversed := usageProjectFact()
		slices.Reverse(reversed.Project.Tasks)
		slices.Reverse(reversed.Summary.PerDay)
		p.stats.fn = func(UsageQuery) UsageFact { return reversed }
		again, err := json.Marshal([]UsageBlock{usageRead(t, r, nil, "p1", unitsNow), svc})
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(raw, again) {
			t.Errorf("the block depends on the order of the facts:\n%s\n%s", raw, again)
		}
	})

	t.Run("caller transaction", func(t *testing.T) {
		p := newUsagePorts(usageFacts)
		p.flow.statuses = usageStatuses()
		handle := sqlitetest.Open(t).DB()
		r, err := NewUsageReader(p.options(handle, nil))
		if err != nil {
			t.Fatal(err)
		}
		err = db.Transact(inTenant(t), handle, func(ctx context.Context, caller *gorm.DB) error {
			if _, rerr := r.Read(ctx, caller, ReadRequest{Project: "p1", Now: unitsNow}); rerr != nil {
				return rerr
			}
			txs := []*gorm.DB{p.flow.calls()[0].Tx, p.items.calls()[0].Tx}
			for _, c := range p.stats.calls() {
				txs = append(txs, c.Tx)
			}
			for _, tx := range txs {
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
		p, r := usageRich(t)
		usageRead(t, r, nil, "p1", unitsNow)
		txs := []*gorm.DB{p.flow.calls()[0].Tx, p.items.calls()[0].Tx}
		for _, c := range p.stats.calls() {
			txs = append(txs, c.Tx)
		}
		for _, tx := range txs {
			if tx == nil || tx.Statement.ConnPool != txs[0].Statement.ConnPool {
				t.Fatal("the ports were not given one transaction")
			}
		}
		if _, ok := txs[0].Statement.ConnPool.(gorm.TxCommitter); !ok {
			t.Error("the ports were not given a transaction")
		}
	})

	t.Run("failures", func(t *testing.T) {
		_, r := usageRich(t)
		_, err := r.Read(context.Background(), nil, ReadRequest{Now: unitsNow})
		if !errors.Is(err, tenant.ErrNoTenantInContext) || errors.Unwrap(err) != nil {
			t.Errorf("error = %v, want tenant.ErrNoTenantInContext itself", err)
		}
		cause := errors.New("lower module down")
		for name, set := range map[string]func(*usagePorts){
			"stats": func(p *usagePorts) { p.stats.fail = cause },
			"flow":  func(p *usagePorts) { p.flow.fail = cause },
			"items": func(p *usagePorts) { p.items.fail = cause },
		} {
			p, _ := usageRich(t)
			set(p)
			_, err = p.reader(t, unitsZone).Read(inTenant(t), nil, ReadRequest{Project: "p1", Now: unitsNow})
			if !errors.Is(err, cause) || !strings.Contains(err.Error(), string(BlockUsage)) || strings.Contains(err.Error(), cause.Error()) {
				t.Errorf("%s error = %v, want the port's error wrapped with the block name and not its text", name, err)
			}
		}

		for name, c := range map[string]struct {
			project ids.ProjectID
			change  func(*UsageFact)
			want    string
		}{
			"summary categories out of order": {"", func(f *UsageFact) { slices.Reverse(f.Summary.Categories) }, "categories"},
			"summary category missing":        {"", func(f *UsageFact) { f.Summary.Categories = f.Summary.Categories[:3] }, "categories"},
			"parts out of order":              {"p1", func(f *UsageFact) { slices.Reverse(f.Project.Parts) }, "parts"},
			"part missing":                    {"p1", func(f *UsageFact) { f.Project.Parts = f.Project.Parts[:2] }, "parts"},
			"unit status unknown":             {"p1", func(f *UsageFact) { f.Project.Tasks[3].Units[0].ID = "30" }, "unit 30"},
		} {
			p, _ := usageRich(t)
			p.stats.fn = func(q UsageQuery) UsageFact { f := usageFacts(q); c.change(&f); return f }
			_, err = p.reader(t, unitsZone).Read(inTenant(t), nil, ReadRequest{Project: c.project, Now: unitsNow})
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("%s: error = %v, want one naming %q", name, err, c.want)
			}
		}
		p, _ := usageRich(t)
		p.flow.statuses["22"] = "bogus"
		if _, err = p.reader(t, unitsZone).Read(inTenant(t), nil, ReadRequest{Project: "p1", Now: unitsNow}); err == nil || !strings.Contains(err.Error(), "unit 22") || strings.Contains(err.Error(), "bogus") {
			t.Errorf("unknown unit status: error = %v, want one naming unit 22 and not the status", err)
		}
	})

	t.Run("constructor", func(t *testing.T) {
		handle := sqlitetest.Open(t).DB()
		for name, change := range map[string]func(*UsageOptions){
			"DB":    func(o *UsageOptions) { o.DB = nil },
			"Stats": func(o *UsageOptions) { o.Stats = nil },
			"Flow":  func(o *UsageOptions) { o.Flow = nil },
			"Items": func(o *UsageOptions) { o.Items = nil },
		} {
			o := newUsagePorts(usageFacts).options(handle, nil)
			change(&o)
			if r, err := NewUsageReader(o); err == nil || r != nil || !strings.Contains(err.Error(), "nil "+name) {
				t.Errorf("without %s: reader %v, error %v; want an error naming it", name, r, err)
			}
		}
		if r, err := NewUsageReader(newUsagePorts(usageFacts).options(handle, nil)); err != nil || r.Name() != BlockUsage {
			t.Errorf("a nil Location: reader %v, error %v; want a reader of the usage block", r, err)
		}
	})
}

// TestUsageReaderNullMembers checks that every nullable member of the block is
// null for some input of the ports, and that the null reaches the encoded
// block: a service range has no project, a project range has no service, a
// range with no run going has no in_progress, a project range with no ended
// unit has no average, and a task the ledger does not know has no issue.
func TestUsageReaderNullMembers(t *testing.T) {
	_, r := usageRich(t)
	project := usageRead(t, r, nil, "p1", unitsNow)
	service := usageRead(t, r, nil, "", unitsNow)
	for i, rg := range project.Ranges {
		if rg.Service != nil || rg.Project == nil {
			t.Errorf("project range %d = service %v, project %v; want null service and a project", i, rg.Service, rg.Project)
		}
	}
	for i, rg := range service.Ranges {
		if rg.Project != nil || rg.Service == nil {
			t.Errorf("service range %d = project %v, service %v; want null project and a service", i, rg.Project, rg.Service)
		}
	}

	quiet := newUsagePorts(func(q UsageQuery) UsageFact {
		f := usageFacts(q)
		f.Summary.InProgress = nil
		if f.Project != nil {
			f.Project.AveragePerEndedUnit, f.Project.TasksEnded, f.Project.UnitsEnded, f.Project.Tasks = nil, 0, 0, []UsageTaskFact{}
		}
		return f
	})
	quietProject := usageRead(t, quiet.reader(t, unitsZone), nil, "p1", unitsNow)
	quietService := usageRead(t, quiet.reader(t, unitsZone), nil, "", unitsNow)
	for i, rg := range quietProject.Ranges {
		if rg.Summary.InProgress != nil || rg.Project.AveragePerEndedUnit != nil {
			t.Errorf("quiet range %d = in_progress %v, average %v; want both null", i, rg.Summary.InProgress, rg.Project.AveragePerEndedUnit)
		}
	}

	raw, err := json.Marshal([]UsageBlock{project, service, quietProject, quietService})
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range []string{"service", "project", "in_progress", "average_per_ended_unit", "issue"} {
		if !bytes.Contains(raw, []byte(`"`+member+`":null`)) {
			t.Errorf("the encoded blocks have no null %s", member)
		}
	}

	seen := map[string]bool{}
	for _, b := range []UsageBlock{project, service, quietProject, quietService} {
		workNull(b, seen)
	}
	workCheckNulls(t, reflect.TypeFor[UsageBlock](), seen, nil)
}

// TestUsageReaderEmptyListsAreLists checks that a list the stats fact leaves
// nil reaches the block as an empty list: no projects, no days, and the
// categories of a day or a part that the fact leaves out.
func TestUsageReaderEmptyListsAreLists(t *testing.T) {
	for project, name := range map[ids.ProjectID]string{"": "service", "p1": "project"} {
		t.Run(name, func(t *testing.T) {
			p := newUsagePorts(func(q UsageQuery) UsageFact {
				f := usageFacts(q)
				f.Summary.PerDay = nil
				if f.Service != nil {
					f.Service.Projects = nil
				}
				if f.Project != nil {
					f.Project.Tasks = nil
					for i := range f.Project.Parts {
						f.Project.Parts[i].Categories = nil
					}
				}
				return f
			})
			p.flow.statuses = usageStatuses()
			got := usageRead(t, p.reader(t, unitsZone), nil, project, unitsNow)
			checkShape(t, "usage", got)

			withDay := newUsagePorts(func(q UsageQuery) UsageFact {
				f := usageFacts(q)
				f.Summary.PerDay = []DayUsage{{Date: "2027-01-07"}}
				return f
			})
			withDay.flow.statuses = usageStatuses()
			got = usageRead(t, withDay.reader(t, unitsZone), nil, project, unitsNow)
			checkShape(t, "usage", got)
			raw, err := json.Marshal(got)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(raw, []byte(`"categories":null`)) {
				t.Errorf("the encoded block has a null categories list")
			}
		})
	}
}
