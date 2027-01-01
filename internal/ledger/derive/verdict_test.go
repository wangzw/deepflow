package derive

import (
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// TestTaskVerdict checks when a no-more-units declaration and a verification
// are in force, and whether the task's units all ended.
func TestTaskVerdict(t *testing.T) {
	const task = ids.ItemID("task-t")
	yes, no := true, false
	declare := func(f *fixture) ledger.EventRecord { return f.event(task, ledger.NoMoreUnits{}) }
	pass := func(f *fixture) ledger.EventRecord { return f.event(task, ledger.VerificationPassed{Grounds: "done"}) }
	fail := func(f *fixture) ledger.EventRecord {
		return f.event(task, ledger.VerificationFailed{Grounds: "not done"})
	}
	reopen := func(f *fixture) { f.event(task, ledger.Reopened{}) }
	newUnit := func(f *fixture) { f.unit(ids.ItemID(f.nextID("unit")), task) }
	unitAt := func(f *fixture, e ledger.EventRecord) {
		id := f.unit(ids.ItemID(f.nextID("unit")), task)
		rec := f.book.Items[id]
		rec.CreatedAt = e.At
		f.book.Items[id] = rec
	}
	endedUnit := func(f *fixture, p ledger.Payload) {
		id := f.unit(ids.ItemID(f.nextID("unit")), task)
		f.event(id, ledger.Started{})
		f.event(id, p)
	}
	cases := []struct {
		name  string
		build func(f *fixture)
		want  ledger.TaskVerdict
	}{
		{"nothing registered", func(*fixture) {}, ledger.TaskVerdict{}},
		{"declaration in force", func(f *fixture) { newUnit(f); declare(f) }, ledger.TaskVerdict{NoMoreUnits: true}},
		{"declaration lost at reopen", func(f *fixture) { declare(f); reopen(f) }, ledger.TaskVerdict{}},
		{"declaration after reopen", func(f *fixture) { declare(f); reopen(f); declare(f) }, ledger.TaskVerdict{NoMoreUnits: true}},
		{"declaration lost at a later unit", func(f *fixture) { declare(f); newUnit(f) }, ledger.TaskVerdict{}},
		{"declaration lost at a unit of the same instant", func(f *fixture) { unitAt(f, declare(f)) }, ledger.TaskVerdict{}},
		{"deleted declaration", func(f *fixture) { f.deleteEvent(declare(f)) }, ledger.TaskVerdict{}},
		{"passed verification", func(f *fixture) { newUnit(f); pass(f) }, ledger.TaskVerdict{Verification: &yes}},
		{"passed verification lost at reopen", func(f *fixture) { pass(f); reopen(f) }, ledger.TaskVerdict{}},
		{"passed verification lost at a later unit", func(f *fixture) { pass(f); newUnit(f) }, ledger.TaskVerdict{}},
		{"passed verification lost at a unit of the same instant", func(f *fixture) { unitAt(f, pass(f)) }, ledger.TaskVerdict{}},
		{"failed verification", func(f *fixture) { fail(f) }, ledger.TaskVerdict{Verification: &no}},
		{"failed verification kept at a later unit", func(f *fixture) { fail(f); newUnit(f) }, ledger.TaskVerdict{Verification: &no}},
		{"failed verification lost at reopen", func(f *fixture) { fail(f); reopen(f) }, ledger.TaskVerdict{}},
		{"latest verification counts", func(f *fixture) { fail(f); pass(f) }, ledger.TaskVerdict{Verification: &yes}},
		{"deleted verification", func(f *fixture) { fail(f); f.deleteEvent(pass(f)) }, ledger.TaskVerdict{Verification: &no}},
		{"some units ended", func(f *fixture) { endedUnit(f, ledger.Landed{}); newUnit(f) }, ledger.TaskVerdict{}},
		{"all units ended", func(f *fixture) { endedUnit(f, ledger.Landed{}); endedUnit(f, ledger.Cancelled{}) }, ledger.TaskVerdict{UnitsEnded: true}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture()
			f.task(task)
			c.build(f)
			c.want.Task = task
			for _, b := range []*model.Book{f.book, reversed(f.book)} {
				got, err := Verdict(b, task)
				if err != nil || !reflect.DeepEqual(got, c.want) {
					t.Errorf("Verdict = %s, %v; want %s", verdictText(got), err, verdictText(c.want))
				}
			}
		})
	}
}

func verdictText(v ledger.TaskVerdict) string {
	verification := "none"
	if v.Verification != nil {
		verification = map[bool]string{true: "passed", false: "failed"}[*v.Verification]
	}
	return "no-more-units " + map[bool]string{true: "in force", false: "not in force"}[v.NoMoreUnits] +
		", verification " + verification + ", units ended " + map[bool]string{true: "yes", false: "no"}[v.UnitsEnded]
}
