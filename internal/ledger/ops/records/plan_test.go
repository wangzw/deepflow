package records

import (
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// planVersion adds version v of the item's plan with its plan-registered
// event, deleted when deleted is set.
func (f *bookBuilder) planVersion(item ids.ItemID, v int, deleted bool) {
	f.book.PlanVersions[item] = append(f.book.PlanVersions[item], ledger.PlanVersionRecord{
		Item: item, Version: v, CopyPath: "plans/v.md", Digest: "digest-old", RegisteredAt: f.tick(), RegisteredBy: testEngine,
	})
	f.event(item, ledger.PlanRegistered{Version: v})
	if deleted {
		f.book.Events[item][len(f.book.Events[item])-1].Deleted = &ledger.Deletion{}
	}
}

func planInput() ledger.PlanVersionInput {
	return ledger.PlanVersionInput{
		Item: unitU, CopyPath: "plans/unit-9.md", Digest: "digest-5", NeedsWorktree: true, ChangesCode: true,
		Credentials: []string{"build-runner", "artifact-store"},
		By:          ledger.By{Registrant: testRun, Reason: "the plan passed its check"},
	}
}

func planBook(add func(*bookBuilder)) func() *model.Book { return waitBook(add) }

func applyPlan(in ledger.PlanVersionInput, b *model.Book, ended bool) (model.Writes, error) {
	d := &fakeDerivation{ended: map[ids.ItemID]bool{in.Item: ended}}
	return (&registerPlanVersion{in: in, derivation: d}).Apply(b, testEnv())
}

// TestPlanVersionNumbering checks that the first version is 1, that the number
// is one more than the highest present after a gap, and that a version whose
// event is deleted still counts.
func TestPlanVersionNumbering(t *testing.T) {
	for _, tc := range []struct {
		name string
		add  func(*bookBuilder)
		want int
	}{
		{"first", nil, 1},
		{"after a gap", func(f *bookBuilder) { f.planVersion(unitU, 3, false); f.planVersion(unitU, 1, false) }, 4},
		{"after a deleted event", func(f *bookBuilder) { f.planVersion(unitU, 1, false); f.planVersion(unitU, 2, true) }, 3},
		{"another item's versions", func(f *bookBuilder) { f.planVersion("task-3", 6, false) }, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			build := planBook(tc.add)
			b := build()
			w, err := applyPlan(planInput(), b, false)
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if len(w.PlanVersions) != 1 || w.PlanVersions[0].Version != tc.want {
				t.Fatalf("PlanVersions = %#v, want version %d", w.PlanVersions, tc.want)
			}
			sameBook(t, b, build)
		})
	}
}

// TestPlanVersionEvent checks the record and the plan-registered event: same
// version, next Seq of the item, By and Env.Now, credential names in the order
// given.
func TestPlanVersionEvent(t *testing.T) {
	in := planInput()
	w, err := applyPlan(in, planBook(func(f *bookBuilder) { f.planVersion(unitU, 2, false) })(), false)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	want := model.Writes{
		By: in.By,
		PlanVersions: []ledger.PlanVersionRecord{{
			Item: unitU, Version: 3, CopyPath: in.CopyPath, Digest: in.Digest, NeedsWorktree: true, ChangesCode: true,
			Credentials: []string{"build-runner", "artifact-store"}, RegisteredAt: testNow, RegisteredBy: testRun,
		}},
		Events: []ledger.EventRecord{{
			ID: "event-8", Item: unitU, Seq: 3, Kind: ledger.EventPlanRegistered,
			Payload: ledger.PlanRegistered{Version: 3}, By: in.By, At: testNow,
		}},
	}
	if !reflect.DeepEqual(w, want) {
		t.Fatalf("Writes = %#v, want %#v", w, want)
	}
}

// TestPlanVersionOnTask checks that a task takes a version.
func TestPlanVersionOnTask(t *testing.T) {
	in := edited(planInput(), func(in *ledger.PlanVersionInput) { in.Item = "task-3"; in.Credentials = nil })
	w, err := applyPlan(in, planBook(nil)(), false)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(w.PlanVersions) != 1 || w.PlanVersions[0].Item != "task-3" || w.PlanVersions[0].Version != 1 ||
		len(w.Events) != 1 || w.Events[0].Item != "task-3" || w.Events[0].Seq != 2 {
		t.Fatalf("Writes = %#v", w)
	}
}

// TestPlanVersionRejects checks each refusal, and the order of two defects.
func TestPlanVersionRejects(t *testing.T) {
	type edit = func(*ledger.PlanVersionInput)
	var (
		badBy = func(in *ledger.PlanVersionInput) {
			in.By.Registrant = ledger.Registrant{Kind: ledger.RegistrantKindRun}
		}
		noItem    = func(in *ledger.PlanVersionInput) { in.Item = "unit-77" }
		workItem  = func(in *ledger.PlanVersionInput) { in.Item = "work-11" }
		blankPath = func(in *ledger.PlanVersionInput) { in.CopyPath = " " }
		blankSum  = func(in *ledger.PlanVersionInput) { in.Digest = "" }
		blankCred = func(in *ledger.PlanVersionInput) { in.Credentials = []string{"build-runner", " "} }
		noCause   = func(in *ledger.PlanVersionInput) {
			in.By.Cause = ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-10"}
		}
		longReason = func(in *ledger.PlanVersionInput) { in.By.Reason = strings.Repeat("x", 201) }
	)
	itemMissing := &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "unit-77"}
	causeMissing := &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindEvent, ID: "event-10"}
	for _, tc := range []struct {
		name  string
		edits []edit
		ended bool
		want  error
	}{
		{"malformed registrant", []edit{badBy}, false, ledger.ErrForm},
		{"item missing", []edit{noItem}, false, itemMissing},
		{"item is a work item", []edit{workItem}, false, ledger.ErrForm},
		{"blank path", []edit{blankPath}, false, ledger.ErrForm},
		{"blank digest", []edit{blankSum}, false, ledger.ErrForm},
		{"blank credential name", []edit{blankCred}, false, ledger.ErrForm},
		{"item ended", nil, true, ledger.ErrEnded},
		{"cause missing", []edit{noCause}, false, causeMissing},
		{"reason too long", []edit{longReason}, false, &ledger.TextError{Field: "By.Reason", Problem: ledger.TextProblemTooLong}},
		{"missing item before blank path", []edit{noItem, blankPath}, false, itemMissing},
		{"work item before ended", []edit{workItem}, true, ledger.ErrForm},
		{"blank path before ended", []edit{blankPath}, true, ledger.ErrForm},
		{"ended before missing cause", []edit{noCause}, true, ledger.ErrEnded},
		{"missing cause before long reason", []edit{noCause, longReason}, false, causeMissing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := edited(planInput(), tc.edits...)
			w, err := applyPlan(in, planBook(nil)(), tc.ended)
			assertError(t, err, tc.want)
			if !reflect.DeepEqual(w, model.Writes{}) {
				t.Fatalf("a refused call wrote %#v", w)
			}
		})
	}
}

// TestPlanVersionNotDeduplicated checks that registering the same plan again
// gives the next version, and that the reason is optional.
func TestPlanVersionNotDeduplicated(t *testing.T) {
	in := edited(planInput(), func(in *ledger.PlanVersionInput) { in.By.Reason = "" })
	first, err := applyPlan(in, planBook(nil)(), false)
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	second, err := applyPlan(in, planBook(func(f *bookBuilder) {
		f.book.PlanVersions[unitU] = append(f.book.PlanVersions[unitU], first.PlanVersions...)
		f.book.Events[unitU] = append(f.book.Events[unitU], first.Events...)
	})(), false)
	if err != nil {
		t.Fatalf("second: %v", err)
	}
	if len(first.PlanVersions) != 1 || len(second.PlanVersions) != 1 || len(second.Events) != 1 {
		t.Fatalf("Writes = %#v and %#v", first, second)
	}
	if first.PlanVersions[0].Version != 1 || second.PlanVersions[0].Version != 2 || second.Events[0].Seq != first.Events[0].Seq+1 {
		t.Fatalf("versions %d and %d, seqs %d and %d", first.PlanVersions[0].Version, second.PlanVersions[0].Version,
			first.Events[0].Seq, second.Events[0].Seq)
	}
}

// TestPlanVersionScope checks that the mutation names the item, with the
// closure its event needs, and the cause's record.
func TestPlanVersionScope(t *testing.T) {
	in := edited(planInput(), func(in *ledger.PlanVersionInput) {
		in.By.Cause = ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-12"}
	})
	got := (&registerPlanVersion{in: in}).Scope()
	want := model.Scope{Items: []ids.ItemID{unitU}, Closure: true, Decisions: []ids.DecisionID{"decision-12"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Scope = %#v, want %#v", got, want)
	}
}
