package assembly_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/assembly"
	"github.com/wangzw/deepflow/internal/ledger/internal/ledgerdbtest"
	"github.com/wangzw/deepflow/internal/ledger/internal/store"
)

var kindNames = []string{
	"ledger.change", "ledger.constraint", "ledger.decision", "ledger.event", "ledger.hold",
	"ledger.item", "ledger.pending", "ledger.plan_version", "ledger.submission",
}

// scoped are the kinds whose list needs the items it covers.
var scoped = []string{"ledger.event", "ledger.plan_version", "ledger.submission"}

func TestInstanceListsKinds(t *testing.T) {
	inst, _ := newInstance(t)
	var names []string
	for _, k := range inst.Kinds() {
		names = append(names, k.Descriptor().Name)
	}
	if !slices.Equal(names, kindNames) {
		t.Errorf("kind names = %v, want %v", names, kindNames)
	}
}

// writeEveryRecord writes, through the real parts, an item, an event, a plan
// version, a submission, a dependency, a hold, a decision, a pending item and
// the changes they leave.
func writeEveryRecord(ctx context.Context, t *testing.T, f ledgerdbtest.Fixture, inst *assembly.Instance) []any {
	t.Helper()
	res, err := createTaskAndUnit(ctx, f, inst, projectP)
	if err != nil {
		t.Fatalf("CreateItems: %v", err)
	}
	task, unit := res.Items["t"], res.Items["u"]
	step := func(name string, fn func(ctx context.Context, tx *gorm.DB) error) {
		t.Helper()
		if err := db.Transact(ctx, f.DB, fn); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	var other ids.ItemID
	step("CreateItems", func(ctx context.Context, tx *gorm.DB) error {
		more, err := inst.CreateItems(ctx, tx, ledger.CreateInput{
			Project: projectP, Units: []ledger.NewUnit{{Ref: "v", Task: ledger.ItemRef{ID: task}, Title: "Second"}}, By: engineBy,
		})
		other = more.Items["v"]
		return err
	})
	step("UpdateItem", func(ctx context.Context, tx *gorm.DB) error {
		_, err := inst.UpdateItem(ctx, tx, ledger.UpdateInput{
			Item: unit, By: engineBy,
			AddDependencies: []ledger.DependencySpec{{
				On: other, Until: ledger.UntilStarted, Blocks: ledger.BlocksStart, Reason: "the second unit starts first",
			}},
		})
		return err
	})
	step("RegisterPlanVersion", func(ctx context.Context, tx *gorm.DB) error {
		_, err := inst.RegisterPlanVersion(ctx, tx, ledger.PlanVersionInput{
			Item: unit, CopyPath: "plans/unit.md", Digest: "digest-1", NeedsWorktree: true, ChangesCode: true, By: engineBy,
		})
		return err
	})
	step("RegisterSubmission", func(ctx context.Context, tx *gorm.DB) error {
		_, err := inst.RegisterSubmission(ctx, tx, ledger.SubmissionInput{
			Unit: unit, PlanVersion: 1, Commits: &ledger.CommitRange{Base: "c0ffee1", Tip: "c0ffee9"},
			Size: &ledger.ChangeSize{Files: 2, CodeAdded: 10}, By: engineBy,
		})
		return err
	})
	step("PlaceHold", func(ctx context.Context, tx *gorm.DB) error {
		_, err := inst.PlaceHold(ctx, tx, ledger.HoldInput{
			Item: unit, Reason: "needs-interface", Detail: "waits for the interface", Counterpart: task,
			By: ledger.By{Registrant: engineBy.Registrant, Reason: "the plan names an open interface"},
		})
		return err
	})
	step("RecordDecision", func(ctx context.Context, tx *gorm.DB) error {
		_, err := inst.RecordDecision(ctx, tx, ledger.DecisionInput{
			Project: projectP, Item: unit, Source: ledger.DecisionSourceUser,
			Question: "Which package holds the kit?", Options: []string{"its own package", "a shared kit"},
			Choice: "its own package", Rationale: "No unit waits for another.", Undo: "Extract the kit later.",
			By: ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "control-1"}, Reason: "the user chose"},
		})
		return err
	})
	step("RaisePending", func(ctx context.Context, tx *gorm.DB) error {
		_, err := inst.RaisePending(ctx, tx, ledger.PendingInput{
			Subject: ledger.PendingSubject{Item: unit}, Kind: ledger.PendingKindDecision, Stops: ledger.PendingStopsItem,
			Question: "Which base does the unit cut from?", Background: "The plan names a branch that has landed.", Options: []string{"origin/main", "the old branch"}, By: engineBy,
		})
		return err
	})
	return []any{string(task), string(unit), string(other)}
}

// readThroughKinds returns, for each kind, its total over every record, after
// reading each listed record back by Get. A kind that names items the tenant
// does not hold counts none.
func readThroughKinds(ctx context.Context, t *testing.T, f ledgerdbtest.Fixture, kinds []querykind.Kind, items []any) map[string]int {
	t.Helper()
	totals := map[string]int{}
	for _, k := range kinds {
		name := k.Descriptor().Name
		err := db.Transact(ctx, f.DB, func(ctx context.Context, tx *gorm.DB) error {
			filter := map[string]any{}
			if slices.Contains(scoped, name) {
				filter["item"] = items
			}
			page, err := k.List(ctx, tx, querykind.ListRequest{Filter: filter, Limit: 100})
			if err != nil {
				return err
			}
			totals[name] = page.Total
			for _, s := range page.Items {
				rec, err := k.Get(ctx, tx, s.ID)
				if err != nil {
					return err
				}
				if len(rec) == 0 {
					t.Errorf("%s: Get(%q) returned an empty record", name, s.ID)
				}
			}
			return nil
		})
		if errors.Is(err, ledger.ErrNotFound) {
			totals[name] = 0
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	return totals
}

func TestAssembleKindsReadRealLedger(t *testing.T) {
	inst, f := newInstance(t)
	ctx := enter(t, tenantA)
	items := writeEveryRecord(ctx, t, f, inst)

	totals := readThroughKinds(ctx, t, f, inst.Kinds(), items)
	for _, name := range kindNames {
		if totals[name] == 0 {
			t.Errorf("kind %s lists nothing in the writing tenant", name)
		}
	}
	for name, total := range readThroughKinds(enter(t, tenantB), t, f, inst.Kinds(), items) {
		if total != 0 {
			t.Errorf("kind %s lists %d records in the other tenant", name, total)
		}
	}
	for _, k := range inst.Kinds() {
		_, err := k.Get(ctx, nil, "999999")
		if err != nil && !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("%s: Get of an unknown id = %v, want ErrNotFound", k.Descriptor().Name, err)
		}
	}
	if _, err := inst.Kinds()[0].List(context.Background(), nil, querykind.ListRequest{Limit: 1}); err == nil {
		t.Error("List without a tenant succeeded")
	}
}

func migratedLedgerTables(t *testing.T, f ledgerdbtest.Fixture) []string {
	t.Helper()
	var tables []string
	err := f.DB.Raw("SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'ledger\\_%' ESCAPE '\\' ORDER BY name").
		Scan(&tables).Error
	if err != nil {
		t.Fatalf("listing tables: %v", err)
	}
	return tables
}

func TestEveryLedgerTableHasKind(t *testing.T) {
	inst, f := newInstance(t)
	kinds := inst.Kinds()
	if err := querykind.Coverage(store.Tables(), kinds); err != nil {
		t.Errorf("store.Tables() not covered: %v", err)
	}
	if err := querykind.Coverage(migratedLedgerTables(t, f), kinds); err != nil {
		t.Errorf("migrated tables not covered: %v", err)
	}
}

func TestKindTablesExist(t *testing.T) {
	inst, f := newInstance(t)
	have := migratedLedgerTables(t, f)
	for _, k := range inst.Kinds() {
		for _, table := range k.Descriptor().Tables {
			if !slices.Contains(have, table) {
				t.Errorf("kind %s claims table %s, which the migrations do not create", k.Descriptor().Name, table)
			}
		}
	}
}
