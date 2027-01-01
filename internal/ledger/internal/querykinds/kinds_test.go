package querykinds

import (
	"context"
	"slices"
	"strconv"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

var wantKindNames = []string{
	"ledger.change", "ledger.constraint", "ledger.decision", "ledger.event", "ledger.hold",
	"ledger.item", "ledger.pending", "ledger.plan_version", "ledger.submission",
}

func TestKindsSortedAndValid(t *testing.T) {
	kinds := Kinds(&ledgertest.Fake{})
	var names []string
	for _, k := range kinds {
		d := k.Descriptor()
		if err := querykind.Validate(d); err != nil {
			t.Errorf("%s: %v", d.Name, err)
		}
		if d.Module != ledger.ModuleName || d.OwnTransaction {
			t.Errorf("%s: module %q own transaction %v", d.Name, d.Module, d.OwnTransaction)
		}
		names = append(names, d.Name)
	}
	if !slices.Equal(names, wantKindNames) {
		t.Errorf("names %v, want %v", names, wantKindNames)
	}
}

func TestKindsDeclaredFiltersAccepted(t *testing.T) {
	for _, k := range Kinds(&ledgertest.Fake{}) {
		d := k.Descriptor()
		for _, f := range d.Filters {
			var value any
			switch f.Type {
			case querykind.FieldBoolean:
				value = true
			case querykind.FieldInteger:
				value = float64(1)
			case querykind.FieldTime:
				value = t0.Format(time.RFC3339)
			default:
				value = "x"
				if len(f.Values) > 0 {
					value = f.Values[0]
				}
			}
			if err := querykind.CheckFilter(d, map[string]any{f.Name: value}); err != nil {
				t.Errorf("%s filter %s: %v", d.Name, f.Name, err)
			}
			if f.Multiple {
				if err := querykind.CheckFilter(d, map[string]any{f.Name: []any{value}}); err != nil {
					t.Errorf("%s filter %s as a list: %v", d.Name, f.Name, err)
				}
			}
		}
		if err := querykind.CheckFilter(d, map[string]any{"no_such_filter": "x"}); err == nil {
			t.Errorf("%s accepts an unknown filter", d.Name)
		}
	}
}

// scriptedReader serves one example of each record family.
func scriptedReader() (*ledgertest.Fake, map[string]string) {
	item := sampleUnit()
	unit := item.ID
	event := sampleEvent(unit, 1, ledger.EventSubmitted)
	plans := samplePlans(unit, 1)
	sub := ledger.Submission{SubmissionRecord: ledger.SubmissionRecord{
		ID: testID[ids.SubmissionID](1), Unit: unit, PlanVersion: 1, Commits: &ledger.CommitRange{Base: "b", Tip: "t"}, RegisteredAt: t0,
	}}
	plans.Submissions = []ledger.Submission{sub}
	dep := sampleConstraint(1, 2, ledger.ConstraintDependency, ledger.Met, time.Minute)
	hold := sampleHold(1, 1)
	decision, pending := sampleDecision(1), samplePending(1)
	change := sampleChange(7, ledger.ChangeEvent)
	fake := &ledgertest.Fake{
		ItemsFunc: func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.Item, error) { return []ledger.Item{item}, nil },
		EventFunc: func(context.Context, *gorm.DB, ids.EventID) (ledger.EventRecord, error) { return event, nil },
		PlansFunc: func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.ItemPlans, error) {
			return []ledger.ItemPlans{plans}, nil
		},
		ConstraintsFunc: func(context.Context, *gorm.DB, ledger.ConstraintFilter) ([]ledger.Constraint, error) {
			return []ledger.Constraint{dep}, nil
		},
		HoldsFunc: func(context.Context, *gorm.DB, ledger.HoldFilter) ([]ledger.HoldRecord, error) {
			return []ledger.HoldRecord{hold}, nil
		},
		DecisionsFunc: func(context.Context, *gorm.DB, ledger.DecisionFilter) (ledger.DecisionPage, error) {
			return ledger.DecisionPage{Decisions: []ledger.DecisionRecord{decision}}, nil
		},
		PendingsFunc: func(context.Context, *gorm.DB, ledger.PendingFilter) (ledger.PendingPage, error) {
			return ledger.PendingPage{Pendings: []ledger.PendingRecord{pending}}, nil
		},
		ChangeFunc: func(context.Context, *gorm.DB, int64) (ledger.Change, error) { return change, nil },
	}
	return fake, map[string]string{
		"ledger.item":         string(unit),
		"ledger.event":        string(event.ID),
		"ledger.plan_version": string(unit) + "/1",
		"ledger.submission":   string(unit) + "/" + string(sub.ID),
		"ledger.constraint":   constraintID(dep),
		"ledger.hold":         string(hold.Item) + "/" + string(hold.ID),
		"ledger.decision":     string(decision.ID),
		"ledger.pending":      string(pending.ID),
		"ledger.change":       strconv.FormatInt(change.Number, 10),
	}
}

func TestKindsRecordKeysMatchFields(t *testing.T) {
	fake, idOf := scriptedReader()
	ctx := tenantCtx(t)
	for _, k := range Kinds(fake) {
		d := k.Descriptor()
		id, ok := idOf[d.Name]
		if !ok {
			t.Errorf("%s: no scripted example", d.Name)
			continue
		}
		rec, err := k.Get(ctx, nil, id)
		if err != nil {
			t.Errorf("%s: Get(%s): %v", d.Name, id, err)
			continue
		}
		if got, want := recordKeys(rec), fieldNames(d); !slices.Equal(got, want) {
			t.Errorf("%s: keys %v, fields %v", d.Name, got, want)
		}
	}
}
