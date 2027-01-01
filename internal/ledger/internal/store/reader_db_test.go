package store

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/internal/reads"
	. "github.com/wangzw/deepflow/internal/ledger/internal/reads/readstest"
)

// newDatabaseReader returns the reader over tn's store as the assembly builds
// it: the one Store is both its loader and its lookup.
func newDatabaseReader(t *testing.T, tn loadTenants) *reads.Reader {
	t.Helper()
	r, err := reads.New(reads.Config{DB: tn.store.db, Store: tn.store, Lookup: tn.store})
	if err != nil {
		t.Fatalf("reads.New: %v", err)
	}
	return r
}

// TestReaderOnDatabase runs the assertions the reader passes over the Mem on
// the tables holding the same Fixture.
func TestReaderOnDatabase(t *testing.T) {
	w := openLookupWorld(t)
	r := newDatabaseReader(t, w.loadTenants)
	t.Run("CheckItems", func(t *testing.T) { CheckItems(t, w.ctx1, r) })
	t.Run("CheckPlans", func(t *testing.T) { CheckPlans(t, w.ctx1, r) })
	t.Run("CheckConstraints", func(t *testing.T) { CheckConstraints(t, w.ctx1, r) })
	t.Run("CheckRecords", func(t *testing.T) { CheckRecords(t, w.ctx1, r) })
	t.Run("CheckCycle", func(t *testing.T) { CheckCycle(t, w.ctx1, r) })
}

// TestReaderSeesCallersWrites checks that the reader in the caller's write
// transaction sees what that transaction wrote, and nothing of it once the
// transaction is rolled back.
func TestReaderSeesCallersWrites(t *testing.T) {
	tn := openLoadTenants(t)
	r := newDatabaseReader(t, tn)
	started := ledger.ItemFilter{
		Kinds: []ledger.ItemKind{ledger.ItemUnit}, Statuses: []ledger.Status{ledger.StatusStarted}, Limit: 10,
	}
	rollBack := errors.New("roll back")
	err := db.Transact(tn.ctx1, tn.first, func(ctx context.Context, tx *gorm.DB) error {
		if err := tn.store.Persist(ctx, tx, fixtureWrites(t, Fixture())); err != nil {
			return err
		}
		page, err := r.ListItems(ctx, tx, started)
		var units []ids.ItemID
		for _, it := range page.Items {
			units = append(units, it.ID)
		}
		want := fmt.Sprint([]ids.ItemID{UnitReturned, UnitStartedB, UnitApprovedReturned, UnitReworkedApproved})
		if err != nil || fmt.Sprint(units) != want {
			t.Errorf("ListItems of started units in the transaction = %v, %v; want %s", units, err, want)
		}
		got, err := r.Waiters(ctx, tx, []ids.ItemID{UnitLanded})
		want = fmt.Sprint(map[ids.ItemID][]ids.ItemID{UnitLanded: {UnitBlocked, UnitStartableB}})
		if err != nil || fmt.Sprint(got) != want {
			t.Errorf("Waiters in the transaction = %v, %v; want %s", got, err, want)
		}
		return rollBack
	})
	if !errors.Is(err, rollBack) {
		t.Fatalf("transaction: %v", err)
	}
	if page, err := r.ListItems(tn.ctx1, nil, started); err != nil || page.Total != 0 {
		t.Errorf("ListItems after the rollback = %+v, %v; want none", page, err)
	}
}

// TestReaderNilTxOnDatabase checks that a query without the caller's
// transaction runs each of its statements in a transaction of its own and
// reads what was committed.
func TestReaderNilTxOnDatabase(t *testing.T) {
	w := openLookupWorld(t)
	r := newDatabaseReader(t, w.loadTenants)
	var outside int
	err := w.first.Callback().Query().Register("outside-tx:"+t.Name(), func(tx *gorm.DB) {
		if _, ok := tx.Statement.ConnPool.(gorm.TxCommitter); !ok && !tx.DryRun {
			outside++
		}
	})
	if err != nil {
		t.Fatalf("register the transaction probe: %v", err)
	}
	items, err := r.Items(w.ctx1, nil, allItems)
	if err != nil || len(items) != len(allItems) {
		t.Errorf("Items without a transaction = %d items, %v; want %d", len(items), err, len(allItems))
	}
	constraints, err := r.Constraints(w.ctx1, nil, ledger.ConstraintFilter{OpenWaiting: true})
	if err != nil || len(constraints) != 5 {
		t.Errorf("Constraints without a transaction = %d, %v; want 5", len(constraints), err)
	}
	if outside != 0 {
		t.Errorf("%d statements ran outside a transaction", outside)
	}
}
