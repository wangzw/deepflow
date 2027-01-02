//go:build flowbench

package flowe2e_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/assembly"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// benchShared is the seed of size L that the benchmarks share: written once
// per test binary by the first test that asks for it, into a SQLite file
// under dir, which TestMain creates and removes.
var benchShared struct {
	once sync.Once
	dir  string
	// file is the seed's SQLite file and seed what seedBench wrote; both stay
	// empty when the seeding failed.
	file string
	seed *benchSeed
}

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "flowbench-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "flowbench: creating the seed's directory: %v\n", err)
		os.Exit(1)
	}
	benchShared.dir = dir
	code := m.Run()
	if rmErr := os.RemoveAll(dir); rmErr != nil {
		fmt.Fprintf(os.Stderr, "flowbench: removing the seed's directory: %v\n", rmErr)
		code = max(code, 1)
	}
	os.Exit(code)
}

// benchRig returns a rig over a copy of the shared seed's SQLite file, with
// its clock reading the seed's last write, and the seed, which the caller
// must not change. The first call writes the seed with t and fails t when
// that fails; every later call then fails its own t.
func benchRig(t testing.TB) (rig, *benchSeed) {
	t.Helper()
	benchShared.once.Do(func() {
		r := newRig(t)
		seed := seedBench(t, r, benchSizeL, benchSeedWord)
		file := filepath.Join(benchShared.dir, "seed.db")
		if err := r.DB.Exec("VACUUM INTO ?", file).Error; err != nil {
			t.Fatalf("writing the seed's SQLite file: %v", err)
		}
		benchShared.file, benchShared.seed = file, seed
	})
	if benchShared.seed == nil {
		t.Fatalf("the shared seed was not written: the first test that asked for it failed")
	}
	raw, err := os.ReadFile(benchShared.file)
	if err != nil {
		t.Fatalf("reading the seed's SQLite file: %v", err)
	}
	database := filepath.Join(t.TempDir(), "deepflow.db")
	if err = os.WriteFile(database, raw, 0o600); err != nil {
		t.Fatalf("copying the seed's SQLite file: %v", err)
	}
	r := newRig(t, func(s *rigSettings) { s.database = database })
	r.Clock.Set(benchShared.seed.now)
	return r, benchShared.seed
}

// TestBenchSeedCopiesApart checks that a write to one copy of the shared seed
// shows in neither the seed nor another copy: after a hold is placed on a unit
// in one copy, a copy made later has one hold fewer on it.
func TestBenchSeedCopiesApart(t *testing.T) {
	ctx := tenanttest.Enter(t, t.Context(), tenantID)
	first, seed := benchRig(t)
	unit := seed.projects[0].open[0].id
	hold := port.PlaceHold{Item: unit, Reason: string(flow.HoldAwaitingArchitect), Detail: "copy hold", By: engine}
	err := db.Transact(ctx, first.DB, func(ctx context.Context, tx *gorm.DB) error {
		_, err := assembly.NewLedger(first.DB, first.Ledger).Write(ctx, tx, hold)
		return err
	})
	if err != nil {
		t.Fatalf("placing a hold in the first copy: %v", err)
	}
	second, _ := benchRig(t)
	holds := func(r rig) int {
		t.Helper()
		v, err := assembly.NewLedger(r.DB, r.Ledger).Units(ctx, nil, []ids.ItemID{unit})
		if err != nil {
			t.Fatalf("reading the unit: %v", err)
		}
		return len(v[0].Holds)
	}
	if got, later := holds(first), holds(second); got != later+1 {
		t.Errorf("holds on the unit: %d in the copy written to, %d in a later copy, want one more in the first", got, later)
	}
}
