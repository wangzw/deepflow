package dashboard

import (
	"context"
	"errors"
	"testing"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
)

func blockReaderRows(t *testing.T, h *gorm.DB) int64 {
	t.Helper()
	var n int64
	if err := h.Raw("SELECT COUNT(*) FROM block_reader_rows").Scan(&n).Error; err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

func blockReaderTable(t *testing.T, opts sqlitetest.Options) *gorm.DB {
	t.Helper()
	handle := dbtest.OpenWith(t, opts).DB()
	if err := handle.Exec("CREATE TABLE block_reader_rows (id INTEGER PRIMARY KEY)").Error; err != nil {
		t.Fatalf("create table: %v", err)
	}
	return handle
}

// TestCheckTenantRefusesEmptyContext checks that a context without a tenant
// gives the sentinel itself and one with a tenant gives nil.
func TestCheckTenantRefusesEmptyContext(t *testing.T) {
	if err := checkTenant(context.Background()); !errors.Is(err, tenant.ErrNoTenantInContext) || errors.Unwrap(err) != nil {
		t.Errorf("checkTenant without a tenant = %v, want tenant.ErrNoTenantInContext itself", err)
	}
	if err := checkTenant(inTenant(t)); err != nil {
		t.Errorf("checkTenant with a tenant = %v, want nil", err)
	}
}

// TestReadInUsesCallersTransaction checks that readIn runs in the caller's
// transaction without finishing it, and refuses to run without a handle and a
// transaction.
func TestReadInUsesCallersTransaction(t *testing.T) {
	handle := blockReaderTable(t, sqlitetest.Options{})
	ctx := inTenant(t)
	errRollBack := errors.New("roll back")

	err := db.Transact(ctx, handle, func(ctx context.Context, caller *gorm.DB) error {
		var got *gorm.DB
		if err := readIn(ctx, nil, caller, func(tx *gorm.DB) error {
			got = tx
			return tx.Exec("INSERT INTO block_reader_rows (id) VALUES (1)").Error
		}); err != nil {
			t.Fatalf("readIn: %v", err)
		}
		if got == nil || got.Statement.ConnPool != caller.Statement.ConnPool {
			t.Error("fn did not run in the caller's transaction")
		}
		if err := caller.Exec("INSERT INTO block_reader_rows (id) VALUES (2)").Error; err != nil {
			t.Errorf("the caller's transaction was finished by readIn: %v", err)
		}
		if n := blockReaderRows(t, caller); n != 2 {
			t.Errorf("rows in the caller's transaction = %d, want 2", n)
		}
		return errRollBack
	})
	if !errors.Is(err, errRollBack) {
		t.Fatalf("Transact = %v, want the roll-back error", err)
	}
	if n := blockReaderRows(t, handle); n != 0 {
		t.Errorf("rows after the caller rolled back = %d, want 0: readIn committed", n)
	}

	ran := false
	if err := readIn(ctx, nil, nil, func(*gorm.DB) error {
		ran = true
		return nil
	}); err == nil || ran {
		t.Errorf("readIn with neither db nor tx: error %v, fn ran %v; want an error and no run", err, ran)
	}
}

// TestReadInOpensReadOnlyTransaction checks that with a nil tx readIn runs fn
// in a new transaction that refuses a write.
func TestReadInOpensReadOnlyTransaction(t *testing.T) {
	handle := blockReaderTable(t, sqlitetest.Options{Log: t})
	ctx := inTenant(t)

	inTx := false
	err := readIn(ctx, handle, nil, func(tx *gorm.DB) error {
		_, inTx = tx.Statement.ConnPool.(gorm.TxCommitter)
		return tx.Exec("INSERT INTO block_reader_rows (id) VALUES (1)").Error
	})
	if !inTx {
		t.Error("fn did not run in a transaction")
	}
	if err == nil {
		t.Error("a write in readIn's own transaction succeeded")
	}
	if n := blockReaderRows(t, handle); n != 0 {
		t.Errorf("rows after the refused write = %d, want 0", n)
	}
}

// TestCutTextFlattensAndCuts checks that cutText puts a text on one line and
// cuts it to the given number of characters.
func TestCutTextFlattensAndCuts(t *testing.T) {
	for _, c := range []struct {
		in   string
		n    int
		want string
	}{
		{"", 5, ""},
		{" \t\n ", 5, ""},
		{"  a\r\n\tb\x00\x07c  ", 10, "a b c"},
		{"abcde", 5, "abcde"},
		{"abcdef", 5, "abcd…"},
		{"abc defgh", 5, "abc…"},
		{"ééééé\u2028é", 6, "ééééé…"},
		{"ééé", 3, "ééé"},
		{"abc", 1, "…"},
		{"abc", 0, ""},
	} {
		if got := cutText(c.in, c.n); got != c.want {
			t.Errorf("cutText(%q, %d) = %q, want %q", c.in, c.n, got, c.want)
		}
	}
}

// TestBlockErrorKeepsCause checks that blockError names the block, keeps the
// cause for errors.Is without its text and leaves nil as nil.
func TestBlockErrorKeepsCause(t *testing.T) {
	cause := errors.New("ledger down")
	err := blockError(BlockPending, cause)
	if !errors.Is(err, cause) || err.Error() != "dashboard: read block pending" {
		t.Errorf("blockError = %v, want the block name and the cause without its text", err)
	}
	if err := blockError(BlockPending, nil); err != nil {
		t.Errorf("blockError(nil) = %v, want nil", err)
	}
}
