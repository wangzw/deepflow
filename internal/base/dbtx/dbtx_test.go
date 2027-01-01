package dbtx_test

import (
	"context"
	"errors"
	"testing"

	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
)

func openDB(t *testing.T) *gorm.DB {
	t.Helper()
	handle := sqlitetest.Open(t).DB()
	if err := handle.Exec("CREATE TABLE dbtx_items (id INTEGER PRIMARY KEY, name TEXT)").Error; err != nil {
		t.Fatalf("create table: %v", err)
	}
	return handle
}

func count(t *testing.T, h *gorm.DB) int64 {
	t.Helper()
	var n int64
	if err := h.Raw("SELECT COUNT(*) FROM dbtx_items").Scan(&n).Error; err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

func TestReadOnlyUsesCallerTx(t *testing.T) {
	handle := openDB(t)
	tx := handle.Begin()
	if tx.Error != nil {
		t.Fatal(tx.Error)
	}
	defer tx.Rollback()
	if err := tx.Exec("INSERT INTO dbtx_items (name) VALUES ('a')").Error; err != nil {
		t.Fatal(err)
	}

	var seen int64
	err := dbtx.ReadOnly(context.Background(), handle, tx, func(q *gorm.DB) error {
		seen = count(t, q)
		return nil
	})
	if err != nil {
		t.Fatalf("ReadOnly: %v", err)
	}
	if seen != 1 {
		t.Fatalf("uncommitted row seen = %d, want 1", seen)
	}
	if err := tx.Exec("INSERT INTO dbtx_items (name) VALUES ('b')").Error; err != nil {
		t.Fatalf("caller's transaction was finished by ReadOnly: %v", err)
	}
}

func TestReadOnlyOpensReadOnlyTx(t *testing.T) {
	handle := openDB(t)
	ctx := context.Background()

	err := dbtx.ReadOnly(ctx, handle, nil, func(q *gorm.DB) error {
		return q.Exec("INSERT INTO dbtx_items (name) VALUES ('a')").Error
	})
	if err == nil {
		t.Fatal("write in a read-only transaction succeeded")
	}
	if n := count(t, handle); n != 0 {
		t.Fatalf("rows after refused write = %d, want 0", n)
	}

	if err := dbtx.ReadOnly(ctx, handle, nil, func(q *gorm.DB) error {
		count(t, q)
		return nil
	}); err != nil {
		t.Fatalf("read: %v", err)
	}
	if err := handle.Transaction(func(w *gorm.DB) error {
		return w.Exec("INSERT INTO dbtx_items (name) VALUES ('b')").Error
	}); err != nil {
		t.Fatalf("write transaction after ReadOnly: %v", err)
	}
	if n := count(t, handle); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}

func TestReadOnlyReturnsFnError(t *testing.T) {
	handle := openDB(t)
	want := errors.New("boom")

	got := dbtx.ReadOnly(context.Background(), handle, nil, func(*gorm.DB) error { return want })
	if !errors.Is(got, want) || got.Error() != want.Error() {
		t.Fatalf("error = %v, want the same error unchanged", got)
	}

	tx := handle.Begin()
	defer tx.Rollback()
	got = dbtx.ReadOnly(context.Background(), handle, tx, func(*gorm.DB) error { return want })
	if !errors.Is(got, want) || got.Error() != want.Error() {
		t.Fatalf("error with caller tx = %v, want the same error unchanged", got)
	}
}

func TestReadOnlyRejectsNonTransaction(t *testing.T) {
	handle := openDB(t)
	called := false
	err := dbtx.ReadOnly(context.Background(), handle, handle, func(*gorm.DB) error {
		called = true
		return nil
	})
	if !errors.Is(err, dbtx.ErrNotTransaction) {
		t.Fatalf("error = %v, want ErrNotTransaction", err)
	}
	if called {
		t.Fatal("fn was called")
	}
}

func TestReadOnlyRefusesTransactionAsDB(t *testing.T) {
	handle := openDB(t)
	tx := handle.Begin()
	if tx.Error != nil {
		t.Fatal(tx.Error)
	}
	defer tx.Rollback()

	called := false
	err := dbtx.ReadOnly(context.Background(), tx, nil, func(*gorm.DB) error {
		called = true
		return nil
	})
	if !errors.Is(err, dbtx.ErrInTransaction) {
		t.Fatalf("error = %v, want ErrInTransaction", err)
	}
	if called {
		t.Fatal("fn was called")
	}
}
