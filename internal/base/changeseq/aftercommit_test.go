package changeseq_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
)

const panicValue = "the writer gave up"

var errRefused = errors.New("the write is refused")

func openItems(t *testing.T) *gorm.DB {
	t.Helper()
	handle := sqlitetest.Open(t).DB()
	if err := handle.Exec("CREATE TABLE changeseq_items (id INTEGER PRIMARY KEY, name TEXT)").Error; err != nil {
		t.Fatalf("create table: %v", err)
	}
	return handle
}

func readItems(ctx context.Context, handle *gorm.DB) (int64, error) {
	var n int64
	err := dbtx.ReadOnly(ctx, handle, nil, func(q *gorm.DB) error {
		return q.Raw("SELECT COUNT(*) FROM changeseq_items").Scan(&n).Error
	})
	return n, err
}

func requireState(t *testing.T, handle *gorm.DB, s changeseq.Waiter, seq uint64, rows int64) {
	t.Helper()
	if got := s.ChangeSeq(); got != seq {
		t.Fatalf("ChangeSeq = %d, want %d", got, seq)
	}
	if n, err := readItems(t.Context(), handle); err != nil || n != rows {
		t.Fatalf("committed rows = %d, err %v; want %d", n, err, rows)
	}
}

func requireNoCarrier(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, db.ErrNoAfterCommit) {
		t.Fatalf("error = %v, want one matching db.ErrNoAfterCommit", err)
	}
}

func writeAndBump(s changeseq.Seq, name string) func(context.Context, *gorm.DB) error {
	return func(ctx context.Context, tx *gorm.DB) error {
		if err := tx.Exec("INSERT INTO changeseq_items (name) VALUES (?)", name).Error; err != nil {
			return err
		}
		return changeseq.BumpAfterCommit(ctx, s)
	}
}

func transactPanicking(ctx context.Context, handle *gorm.DB, s changeseq.Seq) (recovered any) {
	defer func() { recovered = recover() }()
	_ = db.Transact(ctx, handle, func(ctx context.Context, tx *gorm.DB) error {
		if err := writeAndBump(s, "a")(ctx, tx); err != nil {
			return err
		}
		panic(panicValue)
	})
	return nil
}

// TestBumpAfterCommitRunsAfterCommit checks that the bump runs once between the
// commit and Transact's return and wakes a waiter that then sees the row.
func TestBumpAfterCommitRunsAfterCommit(t *testing.T) {
	handle, s, ctx := openItems(t), changeseq.New(), t.Context()
	woke := make(chan error, 1)
	go func() {
		if _, err := s.WaitChange(ctx, 0); err != nil {
			woke <- err
			return
		}
		n, err := readItems(ctx, handle)
		if err == nil && n != 1 {
			err = fmt.Errorf("the re-read after waking saw %d row(s), want 1", n)
		}
		woke <- err
	}()
	time.Sleep(50 * time.Millisecond)

	err := db.Transact(ctx, handle, func(ctx context.Context, tx *gorm.DB) error {
		if werr := writeAndBump(s, "a")(ctx, tx); werr != nil {
			return werr
		}
		if got := s.ChangeSeq(); got != 0 {
			t.Errorf("ChangeSeq inside the transaction = %d, want 0", got)
		}
		select {
		case werr := <-woke:
			t.Errorf("the waiter returned before the commit: %v", werr)
		default:
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Transact: %v", err)
	}
	requireState(t, handle, s, 1, 1)
	select {
	case werr := <-woke:
		if werr != nil {
			t.Fatalf("waiter: %v", werr)
		}
	case <-time.After(bound):
		t.Fatal("the waiter did not wake after the commit")
	}
}

// TestBumpAfterCommitSkipsRollback checks that a function that returns an error
// or panics leaves no bump and no row, and that the panic reaches the caller.
func TestBumpAfterCommitSkipsRollback(t *testing.T) {
	t.Run("error", func(t *testing.T) {
		handle, s := openItems(t), changeseq.New()
		err := db.Transact(t.Context(), handle, func(ctx context.Context, tx *gorm.DB) error {
			if werr := writeAndBump(s, "a")(ctx, tx); werr != nil {
				return werr
			}
			return errRefused
		})
		if !errors.Is(err, errRefused) {
			t.Fatalf("Transact = %v, want the function's error", err)
		}
		requireState(t, handle, s, 0, 0)
	})

	t.Run("panic", func(t *testing.T) {
		handle, s := openItems(t), changeseq.New()
		if got := transactPanicking(t.Context(), handle, s); got != panicValue {
			t.Fatalf("recovered %v, want the function's panic %q", got, panicValue)
		}
		requireState(t, handle, s, 0, 0)
	})
}

// TestBumpAfterCommitFollowsSavepoints checks that a bump registered in a
// db.Transact savepoint follows that savepoint and the outermost transaction.
func TestBumpAfterCommitFollowsSavepoints(t *testing.T) {
	t.Run("savepoint rolls back", func(t *testing.T) {
		handle, outer, inner := openItems(t), changeseq.New(), changeseq.New()
		err := db.Transact(t.Context(), handle, func(ctx context.Context, tx *gorm.DB) error {
			if werr := writeAndBump(outer, "outer")(ctx, tx); werr != nil {
				return werr
			}
			serr := db.Transact(ctx, tx, func(ctx context.Context, tx *gorm.DB) error {
				if werr := writeAndBump(inner, "inner")(ctx, tx); werr != nil {
					return werr
				}
				return errRefused
			})
			if !errors.Is(serr, errRefused) {
				return fmt.Errorf("savepoint answered %w, want its function's error", serr)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("Transact: %v", err)
		}
		requireState(t, handle, outer, 1, 1)
		if got := inner.ChangeSeq(); got != 0 {
			t.Fatalf("rolled-back savepoint's ChangeSeq = %d, want 0", got)
		}
	})

	t.Run("savepoint commits", func(t *testing.T) {
		handle, s := openItems(t), changeseq.New()
		err := db.Transact(t.Context(), handle, func(ctx context.Context, tx *gorm.DB) error {
			if serr := db.Transact(ctx, tx, writeAndBump(s, "inner")); serr != nil {
				return serr
			}
			if got := s.ChangeSeq(); got != 0 {
				t.Errorf("ChangeSeq after the savepoint committed = %d, want 0 until the outermost commit", got)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("Transact: %v", err)
		}
		requireState(t, handle, s, 1, 1)
	})

	t.Run("outermost rolls back", func(t *testing.T) {
		handle, s := openItems(t), changeseq.New()
		err := db.Transact(t.Context(), handle, func(ctx context.Context, tx *gorm.DB) error {
			if serr := db.Transact(ctx, tx, writeAndBump(s, "inner")); serr != nil {
				return serr
			}
			return errRefused
		})
		if !errors.Is(err, errRefused) {
			t.Fatalf("Transact = %v, want the function's error", err)
		}
		requireState(t, handle, s, 0, 0)
	})
}

// TestBumpAfterCommitWithoutCarrier checks that registering outside a
// transaction db.Transact began is refused with db.ErrNoAfterCommit, and that
// returning the refusal leaves no bump and no row.
func TestBumpAfterCommitWithoutCarrier(t *testing.T) {
	t.Run("background context", func(t *testing.T) {
		handle, s := openItems(t), changeseq.New()
		err := changeseq.BumpAfterCommit(context.Background(), s)
		requireNoCarrier(t, err)
		if want := db.AfterCommit(context.Background(), func(context.Context) {}); err.Error() != want.Error() {
			t.Fatalf("error = %q, want db.AfterCommit's %q unchanged", err, want)
		}
		err = db.Transact(t.Context(), handle, func(_ context.Context, tx *gorm.DB) error {
			return writeAndBump(s, "a")(context.Background(), tx)
		})
		requireNoCarrier(t, err)
		requireState(t, handle, s, 0, 0)
	})

	t.Run("GORM transaction", func(t *testing.T) {
		handle, s := openItems(t), changeseq.New()
		//archtest:allow-direct-tx proves that a transaction db.Transact did not open refuses the bump
		err := handle.WithContext(t.Context()).Transaction(func(tx *gorm.DB) error {
			return writeAndBump(s, "a")(tx.Statement.Context, tx)
		})
		requireNoCarrier(t, err)
		requireState(t, handle, s, 0, 0)
	})

	// Pins speed's contract: a transaction opened on a PrepareStmt session
	// cannot register after-commit work and returns ErrNoAfterCommit.
	t.Run("Transact on a PrepareStmt session", func(t *testing.T) {
		handle, s := openItems(t), changeseq.New()
		err := db.Transact(t.Context(), handle, func(ctx context.Context, tx *gorm.DB) error {
			return db.Transact(ctx, tx.Session(&gorm.Session{PrepareStmt: true}), writeAndBump(s, "a"))
		})
		requireNoCarrier(t, err)
		requireState(t, handle, s, 0, 0)
	})
}

// TestNoChangeMissedByReader checks that a reader taking ChangeSeq before each
// read and waiting from it sees every row concurrent writers commit.
func TestNoChangeMissedByReader(t *testing.T) {
	handle, s := openItems(t), changeseq.New()
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	defer cancel()
	const writers, rowsEach = 4, 10
	const total = writers * rowsEach

	read := make(chan error, 1)
	go func() {
		for {
			seen := s.ChangeSeq()
			n, err := readItems(ctx, handle)
			if err != nil || n == total {
				read <- err
				return
			}
			if _, err = s.WaitChange(ctx, seen); err != nil {
				read <- fmt.Errorf("waiting after %d of %d rows: %w", n, total, err)
				return
			}
		}
	}()

	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for i := range rowsEach {
				if err := db.Transact(ctx, handle, writeAndBump(s, fmt.Sprintf("w%d-%d", w, i))); err != nil {
					t.Errorf("writer %d: %v", w, err)
					return
				}
			}
		})
	}
	wg.Wait()
	if err := <-read; err != nil {
		t.Fatalf("reader: %v", err)
	}
	requireState(t, handle, s, total, total)
}
