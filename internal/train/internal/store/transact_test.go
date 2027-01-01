package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/train"
)

func openSeqStore(t *testing.T) (*Store, tenants) {
	t.Helper()
	tn := openTenants(t)
	s, err := New(Config{DB: tn.db, Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s, tn
}

// writeBase stores a base check result for base through the write guard, as
// a write function does.
func writeBase(ctx context.Context, s *Store, tx *gorm.DB, base train.Commit) error {
	return s.write(ctx, tx, "write base "+string(base), func(tx *gorm.DB) error {
		return tx.Create(&baseCheckRow{ProjectID: projA, Base: base, CommandDigest: "digest", RecordedAt: schemaEpoch}).Error
	})
}

func storedBases(t *testing.T, tn tenants) []train.Commit {
	t.Helper()
	var bases []train.Commit
	if err := tn.db.WithContext(tn.first).Model(&baseCheckRow{}).Order("base").Pluck("base", &bases).Error; err != nil {
		t.Fatalf("read the stored bases: %v", err)
	}
	return bases
}

// TestTransactBumpsOnceAfterWrite checks that two writes in one Transact grow
// the change sequence by one, after the commit and not before.
func TestTransactBumpsOnceAfterWrite(t *testing.T) {
	s, tn := openSeqStore(t)
	err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		for _, base := range []train.Commit{"b2", "b1"} {
			if err := writeBase(ctx, s, tx, base); err != nil {
				return err
			}
		}
		if got := s.ChangeSeq(); got != 0 {
			t.Errorf("sequence inside Transact = %d, want 0", got)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Transact: %v", err)
	}
	if got := s.ChangeSeq(); got != 1 {
		t.Errorf("sequence after Transact = %d, want 1", got)
	}
	if got := storedBases(t, tn); !slices.Equal(got, []train.Commit{"b1", "b2"}) {
		t.Errorf("stored bases = %v, want [b1 b2]", got)
	}
}

// TestTransactWithoutWriteDoesNotBump checks that a Transact that only reads,
// or whose one write failed, leaves the change sequence unchanged.
func TestTransactWithoutWriteDoesNotBump(t *testing.T) {
	s, tn := openSeqStore(t)
	insertRow(t, tn.db.WithContext(tn.first), baseCheckRow{ProjectID: projA, Base: "b1", CommandDigest: "digest", RecordedAt: schemaEpoch})
	for _, c := range []struct {
		name string
		fn   func(ctx context.Context, tx *gorm.DB) error
	}{
		{"reads only", func(ctx context.Context, tx *gorm.DB) error {
			_, err := s.Project(ctx, tx, projA)
			return err
		}},
		{"a failed write", func(ctx context.Context, tx *gorm.DB) error {
			if err := writeBase(ctx, s, tx, "b1"); !errors.Is(err, gorm.ErrDuplicatedKey) {
				t.Errorf("the clashing write returned %v, want gorm.ErrDuplicatedKey", err)
			}
			return nil
		}},
	} {
		if err := s.Transact(tn.first, c.fn); err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
		if got := s.ChangeSeq(); got != 0 {
			t.Errorf("%s: sequence = %d, want 0", c.name, got)
		}
	}
}

// TestTransactRollbackDoesNotBump checks that Transact returns fn's error
// unchanged, rolls back fn's writes and leaves the change sequence unchanged.
func TestTransactRollbackDoesNotBump(t *testing.T) {
	s, tn := openSeqStore(t)
	failed := errors.New("fn failed")
	err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		if err := writeBase(ctx, s, tx, "b1"); err != nil {
			return err
		}
		return failed
	})
	if !errors.Is(err, failed) || err.Error() != failed.Error() {
		t.Errorf("Transact = %v, want fn's error unchanged", err)
	}
	if got := storedBases(t, tn); len(got) != 0 {
		t.Errorf("stored bases after the rollback = %v, want none", got)
	}
	if got := s.ChangeSeq(); got != 0 {
		t.Errorf("sequence = %d, want 0", got)
	}
}

// TestNestedTransactBumps checks that a nested Transact is a savepoint whose
// write grows the change sequence only once the savepoint and the outermost
// transaction have committed, and that a rolled-back savepoint keeps the
// outer write's growth.
func TestNestedTransactBumps(t *testing.T) {
	errInner, errOuter := errors.New("savepoint failed"), errors.New("outer failed")
	for _, c := range []struct {
		name               string
		outerWrites        bool
		innerErr, outerErr error
		bases              []train.Commit
		seq                uint64
	}{
		{"savepoint rolls back", true, errInner, nil, []train.Commit{"outer"}, 1},
		{"savepoint with the only write rolls back", false, errInner, nil, nil, 0},
		{"savepoint commits", true, nil, nil, []train.Commit{"inner", "outer"}, 2},
		{"outermost rolls back after the savepoint committed", true, nil, errOuter, nil, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, tn := openSeqStore(t)
			err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
				if c.outerWrites {
					if err := writeBase(ctx, s, tx, "outer"); err != nil {
						return err
					}
				}
				err := s.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
					if err := writeBase(ctx, s, tx, "inner"); err != nil {
						return err
					}
					return c.innerErr
				})
				if !errors.Is(err, c.innerErr) {
					t.Errorf("nested Transact = %v, want %v", err, c.innerErr)
				}
				if got := s.ChangeSeq(); got != 0 {
					t.Errorf("sequence before the outermost commit = %d, want 0", got)
				}
				return c.outerErr
			})
			if !errors.Is(err, c.outerErr) {
				t.Fatalf("Transact = %v, want %v", err, c.outerErr)
			}
			if got := storedBases(t, tn); !slices.Equal(got, c.bases) {
				t.Errorf("stored bases = %v, want %v", got, c.bases)
			}
			if got := s.ChangeSeq(); got != c.seq {
				t.Errorf("sequence = %d, want %d", got, c.seq)
			}
		})
	}
}

// TestWriteOutsideTransactRefused checks that a write refuses, with
// ErrOutsideTransact and without running, a context that is not from this
// store's running Transact and a handle outside that Transact's transaction.
func TestWriteOutsideTransactRefused(t *testing.T) {
	s, tn := openSeqStore(t)
	other, err := New(Config{DB: tn.db, Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	var ran bool
	probe := func(ctx context.Context, tx *gorm.DB) error {
		return s.write(ctx, tx, "probe", func(*gorm.DB) error {
			ran = true
			return nil
		})
	}
	check := func(name string, err error) {
		t.Helper()
		if !errors.Is(err, ErrOutsideTransact) || ran {
			t.Errorf("%s: error %v, ran %t; want ErrOutsideTransact without running", name, err, ran)
		}
		ran = false
	}

	check("a plain tenant context", probe(tn.first, tn.db.WithContext(tn.first)))
	if err := other.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		check("another store's Transact", probe(ctx, tx))
		return nil
	}); err != nil {
		t.Fatalf("Transact of the other store: %v", err)
	}
	var keptCtx context.Context
	var keptTx *gorm.DB
	if err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		check("a handle outside the transaction", probe(ctx, tn.db.WithContext(ctx)))
		check("no handle", probe(ctx, nil))
		keptCtx, keptTx = ctx, tx
		return nil
	}); err != nil {
		t.Fatalf("Transact: %v", err)
	}
	check("a context kept after its Transact returned", probe(keptCtx, keptTx))
	if s.ChangeSeq() != 0 || other.ChangeSeq() != 0 {
		t.Errorf("sequences = %d and %d, want 0", s.ChangeSeq(), other.ChangeSeq())
	}
}

// TestNumbersFollowCommitOrder checks that numbers taken from one project's
// event counter by concurrent transactions are distinct, without gaps, and
// committed in number order, so that a reader reading after the last number
// it saw never misses a smaller one; a busy database fails the test.
func TestNumbersFollowCommitOrder(t *testing.T) {
	s, tn := openSeqStore(t)
	take := func(ctx context.Context, tx *gorm.DB, n int64) (int64, error) {
		var first int64
		err := s.write(ctx, tx, "take numbers", func(tx *gorm.DB) error {
			var err error
			if first, err = allocate(tx, projA, eventSeqCounter, n); err != nil {
				return err
			}
			for seq := first; seq < first+n; seq++ {
				row, err := newEventRow(train.Event{
					Project: projA, Seq: seq, Kind: train.EventTargetRecovered, At: schemaEpoch,
					Payload: train.TargetRecoveredPayload{Target: "main", PassedCommit: "passed"},
				})
				if err != nil {
					return err
				}
				if err := tx.Create(&row).Error; err != nil {
					return err
				}
			}
			return nil
		})
		return first, err
	}
	if err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		_, err := take(ctx, tx, 0)
		return err
	}); !errors.Is(err, ErrInvalid) {
		t.Errorf("taking no numbers: %v, want ErrInvalid", err)
	}

	done, readerErr := make(chan struct{}), make(chan error, 1)
	var seen int64
	go func() {
		readerErr <- func() error {
			for {
				var last bool
				select {
				case <-done:
					last = true
				default:
				}
				events, err := s.Events(tn.first, nil, projA, seen, 1000)
				if err != nil {
					return err
				}
				for i, e := range events {
					if e.Seq != seen+int64(i)+1 {
						return fmt.Errorf("after event %d the reader saw event %d: a smaller number committed later", seen+int64(i), e.Seq)
					}
				}
				seen += int64(len(events))
				if last {
					return nil
				}
			}
		}()
	}()

	const writers, rounds = 12, 8
	var (
		mu    sync.Mutex
		taken []int64
		wg    sync.WaitGroup
	)
	for w := range writers {
		wg.Go(func() {
			for r := range rounds {
				n, first := int64(1+(w+r)%3), int64(0)
				err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) (err error) {
					first, err = take(ctx, tx, n)
					return err
				})
				if err != nil {
					t.Errorf("writer %d, round %d: %v", w, r, err)
					return
				}
				mu.Lock()
				for seq := first; seq < first+n; seq++ {
					taken = append(taken, seq)
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	close(done)
	if err := <-readerErr; err != nil {
		t.Fatalf("reader: %v", err)
	}
	slices.Sort(taken)
	for i, seq := range taken {
		if seq != int64(i)+1 {
			t.Fatalf("numbers taken = %v, want 1 to %d once each", taken, len(taken))
		}
	}
	if seen != int64(len(taken)) {
		t.Errorf("the reader saw %d events, want %d", seen, len(taken))
	}
	p, err := s.Project(tn.first, nil, projA)
	if err != nil || p.Counters.NextEventSeq != int64(len(taken))+1 {
		t.Errorf("next event number = %d, error %v; want %d", p.Counters.NextEventSeq, err, len(taken)+1)
	}
	if got := s.ChangeSeq(); got != writers*rounds {
		t.Errorf("sequence = %d, want %d", got, writers*rounds)
	}
}

// checkRace runs insertOrGet of rows[0] and rows[1], which have the same
// values in key, in two concurrent transactions, checks that exactly one
// inserted and that both returned the one row stored, and returns that row.
func checkRace[R any](t *testing.T, s *Store, tn tenants, key uniqueKey, rows [2]R) R {
	t.Helper()
	var (
		got      [2]R
		inserted [2]bool
		errs     [2]error
		wg       sync.WaitGroup
	)
	start := make(chan struct{})
	for i := range rows {
		wg.Go(func() {
			<-start
			errs[i] = s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
				return s.write(ctx, tx, "insert or get", func(tx *gorm.DB) (err error) {
					got[i], inserted[i], err = insertOrGet(tx, rows[i], key)
					return err
				})
			})
		})
	}
	close(start)
	wg.Wait()
	var stored []R
	if err := tn.db.WithContext(tn.first).Find(&stored).Error; err != nil {
		t.Fatalf("read the stored %T rows: %v", rows[0], err)
	}
	if errs[0] != nil || errs[1] != nil || inserted[0] == inserted[1] || len(stored) != 1 {
		t.Fatalf("%T: errors %v, inserted %v, %d rows stored; want one insert and one row", rows[0], errs, inserted, len(stored))
	}
	for i := range got {
		checkRecord(t, fmt.Sprintf("%T returned to transaction %d", rows[i], i), got[i], stored[0])
	}
	return stored[0]
}

// TestInsertOrGetRace checks that two transactions inserting rows with the
// same primary key, or the same values in a partial unique index, leave one
// row and both return it, and that a clash on another unique key is the
// database's error, which asConflict turns into ErrConflict.
func TestInsertOrGetRace(t *testing.T) {
	s, tn := openSeqStore(t)
	checkRace(t, s, tn, uniqueKey{columns: []string{"project_id", "base", "command_digest"}}, [2]baseCheckRow{
		{ProjectID: projA, Base: "b1", CommandDigest: "digest", Passed: true, RecordedAt: minutes(1)},
		{ProjectID: projA, Base: "b1", CommandDigest: "digest", FailureSummary: "lint failed", RecordedAt: minutes(2)},
	})
	openKey := uniqueKey{columns: []string{"project_id", "target", "reason"}, where: "ended_at IS NULL"}
	period := checkRace(t, s, tn, openKey, [2]periodRow{
		samplePeriod(projA, 1, "main", train.UnavailablePaused),
		samplePeriod(projA, 2, "main", train.UnavailablePaused),
	})

	err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		return s.write(ctx, tx, "insert a period", func(tx *gorm.DB) error {
			_, _, err := insertOrGet(tx, samplePeriod(projA, period.No, "release", train.UnavailablePaused), openKey)
			return err
		})
	})
	if !errors.Is(err, gorm.ErrDuplicatedKey) {
		t.Fatalf("insertOrGet clashing on the period number: %v, want gorm.ErrDuplicatedKey", err)
	}
	if got := asConflict(err, "number taken"); !errors.Is(got, ErrConflict) || errors.Is(got, gorm.ErrDuplicatedKey) {
		t.Errorf("asConflict of a clash = %v, want ErrConflict alone", got)
	}
	busy := fmt.Errorf("insert: %w", db.ErrBusy)
	if got := asConflict(busy, "number taken"); !errors.Is(got, db.ErrBusy) || errors.Is(got, ErrConflict) {
		t.Errorf("asConflict of a busy database = %v, want it unchanged", got)
	}
}
