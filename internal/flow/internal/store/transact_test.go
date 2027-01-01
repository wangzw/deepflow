package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storetest"
)

var errFn = errors.New("fn failed")

func newSeqStore(t *testing.T, handle *gorm.DB) *Store {
	t.Helper()
	s, err := New(Config{DB: handle, Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s
}

// addInput is a write function as the store's are: it adds an input of project
// with the project's next number and returns the number.
func addInput(ctx context.Context, s *Store, tx *gorm.DB, project ids.ProjectID) (int64, error) {
	var seq int64
	err := s.write(ctx, tx, "input", func(tx *gorm.DB) error {
		n, err := nextNumber(tx, &inputRow{}, "seq", "project_id = ?", project)
		if err != nil {
			return err
		}
		seq = n
		return tx.Create(&inputRow{Input: Input{Project: project, Seq: n, Kind: "test", Identity: fmt.Sprint(n), At: epoch}}).Error
	})
	return seq, err
}

// addResult is a write function as the store's are: it adds a control result
// with the tenant's next position and returns the position.
func addResult(ctx context.Context, s *Store, tx *gorm.DB, project ids.ProjectID, id string) (int64, error) {
	var position int64
	err := s.write(ctx, tx, "control result", func(tx *gorm.DB) error {
		n, err := nextNumber(tx, &controlResultRow{}, "position", "")
		if err != nil {
			return err
		}
		position = n
		return tx.Create(&controlResultRow{ControlResult: ControlResult{
			ID: ids.IdempotencyKey(id), Project: project, Kind: "test", CreatedAt: epoch, UpdatedAt: epoch, Position: n,
		}}).Error
	})
	return position, err
}

func inputSeqs(t *testing.T, ctx context.Context, s *Store, project ids.ProjectID) []int64 {
	t.Helper()
	ins, err := s.Inputs(ctx, nil, project, 0, 1000)
	if err != nil {
		t.Fatalf("Inputs: %v", err)
	}
	seqs := make([]int64, len(ins))
	for i, in := range ins {
		seqs[i] = in.Seq
	}
	return seqs
}

func checkSeq(t *testing.T, when string, s *Store, want uint64) {
	t.Helper()
	if got := s.ChangeSeq(); got != want {
		t.Errorf("%s: change sequence %d, want %d", when, got, want)
	}
}

// TestTransactBumpsOnceAfterWrite checks that two writes in one Transact
// increment the change sequence once, after the commit.
func TestTransactBumpsOnceAfterWrite(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		for range 2 {
			if _, err := addInput(ctx, s, tx, projectA); err != nil {
				return err
			}
		}
		checkSeq(t, "inside Transact", s, 0)
		return nil
	})
	if err != nil {
		t.Fatalf("Transact: %v", err)
	}
	checkSeq(t, "after Transact", s, 1)
	if got := inputSeqs(t, tn.first, s, projectA); !slices.Equal(got, []int64{1, 2}) {
		t.Errorf("inputs %v, want [1 2]", got)
	}
}

// TestTransactWithoutWriteDoesNotBump checks that a Transact that only reads
// and whose one write failed leaves the change sequence as it was.
func TestTransactWithoutWriteDoesNotBump(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	seed(t, tn.db.WithContext(tn.first), &inputRow{Input: Input{Project: projectA, Seq: 1, Kind: "test", Identity: "1", At: epoch}})
	err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		if _, err := s.Inputs(ctx, tx, projectA, 0, 10); err != nil {
			return err
		}
		err := s.write(ctx, tx, "input", func(tx *gorm.DB) error {
			return tx.Create(&inputRow{Input: Input{Project: projectA, Seq: 2, Kind: "test", Identity: "1", At: epoch}}).Error
		})
		if !errors.Is(err, gorm.ErrDuplicatedKey) {
			t.Errorf("write of a stored identity: %v, want gorm.ErrDuplicatedKey", err)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Transact: %v", err)
	}
	checkSeq(t, "after Transact", s, 0)
}

// TestTransactRollbackDoesNotBump checks that Transact returns fn's error
// unchanged, drops fn's rows and leaves the change sequence as it was.
func TestTransactRollbackDoesNotBump(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		if _, err := addInput(ctx, s, tx, projectA); err != nil {
			return err
		}
		return errFn
	})
	if !errors.Is(err, errFn) || err.Error() != errFn.Error() {
		t.Errorf("Transact: %v, want fn's error unchanged", err)
	}
	if got := inputSeqs(t, tn.first, s, projectA); len(got) != 0 {
		t.Errorf("inputs %v after the rollback, want none", got)
	}
	checkSeq(t, "after the rollback", s, 0)
}

// TestNestedTransactBumps checks that a Transact nested in another is a
// savepoint with a registration of its own: dropped when the savepoint rolls
// back, without touching the outer one, and run only after the outermost
// commit when it commits.
func TestNestedTransactBumps(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	for i, c := range []struct {
		name string
		// before and after say whether the outer Transact writes before and
		// after the nested one.
		before, after          bool
		innerFails, outerFails bool
		rows                   int
		bumps                  uint64
	}{
		{name: "outer writes, savepoint rolls back", before: true, innerFails: true, rows: 1, bumps: 1},
		{name: "savepoint rolls back, outer writes", after: true, innerFails: true, rows: 1, bumps: 1},
		{name: "only the savepoint writes", rows: 1, bumps: 1},
		{name: "only the savepoint writes and rolls back", innerFails: true},
		{name: "savepoint commits, outer rolls back", outerFails: true},
	} {
		project := ids.ProjectID(fmt.Sprintf("project-%d", i))
		start := s.ChangeSeq()
		var wantInner, wantOuter error
		if c.innerFails {
			wantInner = errFn
		}
		if c.outerFails {
			wantOuter = errFn
		}
		err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
			if c.before {
				if _, err := addInput(ctx, s, tx, project); err != nil {
					return err
				}
			}
			innerErr := s.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
				if _, err := addInput(ctx, s, tx, project); err != nil {
					return err
				}
				return wantInner
			})
			if !errors.Is(innerErr, wantInner) {
				t.Errorf("%s: nested Transact: %v, want %v", c.name, innerErr, wantInner)
			}
			checkSeq(t, c.name+": after the nested Transact", s, start)
			if c.after {
				if _, err := addInput(ctx, s, tx, project); err != nil {
					return err
				}
			}
			return wantOuter
		})
		if !errors.Is(err, wantOuter) {
			t.Errorf("%s: Transact: %v, want %v", c.name, err, wantOuter)
		}
		if got := inputSeqs(t, tn.first, s, project); len(got) != c.rows {
			t.Errorf("%s: inputs %v, want %d", c.name, got, c.rows)
		}
		checkSeq(t, c.name+": after Transact", s, start+c.bumps)
	}
}

// TestWriteOutsideTransactRefused checks that a write refuses a ctx that is not
// from an open Transact of its store, and a tx that is not that Transact's own
// transaction, without running a statement.
func TestWriteOutsideTransactRefused(t *testing.T) {
	tn := openTenants(t)
	farDB := storetest.Open(t)
	s, other, far := newSeqStore(t, tn.db), newSeqStore(t, tn.db), newSeqStore(t, farDB)
	var statements atomic.Int64
	for _, handle := range []*gorm.DB{tn.db, farDB} {
		cb := handle.Callback()
		for _, p := range []interface {
			Register(name string, fn func(*gorm.DB)) error
		}{cb.Create(), cb.Query(), cb.Update(), cb.Delete(), cb.Row(), cb.Raw()} {
			if err := p.Register("test:statements", func(*gorm.DB) { statements.Add(1) }); err != nil {
				t.Fatalf("register the statement counter: %v", err)
			}
		}
	}
	var endedCtx context.Context
	var endedTx *gorm.DB
	if err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		endedCtx, endedTx = ctx, tx
		return nil
	}); err != nil {
		t.Fatalf("Transact: %v", err)
	}
	inTransact := func(store *Store, write func(ctx context.Context, tx *gorm.DB) error) error {
		return store.Transact(tn.first, write)
	}
	for _, c := range []struct {
		name  string
		write func() error
	}{
		{"plain tenant context", func() error {
			_, err := addInput(tn.first, s, tn.db.WithContext(tn.first), projectA)
			return err
		}},
		{"another store's Transact", func() error {
			return inTransact(other, func(ctx context.Context, tx *gorm.DB) error {
				_, err := addInput(ctx, s, tx, projectA)
				return err
			})
		}},
		{"a Transact that returned", func() error {
			_, err := addInput(endedCtx, s, endedTx, projectA)
			return err
		}},
		{"an open Transact with the transaction of one that returned", func() error {
			return inTransact(s, func(ctx context.Context, _ *gorm.DB) error {
				_, err := addInput(ctx, s, endedTx, projectA)
				return err
			})
		}},
		{"an open Transact with an open transaction on another database", func() error {
			return far.Transact(tn.first, func(_ context.Context, farTx *gorm.DB) error {
				return inTransact(s, func(ctx context.Context, _ *gorm.DB) error {
					_, err := addInput(ctx, s, farTx, projectA)
					return err
				})
			})
		}},
		{"a handle that is not a transaction", func() error {
			return inTransact(s, func(ctx context.Context, _ *gorm.DB) error {
				_, err := addInput(ctx, s, tn.db, projectA)
				return err
			})
		}},
		{"no handle", func() error {
			return inTransact(s, func(ctx context.Context, _ *gorm.DB) error {
				_, err := addInput(ctx, s, nil, projectA)
				return err
			})
		}},
	} {
		before := statements.Load()
		if err := c.write(); !errors.Is(err, ErrOutsideTransact) {
			t.Errorf("%s: %v, want ErrOutsideTransact", c.name, err)
		}
		if n := statements.Load() - before; n != 0 {
			t.Errorf("%s: %d statements ran", c.name, n)
		}
	}
	checkSeq(t, "after the refused writes", s, 0)
	if got := inputSeqs(t, tn.first, s, projectA); len(got) != 0 {
		t.Errorf("inputs %v, want none", got)
	}
}

// TestNumbersFollowCommitOrder checks that concurrent Transacts allocate
// numbers in a project and positions in the tenant that are distinct and
// without gaps, and that a reader going on from the last position it saw never
// finds a smaller one later.
func TestNumbersFollowCommitOrder(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	const writers, each = 8, 15
	const total = writers * each
	done := make(chan struct{})
	var reader sync.WaitGroup
	reader.Go(func() {
		var last int64
		for finished := false; !finished; {
			select {
			case <-done:
				finished = true
			default:
			}
			recs, _, err := s.ControlResultsAfter(tn.first, nil, last, total)
			if err != nil {
				t.Errorf("read after %d: %v", last, err)
				return
			}
			for _, r := range recs {
				if r.Position != last+1 {
					t.Errorf("read after %d: position %d came first", last, r.Position)
					return
				}
				last = r.Position
			}
		}
		if last != total {
			t.Errorf("the reader saw positions up to %d, want %d", last, total)
		}
	})
	var writes sync.WaitGroup
	for w := range writers {
		writes.Go(func() {
			for i := range each {
				project := []ids.ProjectID{projectA, projectB}[i%2]
				err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
					if _, err := addInput(ctx, s, tx, projectA); err != nil {
						return err
					}
					_, err := addResult(ctx, s, tx, project, fmt.Sprintf("result-%02d-%02d", each-i, w))
					return err
				})
				if err != nil {
					t.Errorf("writer %d, write %d: %v", w, i, err)
					return
				}
			}
		})
	}
	writes.Wait()
	close(done)
	reader.Wait()

	want := make([]int64, total)
	for i := range want {
		want[i] = int64(i + 1)
	}
	if got := inputSeqs(t, tn.first, s, projectA); !slices.Equal(got, want) {
		t.Errorf("input numbers %v, want 1 to %d", got, total)
	}
	results, _, err := s.ControlResultsAfter(tn.first, nil, 0, total+1)
	if err != nil {
		t.Fatalf("ControlResultsAfter: %v", err)
	}
	positions := make([]int64, len(results))
	for i, r := range results {
		positions[i] = r.Position
	}
	if !slices.Equal(positions, want) {
		t.Errorf("positions %v, want 1 to %d", positions, total)
	}
	checkSeq(t, "after the writes", s, total)

	var first int64
	if err := s.Transact(tn.second, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		first, err = addResult(ctx, s, tx, projectA, "result-second")
		return err
	}); err != nil || first != 1 {
		t.Errorf("first position of the second tenant: %d, %v; want 1", first, err)
	}
}

// TestInsertOrGetRace checks that two Transacts inserting the same key leave
// one row and both get it, that only the insert prepares, and that conflict
// turns a clash on another key into ErrConflict.
func TestInsertOrGetRace(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	const keys = 10
	var (
		got      [2][keys]Requirement
		inserted [2][keys]bool
		prepared atomic.Int64
		writers  sync.WaitGroup
	)
	start := make(chan struct{})
	prepare := func() error {
		prepared.Add(1)
		return nil
	}
	for g := range 2 {
		writers.Go(func() {
			<-start
			for k := range keys {
				row := requirementRow{Requirement: Requirement{
					ID: ids.RequirementID(fmt.Sprintf("req-%02d-%d", keys-k, g)), Project: projectA,
					Control: ids.IdempotencyKey(fmt.Sprintf("control-%02d", k)), SubmittedAt: epoch,
				}}
				err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
					return s.write(ctx, tx, "requirement", func(tx *gorm.DB) error {
						added, err := insertOrGet(tx, &row, prepare, "control = ?", row.Control)
						inserted[g][k] = added
						return err
					})
				})
				if err != nil {
					t.Errorf("goroutine %d, key %d: %v", g, k, err)
					return
				}
				got[g][k] = row.Requirement
			}
		})
	}
	close(start)
	writers.Wait()
	for k := range keys {
		if got[0][k].ID != got[1][k].ID || inserted[0][k] == inserted[1][k] {
			t.Errorf("key %d: got %q (inserted %t) and %q (inserted %t), want one row both get",
				k, got[0][k].ID, inserted[0][k], got[1][k].ID, inserted[1][k])
		}
	}
	if n := prepared.Load(); n != keys {
		t.Errorf("prepare ran %d times, want %d", n, keys)
	}
	var rows int64
	if err := tn.db.WithContext(tn.first).Model(&requirementRow{}).Count(&rows).Error; err != nil || rows != keys {
		t.Errorf("requirements: %d, %v; want %d", rows, err, keys)
	}

	err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		return s.write(ctx, tx, "requirement", func(tx *gorm.DB) error {
			row := requirementRow{Requirement: Requirement{ID: got[0][0].ID, Control: "control-new", SubmittedAt: epoch}}
			_, err := insertOrGet(tx, &row, nil, "control = ?", row.Control)
			return conflict(err, "requirement id is taken")
		})
	})
	if !errors.Is(err, ErrConflict) || errors.Is(err, gorm.ErrDuplicatedKey) {
		t.Errorf("insert of a taken id: %v, want ErrConflict only", err)
	}
}
