package inputs_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/internal/inputs"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storetest"
)

type wake struct {
	tenant  tenant.ID
	project ids.ProjectID
}

// recordingWaker records each wake with the tenant its ctx carries. speed runs
// after-commit functions on the goroutine that called Transact, so the tests
// read wakes without a lock.
type recordingWaker struct{ wakes []wake }

func (w *recordingWaker) Wake(ctx context.Context, project ids.ProjectID) {
	id, _ := tenant.FromContext(ctx)
	w.wakes = append(w.wakes, wake{tenant: id, project: project})
}

// openJournal returns the real store on a fresh database, a journal over it
// that wakes a recording waker, and a context of tenant "tenant-one".
func openJournal(t *testing.T) (*store.Store, *inputs.Journal, *recordingWaker, context.Context) {
	t.Helper()
	s, err := store.New(store.Config{DB: storetest.Open(t), Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	w := &recordingWaker{}
	j, err := inputs.NewJournal(s, w)
	if err != nil {
		t.Fatalf("NewJournal: %v", err)
	}
	return s, j, w, tenanttest.Enter(t, t.Context(), "tenant-one")
}

// add adds in through j in a transaction of s, which commits when then
// returns nil.
func add(ctx context.Context, s *store.Store, j *inputs.Journal, in core.Input, then func() error) (store.Input, bool, error) {
	var rec store.Input
	var added bool
	err := s.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		if rec, added, err = j.Add(ctx, tx, in); err != nil {
			return err
		}
		return then()
	})
	return rec, added, err
}

func commit() error { return nil }

// storedInputs returns the inputs stored for project, decoded.
func storedInputs(ctx context.Context, t *testing.T, s *store.Store, project ids.ProjectID) []core.Input {
	t.Helper()
	recs, err := s.Inputs(ctx, nil, project, 0, 10)
	var got []core.Input
	for _, rec := range recs {
		in, derr := inputs.Decode(rec)
		got, err = append(got, in), errors.Join(err, derr)
	}
	if err != nil {
		t.Fatalf("inputs of project %q: %v", project, err)
	}
	return got
}

// acceptingStore takes every input as new, without a transaction.
type acceptingStore struct{ store.Processing }

func (acceptingStore) AddInput(_ context.Context, _ *gorm.DB, in store.Input) (store.Input, bool, error) {
	return in, true, nil
}

// TestJournalWakesAfterCommit checks that Add stores a new input in the
// caller's transaction and wakes the line of its project, or the service
// level's for an empty project, only after the commit: not while the
// transaction is open, not after a rollback, not when ctx carries no
// transaction (db.AfterCommit's error is returned) and not for an input
// Encode refuses.
func TestJournalWakesAfterCommit(t *testing.T) {
	s, j, w, ctx := openJournal(t)

	report := deliveredReport()
	rec, added, err := add(ctx, s, j, report, func() error {
		if len(w.wakes) != 0 {
			t.Errorf("wakes before the commit: %+v, want none", w.wakes)
		}
		return nil
	})
	if err != nil || !added || rec.Seq != 1 {
		t.Fatalf("Add: %+v, %v, %v; want input 1 added", rec, added, err)
	}
	if want := []wake{{"tenant-one", project}}; !reflect.DeepEqual(w.wakes, want) {
		t.Errorf("wakes after the commit: %+v, want %+v", w.wakes, want)
	}

	errRollback := errors.New("rollback")
	if _, _, err = add(ctx, s, j, grantAnswer(), func() error { return errRollback }); !errors.Is(err, errRollback) {
		t.Fatalf("Transact with a rollback: %v", err)
	}
	if got, want := storedInputs(ctx, t, s, project), []core.Input{report}; !reflect.DeepEqual(got, want) {
		t.Errorf("inputs after the rollback: %+v, want %+v", got, want)
	}

	situation := serviceSituation()
	if _, added, err = add(ctx, s, j, situation, commit); err != nil || !added {
		t.Fatalf("Add of a service-level input: %v, %v", added, err)
	}
	if got, want := storedInputs(ctx, t, s, ""), []core.Input{situation}; !reflect.DeepEqual(got, want) {
		t.Errorf("service-level inputs: %+v, want %+v", got, want)
	}

	bad := grantAnswer()
	bad.Identity = "conversation:other"
	if _, _, err = add(ctx, s, j, bad, commit); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("Add of an input Encode refuses: %v, want core.ErrInvalid", err)
	}
	outside, err := inputs.NewJournal(acceptingStore{}, w)
	if err != nil {
		t.Fatalf("NewJournal: %v", err)
	}
	if _, _, err = outside.Add(ctx, nil, grantAnswer()); !errors.Is(err, db.ErrNoAfterCommit) {
		t.Errorf("Add without a transaction: %v, want db.ErrNoAfterCommit", err)
	}

	if want := []wake{{"tenant-one", project}, {"tenant-one", ""}}; !reflect.DeepEqual(w.wakes, want) {
		t.Errorf("wakes: %+v, want only those of the two committed inputs %+v", w.wakes, want)
	}
	if _, err = inputs.NewJournal(s, nil); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("NewJournal without a waker: %v, want core.ErrInvalid", err)
	}
}

// TestJournalDuplicateInput checks that an input added again with the same
// kind and identity in its project returns the stored one and false and
// wakes nothing, while the same input of another project is new there.
func TestJournalDuplicateInput(t *testing.T) {
	s, j, w, ctx := openJournal(t)
	hold := func(p ids.ProjectID, sec int64) core.Input {
		return coretest.Control(p, at(sec), "conversation:hold-1", flow.HoldItem{Item: unit})
	}

	rec, added, err := add(ctx, s, j, hold(project, 1), commit)
	if err != nil || !added {
		t.Fatalf("first Add: %+v, %v, %v", rec, added, err)
	}
	dup, again, err := add(ctx, s, j, hold(project, 9), commit)
	if err != nil || again || !reflect.DeepEqual(dup, rec) {
		t.Errorf("second Add: %+v, %v, %v; want the stored %+v and false", dup, again, err, rec)
	}
	if got, want := storedInputs(ctx, t, s, project), []core.Input{hold(project, 1)}; !reflect.DeepEqual(got, want) {
		t.Errorf("inputs: %+v, want only the first %+v", got, want)
	}
	if rec, added, err = add(ctx, s, j, hold(otherProject, 9), commit); err != nil || !added || rec.Seq != 1 {
		t.Errorf("Add in another project: %+v, %v, %v; want its input 1 added", rec, added, err)
	}
	if want := []wake{{"tenant-one", project}, {"tenant-one", otherProject}}; !reflect.DeepEqual(w.wakes, want) {
		t.Errorf("wakes: %+v, want %+v", w.wakes, want)
	}
}
