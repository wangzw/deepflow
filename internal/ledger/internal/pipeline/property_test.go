package pipeline

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// failure is the step at which a Run of a seeded sequence fails; failNone
// lets it succeed.
type failure int

const (
	failNone failure = iota
	failLoad
	failProjects
	failRecoverable
	failMutation
	failChangedItems
	failDerivationApply
	failCompare
	failPersist
	failAppend
	failures
)

var failureNames = [failures]string{
	"none", "load", "projects", "recoverable mutation error", "mutation error", "changed items",
	"derivation apply", "compare", "persist", "append",
}

// seededCoverage counts, over seeded sequences, the runs that reached each
// step, the successful ones under failNone, and the rolled-back transactions
// that held a successful run.
type seededCoverage struct {
	runs       [failures]int
	rolledBack int
}

const (
	// seeds is the number of seeded sequences, with seeds 1 to seeds.
	seeds = 5
	// seedStream is the second word of every sequence's generator.
	seedStream = 0x6c6564676572
	// seededTransactions is the number of transactions of one sequence.
	seededTransactions = 50
)

var errMutation = errors.New("mutation failed")

// seededRun is one Run of a seeded sequence: the changes the derivation
// returns for it and the step at which it fails. appendAt is the failing
// append of failAppend, counted from 1 within the run.
type seededRun struct {
	label    string
	changes  []ledger.Change
	fail     failure
	appendAt int
}

// newSeededRun draws one to three changes over the two projects and, for one
// run in three, a failing step.
func newSeededRun(rng *rand.Rand, label string) seededRun {
	run := seededRun{label: label, changes: make([]ledger.Change, 1+rng.IntN(3))}
	for j := range run.changes {
		run.changes[j] = ledger.Change{
			Project: []ids.ProjectID{projectA, projectB}[rng.IntN(2)],
			Item:    ids.ItemID("item-" + label),
			Kind:    ledger.ChangeEvent,
			Records: []ledger.RecordRef{{Kind: ledger.RecordKindEvent, ID: fmt.Sprintf("event-%s-%d", label, j+1)}},
			Detail:  ledger.ChangeDetail{EventKind: ledger.EventCreated},
		}
	}
	if rng.IntN(3) == 0 {
		run.fail = failure(1 + rng.IntN(int(failures)-1))
		run.appendAt = 1 + rng.IntN(len(run.changes))
	}
	return run
}

// inject clears the faults of the rig's fakes, sets the one of run, and
// returns run's mutation and the error Run must return for it, nil when none.
func (r *rig) inject(run seededRun) (*fakeMutation, error) {
	p := run.changes[0].Project
	m := &fakeMutation{scope: model.Scope{Projects: []ids.ProjectID{p}}, writes: itemWrites(run.label, p)}
	r.store.loadErr, r.store.persistErr, r.projects.err = nil, nil, nil
	r.derivation.changedErr, r.derivation.applyErr, r.derivation.compareErr = nil, nil, nil
	r.derivation.compare = func(model.Writes) []ledger.Change { return slices.Clone(run.changes) }
	r.log.failAt = 0
	switch run.fail {
	case failNone:
		return m, nil
	case failLoad:
		r.store.loadErr = errLoad
		return m, errLoad
	case failProjects:
		r.projects.err = errProject
		return m, errProject
	case failRecoverable:
		m.err = &ledger.CycleError{Items: []ids.ItemID{m.writes.Items[0].ID}}
		return m, m.err
	case failMutation:
		m.err = errMutation
		return m, errMutation
	case failChangedItems:
		r.derivation.changedErr = errChanged
		return m, errChanged
	case failDerivationApply:
		r.derivation.applyErr = errApply
		return m, errApply
	case failCompare:
		r.derivation.compareErr = errCompare
		return m, errCompare
	case failPersist:
		r.store.persistErr = errPersist
		return m, errPersist
	case failAppend:
		r.log.failAt = r.log.appends.Load() + int64(run.appendAt)
		return m, errAppend
	}
	panic(fmt.Sprintf("failure %d has no fault", run.fail))
}

// checkFailedRun checks that a Run that had to fail with want did so, with a
// zero Applied, returning the mutation's own error unchanged.
func checkFailedRun(t *testing.T, where string, run seededRun, m *fakeMutation, applied model.Applied, err, want error) {
	t.Helper()
	if err == nil || !errors.Is(err, want) {
		t.Fatalf("%s: Run = %v, want an error wrapping %v", where, err, want)
	}
	if !reflect.DeepEqual(applied, model.Applied{}) {
		t.Fatalf("%s: Applied on error = %+v, want zero", where, applied)
	}
	if run.fail != failRecoverable && run.fail != failMutation {
		return
	}
	if err.Error() != m.err.Error() {
		t.Fatalf("%s: Run = %v, want the mutation's error unchanged", where, err)
	}
	if run.fail == failRecoverable && !ledger.IsRecoverable(err) {
		t.Fatalf("%s: IsRecoverable(%v) = false", where, err)
	}
}

// TestRunSeededSequences checks properties 3 and 4 of the ledger's design as
// far as the pipeline is concerned. Each seed drives transactions of one to
// three Runs, some failing at a step of their own, each transaction committed
// or rolled back; the committed changes are then exactly those of the
// successful Runs of committed transactions, in order, numbered from 1
// without a gap, each with its Run's marker row and no marker row without its
// changes, and the sequence grew once for each of those Runs. The seeds
// together must fail a Run at every step and roll back a successful one.
func TestRunSeededSequences(t *testing.T) {
	var covered seededCoverage
	for seed := uint64(1); seed <= seeds; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			runSeededSequence(t, seed, &covered)
		})
	}
	if t.Failed() {
		return
	}
	for f, n := range covered.runs {
		if n == 0 {
			t.Errorf("no run of the seeded sequences reached step %q", failureNames[f])
		}
	}
	if covered.rolledBack == 0 {
		t.Error("no rolled-back transaction of the seeded sequences held a successful run")
	}
}

func runSeededSequence(t *testing.T, seed uint64, covered *seededCoverage) {
	rng := rand.New(rand.NewPCG(seed, seedStream))
	r := newRig(t)
	errRollback := errors.New("rolled back")
	var want []ledger.Change
	var wantMarkers []string
	for i := range seededTransactions {
		commit := rng.IntN(3) != 0
		var txChanges []ledger.Change
		var txMarkers []string
		seqBefore := r.seq.ChangeSeq()
		err := db.Transact(r.ctx, r.f.DB, func(ctx context.Context, tx *gorm.DB) error {
			visible := func(where string) {
				if n, w := r.latest(t, tx), int64(len(want)+len(txChanges)); n != w {
					t.Fatalf("%s: latest change in the transaction = %d, want %d", where, n, w)
				}
				if n, w := countMarkers(t, tx), int64(len(wantMarkers)+len(txMarkers)); n != w {
					t.Fatalf("%s: marker rows in the transaction = %d, want %d", where, n, w)
				}
			}
			for j := range 1 + rng.IntN(3) {
				where := fmt.Sprintf("transaction %d run %d", i+1, j+1)
				run := newSeededRun(rng, fmt.Sprintf("t%d-r%d", i+1, j+1))
				r.clock.Advance(time.Millisecond)
				covered.runs[run.fail]++
				m, wantErr := r.inject(run)
				applied, err := r.runner.Run(ctx, tx, m)
				if wantErr != nil {
					checkFailedRun(t, where, run, m, applied, err, wantErr)
					visible(where)
				} else {
					if err != nil {
						t.Fatalf("%s: Run: %v", where, err)
					}
					first := int64(len(want) + len(txChanges))
					wantRun := make([]ledger.Change, len(run.changes))
					for k, c := range run.changes {
						c.Number, c.By, c.At = first+int64(k)+1, engine, r.clock.Now().UTC()
						wantRun[k] = c
					}
					if !reflect.DeepEqual(applied.Changes, wantRun) {
						t.Fatalf("%s: Applied.Changes = %+v, want %+v", where, applied.Changes, wantRun)
					}
					txChanges = append(txChanges, wantRun...)
					txMarkers = append(txMarkers, run.label)
				}
			}
			visible(fmt.Sprintf("end of transaction %d", i+1))
			if !commit {
				return errRollback
			}
			return nil
		})
		if (commit && err != nil) || (!commit && !errors.Is(err, errRollback)) {
			t.Fatalf("transaction %d (commit %v) = %v", i+1, commit, err)
		}
		var bumps uint64
		switch {
		case commit:
			want = append(want, txChanges...)
			wantMarkers = append(wantMarkers, txMarkers...)
			bumps = uint64(len(txMarkers))
		case len(txMarkers) > 0:
			covered.rolledBack++
		}
		if got := r.seq.ChangeSeq() - seqBefore; got != bumps {
			t.Fatalf("transaction %d (commit %v, %d successful runs): sequence grew by %d, want %d",
				i+1, commit, len(txMarkers), got, bumps)
		}
	}

	stored := r.stored(t, r.f.DB)
	for k, c := range stored {
		if c.Number != int64(k)+1 {
			t.Fatalf("committed change %d has number %d: numbers are not contiguous from 1", k+1, c.Number)
		}
	}
	if !reflect.DeepEqual(stored, want) {
		t.Fatalf("committed changes:\n%+v\nwant those of the successful runs of committed transactions:\n%+v", stored, want)
	}
	markers := markerLabels(t, r.f.DB)
	if !slices.Equal(markers, wantMarkers) {
		t.Fatalf("committed marker rows = %v, want %v", markers, wantMarkers)
	}
	unmatched := make(map[ids.ItemID]int)
	for _, c := range stored {
		unmatched[c.Item]++
	}
	for _, label := range markers {
		if unmatched[ids.ItemID("item-"+label)] == 0 {
			t.Errorf("marker row %q has no committed change", label)
		}
		delete(unmatched, ids.ItemID("item-"+label))
	}
	if len(unmatched) != 0 {
		t.Errorf("committed changes without a marker row: %v", unmatched)
	}
	if got, w := r.seq.ChangeSeq(), uint64(len(wantMarkers)); got != w {
		t.Errorf("sequence = %d, want %d", got, w)
	}
}

// follower reads the changes of one project, or of every project when project
// is empty, from its last Next on, and keeps what it received. early counts
// the non-empty pages after whose read writersRunning still reported true.
type follower struct {
	project        ids.ProjectID
	writersRunning func() bool
	got            []ledger.Change
	early          int
}

// follow reads until a read that began after stop ended finds nothing more.
// Between reads it waits for the sequence to pass the value it took before
// the last read, or for stop. Every number must exceed the one before it.
func (f *follower) follow(ctx, stop context.Context, l *ChangeLog) error {
	const limit = 7
	var next int64
	for {
		stopped := stop.Err() != nil
		seen := l.ChangeSeq()
		for {
			page, err := l.Changes(ctx, nil, ledger.ChangeQuery{Project: f.project, After: next, Limit: limit})
			if err != nil {
				return err
			}
			if len(page.Changes) > 0 && f.writersRunning() {
				f.early++
			}
			for _, c := range page.Changes {
				if n := len(f.got); n > 0 && c.Number <= f.got[n-1].Number {
					return fmt.Errorf("received number %d after %d", c.Number, f.got[n-1].Number)
				}
				f.got = append(f.got, c)
			}
			next = page.Next
			if !page.More {
				break
			}
		}
		if stopped {
			return nil
		}
		if _, err := l.WaitChange(stop, seen); err != nil && stop.Err() == nil {
			return err
		}
	}
}

// TestConcurrentRunsReadersMissNothing checks property 4 of the ledger's
// design with writers appending at once: four writers each commit 25
// transactions of one Run on one of two projects while a reader of each
// project and a reader of every project follow the change log. Every reader
// receives increasing numbers; the reader of every project receives 1 to 100
// and each project's reader exactly its project's changes; and some reader
// receives changes before the last writer finishes, so reads and writes
// interleaved.
func TestConcurrentRunsReadersMissNothing(t *testing.T) {
	const writers, perWriter = 4, 25
	r := newRig(t)
	changes, err := NewChangeLog(r.config())
	if err != nil {
		t.Fatalf("NewChangeLog: %v", err)
	}

	var writersLeft atomic.Int64
	writersLeft.Store(writers)
	running := func() bool { return writersLeft.Load() > 0 }
	stop, stopReaders := context.WithCancel(r.ctx)
	defer stopReaders()
	followers := []*follower{
		{project: projectA, writersRunning: running},
		{project: projectB, writersRunning: running},
		{writersRunning: running},
	}
	var readers sync.WaitGroup
	for _, f := range followers {
		readers.Go(func() {
			if ferr := f.follow(r.ctx, stop, changes); ferr != nil {
				t.Errorf("reader of project %q: %v", f.project, ferr)
			}
		})
	}

	written := make([][]ledger.Change, writers)
	var writing sync.WaitGroup
	for w := range writers {
		writing.Go(func() {
			defer writersLeft.Add(-1)
			for i := range perWriter {
				p := projectA
				if (w+i)%2 == 1 {
					p = projectB
				}
				m := &fakeMutation{writes: itemWrites(fmt.Sprintf("w%d-t%d", w+1, i+1), p)}
				terr := db.Transact(r.ctx, r.f.DB, func(ctx context.Context, tx *gorm.DB) error {
					applied, rerr := r.runner.Run(ctx, tx, m)
					if rerr != nil {
						return rerr
					}
					written[w] = append(written[w], applied.Changes...)
					return nil
				})
				if terr != nil {
					t.Errorf("writer %d transaction %d: %v", w+1, i+1, terr)
					return
				}
			}
		})
	}
	writing.Wait()
	stopReaders()
	readers.Wait()
	if t.Failed() {
		t.FailNow()
	}

	byProject := make(map[ids.ProjectID][]int64)
	var all []int64
	for _, cs := range written {
		for _, c := range cs {
			byProject[c.Project] = append(byProject[c.Project], c.Number)
			all = append(all, c.Number)
		}
	}
	slices.Sort(all)
	want := make([]int64, writers*perWriter)
	for i := range want {
		want[i] = int64(i) + 1
	}
	if !slices.Equal(all, want) {
		t.Fatalf("numbers the writers got = %v, want 1 to %d", all, len(want))
	}
	for _, f := range followers {
		got := numbers(f.got)
		w := want
		if f.project != "" {
			w = byProject[f.project]
			slices.Sort(w)
		}
		if !slices.Equal(got, w) {
			t.Errorf("reader of project %q received %v, want %v", f.project, got, w)
		}
		for _, c := range f.got {
			if f.project != "" && c.Project != f.project {
				t.Errorf("reader of project %q received change %d of project %q", f.project, c.Number, c.Project)
			}
		}
	}
	if got, w := changes.ChangeSeq(), uint64(writers*perWriter); got != w {
		t.Errorf("sequence = %d, want %d", got, w)
	}
	early := 0
	for _, f := range followers {
		early += f.early
	}
	if early == 0 {
		t.Error("no reader received a change before the last writer finished: reads did not interleave with writes")
	}
}
