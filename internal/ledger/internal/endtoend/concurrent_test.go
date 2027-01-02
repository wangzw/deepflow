package endtoend

import (
	"cmp"
	"context"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/internal/pipeline"
)

// The writers of TestConcurrentWritersReadersMissNothing, by index.
const (
	concLineP = iota
	concLineQ
	concSession
	concOtherTenant
	concWriters
)

const (
	// concGateTransactions is the number of transactions each writer commits
	// in the gate; the ledgerdeep tier's is in concurrent_deep_test.go.
	concGateTransactions = 4
	// concUnitWrites is the number of writes a processing line makes on one
	// unit.
	concUnitWrites = 5
	// concReadLimit is the readers' page size, small so that one read spans
	// several pages.
	concReadLimit = 7
)

const concRunID ids.RunID = "run-s"

var concRunBy = ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: concRunID}}

// concWrite is one write of a writer; it runs in a transaction of its own.
type concWrite func(ctx context.Context, tx *gorm.DB) error

// concRun runs write in a transaction of ctx's tenant opened with db.Transact
// and returns the changes the tap recorded for it. A writer's transaction
// takes the database's write lock when it begins, so no other call goes
// through the tap while write runs; concRun fails when one does.
func concRun(ctx context.Context, r *rig, write concWrite) ([]ledger.Change, error) {
	var changes []ledger.Change
	err := db.Transact(ctx, r.f.DB, func(ctx context.Context, tx *gorm.DB) error {
		r.tap.mu.Lock()
		before := len(r.tap.calls)
		r.tap.mu.Unlock()
		if err := write(ctx, tx); err != nil {
			return err
		}
		r.tap.mu.Lock()
		defer r.tap.mu.Unlock()
		if n := len(r.tap.calls) - before; n != 1 {
			return fmt.Errorf("%d calls went through the tap during one write, want 1", n)
		}
		changes = r.tap.calls[before].Applied.Changes
		return nil
	})
	return changes, err
}

// concCreate returns the creation in project of a task with the units
// prefix1 to prefixN.
func concCreate(project ids.ProjectID, prefix string, n int) ledger.CreateInput {
	in := ledger.CreateInput{
		Project: project,
		Tasks: []ledger.NewTask{{
			Ref: "task", Title: "Deliver part " + prefix, Origin: ledger.Origin{Requirement: "requirement-r"},
			TargetBranch: "main",
		}},
		By: engine,
	}
	for i := 1; i <= n; i++ {
		ref := fmt.Sprintf("%s%d", prefix, i)
		in.Units = append(in.Units, ledger.NewUnit{Ref: ref, Task: ledger.ItemRef{Ref: "task"}, Title: "Build " + ref})
	}
	return in
}

// concRefs returns the identifiers that res gave the refs prefix1 to prefixN.
func concRefs(res ledger.CreateResult, prefix string, n int) []ids.ItemID {
	out := make([]ids.ItemID, n)
	for i := range out {
		out[i] = res.Items[fmt.Sprintf("%s%d", prefix, i+1)]
	}
	return out
}

// concLine returns the writes of a processing line over units: the engine
// starts each unit in turn, registers its plan version 1, submits, approves
// and boards it.
func concLine(r *rig, units []ids.ItemID) []concWrite {
	var writes []concWrite
	for _, u := range units {
		var sub ids.SubmissionID
		event := func(p func() ledger.Payload) concWrite {
			return func(ctx context.Context, tx *gorm.DB) error {
				_, err := r.w.RecordEvent(ctx, tx, ledger.EventInput{Item: u, Payload: p(), By: engine})
				return err
			}
		}
		writes = append(writes,
			event(func() ledger.Payload { return ledger.Started{} }),
			func(ctx context.Context, tx *gorm.DB) error {
				_, err := r.w.RegisterPlanVersion(ctx, tx, ledger.PlanVersionInput{
					Item: u, CopyPath: "plans/" + string(u) + ".md", Digest: "digest-" + string(u), By: engine,
				})
				return err
			},
			func(ctx context.Context, tx *gorm.DB) error {
				res, err := r.w.RegisterSubmission(ctx, tx, ledger.SubmissionInput{Unit: u, PlanVersion: 1, By: engine})
				sub = res.Submission
				return err
			},
			event(func() ledger.Payload { return ledger.Approved{Submission: sub} }),
			event(func() ledger.Payload {
				return ledger.Boarded{
					TargetBranch: "main", Segment: "segment-" + string(u),
					Base: ledger.Commit("base-" + string(u)), Tip: ledger.Commit("tip-" + string(u)),
				}
			}),
		)
	}
	return writes
}

// concSessionCall is a call of the session's run. It returns the record the
// call registered or, when it is a duplicate, the earlier record it repeats.
type concSessionCall func(ctx context.Context, tx *gorm.DB) (record string, duplicate bool, err error)

func concReport(r *rig, item ids.ItemID, kind ledger.EventKind) concSessionCall {
	return func(ctx context.Context, tx *gorm.DB) (string, bool, error) {
		res, err := r.w.ReportWorkItem(ctx, tx, ledger.WorkItemInput{Item: item, Kind: kind, Run: concRunID})
		return string(res.Event), res.Duplicate, err
	}
}

func concDecide(r *rig, unit ids.ItemID, n int) concSessionCall {
	return func(ctx context.Context, tx *gorm.DB) (string, bool, error) {
		res, err := r.w.RecordDecision(ctx, tx, ledger.DecisionInput{
			Project: projectQ, Item: unit, Source: ledger.DecisionSourceSession,
			Question: fmt.Sprintf("Which layout does step %d use?", n), Options: []string{"one file", "two files"},
			Choice: "one file", Rationale: "The step is small.", Undo: "Split the file later.",
			SessionRuns: []ids.RunID{concRunID}, By: concRunBy,
		})
		return string(res.Decision), res.Duplicate, err
	}
}

// concResubmitting returns the session's writes: each of calls submitted
// twice in a row. A first submission must register a record; a second must
// return that record as a duplicate.
func concResubmitting(calls []concSessionCall) []concWrite {
	var last string
	submit := func(call concSessionCall, again bool) concWrite {
		return func(ctx context.Context, tx *gorm.DB) error {
			got, dup, err := call(ctx, tx)
			switch {
			case err != nil:
				return err
			case dup != again:
				return fmt.Errorf("submission returning %q: duplicate %v, want %v", got, dup, again)
			case again && got != last:
				return fmt.Errorf("the second submission returned %q, want the first one's %q", got, last)
			}
			last = got
			return nil
		}
	}
	var writes []concWrite
	for _, c := range calls {
		writes = append(writes, submit(c, false), submit(c, true))
	}
	return writes
}

// concScene is what the setup built: each writer's tenant and writes, and
// the changes the setup appended in each tenant.
type concScene struct {
	ctx            [concWriters]context.Context
	writes         [concWriters][]concWrite
	setupA, setupB []ledger.Change
}

// concSetup creates, in tenant A, the units of both processing lines, three
// units of project-q that depend on the first unit of project-p until
// started, submitted and approved, so that the first four writes of
// project-p's line meet all three, and the session's started unit with its
// work items; and in tenant B the units of its writer. Each writer gets n
// writes: a processing line works on its units in turn, and the session
// submits n/2 calls twice each, in turn a work item's start, a decision and
// the work item's completion.
func concSetup(t *testing.T, r *rig, ctxA, ctxB context.Context, n int) concScene {
	t.Helper()
	units, calls := (n+concUnitWrites-1)/concUnitWrites, n/2
	workItems := (calls + 2) / 3
	sc := concScene{ctx: [concWriters]context.Context{ctxA, ctxA, ctxA, ctxB}}
	run := func(ctx context.Context, into *[]ledger.Change, write concWrite) {
		t.Helper()
		changes, err := concRun(ctx, r, write)
		if err != nil {
			t.Fatalf("setup: %v", err)
		}
		*into = append(*into, changes...)
	}
	create := func(ctx context.Context, into *[]ledger.Change, in ledger.CreateInput) ledger.CreateResult {
		t.Helper()
		var res ledger.CreateResult
		run(ctx, into, func(ctx context.Context, tx *gorm.DB) error {
			var err error
			res, err = r.w.CreateItems(ctx, tx, in)
			return err
		})
		return res
	}

	p := concRefs(create(ctxA, &sc.setupA, concCreate(projectP, "p", units)), "p", units)
	in := concCreate(projectQ, "q", units)
	for i, until := range []ledger.Until{ledger.UntilStarted, ledger.UntilSubmitted, ledger.UntilApproved} {
		ref := fmt.Sprintf("w%d", i+1)
		in.Units = append(in.Units, ledger.NewUnit{Ref: ref, Task: ledger.ItemRef{Ref: "task"}, Title: "Wait for " + ref})
		in.Dependencies = append(in.Dependencies, ledger.NewDependency{
			Waiting: ledger.ItemRef{Ref: ref}, On: ledger.ItemRef{ID: p[0]}, Until: until, Blocks: ledger.BlocksStart,
			Reason: "It builds on the other project's unit.",
		})
	}
	in.Units = append(in.Units, ledger.NewUnit{Ref: "s", Task: ledger.ItemRef{Ref: "task"}, Title: "Run the session"})
	for i := 1; i <= workItems; i++ {
		in.WorkItems = append(in.WorkItems, ledger.NewWorkItem{
			Ref: fmt.Sprintf("k%d", i), Unit: ledger.ItemRef{Ref: "s"}, Number: fmt.Sprintf("W%d", i),
			Title: fmt.Sprintf("Do step %d", i),
		})
	}
	q := create(ctxA, &sc.setupA, in)
	s, k := q.Items["s"], concRefs(q, "k", workItems)
	run(ctxA, &sc.setupA, func(ctx context.Context, tx *gorm.DB) error {
		_, err := r.w.RecordEvent(ctx, tx, ledger.EventInput{Item: s, Payload: ledger.Started{}, By: engine})
		return err
	})
	var session []concSessionCall
	for i, item := range k {
		session = append(session, concReport(r, item, ledger.EventStarted), concDecide(r, s, i+1),
			concReport(r, item, ledger.EventCompleted))
	}
	b := concRefs(create(ctxB, &sc.setupB, concCreate(projectP, "b", units)), "b", units)

	sc.writes[concLineP] = concLine(r, p)[:n]
	sc.writes[concLineQ] = concLine(r, concRefs(q, "q", units))[:n]
	sc.writes[concSession] = concResubmitting(session[:calls])
	sc.writes[concOtherTenant] = concLine(r, b)[:n]
	for w, writes := range sc.writes {
		if len(writes) != n {
			t.Fatalf("writer %d has %d writes, want %d", w+1, len(writes), n)
		}
	}
	return sc
}

// concReader follows tenant A's change log for one project, or for every
// project when project is empty, and keeps what it receives. early counts the
// received changes numbered above the setup's that it read while a writer was
// still running.
type concReader struct {
	project ids.ProjectID
	got     []ledger.Change
	early   int
}

// follow reads until a read that began after stop ended finds nothing more.
// Between reads it waits for the sequence to pass the value it took before
// the last read, or for stop. Every number must exceed the one before it.
func (f *concReader) follow(ctx, stop context.Context, l *pipeline.ChangeLog, setupLast int64, running func() bool) error {
	var next int64
	for {
		stopped := stop.Err() != nil
		seen := l.ChangeSeq()
		for {
			page, err := l.Changes(ctx, nil, ledger.ChangeQuery{Project: f.project, After: next, Limit: concReadLimit})
			if err != nil {
				return err
			}
			live := running()
			for _, c := range page.Changes {
				if n := len(f.got); n > 0 && c.Number <= f.got[n-1].Number {
					return fmt.Errorf("received number %d after %d", c.Number, f.got[n-1].Number)
				}
				if live && c.Number > setupLast {
					f.early++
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

// TestConcurrentWritersReadersMissNothing checks property 4 of the ledger's
// design on the real ledger: four writers each commit transactions of one
// write, the processing lines of project-p and project-q, a session's run
// submitting each registration twice in a row, and a writer in tenant B,
// while three readers of tenant A follow the change log, one per project and
// one for every project. Each reader receives increasing numbers, exactly the
// changes of its project or of the tenant that the writes appended, with the
// same content, and none of tenant B's; a change of project-p's processing
// line reaches the reader of project-q; every second submission of the
// session is a duplicate that appends nothing; and some reader receives a
// writer's change before the last writer finishes.
func TestConcurrentWritersReadersMissNothing(t *testing.T) {
	concCheck(t, concGateTransactions)
}

// concCheck runs the checks of TestConcurrentWritersReadersMissNothing with
// each writer committing n transactions: an even number, so that the session
// submits every call twice, and at least 4, so that project-p's line meets
// all three dependencies on it and the session submits both a work item's
// report and a decision.
func concCheck(t *testing.T, n int) {
	if n < 4 || n%2 != 0 {
		t.Fatalf("%d transactions per writer: want an even number of at least 4", n)
	}
	r := newRig(t)
	ctxA := tenanttest.Enter(t, context.Background(), tenantA)
	ctxB := tenanttest.Enter(t, context.Background(), tenantB)
	sc := concSetup(t, r, ctxA, ctxB, n)
	setupLast := slices.Max(changeNumbers(slices.Concat(sc.setupA, sc.setupB)))

	var writersLeft atomic.Int64
	writersLeft.Store(concWriters)
	running := func() bool { return writersLeft.Load() > 0 }
	stop, stopReaders := context.WithCancel(ctxA)
	defer stopReaders()
	readP, readQ, readAll := &concReader{project: projectP}, &concReader{project: projectQ}, &concReader{}
	readers := []*concReader{readP, readQ, readAll}
	var reading sync.WaitGroup
	for _, f := range readers {
		reading.Go(func() {
			if err := f.follow(ctxA, stop, r.changes, setupLast, running); err != nil {
				t.Errorf("reader of project %q: %v", f.project, err)
			}
		})
	}

	var written [concWriters][][]ledger.Change
	var writing sync.WaitGroup
	for w := range concWriters {
		writing.Go(func() {
			defer writersLeft.Add(-1)
			for i, write := range sc.writes[w] {
				changes, err := concRun(sc.ctx[w], r, write)
				if err != nil {
					t.Errorf("writer %d transaction %d: %v", w+1, i+1, err)
					return
				}
				written[w] = append(written[w], changes)
			}
		})
	}
	writing.Wait()
	stopReaders()
	reading.Wait()
	if t.Failed() {
		t.FailNow()
	}

	wantA := slices.Clone(sc.setupA)
	for _, w := range []int{concLineP, concLineQ, concSession} {
		wantA = append(wantA, slices.Concat(written[w]...)...)
	}
	slices.SortFunc(wantA, func(x, y ledger.Change) int { return cmp.Compare(x.Number, y.Number) })
	wantB := slices.Concat(append([][]ledger.Change{sc.setupB}, written[concOtherTenant]...)...)
	numbers := slices.Sorted(slices.Values(changeNumbers(slices.Concat(wantA, wantB))))
	for i, num := range numbers {
		if num != int64(i)+1 {
			t.Fatalf("numbers of the changes the writes appended = %v, want 1 to %d", numbers, len(numbers))
		}
	}

	otherTenant := make(map[int64]bool, len(wantB))
	for _, c := range wantB {
		otherTenant[c.Number] = true
	}
	for _, f := range readers {
		want := wantA
		if f.project != "" {
			want = slices.DeleteFunc(slices.Clone(wantA), func(c ledger.Change) bool { return c.Project != f.project })
		}
		for _, c := range f.got {
			if otherTenant[c.Number] {
				t.Errorf("reader of project %q received change %d of tenant %q", f.project, c.Number, tenantB)
			}
		}
		if got, w := changeNumbers(f.got), changeNumbers(want); !slices.Equal(got, w) {
			t.Errorf("reader of project %q received numbers %v, want %v", f.project, got, w)
		} else if !reflect.DeepEqual(f.got, want) {
			t.Errorf("reader of project %q received %+v, want the changes the writes appended %+v", f.project, f.got, want)
		}
	}

	fromLineP := make(map[int64]bool)
	for _, c := range slices.Concat(written[concLineP]...) {
		fromLineP[c.Number] = true
	}
	if !slices.ContainsFunc(readQ.got, func(c ledger.Change) bool { return fromLineP[c.Number] }) {
		t.Errorf("reader of project %q received no change appended by project %q's processing line", projectQ, projectP)
	}
	for i := 1; i < len(written[concSession]); i += 2 {
		if c := written[concSession][i]; len(c) != 0 {
			t.Errorf("the session's second submission in transaction %d appended %+v, want nothing", i+1, c)
		}
	}
	if readP.early+readQ.early+readAll.early == 0 {
		t.Error("no reader received a writer's change before the last writer finished: reads did not interleave with writes")
	}
}
