package service

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

func fixAnswer() train.FixAnswer {
	return train.FixAnswer{Base: commit('3'), Tip: commit('4'), Fixes: []train.Commit{commit('5')}}
}

// TestOperationsThroughLine checks that each implemented operation runs in a
// processing of the project's line, with a round of every target branch after
// it, and that its effects are committed when it returns.
func TestOperationsThroughLine(t *testing.T) {
	b := newBench(t)
	b.seedTip("main")
	b.submit(request(unitA, approval1, "main"))
	if fetch, target := last[core.Fetch](b.rec); fetch.Key() == "" || target != "main" {
		t.Fatalf("after Submit, last fetch = %v on %q; want the round's fetch on main", fetch, target)
	}
	if e := b.entry(unitA); e.State != train.EntryBuilding {
		t.Fatalf("after Submit, entry state = %s, want building", e.State)
	}

	dependent := request(unitB, approval1, "main")
	dependent.Dependencies = []train.Dependency{{Unit: unitA, Until: train.StepLanded}}
	b.submit(dependent)
	steps := []struct {
		name string
		call func() (train.Outcome, error)
		want train.Outcome
		held bool
	}{
		{"Hold", func() (train.Outcome, error) { return b.svc.Hold(b.ctx, projectOne, unitB) }, train.OutcomeApplied, true},
		{"Hold again", func() (train.Outcome, error) { return b.svc.Hold(b.ctx, projectOne, unitB) }, train.OutcomeUnchanged, true},
		{"Release", func() (train.Outcome, error) { return b.svc.Release(b.ctx, projectOne, unitB) }, train.OutcomeApplied, false},
	}
	for _, s := range steps {
		if got, err := s.call(); err != nil || got != s.want {
			t.Fatalf("%s = %q, %v; want %q", s.name, got, err, s.want)
		}
		if e := b.entry(unitB); e.Held != s.held {
			t.Fatalf("after %s, entry held = %v, want %v", s.name, e.Held, s.held)
		}
	}

	if got, err := b.svc.Alight(b.ctx, projectOne, unitB); err != nil || got != train.OutcomeApplied {
		t.Fatalf("Alight = %q, %v; want applied", got, err)
	}
	events, err := b.svc.ReadEvents(b.ctx, nil, projectOne, 0, 10)
	var causes []train.YieldCause
	for _, ev := range events {
		if p, ok := ev.Payload.(train.YieldedPayload); ok && ev.Kind == train.EventYielded && ev.Entry != nil {
			causes = append(causes, p.Cause)
		}
	}
	if want := []train.YieldCause{train.YieldHold, train.YieldAlight}; err != nil || !reflect.DeepEqual(causes, want) {
		t.Fatalf("ReadEvents after Hold and Alight = %+v, %v; want yielded events with causes %v", events, err, want)
	}
	if got, err := b.svc.Alight(b.ctx, projectOne, unitB); err != nil || got != train.OutcomeAlighted {
		t.Fatalf("Alight again = %q, %v; want alighted", got, err)
	}
}

// TestOperationRejections checks that an operation the request validation,
// the project lookup or the core refuses returns the contract's rejection
// and changes nothing.
func TestOperationRejections(t *testing.T) {
	b := newBench(t)
	report := b.report(unitA, approval1, "main")
	if _, err := b.svc.Answer(b.ctx, train.AnswerRequest{Project: projectOne, Report: report, Answer: fixAnswer()}); err != nil {
		t.Fatalf("Answer with a fix: %v", err)
	}
	b.seedTip("dev")
	b.submit(request(unitB, approval1, "dev"))
	if _, err := b.svc.Alight(b.ctx, projectOne, unitB); err != nil {
		t.Fatalf("Alight: %v", err)
	}
	unknown := request(unitA, approval1, "main")
	unknown.Project = projectNew
	badRange := request(unitA, approval1, "main")
	badRange.Range.To = badRange.Range.From
	noTarget := request(unitA, approval1, "")
	answer := func(a train.Answer) train.AnswerRequest {
		return train.AnswerRequest{Project: projectOne, Report: report, Answer: a}
	}
	const otherUnit ids.ItemID = "0b000000-0000-4000-8000-0000000000ff"

	tests := []struct {
		name    string
		call    func() error
		want    error
		lookups int32
	}{
		{"unknown project", func() error { _, err := b.svc.Submit(b.ctx, unknown); return err }, train.ErrProjectUnknown, 1},
		{"unknown project on alight", func() error { _, err := b.svc.Alight(b.ctx, projectNew, unitA); return err }, train.ErrProjectUnknown, 1},
		{"invalid submit", func() error { _, err := b.svc.Submit(b.ctx, noTarget); return err }, train.ErrInvalidRequest, 0},
		{"empty range", func() error { _, err := b.svc.Submit(b.ctx, badRange); return err }, train.ErrEmptyRange, 0},
		{"invalid unit", func() error { _, err := b.svc.Hold(b.ctx, projectOne, "unit"); return err }, train.ErrInvalidRequest, 0},
		{"invalid project", func() error { _, err := b.svc.Release(b.ctx, "p", unitA); return err }, train.ErrInvalidRequest, 0},
		{"invalid params", func() error { return b.svc.SetParams(b.ctx, projectOne, train.Params{}) }, train.ErrInvalidRequest, 0},
		{"invalid answer", func() error { _, err := b.svc.Answer(b.ctx, answer(nil)); return err }, train.ErrInvalidRequest, 0},
		{"waive without reason", func() error { _, err := b.svc.Answer(b.ctx, answer(train.WaiveAnswer{})); return err }, train.ErrAnswerNotApplicable, 0},
		{"alight of an unsubmitted unit", func() error { _, err := b.svc.Alight(b.ctx, projectOne, otherUnit); return err }, train.ErrUnitNotSubmitted, 1},
		{"hold of an unsubmitted unit", func() error { _, err := b.svc.Hold(b.ctx, projectOne, otherUnit); return err }, train.ErrUnitNotSubmitted, 1},
		{"release of an unsubmitted unit", func() error { _, err := b.svc.Release(b.ctx, projectOne, otherUnit); return err }, train.ErrUnitNotSubmitted, 1},
		{"other approval", func() error { _, err := b.svc.Submit(b.ctx, request(unitA, approval2, "main")); return err }, train.ErrOtherActiveEntry, 1},
		{"location not yielded", func() error { _, err := b.svc.Submit(b.ctx, request(unitB, approval2, "dev")); return err }, train.ErrNotYielded, 1},
		{"unknown report", func() error {
			_, err := b.svc.Answer(b.ctx, train.AnswerRequest{Project: projectOne, Report: report + 100, Answer: train.RebuildAnswer{}})
			return err
		}, train.ErrReportUnknown, 1},
		{"report answered differently", func() error { _, err := b.svc.Answer(b.ctx, answer(train.RebuildAnswer{})); return err }, train.ErrReportAnsweredDifferently, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			seq, lookups, before := b.repo.ChangeSeq(), b.lookups.Load(), b.rec.count()
			if err := tt.call(); !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want one matching %v", err, tt.want)
			}
			if got := b.lookups.Load() - lookups; got != tt.lookups {
				t.Errorf("project lookups = %d, want %d", got, tt.lookups)
			}
			if got := b.repo.ChangeSeq(); got != seq {
				t.Errorf("change sequence moved from %d to %d", seq, got)
			}
			if got := b.rec.count(); got != before {
				t.Errorf("actions recorded = %d, want %d", got, before)
			}
		})
	}
}

// TestSubmitReplies checks the outcome, Seq and Entry of a submit that was
// applied, repeated and answered as landed on the same and on another target.
func TestSubmitReplies(t *testing.T) {
	b := newBench(t)
	b.seedTip("main")
	first := b.submit(request(unitA, approval1, "main"))
	e := b.entry(unitA)
	if first != (train.SubmitResult{Outcome: train.OutcomeApplied, Seq: e.Seq, Entry: store.EntryIDOf(e.Seq)}) || first.Seq == 0 {
		t.Fatalf("first Submit = %+v, want applied with the entry's Seq %d and id", first, e.Seq)
	}
	if again := b.submit(request(unitA, approval1, "main")); again != (train.SubmitResult{Outcome: train.OutcomeUnchanged, Seq: e.Seq, Entry: first.Entry}) {
		t.Fatalf("repeated Submit = %+v, want unchanged with Seq %d and its id", again, e.Seq)
	}
	second := b.submit(request(unitB, approval1, "main"))
	if second != (train.SubmitResult{Outcome: train.OutcomeApplied, Seq: e.Seq + 1, Entry: store.EntryIDOf(e.Seq + 1)}) {
		t.Fatalf("Submit of another unit = %+v, want applied with Seq %d and its id", second, e.Seq+1)
	}

	b.land(unitA)
	if same := b.submit(request(unitA, approval1, "main")); same != (train.SubmitResult{Outcome: train.OutcomeLanded}) {
		t.Fatalf("Submit of a landed approval to its target = %+v, want landed with Seq 0 and no id", same)
	}
	landed := b.submit(request(unitA, approval1, "dev"))
	if landed != (train.SubmitResult{Outcome: train.OutcomeLanded}) {
		t.Fatalf("Submit of a landed approval to another target = %+v, want landed with Seq 0", landed)
	}
	if got := b.entry(unitA); got.Seq != e.Seq || got.Target != "main" {
		t.Fatalf("latest entry of the unit = %+v, want the landed entry on main", got)
	}
}

// TestCrossTargetSubmit checks a submit of a unit whose latest entry is on
// another target: the service answers without the core, or submits the unit
// to the requested target as a new entry.
func TestCrossTargetSubmit(t *testing.T) {
	b := newBench(t)
	b.seedTip("main")
	b.seedTip("dev")
	first := b.submit(request(unitA, approval1, "main"))

	for _, approval := range []ids.ApprovalID{approval1, approval2} {
		if _, err := b.svc.Submit(b.ctx, request(unitA, approval, "dev")); !errors.Is(err, train.ErrOtherActiveEntry) {
			t.Fatalf("Submit of an unfinished unit with approval %s to dev = %v, want ErrOtherActiveEntry", approval, err)
		}
	}
	if got, err := b.svc.Alight(b.ctx, projectOne, unitA); err != nil || got != train.OutcomeApplied {
		t.Fatalf("Alight = %q, %v", got, err)
	}
	if _, err := b.svc.Submit(b.ctx, request(unitA, approval1, "dev")); !errors.Is(err, train.ErrNotYielded) {
		t.Fatalf("Submit of an alighted unit whose step still runs to dev = %v, want ErrNotYielded", err)
	}
	fetch, target := last[core.Fetch](b.rec)
	b.deliver(target, core.FetchDone{Key: fetch.Key()})

	moved := b.submit(request(unitA, approval1, "dev"))
	if got := b.entry(unitA); moved.Outcome != train.OutcomeApplied || moved.Seq <= first.Seq || got.Seq != moved.Seq || got.Target != "dev" {
		t.Fatalf("Submit after the alight ended = %+v, latest entry %+v; want a new entry on dev", moved, got)
	}

	b.land(unitA)
	other := b.submit(request(unitA, approval2, "main"))
	if got := b.entry(unitA); other.Outcome != train.OutcomeApplied || got.Seq != other.Seq || got.Target != "main" {
		t.Fatalf("Submit of a landed unit with another approval = %+v, latest entry %+v; want a new entry on main", other, got)
	}
}

// TestAnswerRoutedByReport checks that an answer goes to the target branch of
// the report's entry, that the same answer given again changes nothing, and
// that an answer to a report whose entry has ended returns the entry's end.
func TestAnswerRoutedByReport(t *testing.T) {
	b := newBench(t)
	onMain := b.report(unitA, approval1, "main")
	onDev := b.report(unitB, approval1, "dev")
	if onMain == onDev {
		t.Fatalf("both reports are number %d", onMain)
	}
	req := train.AnswerRequest{Project: projectOne, Report: onDev, Answer: train.RebuildAnswer{}}
	if got, err := b.svc.Answer(b.ctx, req); err != nil || got != train.OutcomeApplied {
		t.Fatalf("Answer = %q, %v; want applied", got, err)
	}
	if got, err := b.svc.Answer(b.ctx, req); err != nil || got != train.OutcomeUnchanged {
		t.Fatalf("repeated Answer = %q, %v; want unchanged", got, err)
	}
	if e := b.entry(unitB); e.State == train.EntryAwaitingAnswer || e.Report != 0 {
		t.Fatalf("entry of the answered report = %+v, want it no longer awaiting", e)
	}
	if e := b.entry(unitA); e.State != train.EntryAwaitingAnswer || e.Report != onMain {
		t.Fatalf("entry of the other report = %+v, want it still awaiting report %d", e, onMain)
	}
	fix := train.AnswerRequest{Project: projectOne, Report: onMain, Answer: fixAnswer()}
	if got, err := b.svc.Answer(b.ctx, fix); err != nil || got != train.OutcomeApplied {
		t.Fatalf("Answer with a fix = %q, %v; want applied", got, err)
	}
	if e := b.entry(unitA); e.Fix == nil || e.Fix.Tip != fixAnswer().Tip {
		t.Fatalf("entry after the fix = %+v, want the fixed segment stored", e)
	}
	b.land(unitA)
	if got, err := b.svc.Answer(b.ctx, fix); err != nil || got != train.OutcomeLanded {
		t.Fatalf("Answer to the report of a landed entry = %q, %v; want landed", got, err)
	}
}

// TestSetParams checks that identical params change nothing and that new
// ones are stored in the same transaction as the rounds.
func TestSetParams(t *testing.T) {
	b := newBench(t)
	read := func() train.Params {
		t.Helper()
		r, err := b.store.Project(b.ctx, nil, projectOne)
		if err != nil {
			t.Fatalf("Project: %v", err)
		}
		return r.Params
	}
	seq := b.repo.ChangeSeq()
	if err := b.svc.SetParams(b.ctx, projectOne, train.DefaultParams()); err != nil {
		t.Fatalf("SetParams(defaults): %v", err)
	}
	if got := b.repo.ChangeSeq(); got != seq {
		t.Fatalf("SetParams with the params in effect moved the change sequence from %d to %d", seq, got)
	}
	params := train.DefaultParams()
	params.MaxSegments, params.BuildCredentials = 3, []string{"DEPLOY_KEY"}
	if err := b.svc.SetParams(b.ctx, projectOne, params); err != nil {
		t.Fatalf("SetParams: %v", err)
	}
	if got := read(); !reflect.DeepEqual(got, params) {
		t.Fatalf("stored params = %+v, want %+v", got, params)
	}
	seq = b.repo.ChangeSeq()
	if seq == 0 {
		t.Fatal("SetParams did not move the change sequence")
	}
	if err := b.svc.SetParams(b.ctx, projectOne, params); err != nil || b.repo.ChangeSeq() != seq {
		t.Fatalf("repeated SetParams = %v, change sequence %d, want nil and %d", err, b.repo.ChangeSeq(), seq)
	}
	if err := b.svc.SetParams(b.ctx, projectNew, params); !errors.Is(err, train.ErrProjectUnknown) {
		t.Fatalf("SetParams of an unknown project = %v, want ErrProjectUnknown", err)
	}
}

// TestDeferredOperationsUnsupported checks that the operations whose core
// input does not exist yet validate their request and then report that they
// are unsupported, naming the operation and writing nothing.
func TestDeferredOperationsUnsupported(t *testing.T) {
	b := newBench(t)
	answer := func(a train.Answer) func() error {
		return func() error {
			_, err := b.svc.Answer(b.ctx, train.AnswerRequest{Project: projectOne, Report: 1, Answer: a})
			return err
		}
	}
	update := train.UpdateRequest{Project: projectOne, Unit: unitA, Priority: train.PriorityNormal}
	tests := []struct {
		name string
		call func() error
	}{
		{"update", func() error { _, err := b.svc.Update(b.ctx, update); return err }},
		{"pause", func() error { return b.svc.Pause(b.ctx, projectOne) }},
		{"resume", func() error { return b.svc.Resume(b.ctx, projectOne) }},
		{"retry answer", answer(train.RetryAnswer{})},
		{"waive answer", answer(train.WaiveAnswer{Reason: "flaky", By: ids.New[ids.RunID]()})},
		{"wait-ahead answer", answer(train.WaitAheadAnswer{})},
		{"land-as-landed answer", answer(train.LandAsLandedAnswer{})},
	}
	seq := b.repo.ChangeSeq()
	for _, tt := range tests {
		err := tt.call()
		if !errors.Is(err, errors.ErrUnsupported) || !strings.Contains(err.Error(), tt.name) {
			t.Errorf("%s = %v, want an error matching ErrUnsupported that names it", tt.name, err)
		}
	}
	if got := b.lookups.Load(); got != 0 || b.repo.ChangeSeq() != seq {
		t.Errorf("after the deferred operations: %d lookups, change sequence %d to %d; want none and no change", got, seq, b.repo.ChangeSeq())
	}
	bad := update
	bad.Priority = ""
	if _, err := b.svc.Update(b.ctx, bad); !errors.Is(err, train.ErrInvalidRequest) {
		t.Errorf("Update with an invalid request = %v, want ErrInvalidRequest", err)
	}
	if err := b.svc.Pause(b.ctx, "p"); !errors.Is(err, train.ErrInvalidRequest) {
		t.Errorf("Pause of an invalid project = %v, want ErrInvalidRequest", err)
	}
}

// TestOperationsNeedTenant checks that every operation refuses a context
// without a tenant.
func TestOperationsNeedTenant(t *testing.T) {
	b := newBench(t)
	ctx := context.Background()
	calls := map[string]func() error{
		"SetParams": func() error { return b.svc.SetParams(ctx, projectOne, train.DefaultParams()) },
		"Submit":    func() error { _, err := b.svc.Submit(ctx, request(unitA, approval1, "main")); return err },
		"Answer": func() error {
			_, err := b.svc.Answer(ctx, train.AnswerRequest{Project: projectOne, Report: 1, Answer: train.RebuildAnswer{}})
			return err
		},
		"Alight":  func() error { _, err := b.svc.Alight(ctx, projectOne, unitA); return err },
		"Hold":    func() error { _, err := b.svc.Hold(ctx, projectOne, unitA); return err },
		"Release": func() error { _, err := b.svc.Release(ctx, projectOne, unitA); return err },
	}
	for name, call := range calls {
		if err := call(); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s without a tenant = %v, want tenant.ErrNoTenantInContext", name, err)
		}
	}
}
