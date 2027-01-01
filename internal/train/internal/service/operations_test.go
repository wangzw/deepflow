package service

import (
	"context"
	"errors"
	"reflect"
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

// TestOperationsThroughLine checks that each operation runs in a processing
// of the project's line, with a round of every target branch after it, and
// that its effects are committed when it returns.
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

	update := train.UpdateRequest{Project: projectOne, Unit: unitA, Priority: train.PriorityHigh}
	if got, err := b.svc.Update(b.ctx, update); err != nil || got != train.OutcomeApplied || b.entry(unitA).Priority != train.PriorityHigh {
		t.Fatalf("Update = %q, %v with entry %+v; want applied with high priority", got, err, b.entry(unitA))
	}
	for _, p := range []struct {
		name   string
		call   func(context.Context, ids.ProjectID) error
		paused bool
	}{{"Pause", b.svc.Pause, true}, {"Resume", b.svc.Resume, false}} {
		err := p.call(b.ctx, projectOne)
		r, readErr := b.store.Project(b.ctx, nil, projectOne)
		if err != nil || readErr != nil || r.PausedSince.IsZero() == p.paused {
			t.Fatalf("%s = %v, project %+v, %v; want paused %v", p.name, err, r, readErr, p.paused)
		}
		seq := b.repo.ChangeSeq()
		if err = p.call(b.ctx, projectOne); err != nil || b.repo.ChangeSeq() != seq {
			t.Fatalf("%s again = %v, change sequence %d to %d; want no change", p.name, err, seq, b.repo.ChangeSeq())
		}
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
		{"invalid update", func() error {
			_, err := b.svc.Update(b.ctx, train.UpdateRequest{Project: projectOne, Unit: unitA})
			return err
		}, train.ErrInvalidRequest, 0},
		{"invalid pause", func() error { return b.svc.Pause(b.ctx, "p") }, train.ErrInvalidRequest, 0},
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
// another target: the service answers without the core, a landed unit as
// landed whatever the approval, or submits the unit to the requested target
// as a new entry.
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
	if got := b.entry(unitA); other != (train.SubmitResult{Outcome: train.OutcomeLanded}) || got.Seq != moved.Seq || got.Target != "dev" {
		t.Fatalf("Submit of a unit landed on dev with another approval = %+v, latest entry %+v; want landed and no new entry", other, got)
	}
}

// TestAnswersCarriedOut checks that retry, waive and wait-ahead answers put a
// failed segment back on the train and a land-as-landed answer ends its entry
// as landed, each stored when it returns and changing nothing when given
// again; that each reason a report refuses an answer for is returned and
// changes nothing; and that a retry after the segment was voided is carried
// out as a rebuild.
func TestAnswersCarriedOut(t *testing.T) {
	waive := train.WaiveAnswer{Reason: "flaky runner", By: ids.New[ids.RunID]()}
	check := func(b *bench) train.ReportNumber { return b.checkReport(unitA, "main", true) }
	for _, tc := range []struct {
		answer train.Answer
		report func(*bench) train.ReportNumber
		want   train.EntryState
		again  train.Outcome
	}{
		{train.RetryAnswer{}, check, train.EntryOnTrain, train.OutcomeUnchanged},
		{waive, check, train.EntryOnTrain, train.OutcomeUnchanged},
		{train.WaitAheadAnswer{}, check, train.EntryOnTrain, train.OutcomeUnchanged},
		{train.LandAsLandedAnswer{}, func(b *bench) train.ReportNumber { return b.contentReport(unitA, "main") }, train.EntryLanded, train.OutcomeLanded},
	} {
		t.Run(string(tc.answer.Kind()), func(t *testing.T) {
			b := newBench(t)
			b.seedTip("main")
			req := train.AnswerRequest{Project: projectOne, Report: tc.report(b), Answer: tc.answer}
			if got, err := b.svc.Answer(b.ctx, req); err != nil || got != train.OutcomeApplied {
				t.Fatalf("Answer = %q, %v; want applied", got, err)
			}
			f := store.ReportFilter{Projects: []ids.ProjectID{projectOne}, Numbers: []train.ReportNumber{req.Report}}
			reports, err := b.store.Reports(b.ctx, nil, f)
			if e := b.entry(unitA); err != nil || len(reports) != 1 || reports[0].AnswerKind != tc.answer.Kind() || e.State != tc.want {
				t.Errorf("after the answer: report %+v, %v, entry %+v; want the answer stored and the entry %s", reports, err, e, tc.want)
			}
			seq := b.repo.ChangeSeq()
			if got, err := b.svc.Answer(b.ctx, req); err != nil || got != tc.again || b.repo.ChangeSeq() != seq {
				t.Errorf("repeated Answer = %q, %v, change sequence %d to %d; want %q and no change", got, err, seq, b.repo.ChangeSeq(), tc.again)
			}
		})
	}

	b := newBench(t)
	b.seedTip("main", func(r *store.TargetRecord) { r.WaiveRefused = true })
	b.seedTip("dev")
	report, fatal := b.checkReport(unitA, "main", true), b.checkReport(unitB, "dev", false)
	for _, tc := range []struct {
		report train.ReportNumber
		answer train.Answer
		want   train.NotApplicableReason
	}{
		{report, train.LandAsLandedAnswer{}, train.NotAcceptedForReason},
		{report, waive, train.WaiveRefused},
		{report, train.WaiveAnswer{Reason: "flaky runner"}, train.WaiveIncomplete},
		{fatal, train.WaitAheadAnswer{}, train.NotRetryable},
	} {
		seq := b.repo.ChangeSeq()
		_, err := b.svc.Answer(b.ctx, train.AnswerRequest{Project: projectOne, Report: tc.report, Answer: tc.answer})
		var refused *train.NotApplicableError
		if !errors.As(err, &refused) || refused.Reason != tc.want || b.repo.ChangeSeq() != seq {
			t.Errorf("%s answer to report %d = %v, change sequence %d to %d; want %s and no change",
				tc.answer.Kind(), tc.report, err, seq, b.repo.ChangeSeq(), tc.want)
		}
	}
	update := train.UpdateRequest{
		Project: projectOne, Unit: unitA, Priority: train.PriorityNormal,
		Dependencies: []train.Dependency{{Unit: unitB, Until: train.StepLanded}},
	}
	if got, err := b.svc.Update(b.ctx, update); err != nil || got != train.OutcomeApplied {
		t.Fatalf("Update with a dependency not met = %q, %v; want applied", got, err)
	}
	retry := train.AnswerRequest{Project: projectOne, Report: report, Answer: train.RetryAnswer{}}
	if got, err := b.svc.Answer(b.ctx, retry); err != nil || got != train.OutcomeAsRebuild {
		t.Fatalf("retry after the update voided the segment = %q, %v; want as-rebuild", got, err)
	}
}

// TestUpdateReplies checks the outcome of an update that changes the unit's
// entry, of one that changes nothing, of one that changes the dependencies
// while the entry is landing, of one of a landed unit and of one of a unit
// never submitted.
func TestUpdateReplies(t *testing.T) {
	b := newBench(t)
	b.seedTip("main")
	b.submit(request(unitA, approval1, "main"))
	update := train.UpdateRequest{Project: projectOne, Unit: unitA, Priority: train.PriorityHigh}
	for _, want := range []train.Outcome{train.OutcomeApplied, train.OutcomeUnchanged} {
		if got, err := b.svc.Update(b.ctx, update); err != nil || got != want {
			t.Fatalf("Update = %q, %v; want %q", got, err, want)
		}
	}
	landing, at := b.driveTo(is[core.FastForward])
	update.Dependencies = []train.Dependency{{Unit: unitB, Until: train.StepLanded}}
	if _, err := b.svc.Update(b.ctx, update); !errors.Is(err, train.ErrLanding) {
		t.Fatalf("Update of the dependencies while landing = %v, want ErrLanding", err)
	}
	b.deliver(at, core.FastForwardDone{Key: landing.Key(), Outcome: core.FastForwardSucceeded})
	if got, err := b.svc.Update(b.ctx, update); err != nil || got != train.OutcomeLanded {
		t.Fatalf("Update of a landed unit = %q, %v; want landed", got, err)
	}
	other := train.UpdateRequest{Project: projectOne, Unit: unitB, Priority: train.PriorityNormal}
	if _, err := b.svc.Update(b.ctx, other); !errors.Is(err, train.ErrUnitNotSubmitted) {
		t.Fatalf("Update of a unit never submitted = %v, want ErrUnitNotSubmitted", err)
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

// TestOperationsNeedTenant checks that every operation, with every kind of
// answer, refuses a context without a tenant.
func TestOperationsNeedTenant(t *testing.T) {
	b := newBench(t)
	ctx := context.Background()
	calls := map[string]func() error{
		"SetParams": func() error { return b.svc.SetParams(ctx, projectOne, train.DefaultParams()) },
		"Submit":    func() error { _, err := b.svc.Submit(ctx, request(unitA, approval1, "main")); return err },
		"Update": func() error {
			_, err := b.svc.Update(ctx, train.UpdateRequest{Project: projectOne, Unit: unitA, Priority: train.PriorityNormal})
			return err
		},
		"Alight":  func() error { _, err := b.svc.Alight(ctx, projectOne, unitA); return err },
		"Hold":    func() error { _, err := b.svc.Hold(ctx, projectOne, unitA); return err },
		"Release": func() error { _, err := b.svc.Release(ctx, projectOne, unitA); return err },
		"Pause":   func() error { return b.svc.Pause(ctx, projectOne) },
		"Resume":  func() error { return b.svc.Resume(ctx, projectOne) },
	}
	for _, a := range []train.Answer{
		fixAnswer(),
		train.RebuildAnswer{},
		train.RetryAnswer{},
		train.WaiveAnswer{Reason: "flaky runner", By: ids.New[ids.RunID]()},
		train.WaitAheadAnswer{},
		train.LandAsLandedAnswer{},
	} {
		calls["Answer "+string(a.Kind())] = func() error {
			_, err := b.svc.Answer(ctx, train.AnswerRequest{Project: projectOne, Report: 1, Answer: a})
			return err
		}
	}
	for name, call := range calls {
		if err := call(); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s without a tenant = %v, want tenant.ErrNoTenantInContext", name, err)
		}
	}
}
