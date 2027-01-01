package reconciletest

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
)

var t0 = time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

func TestFakeServiceSatisfiesService(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("boom")
	key, err := reconcile.ParseCauseKey("platform-token")
	if err != nil {
		t.Fatal(err)
	}
	f := &FakeService{
		CurrentResult:      reconcile.CurrentAnomalies{CheckedAt: t0},
		WaitingUnitsResult: reconcile.WaitingUnits{CheckedAt: t0},
		RecordsResult:      reconcile.RecordPage{Total: 3},
		RecordsSinceResult: reconcile.RecordChanges{Last: 7},
		LastPositionResult: 9,
		MarkKnownResult:    reconcile.MarkKnownResult{Applied: true, Outcome: reconcile.MarkedKnown},
	}
	var svc reconcile.Service = f
	tx := &gorm.DB{}

	if got, err := svc.Current(ctx, nil); err != nil || !got.CheckedAt.Equal(t0) {
		t.Fatalf("Current = %+v, %v", got, err)
	}
	if got, err := svc.WaitingUnits(ctx, tx); err != nil || !got.CheckedAt.Equal(t0) {
		t.Fatalf("WaitingUnits = %+v, %v", got, err)
	}
	q := reconcile.RecordQuery{Project: "p", Limit: 5}
	if got, err := svc.Records(ctx, nil, q); err != nil || got.Total != 3 {
		t.Fatalf("Records = %+v, %v", got, err)
	}
	if got, err := svc.RecordsSince(ctx, tx, 4, 10); err != nil || got.Last != 7 {
		t.Fatalf("RecordsSince = %+v, %v", got, err)
	}
	if got, err := svc.LastPosition(ctx, tx); err != nil || got != 9 {
		t.Fatalf("LastPosition = %d, %v", got, err)
	}
	if got, err := svc.MarkKnown(ctx, key, "known"); err != nil || got.Outcome != reconcile.MarkedKnown {
		t.Fatalf("MarkKnown = %+v, %v", got, err)
	}

	f.CurrentErr = boom
	if _, err := svc.Current(ctx, nil); !errors.Is(err, boom) {
		t.Fatalf("Current error = %v, want boom", err)
	}

	calls := f.Calls()
	want := []ServiceCall{
		{Method: "Current", TxNil: true},
		{Method: "WaitingUnits"},
		{Method: "Records", TxNil: true, Query: q},
		{Method: "RecordsSince", After: 4, Limit: 10},
		{Method: "LastPosition"},
		{Method: "MarkKnown", TxNil: true, Key: key, Reason: "known"},
		{Method: "Current", TxNil: true},
	}
	if len(calls) != len(want) {
		t.Fatalf("calls = %+v", calls)
	}
	for i := range want {
		if calls[i].Method != want[i].Method || calls[i].TxNil != want[i].TxNil ||
			calls[i].After != want[i].After || calls[i].Limit != want[i].Limit ||
			calls[i].Key != want[i].Key || calls[i].Reason != want[i].Reason ||
			calls[i].Query != want[i].Query {
			t.Errorf("call %d = %+v, want %+v", i, calls[i], want[i])
		}
	}
}

func TestFakeServiceWaitChange(t *testing.T) {
	f := &FakeService{}
	ctx := context.Background()

	f.Bump()
	if got, err := f.WaitChange(ctx, 0); err != nil || got != 1 {
		t.Fatalf("WaitChange(0) after one Bump = %d, %v; want 1, nil", got, err)
	}
	if got := f.ChangeSeq(); got != 1 {
		t.Fatalf("ChangeSeq = %d, want 1", got)
	}

	type result struct {
		seq uint64
		err error
	}
	done := make(chan result, 1)
	go func() {
		seq, err := f.WaitChange(ctx, 1)
		done <- result{seq, err}
	}()
	select {
	case r := <-done:
		t.Fatalf("WaitChange returned before Bump: %+v", r)
	case <-time.After(50 * time.Millisecond):
	}
	f.Bump()
	select {
	case r := <-done:
		if r.err != nil || r.seq != 2 {
			t.Fatalf("WaitChange after Bump = %+v, want 2, nil", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("WaitChange did not wake after Bump")
	}

	cctx, cancel := context.WithCancel(ctx)
	go func() {
		_, err := f.WaitChange(cctx, 2)
		done <- result{0, err}
	}()
	cancel()
	select {
	case r := <-done:
		if !errors.Is(r.err, context.Canceled) {
			t.Fatalf("WaitChange on cancel = %v, want context.Canceled", r.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("WaitChange did not return on cancel")
	}
}

func TestFakePortsRecordTransaction(t *testing.T) {
	ctx := context.Background()
	tx := &gorm.DB{}
	flow, ledger, agent, train := &FakeFlow{}, &FakeLedger{}, &FakeAgent{}, &FakeTrain{}
	external, stalls := &FakeExternal{}, &FakeStallSource{}
	boom := errors.New("boom")
	ledger.UnprocessedItems = []reconcile.Object{{Project: "p", Kind: reconcile.ObjectItem, ID: "i"}}
	stalls.Result = []reconcile.StallFact{{Since: t0}}
	train.Err = boom

	_, _ = flow.Facts(ctx, tx)
	_, _ = ledger.Facts(ctx, tx)
	objs, _ := ledger.Unprocessed(ctx, tx, reconcile.Positions{"p": 3})
	_, _ = agent.Facts(ctx, tx, []ids.SandboxID{"sb1", "sb2"})
	_, _ = agent.Unprocessed(ctx, tx, nil)
	if _, err := train.Facts(ctx, tx); !errors.Is(err, boom) {
		t.Fatalf("train error = %v, want boom unchanged", err)
	}
	_, _ = train.Unprocessed(ctx, tx, nil)
	_, _ = external.Facts(ctx, tx, reconcile.Positions{"p": 5})
	got, _ := stalls.Stalls(ctx, nil)

	if len(objs) != 1 || len(got) != 1 {
		t.Fatalf("programmed results not returned: %v %v", objs, got)
	}
	for name, txs := range map[string][]*gorm.DB{
		"flow": flow.Txs(), "ledger": ledger.Txs(), "agent": agent.Txs(),
		"train": train.Txs(), "external": external.Txs(),
	} {
		if len(txs) == 0 {
			t.Fatalf("%s recorded no call", name)
		}
		for _, got := range txs {
			if got != tx {
				t.Errorf("%s received a different transaction", name)
			}
		}
	}
	if txs := stalls.Txs(); len(txs) != 1 || txs[0] != nil {
		t.Errorf("stall source txs = %v, want one nil", txs)
	}
	if p := ledger.Positions(); len(p) != 1 || p[0]["p"] != 3 {
		t.Errorf("ledger positions = %v", p)
	}
	if s := agent.Sandboxes(); len(s) != 1 || !slices.Equal(s[0], []ids.SandboxID{"sb1", "sb2"}) {
		t.Errorf("agent sandboxes = %v", s)
	}
	if p := external.Positions(); len(p) != 1 || len(p[0]) != 1 || p[0]["p"] != 5 {
		t.Errorf("external positions = %v", p)
	}

	sink := &FakeStallSink{}
	if err := sink.ProposeStall(ctx, "r1", reconcile.SituationNoOutput); err != nil {
		t.Fatal(err)
	}
	if err := sink.ClearStall(ctx, "r1", reconcile.SituationNotStopping); err != nil {
		t.Fatal(err)
	}
	if p := sink.Proposals(); len(p) != 1 || p[0] != (StallCall{"r1", reconcile.SituationNoOutput}) {
		t.Errorf("proposals = %v", p)
	}
	if c := sink.Clears(); len(c) != 1 || c[0] != (StallCall{"r1", reconcile.SituationNotStopping}) {
		t.Errorf("clears = %v", c)
	}
}

func TestFakeSandboxesUnreachable(t *testing.T) {
	ctx := context.Background()
	f := &FakeSandboxes{Sandboxes: []reconcile.SandboxFact{{ID: "s1", State: reconcile.SandboxRecordValid}}}

	got, err := f.List(ctx)
	if err != nil || len(got) != 1 {
		t.Fatalf("List = %v, %v", got, err)
	}
	f.Unreachable = true
	if got, err := f.List(ctx); !errors.Is(err, reconcile.ErrSandboxBackendUnreachable) || got != nil {
		t.Fatalf("unreachable List = %v, %v", got, err)
	}
	if err := f.Destroy(ctx, "s1"); err != nil {
		t.Fatal(err)
	}
	if err := f.Destroy(ctx, "s2"); err != nil {
		t.Fatal(err)
	}
	if d := f.Destroyed(); len(d) != 2 || d[0] != "s1" || d[1] != "s2" {
		t.Fatalf("Destroyed = %v", d)
	}
}

func TestFakeElapsedMatchesContract(t *testing.T) {
	at := func(min int) time.Time { return t0.Add(time.Duration(min) * time.Minute) }
	ptr := func(v time.Time) *time.Time { return &v }
	now := at(100)
	svc := reconcile.Object{}
	proj := reconcile.Object{Project: "p", Kind: reconcile.ObjectProject}
	branch := reconcile.Object{Project: "p", Kind: reconcile.ObjectProject, ID: "main"}
	item := reconcile.Object{Project: "p", Kind: reconcile.ObjectItem, ID: "i1"}
	kinds := []reconcile.PeriodKind{
		reconcile.PeriodServiceNotRunning, reconcile.PeriodProjectPaused,
		reconcile.PeriodTargetBranchFault, reconcile.PeriodHold,
	}
	all := reconcile.Exclusion{Kinds: kinds, Project: "p", Branch: "main", Item: "i1"}
	min := func(n int) time.Duration { return time.Duration(n) * time.Minute }

	t.Run("overlap subtracted and counted once", func(t *testing.T) {
		f := NewFakeElapsed(now,
			reconcile.Period{Kind: reconcile.PeriodServiceNotRunning, Scope: svc, Start: at(10), End: ptr(at(30))},
			reconcile.Period{Kind: reconcile.PeriodProjectPaused, Scope: proj, Start: at(20), End: ptr(at(40))},
			reconcile.Period{Kind: reconcile.PeriodHold, Scope: item, Start: at(60), End: ptr(at(70))},
		)
		if got := f.Waited(at(0), all); got != min(100-30-10) {
			t.Errorf("Waited = %v, want %v", got, min(60))
		}
	})
	t.Run("period partly before start is clipped", func(t *testing.T) {
		f := NewFakeElapsed(now, reconcile.Period{Kind: reconcile.PeriodServiceNotRunning, Scope: svc, Start: at(0), End: ptr(at(30))})
		if got := f.Waited(at(20), all); got != min(70) {
			t.Errorf("Waited = %v, want %v", got, min(70))
		}
	})
	t.Run("open period lasts until now", func(t *testing.T) {
		f := NewFakeElapsed(now, reconcile.Period{Kind: reconcile.PeriodTargetBranchFault, Scope: branch, Start: at(80)})
		if got := f.Waited(at(50), all); got != min(30) {
			t.Errorf("Waited = %v, want %v", got, min(30))
		}
	})
	t.Run("start after now gives zero", func(t *testing.T) {
		f := NewFakeElapsed(now)
		if got := f.Waited(at(101), all); got != 0 {
			t.Errorf("Waited = %v, want 0", got)
		}
		if got := f.Waited(now, all); got != 0 {
			t.Errorf("Waited(now) = %v, want 0", got)
		}
	})
	t.Run("scope and kinds decide what matches", func(t *testing.T) {
		f := NewFakeElapsed(now,
			reconcile.Period{Kind: reconcile.PeriodProjectPaused, Scope: reconcile.Object{Project: "q", Kind: reconcile.ObjectProject}, Start: at(0), End: ptr(at(50))},
			reconcile.Period{Kind: reconcile.PeriodHold, Scope: reconcile.Object{Project: "p", Kind: reconcile.ObjectItem, ID: "i2"}, Start: at(0), End: ptr(at(50))},
			reconcile.Period{Kind: reconcile.PeriodTargetBranchFault, Scope: reconcile.Object{Project: "p", Kind: reconcile.ObjectProject, ID: "dev"}, Start: at(0), End: ptr(at(50))},
			reconcile.Period{Kind: reconcile.PeriodDispatchStopped, Scope: proj, Start: at(0), End: ptr(at(50))},
		)
		if got := f.Waited(at(0), all); got != min(100) {
			t.Errorf("Waited = %v, want %v", got, min(100))
		}
		if got := f.Waited(at(0), reconcile.Exclusion{}); got != min(100) {
			t.Errorf("Waited with no kinds = %v, want %v", got, min(100))
		}
		if got := f.Waited(at(0), reconcile.Exclusion{Kinds: kinds}); got != min(100) {
			t.Errorf("Waited with no scope set = %v, want %v", got, min(100))
		}
	})
	t.Run("SilentSince", func(t *testing.T) {
		if got := NewFakeElapsed(now).SilentSince(at(10), all); !got.Equal(at(10)) {
			t.Errorf("no periods: %v, want last", got)
		}
		f := NewFakeElapsed(now,
			reconcile.Period{Kind: reconcile.PeriodServiceNotRunning, Scope: svc, Start: at(5), End: ptr(at(8))},
			reconcile.Period{Kind: reconcile.PeriodProjectPaused, Scope: proj, Start: at(20), End: ptr(at(30))},
			reconcile.Period{Kind: reconcile.PeriodHold, Scope: item, Start: at(35), End: ptr(at(45))},
		)
		if got := f.SilentSince(at(10), all); !got.Equal(at(45)) {
			t.Errorf("latest ended after last: %v, want %v", got, at(45))
		}
		if got := f.SilentSince(at(50), all); !got.Equal(at(50)) {
			t.Errorf("all ended before last: %v, want last", got)
		}
		open := NewFakeElapsed(now, reconcile.Period{Kind: reconcile.PeriodProjectPaused, Scope: proj, Start: at(20)})
		if got := open.SilentSince(at(10), all); !got.Equal(now) {
			t.Errorf("open period: %v, want now", got)
		}
	})
}

func TestSnapshotBuilderRoundTrip(t *testing.T) {
	empty := NewSnapshot(t0)
	if !empty.Now.Equal(t0) || !empty.Sandboxes.BackendReachable || empty.Unprocessed == nil {
		t.Fatalf("empty snapshot = %+v", empty)
	}

	obj := reconcile.Object{Project: "p", Kind: reconcile.ObjectItem, ID: "i1"}
	key, err := reconcile.ParseCauseKey("stall-x:o")
	if err != nil {
		t.Fatal(err)
	}
	seg := reconcile.Object{Project: "p", Kind: reconcile.ObjectMergeSegment, ID: "g1"}
	session := reconcile.Object{Project: "p", Kind: reconcile.ObjectSession, ID: "s1"}
	segWait := reconcile.WaitFact{Target: reconcile.WaitTarget{Kind: reconcile.WaitCheckCapacity}, Since: t0}
	sessionWait := reconcile.WaitFact{Target: reconcile.WaitTarget{Kind: reconcile.WaitUserAnswer, Pending: "q1"}, Since: t0}
	s := NewSnapshot(t0,
		WithInterval(time.Minute),
		WithItem(reconcile.FlowItem{Object: obj, Kind: reconcile.ItemUnit, State: "open"}),
		WithRun(reconcile.RunFact{ID: "r1", Project: "p"}),
		WithAction(reconcile.FlowAction{ID: "a1", Item: obj}),
		WithDependency(reconcile.DependencyFact{Project: "p", From: "i1", To: "i2", Value: reconcile.NotMet}),
		WithHold(reconcile.HoldFact{Project: "p", Item: ids.ItemID("i1")}),
		WithTrainEntry(reconcile.TrainEntryFact{Object: reconcile.Object{Project: "p", Kind: reconcile.ObjectTrainEntry, ID: "e1"}}),
		WithSegment(reconcile.SegmentFact{Object: seg, Waits: []reconcile.WaitFact{segWait}}),
		WithSessionWaits(reconcile.SessionWaitFact{Object: session, Waits: []reconcile.WaitFact{sessionWait}}),
		WithStall(reconcile.StallFact{Key: key, Object: obj}),
		WithPeriod(reconcile.Period{Kind: reconcile.PeriodHold, Scope: obj, Start: t0}),
	)
	if s.Interval != time.Minute || len(s.Flow.Items) != 1 || len(s.Agent.Runs) != 1 ||
		len(s.Flow.Actions) != 1 || len(s.Ledger.Dependencies) != 1 || len(s.Ledger.Holds) != 1 ||
		len(s.Train.Entries) != 1 || len(s.Train.Segments) != 1 || len(s.Flow.SessionWaits) != 1 ||
		len(s.Flow.Stalls) != 1 || len(s.Periods) != 1 {
		t.Fatalf("options did not add their facts: %+v", s)
	}
	if s.Flow.Items[0].Object != obj || s.Flow.Items[0].Kind != reconcile.ItemUnit ||
		s.Flow.Stalls[0].Key != key || s.Ledger.Dependencies[0].Value != reconcile.NotMet {
		t.Errorf("facts changed on the way in: %+v", s)
	}
	if g := s.Train.Segments[0]; g.Object != seg || len(g.Waits) != 1 || g.Waits[0] != segWait {
		t.Errorf("segment changed on the way in: %+v", g)
	}
	if w := s.Flow.SessionWaits[0]; w.Object != session || len(w.Waits) != 1 || w.Waits[0] != sessionWait {
		t.Errorf("session waits changed on the way in: %+v", w)
	}
	if len(empty.Flow.Items) != 0 {
		t.Error("an option leaked into an earlier snapshot")
	}

	strs := map[string]string{
		reconcile.ObjectTrainEntry.String():                "train-entry",
		reconcile.ObjectMergeSegment.String():              "merge-segment",
		reconcile.ObjectQueueEntry.String():                "queue-entry",
		reconcile.ObjectReport.String():                    "report",
		reconcile.ObjectRequirement.String():               "requirement",
		reconcile.ObjectTargetBranch.String():              "target-branch",
		reconcile.ObjectService.String():                   "service",
		reconcile.ObjectKindUnknown.String():               "unknown",
		reconcile.WaitHoldCounterpart.String():             "hold-counterpart",
		reconcile.Indefinite.String():                      "indefinite",
		reconcile.Progressing.String():                     "progressing",
		reconcile.EndUserAnswer.String():                   "user-answer",
		reconcile.EndSegmentCheck.String():                 "segment-check",
		reconcile.PeriodSandboxBackendUnreachable.String(): "sandbox-backend-unreachable",
		reconcile.NeverMet.String():                        "never-met",
		reconcile.SandboxRecordDestroyed.String():          "destroyed",
		reconcile.SituationNotStopping.String():            "not-stopping",
		reconcile.SourceStallRecord.String():               "stall-record",
		reconcile.RecordCleared.String():                   "cleared",
		reconcile.NoSuchAnomaly.String():                   "no-such-anomaly",
	}
	for got, want := range strs {
		if got != want {
			t.Errorf("enum string = %q, want %q", got, want)
		}
	}
	if reconcile.ObjectKindUnknown.Valid() || reconcile.EndKindUnknown.Valid() || reconcile.PeriodKindUnknown.Valid() {
		t.Error("a zero enum value is valid")
	}
	for _, k := range []reconcile.ObjectKind{
		reconcile.ObjectReport, reconcile.ObjectRequirement, reconcile.ObjectTargetBranch, reconcile.ObjectService,
	} {
		if !k.Valid() || k.String() == "unknown" {
			t.Errorf("object kind %d: Valid %v, String %q", int(k), k.Valid(), k.String())
		}
	}
}
