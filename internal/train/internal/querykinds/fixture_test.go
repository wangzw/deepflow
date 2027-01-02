package querykinds_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/internal/store/storetest"
)

// The fixture's projects: projectA and projectB belong to tenant-a,
// projectC to tenant-b.
const (
	projectA = ids.ProjectID("00000000-0000-4000-8000-000000000001")
	projectB = ids.ProjectID("00000000-0000-4000-8000-000000000002")
	projectC = ids.ProjectID("00000000-0000-4000-8000-000000000003")
)

var epoch = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

func at(minutes int) time.Time { return epoch.Add(time.Duration(minutes) * time.Minute) }

func commit(c byte) train.Commit { return train.Commit(strings.Repeat(string(c), 40)) }

func itemID(n int) ids.ItemID { return ids.ItemID(fmt.Sprintf("00000000-0000-4000-9000-%012d", n)) }

func approvalID(n int) ids.ApprovalID {
	return ids.ApprovalID(fmt.Sprintf("00000000-0000-4000-a000-%012d", n))
}

func entryRef(seq int64, target string) *train.EntryRef {
	return &train.EntryRef{ID: store.EntryIDOf(seq), Unit: itemID(int(seq)), Approval: approvalID(int(seq)), Target: target}
}

// fixture is a database migrated by storetest.Open, the store over it, and
// the contexts of two tenants, holding the records newFixture seeds.
type fixture struct {
	db    *gorm.DB
	store *store.Store
	// seq is the change sequence the store bumps on a write.
	seq changeseq.Seq
	// ctx is tenant-a's context, other tenant-b's.
	ctx, other context.Context
}

// newFixture seeds projectA with records that set every stored field, and
// projectB, and projectC of the other tenant, with the same smaller set:
// each project has records in every train table.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	db := storetest.Open(t)
	seq := changeseq.New()
	s, err := store.New(store.Config{DB: db, Seq: seq})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	f := &fixture{
		db: db, store: s, seq: seq,
		ctx:   tenanttest.Enter(t, t.Context(), "tenant-a"),
		other: tenanttest.Enter(t, t.Context(), "tenant-b"),
	}
	f.put(t, f.ctx, fullSeed())
	f.put(t, f.ctx, smallSeed(projectB))
	f.put(t, f.other, smallSeed(projectC))
	return f
}

// seed is the records of one project. A period with an EndedAt is opened
// and then closed.
type seed struct {
	project    ids.ProjectID
	params     train.Params
	paused     time.Time
	sandbox    *store.SandboxRecord
	targets    []store.TargetRecord
	entries    []store.EntryRecord
	segments   []store.SegmentRecord
	reports    []store.ReportRecord
	actions    []store.ActionRecord
	events     []train.Event
	periods    []store.PeriodRecord
	baseChecks []store.BaseCheckRecord
}

// put writes s in one transaction of the tenant in ctx through the store's
// writes, and moves the project's counters past its numbers.
func (f *fixture) put(t *testing.T, ctx context.Context, s seed) {
	t.Helper()
	counters := store.Counters{NextEntrySeq: 1, NextReportNumber: 1, NextSegmentNumber: 1, NextEventSeq: int64(len(s.events)) + 1}
	err := f.store.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		errs := []error{f.store.PutParams(ctx, tx, s.project, s.params)}
		if !s.paused.IsZero() {
			errs = append(errs, f.store.SetPaused(ctx, tx, s.project, s.paused))
		}
		errs = append(errs, f.store.SetSandbox(ctx, tx, s.project, s.sandbox))
		for _, r := range s.targets {
			errs = append(errs, f.store.PutTarget(ctx, tx, r))
		}
		for _, e := range s.entries {
			errs = append(errs, f.store.PutEntry(ctx, tx, e))
			counters.NextEntrySeq = max(counters.NextEntrySeq, e.Seq+1)
		}
		for _, seg := range s.segments {
			errs = append(errs, f.store.PutSegment(ctx, tx, seg))
			counters.NextSegmentNumber = max(counters.NextSegmentNumber, seg.Number+1)
		}
		for _, r := range s.reports {
			errs = append(errs, f.store.PutReport(ctx, tx, r))
			counters.NextReportNumber = max(counters.NextReportNumber, r.Number+1)
		}
		for _, a := range s.actions {
			_, _, err := f.store.AddAction(ctx, tx, a)
			errs = append(errs, err)
		}
		_, err := f.store.AppendEvents(ctx, tx, s.project, s.events)
		errs = append(errs, err)
		for _, p := range s.periods {
			ended := p.EndedAt
			p.EndedAt = time.Time{}
			_, _, err := f.store.OpenPeriod(ctx, tx, p)
			errs = append(errs, err)
			if !ended.IsZero() {
				_, err := f.store.ClosePeriod(ctx, tx, p.Project, p.Target, p.Reason, ended)
				errs = append(errs, err)
			}
		}
		for _, b := range s.baseChecks {
			_, _, err := f.store.PutBaseCheck(ctx, tx, b)
			errs = append(errs, err)
		}
		errs = append(errs, f.store.AdvanceCounters(ctx, tx, s.project, counters))
		return errors.Join(errs...)
	})
	if err != nil {
		t.Fatalf("seed project %s: %v", s.project, err)
	}
}

func seedEntry(project ids.ProjectID, seq int64, target string, state train.EntryState) store.EntryRecord {
	return store.EntryRecord{
		Project: project, Seq: seq, Unit: itemID(int(seq)), Approval: approvalID(int(seq)), Target: target,
		Priority: train.PriorityNormal, Range: train.CommitRange{From: commit('0'), To: commit('9')},
		State: state, StateSince: at(int(seq)), SubmittedAt: at(0),
	}
}

// fullSeed returns projectA's records: three segments, the first landed
// after a waiver that answered report 1; an action key with slashes; events
// of both target branches; a closed, a project and an open period.
func fullSeed() seed {
	p := projectA
	e1, e2 := seedEntry(p, 1, "main", train.EntryLanded), seedEntry(p, 2, "main", train.EntryOnTrain)
	e1.EndedAt, e1.LandedTipUpdate, e1.GoneReported = at(60), 6, true
	e2.Dependencies = []train.Dependency{{Unit: itemID(91), Until: train.StepLanded}, {Unit: itemID(92), Until: train.StepBoarded}}
	e2.Fix = &store.FixedSegment{Base: commit('a'), Tip: commit('b'), Fixes: []train.Commit{commit('c')}}
	e3 := seedEntry(p, 3, "release", train.EntryAwaitingAnswer)
	e3.Report = 2
	e4 := seedEntry(p, 4, "main", train.EntryAlighted)
	e4.EndedAt = at(180)
	e5 := seedEntry(p, 5, "main", train.EntryBuilding)
	e5.Urgent, e5.Priority, e5.Location = true, train.PriorityHigh, "builds/5"
	e5.Held, e5.HeldAt, e5.HoldYieldPending, e5.BlockingSince = true, at(40), true, at(41)
	e5.LandAsLandedBase, e5.LocalFailures, e5.RestorePending = commit('d'), 1, true
	e5.Build = &store.Build{
		Segment: 4, Base: commit('e'), Step: train.ActionBasicCheck, StepKey: "build/5/basic-check", Tip: commit('f'),
		Branch: "train/main/4", CompareFetchedTip: true, Redo: true, ChangedFiles: []string{"go.mod", "main.go"},
		BasicCheckOutput: "FAIL: TestBuild\n", ContainsKey: "contains/5", CredentialsKey: "credentials/5",
		Urgent: true, OnBase: true, BaseCheckDigest: "digest-1",
	}

	evidence := train.Evidence{
		Base: commit('1'), ChangedFiles: []string{"net/dial.go"}, Basis: "the failing test touches no changed file",
		FailedChecks: []train.FailedCheck{{
			Name: "unit", Test: "TestDial", Link: "https://example.test/checks/1/unit", Class: train.FailureTestOrCode,
			Retryable: true, Files: []string{"net/dial_test.go"}, FilesKnown: true,
		}},
		UnlandedInBase: true, NotRestored: true,
	}
	waiver := train.Waiver{Reason: "flaky network test", By: ids.RunID("00000000-0000-4000-b000-000000000001"), Report: 1, Evidence: evidence}
	checks := []train.CheckRun{
		{Name: "unit", Link: "https://example.test/checks/1/unit", StartedAt: at(2), EndedAt: at(3)},
		{Name: "lint", Link: "https://example.test/checks/1/lint", StartedAt: at(2), EndedAt: at(2).Add(30 * time.Second)},
	}
	s1 := store.SegmentRecord{
		Project: p, Number: 1, Entry: 1, Target: "main", Base: commit('1'), Tip: commit('2'), Branch: "train/main/1",
		BranchLink: "https://example.test/branches/train/main/1", State: train.SegmentLanded,
		CheckRequestRef: "check-request-1", CheckRequestLink: "https://example.test/checks/1", Retries: 1,
		WaiverReason: waiver.Reason, WaiverBy: waiver.By, WaiverReport: 1, LandingKey: "land/1",
		StateTimes: store.StateTimes{
			train.SegmentAwaitingCheck: at(1), train.SegmentChecking: at(2), train.SegmentFailed: at(3), train.SegmentLanded: at(5),
		},
		BuildStartedAt: at(0), Checks: checks, ChangedFiles: []string{"net/dial.go", "net/dial_test.go"},
		PolledAt: at(3), FailedChecks: []string{"unit"},
	}
	s2 := store.SegmentRecord{
		Project: p, Number: 2, Entry: 2, Target: "main", Position: 1, Base: commit('2'), Tip: commit('3'),
		Branch: "train/main/2", State: train.SegmentChecking, Urgent: true, WaitingForAhead: true,
		LandingUnknown: true, CheckKey: "check/2", RetryDue: true, BuildStartedAt: at(8),
		StateTimes: store.StateTimes{train.SegmentChecking: at(10)},
		Checks:     []train.CheckRun{{Name: "race", StartedAt: at(10)}},
	}
	s3 := store.SegmentRecord{
		Project: p, Number: 3, Entry: 4, Target: "main", Position: 2, Base: commit('3'), Tip: commit('4'),
		Branch: "train/main/3", State: train.SegmentVoided, VoidReason: train.VoidAlighted, BuildStartedAt: at(150),
		StateTimes: store.StateTimes{train.SegmentVoided: at(170)},
	}

	fix := &store.FixedSegment{Base: commit('a'), Tip: commit('b'), Fixes: []train.Commit{commit('c')}}
	reports := []store.ReportRecord{
		{
			Project: p, Number: 1, Entry: 1, Segment: 1, Kind: train.ReportNeedsJudgement, Reason: train.ReasonCheckFailedUnrelated,
			Evidence: evidence, CanRetry: true, CanWaive: true, IssuedAt: at(3), Stopped: 2 * time.Minute,
			AnswerKind: train.AnswerWaive, Answer: store.ReportAnswer{Waiver: &waiver}, AnsweredAt: at(4),
		},
		{
			Project: p, Number: 2, Entry: 3, Kind: train.ReportNeedsAuthor, Reason: train.ReasonReplayConflict,
			Evidence: train.Evidence{Base: commit('3'), ConflictCommit: commit('4'), ConflictFiles: []string{"go.sum"}},
			IssuedAt: at(30), StoppedSince: at(31),
		},
		{
			Project: p, Number: 3, Entry: 2, Segment: 2, Kind: train.ReportNeedsAuthor, Reason: train.ReasonBasicCheckFailed,
			Evidence: train.Evidence{Base: commit('5'), BasicCheckOutput: "vet: unreachable code\n"}, CanRetry: true,
			IssuedAt: at(8), AnswerKind: train.AnswerFix, Answer: store.ReportAnswer{Fix: fix}, AnsweredAt: at(9),
		},
	}

	actions := []store.ActionRecord{
		{
			Project: p, Key: "fetch/main/1", Kind: train.ActionFetch, Target: "main", Step: "fetched",
			Payload: json.RawMessage(`{"target":"main"}`), Result: json.RawMessage(`{"tip":"2222"}`), Attempts: 1,
			CreatedAt: at(0), FinishedAt: at(1),
		},
		{
			Project: p, Key: "build/5/basic-check", Kind: train.ActionBasicCheck, Target: "main", Entry: 5,
			CommandID: ids.CommandID("00000000-0000-4000-c000-000000000001"), Step: "running",
			Payload: json.RawMessage(`{"base":"eeee"}`), Attempts: 2, NextTryAt: at(45), FirstFailedAt: at(42),
			BlockedClass: train.BlockedCredential, BlockedDirectory: "cache", BlockedCredentials: []string{"NPM_TOKEN"},
			LastError: "credential", CreatedAt: at(41),
		},
		{
			Project: p, Key: "land/1", Kind: train.ActionFastForward, Target: "main", Segment: 1,
			Payload: json.RawMessage(`{"segment":1}`), Result: json.RawMessage(`{"landed":true}`), CreatedAt: at(4), FinishedAt: at(5),
		},
	}

	segRef := &train.SegmentRef{ID: store.SegmentIDOf(1), Base: commit('1'), Tip: commit('2')}
	events := []train.Event{
		{Kind: train.EventBoarded, At: at(1), Entry: entryRef(1, "main"), Segment: segRef, Payload: train.BoardedPayload{
			Branch: s1.Branch, BranchLink: s1.BranchLink,
		}},
		{Kind: train.EventNeedsJudgement, At: at(3), Entry: entryRef(1, "main"), Payload: train.ReportPayload{
			Report: 1, Reason: train.ReasonCheckFailedUnrelated, Evidence: evidence, CanRetry: true, CanWaive: true,
		}},
		{Kind: train.EventLanded, At: at(5), Entry: entryRef(1, "main"), Segment: segRef, Payload: train.LandedPayload{
			CheckRequest: &train.CheckRequestRef{Ref: s1.CheckRequestRef, Link: s1.CheckRequestLink}, Checks: checks, Waiver: &waiver, Base: commit('1'),
		}},
		{Kind: train.EventTargetBroken, At: at(20), Payload: train.TargetBrokenPayload{
			Target: "main", FailedChecks: evidence.FailedChecks, FailedCommit: commit('6'), LastPassed: commit('2'), LandedSince: []ids.ItemID{itemID(1)},
		}},
		{Kind: train.EventYielded, At: at(32), Entry: entryRef(3, "release"), Payload: train.YieldedPayload{Cause: train.YieldHold}},
		{Kind: train.EventSandboxUnusable, At: at(43), Payload: train.SandboxUnusablePayload{
			Cause: train.SandboxCredentialsMissing, Credentials: []string{"NPM_TOKEN"},
		}},
	}

	return seed{
		project: p,
		params: train.Params{
			BasicCheckCommand: "make check", BuildCredentials: []string{"NPM_TOKEN", "DEPLOY_KEY"}, MaxSegments: 4,
			CheckPollInterval: 30 * time.Second, MaxCheckRetries: 1, MaxLocalFailures: 2, StepTimeout: 20 * time.Minute, FailureDeadline: 40 * time.Minute,
		},
		paused:  at(50),
		sandbox: &store.SandboxRecord{Cause: train.SandboxCredentialsMissing, Directory: "cache", Credentials: []string{"NPM_TOKEN"}},
		targets: []store.TargetRecord{
			{
				Project: p, Target: "main", Tip: commit('2'), TargetExists: true, Broken: true, FailingCommit: commit('6'),
				LastPassingCommit: commit('2'), TipCheckRetries: 1, WaiveRefused: true, TipReadKey: "read-tip/main/7", TipUpdates: 7,
				RollbackWalk: &store.RollbackWalk{From: commit('7'), Tip: commit('2'), Start: 7, Below: 6, First: 5, Gone: []store.GoneUnit{
					{Entry: 1, Unit: itemID(1), Approval: approvalID(1), LandedTip: commit('2')},
					{Entry: 4, Unit: itemID(4), Approval: approvalID(4), LandedTip: commit('3'), AsLanded: true},
				}},
				CheckUsage: 3, TipFailedChecks: []string{"unit"}, LandedSincePass: []ids.ItemID{itemID(1)}, LandedWhileBroken: 1,
				FetchedTip: commit('8'), FetchedAgainst: commit('2'),
				YieldPreparation: &store.YieldPreparation{
					Entry: 5, Segment: 2, ResumeKey: "resume/5", Resumed: true, CredentialsKey: "credentials/5", CredentialsChecked: true,
				},
			},
			{Project: p, Target: "release", Tip: commit('9'), TargetExists: true},
		},
		entries:  []store.EntryRecord{e1, e2, e3, e4, e5},
		segments: []store.SegmentRecord{s1, s2, s3},
		reports:  reports,
		actions:  actions,
		events:   events,
		periods: []store.PeriodRecord{
			{Project: p, Target: "main", Reason: train.UnavailableFull, StartedAt: at(10), EndedAt: at(20)},
			{Project: p, Reason: train.UnavailablePaused, StartedAt: at(50)},
			{Project: p, Target: "release", Reason: train.UnavailableBroken, StartedAt: at(25)},
		},
		baseChecks: []store.BaseCheckRecord{
			{Project: p, Base: commit('e'), CommandDigest: "digest-1", Passed: true, RecordedAt: at(38)},
			{Project: p, Base: commit('e'), CommandDigest: "digest-2", FailureSummary: "go vet failed", RecordedAt: at(39)},
			{Project: p, Base: commit('1'), CommandDigest: "digest-1", Passed: true, RecordedAt: at(0)},
		},
	}
}

// smallSeed returns one or two records of every table for project p.
func smallSeed(p ids.ProjectID) seed {
	e1 := seedEntry(p, 1, "main", train.EntryOnTrain)
	e1.Dependencies = []train.Dependency{{Unit: itemID(93), Until: train.StepLanded}}
	return seed{
		project: p,
		params:  train.DefaultParams(),
		targets: []store.TargetRecord{{Project: p, Target: "main", Tip: commit('2'), TargetExists: true}},
		entries: []store.EntryRecord{e1, seedEntry(p, 2, "release", train.EntryQueued)},
		segments: []store.SegmentRecord{{
			Project: p, Number: 1, Entry: 1, Target: "main", Base: commit('1'), Tip: commit('2'), Branch: "train/main/1",
			State: train.SegmentChecking, BuildStartedAt: at(0), Checks: []train.CheckRun{{Name: "race", StartedAt: at(2)}},
		}},
		reports: []store.ReportRecord{{
			Project: p, Number: 1, Entry: 1, Segment: 1, Kind: train.ReportNeedsAuthor, Reason: train.ReasonReplayConflict, IssuedAt: at(3),
		}},
		actions: []store.ActionRecord{{Project: p, Key: "fetch/main/1", Kind: train.ActionFetch, Target: "main", CreatedAt: at(0)}},
		events: []train.Event{
			{Kind: train.EventYielded, At: at(1), Entry: entryRef(2, "release"), Payload: train.YieldedPayload{Cause: train.YieldAlight}},
			{Kind: train.EventTargetRecovered, At: at(4), Payload: train.TargetRecoveredPayload{Target: "main", PassedCommit: commit('2')}},
		},
		periods: []store.PeriodRecord{{Project: p, Target: "main", Reason: train.UnavailableBroken, StartedAt: at(1)}},
		baseChecks: []store.BaseCheckRecord{{
			Project: p, Base: commit('1'), CommandDigest: "digest-1", FailureSummary: "lint failed", RecordedAt: at(0),
		}},
	}
}

// TestFixtureSeedsEveryTable checks that the fixture leaves rows of both of
// tenant-a's projects in every train table, and of tenant-b's project only
// in tenant-b's context.
func TestFixtureSeedsEveryTable(t *testing.T) {
	f := newFixture(t)
	for _, table := range store.Tables() {
		for _, c := range []struct {
			ctx  context.Context
			want []ids.ProjectID
		}{
			{f.ctx, []ids.ProjectID{projectA, projectB}},
			{f.other, []ids.ProjectID{projectC}},
		} {
			// The tenant plugin scopes only a statement whose model embeds
			// tenant.Model.
			var rows []struct {
				tenant.Model
				ProjectID ids.ProjectID
			}
			if err := f.db.WithContext(c.ctx).Table(table).Distinct("project_id").Order("project_id").Find(&rows).Error; err != nil {
				t.Fatalf("projects of %s: %v", table, err)
			}
			var got []ids.ProjectID
			for _, r := range rows {
				got = append(got, r.ProjectID)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("%s holds rows of projects %q, want %q", table, got, c.want)
			}
		}
	}
}
