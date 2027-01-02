package mapping

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

const proj ids.ProjectID = "p1"

func at(minute int) time.Time { return time.Date(2027, 1, 1, 0, minute, 0, 0, time.UTC) }

func testEntry(seq int64, unit ids.ItemID, target string, state train.EntryState, set func(*store.EntryRecord)) store.EntryRecord {
	r := store.EntryRecord{
		Project: proj, Seq: seq, Unit: unit, Approval: ids.ApprovalID(string(unit) + "-approval"), Target: target,
		Priority: train.PriorityNormal, Range: train.CommitRange{From: "from", To: "to"}, Location: "loc-" + string(unit),
		State: state, StateSince: at(int(seq) * 2), SubmittedAt: at(int(seq)*2 - 1),
	}
	if set != nil {
		set(&r)
	}
	return r
}

func endedAtSince(r *store.EntryRecord) { r.EndedAt = r.StateSince }

func testSegment(number, entry int64, target string, state train.SegmentState, set func(*store.SegmentRecord)) store.SegmentRecord {
	r := store.SegmentRecord{
		Project: proj, Number: number, Entry: entry, Target: target, Position: int(number),
		Base: train.Commit(fmt.Sprintf("base-%d", number)), Tip: train.Commit(fmt.Sprintf("tip-%d", number)),
		Branch: fmt.Sprintf("train/%d", number), State: state,
		StateTimes: store.StateTimes{state: at(int(number) + 1)}, BuildStartedAt: at(int(number)),
	}
	if set != nil {
		set(&r)
	}
	return r
}

func testReport(number train.ReportNumber, entry int64, kind train.ReportKind, reason train.ReportReason, set func(*store.ReportRecord)) store.ReportRecord {
	r := store.ReportRecord{
		Project: proj, Number: number, Entry: entry, Kind: kind, Reason: reason,
		Evidence: train.Evidence{Base: train.Commit(fmt.Sprintf("base-of-report-%d", number))}, IssuedAt: at(int(number) + 20),
	}
	if set != nil {
		set(&r)
	}
	return r
}

// fullSnapshot is a project with two target branches whose records give
// every field of the core a non-zero value somewhere, and set the record
// fields the core does not carry.
func fullSnapshot() Snapshot {
	fix := &store.FixedSegment{Base: "fix-base", Tip: "fix-tip", Fixes: []train.Commit{"fix-1", "fix-2"}}
	return Snapshot{
		Project: store.ProjectRecord{
			Project: proj, Known: true,
			Params: train.Params{
				BasicCheckCommand: "make check", BuildCredentials: []string{"NPM_TOKEN", "PYPI_TOKEN"},
				MaxSegments: 3, CheckPollInterval: 7 * time.Second, MaxCheckRetries: 4, MaxLocalFailures: 5,
				StepTimeout: 11 * time.Minute, FailureDeadline: 13 * time.Minute,
			},
			PausedSince: at(1),
			Sandbox:     &store.SandboxRecord{Cause: train.SandboxMountRejected, Directory: "/cache", Credentials: []string{"PYPI_TOKEN"}},
			Counters:    store.Counters{NextEntrySeq: 20, NextReportNumber: 8, NextSegmentNumber: 40, NextEventSeq: 50},
		},
		Targets: []store.TargetRecord{
			{
				Project: proj, Target: "main", Tip: "tip-main", TargetExists: true, Broken: true, FailingCommit: "failing",
				LastPassingCommit: "passing", TipCheckRetries: 2, WaiveRefused: true, TipReadKey: "tip/tip-main", TipUpdates: 9,
				RollbackWalk: &store.RollbackWalk{
					From: "tip-old", Tip: "tip-main", Start: 8, Below: 7, First: 6,
					Gone: []store.GoneUnit{
						{Entry: 1, Unit: "u1", Approval: "u1-approval", LandedTip: "tip-20"},
						{Entry: 16, Unit: "u18", Approval: "u18-approval", LandedTip: "base-16", AsLanded: true},
					},
				},
				CheckUsage: 3, TipFailedChecks: []string{"lint", "test"}, LandedSincePass: []ids.ItemID{"u1", "u10"},
				LandedWhileBroken: 1, FetchedTip: "fetched", FetchedAgainst: "tip-main",
				YieldPreparation: &store.YieldPreparation{
					Entry: 2, Segment: 21, ResumeKey: "resume/2", Resumed: true, CredentialsKey: "credentials/2", CredentialsChecked: true,
				},
			},
			{Project: proj, Target: "release/1", Tip: "tip-rel"},
		},
		Entries: []store.EntryRecord{
			testEntry(1, "u1", "main", train.EntryLanded, func(r *store.EntryRecord) {
				r.GoneReported, r.LandedTipUpdate = true, 5
				endedAtSince(r)
			}),
			testEntry(2, "u2", "main", train.EntryOnTrain, func(r *store.EntryRecord) {
				r.Urgent, r.Priority = true, train.PriorityHigh
			}),
			testEntry(3, "u3", "main", train.EntryAwaitingAnswer, func(r *store.EntryRecord) {
				r.Report, r.Held, r.HeldAt, r.HoldYieldPending, r.BlockingSince = 4, true, at(40), true, at(41)
			}),
			testEntry(4, "u4", "main", train.EntryBuilding, func(r *store.EntryRecord) {
				r.Build = &store.Build{
					Segment: 33, Base: "base-4", Step: train.ActionFetch, StepKey: "fetch/4", CompareFetchedTip: true, Redo: true, Urgent: true,
				}
				r.Dependencies = []train.Dependency{{Unit: "u1", Until: train.StepLanded}, {Unit: "u10", Until: train.StepBoarded}, {Unit: "u11", Until: train.StepLanded}}
				r.LocalFailures, r.RestorePending = 2, true
			}),
			testEntry(5, "u5", "main", train.EntryQueued, func(r *store.EntryRecord) {
				r.Fix, r.Report, r.LandAsLandedBase = fix, 3, "base-5"
			}),
			testEntry(6, "u6", "main", train.EntryAlighted, func(r *store.EntryRecord) {
				r.Build = &store.Build{Segment: 34, Base: "base-6", Step: train.ActionBasicCheck, StepKey: "basic-check/6", Tip: "tip-6"}
			}),
			testEntry(7, "u7", "main", train.EntryAlighted, endedAtSince),
			testEntry(8, "u10", "release/1", train.EntryLanded, endedAtSince),
			testEntry(9, "u11", "release/1", train.EntryQueued, func(r *store.EntryRecord) { r.Report = 5 }),
			testEntry(10, "u12", "release/1", train.EntryBuilding, func(r *store.EntryRecord) {
				r.Build = &store.Build{Segment: 35, Base: "base-10", Step: train.ActionReplay, ContainsKey: "contains/10/35"}
			}),
			testEntry(11, "u14", "release/1", train.EntryBuilding, func(r *store.EntryRecord) {
				r.Build = &store.Build{Segment: 36, Base: "base-11", Step: train.ActionPush, StepKey: "push/11", Tip: "tip-11", Branch: "train/36"}
			}),
			testEntry(12, "u15", "release/1", train.EntryOnTrain, nil),
			testEntry(13, "u13", "main", train.EntryOnTrain, nil),
			testEntry(14, "u16", "main", train.EntryBuilding, func(r *store.EntryRecord) {
				r.Build = &store.Build{
					Segment: 37, Base: "base-14", Step: train.ActionCheckCredentials, Tip: "tip-14", ChangedFiles: []string{"f.go"},
					CredentialsKey: "credentials/14/37",
				}
			}),
			testEntry(15, "u17", "release/1", train.EntryBuilding, func(r *store.EntryRecord) {
				r.Build = &store.Build{
					Segment: 38, Base: "base-15", Step: train.ActionBasicCheck, OnBase: true, StepKey: "base_check/15/38", Tip: "tip-15",
					ChangedFiles: []string{"g.go"}, BasicCheckOutput: "g.go: fails", BaseCheckDigest: store.DigestCommand("make check"),
				}
			}),
		},
		Segments: []store.SegmentRecord{
			testSegment(20, 1, "main", train.SegmentLanded, func(r *store.SegmentRecord) {
				r.BranchLink, r.CheckRequestRef, r.CheckRequestLink = "https://host/train/20", "cr-20", "https://host/cr/20"
				r.Checks = []train.CheckRun{{Name: "build", Link: "https://host/check/1", StartedAt: at(21), EndedAt: at(22)}}
				r.WaiverReason, r.WaiverBy, r.WaiverReport = "flaky", "run-1", 2
				r.StateTimes = store.StateTimes{train.SegmentAwaitingCheck: at(20), train.SegmentChecking: at(21), train.SegmentPassed: at(22), train.SegmentLanded: at(23)}
			}),
			testSegment(21, 2, "main", train.SegmentChecking, func(r *store.SegmentRecord) {
				r.Urgent, r.CheckRequestRef, r.CheckKey, r.Retries = true, "cr-21", "conclude/21", 1
				r.Checks = []train.CheckRun{{Name: "test", StartedAt: at(24)}}
				r.ChangedFiles, r.PolledAt = []string{"c.go"}, at(25)
			}),
			testSegment(22, 3, "main", train.SegmentFailed, func(r *store.SegmentRecord) {
				r.WaitingForAhead, r.FailedChecks, r.RetryDue = true, []string{"test"}, true
			}),
			testSegment(26, 5, "main", train.SegmentVoided, func(r *store.SegmentRecord) { r.VoidReason = train.VoidAnswered }),
			testSegment(28, 8, "release/1", train.SegmentLanded, func(r *store.SegmentRecord) { r.LandingUnknown = true }),
			testSegment(29, 12, "release/1", train.SegmentPassed, func(r *store.SegmentRecord) { r.LandingKey = "land/29" }),
			testSegment(31, 13, "main", train.SegmentAwaitingCheck, nil),
		},
		Reports: []store.ReportRecord{
			testReport(2, 1, train.ReportNeedsJudgement, train.ReasonCheckNotRetryable, func(r *store.ReportRecord) {
				r.Segment, r.CanWaive, r.AnswerKind, r.AnsweredAt = 20, true, train.AnswerWaive, at(30)
				r.Answer = store.ReportAnswer{Waiver: &train.Waiver{Reason: "flaky", By: "run-1", Report: 2, Evidence: train.Evidence{Base: "base-20"}}}
			}),
			testReport(3, 5, train.ReportNeedsAuthor, train.ReasonCheckFailedRelated, func(r *store.ReportRecord) {
				r.AnswerKind, r.Answer, r.AnsweredAt = train.AnswerFix, store.ReportAnswer{Fix: fix}, at(31)
			}),
			testReport(4, 3, train.ReportNeedsJudgement, train.ReasonCheckFailedUnrelated, func(r *store.ReportRecord) {
				r.Segment, r.CanRetry, r.CanWaive, r.Stopped, r.StoppedSince = 22, true, true, 90*time.Second, at(42)
				r.Evidence = train.Evidence{
					Base: "base-22", ConflictCommit: "conflict-1", ConflictFiles: []string{"a.go"}, BasicCheckOutput: "output",
					FailedChecks: []train.FailedCheck{{
						Name: "test", Test: "TestRace", Link: "https://host/log/1", Class: train.FailureTestOrCode,
						Retryable: true, Files: []string{"b.go"}, FilesKnown: true,
					}},
					ChangedFiles: []string{"c.go"}, Basis: "basis", UnlandedInBase: true,
				}
			}),
			testReport(5, 9, train.ReportNeedsAuthor, train.ReasonReplayConflict, func(r *store.ReportRecord) {
				r.Evidence = train.Evidence{Base: "base-9", ConflictCommit: "conflict-9", ConflictFiles: []string{"d.go"}, NotRestored: true}
			}),
		},
		BaseChecks: []store.BaseCheckRecord{
			{Project: proj, Base: "base-15", CommandDigest: store.DigestCommand("make check"), FailureSummary: "base-15 fails", RecordedAt: at(70)},
			{Project: proj, Base: "base-6", CommandDigest: store.DigestCommand("make check"), Passed: true, RecordedAt: at(71)},
			{Project: proj, Base: "base-15", CommandDigest: store.DigestCommand("make lint"), Passed: true, RecordedAt: at(72)},
		},
	}
}

func mustStates(t *testing.T, s Snapshot) []core.State {
	t.Helper()
	states, err := States(s)
	if err != nil {
		t.Fatalf("States: %v", err)
	}
	return states
}

func mustRecords(t *testing.T, loaded Snapshot, states []core.State, now time.Time) Snapshot {
	t.Helper()
	records, err := Records(loaded, states, now)
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	return records
}

func checkEqual[V any](t *testing.T, what string, got, want V) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s:\n got %+v\nwant %+v", what, got, want)
	}
}

// field names a field and tells whether a fixture gives it a non-zero value.
type field struct {
	name string
	set  bool
}

func checkSet(t *testing.T, what string, fields []field) {
	t.Helper()
	for _, f := range fields {
		if !f.set {
			t.Errorf("%s: %s is zero everywhere", what, f.name)
		}
	}
}

// coreFieldsSet lists fields of the core's state and each constant the
// mapping converts, and tells whether the states give each a non-zero value
// somewhere; TestMappingCoversEveryCoreField finds every field by reflection.
func coreFieldsSet(states []core.State) []field {
	anyState := func(f func(core.State) bool) bool { return slices.ContainsFunc(states, f) }
	anyEntry := func(f func(core.BoardingEntry) bool) bool {
		return anyState(func(s core.State) bool { return slices.ContainsFunc(s.Entries, f) })
	}
	anyBuild := func(f func(core.Build) bool) bool {
		return anyEntry(func(e core.BoardingEntry) bool { return e.Build != nil && f(*e.Build) })
	}
	anySegment := func(f func(core.Segment) bool) bool {
		return anyState(func(s core.State) bool { return slices.ContainsFunc(s.Segments, f) })
	}
	anyCheck := func(f func(core.Check) bool) bool {
		return anySegment(func(g core.Segment) bool { return slices.ContainsFunc(g.Checks, f) })
	}
	anyReport := func(f func(core.TrainReport) bool) bool {
		return anyState(func(s core.State) bool { return slices.ContainsFunc(s.Reports, f) })
	}
	anyEvidence := func(f func(core.Evidence) bool) bool {
		return anyReport(func(r core.TrainReport) bool { return f(r.Evidence) })
	}
	anyFailure := func(f func(core.CheckFailure) bool) bool {
		return anyEvidence(func(e core.Evidence) bool { return slices.ContainsFunc(e.Failures, f) })
	}
	defaults := train.DefaultParams()
	return []field{
		{"TargetBranch.Name", anyState(func(s core.State) bool { return s.Branch.Name != "" })},
		{"TargetBranch.RecordedTip", anyState(func(s core.State) bool { return s.Branch.RecordedTip != "" })},
		{"TargetBranch.Broken", anyState(func(s core.State) bool { return s.Branch.Broken })},
		{"TargetBranch.FailingCommit", anyState(func(s core.State) bool { return s.Branch.FailingCommit != "" })},
		{"TargetBranch.LastPassingCommit", anyState(func(s core.State) bool { return s.Branch.LastPassingCommit != "" })},
		{"TargetBranch.WaiveRefused", anyState(func(s core.State) bool { return s.Branch.WaiveRefused })},
		{"TargetBranch.TipRead", anyState(func(s core.State) bool { return s.Branch.TipRead != "" })},
		{"BoardingEntry.Sequence", anyEntry(func(e core.BoardingEntry) bool { return e.Sequence != 0 })},
		{"BoardingEntry.Unit", anyEntry(func(e core.BoardingEntry) bool { return e.Unit != "" })},
		{"BoardingEntry.Approval", anyEntry(func(e core.BoardingEntry) bool { return e.Approval != "" })},
		{"BoardingEntry.Urgent", anyEntry(func(e core.BoardingEntry) bool { return e.Urgent })},
		{"BoardingEntry.Priority high", anyEntry(func(e core.BoardingEntry) bool { return e.Priority == core.PriorityHigh })},
		{"BoardingEntry.Priority regular", anyEntry(func(e core.BoardingEntry) bool { return e.Priority == core.PriorityRegular })},
		{"BoardingEntry.Commits.From", anyEntry(func(e core.BoardingEntry) bool { return e.Commits.From != "" })},
		{"BoardingEntry.Commits.To", anyEntry(func(e core.BoardingEntry) bool { return e.Commits.To != "" })},
		{"Dependency.Unit", anyEntry(func(e core.BoardingEntry) bool {
			return slices.ContainsFunc(e.Dependencies, func(d core.Dependency) bool { return d.Unit != "" })
		})},
		{"Dependency.Step boarded", anyEntry(func(e core.BoardingEntry) bool {
			return slices.ContainsFunc(e.Dependencies, func(d core.Dependency) bool { return d.Step == core.DependencyBoarded })
		})},
		{"Dependency.Step landed", anyEntry(func(e core.BoardingEntry) bool {
			return slices.ContainsFunc(e.Dependencies, func(d core.Dependency) bool { return d.Step == core.DependencyLanded })
		})},
		{"BoardingEntry.Location", anyEntry(func(e core.BoardingEntry) bool { return e.Location != "" })},
		{"BoardingEntry.Status queued", anyEntry(func(e core.BoardingEntry) bool { return e.Status == core.EntryQueued })},
		{"BoardingEntry.Status building", anyEntry(func(e core.BoardingEntry) bool { return e.Status == core.EntryBuilding })},
		{"BoardingEntry.Status on_train", anyEntry(func(e core.BoardingEntry) bool { return e.Status == core.EntryOnTrain })},
		{"BoardingEntry.Status awaiting_answer", anyEntry(func(e core.BoardingEntry) bool { return e.Status == core.EntryAwaitingAnswer })},
		{"BoardingEntry.Status landed", anyEntry(func(e core.BoardingEntry) bool { return e.Status == core.EntryLanded })},
		{"BoardingEntry.Status alighted", anyEntry(func(e core.BoardingEntry) bool { return e.Status == core.EntryAlighted })},
		{"BoardingEntry.Since", anyEntry(func(e core.BoardingEntry) bool { return !e.Since.IsZero() })},
		{"BoardingEntry.Held", anyEntry(func(e core.BoardingEntry) bool { return e.Held })},
		{"BoardingEntry.HeldAt", anyEntry(func(e core.BoardingEntry) bool { return !e.HeldAt.IsZero() })},
		{"BoardingEntry.HoldYieldPending", anyEntry(func(e core.BoardingEntry) bool { return e.HoldYieldPending })},
		{"BoardingEntry.BlockingSince", anyEntry(func(e core.BoardingEntry) bool { return !e.BlockingSince.IsZero() })},
		{"FixedSegment.Base", anyEntry(func(e core.BoardingEntry) bool { return e.Fix != nil && e.Fix.Base != "" })},
		{"FixedSegment.Tip", anyEntry(func(e core.BoardingEntry) bool { return e.Fix != nil && e.Fix.Tip != "" })},
		{"FixedSegment.Fixes", anyEntry(func(e core.BoardingEntry) bool { return e.Fix != nil && len(e.Fix.Fixes) > 0 })},
		{"BoardingEntry.Report", anyEntry(func(e core.BoardingEntry) bool { return e.Report != 0 })},
		{"BoardingEntry.LandAsLandedBase", anyEntry(func(e core.BoardingEntry) bool { return e.LandAsLandedBase != "" })},
		{"Build.Segment", anyBuild(func(b core.Build) bool { return b.Segment != 0 })},
		{"Build.Base", anyBuild(func(b core.Build) bool { return b.Base != "" })},
		{"Build.Step fetch", anyBuild(func(b core.Build) bool { return b.Step == core.StepFetch })},
		{"Build.Step replay", anyBuild(func(b core.Build) bool { return b.Step == core.StepReplay })},
		{"Build.Step basic_check", anyBuild(func(b core.Build) bool { return b.Step == core.StepBasicCheck })},
		{"Build.Step push", anyBuild(func(b core.Build) bool { return b.Step == core.StepPush })},
		{"Build.Step credentials", anyBuild(func(b core.Build) bool { return b.Step == core.StepCredentials })},
		{"Build.Step base_check", anyBuild(func(b core.Build) bool { return b.Step == core.StepBaseCheck })},
		{"CheckFailure.Class", anyFailure(func(f core.CheckFailure) bool { return f.Class == core.FailureTestOrCode })},
		{"Build.StepKey", anyBuild(func(b core.Build) bool { return b.StepKey != "" })},
		{"Build.Tip", anyBuild(func(b core.Build) bool { return b.Tip != "" })},
		{"Build.Branch", anyBuild(func(b core.Build) bool { return b.Branch != "" })},
		{"BoardingEntry.GoneReported", anyEntry(func(e core.BoardingEntry) bool { return e.GoneReported })},
		{"Segment.ID", anySegment(func(g core.Segment) bool { return g.ID != 0 })},
		{"Segment.Entry", anySegment(func(g core.Segment) bool { return g.Entry != 0 })},
		{"Segment.Position", anySegment(func(g core.Segment) bool { return g.Position != 0 })},
		{"Segment.Base", anySegment(func(g core.Segment) bool { return g.Base != "" })},
		{"Segment.Tip", anySegment(func(g core.Segment) bool { return g.Tip != "" })},
		{"Segment.Branch", anySegment(func(g core.Segment) bool { return g.Branch != "" })},
		{"Segment.Status awaiting_check", anySegment(func(g core.Segment) bool { return g.Status == core.SegmentAwaitingCheck })},
		{"Segment.Status checking", anySegment(func(g core.Segment) bool { return g.Status == core.SegmentChecking })},
		{"Segment.Status passed", anySegment(func(g core.Segment) bool { return g.Status == core.SegmentPassed })},
		{"Segment.Status failed", anySegment(func(g core.Segment) bool { return g.Status == core.SegmentFailed })},
		{"Segment.Status landed", anySegment(func(g core.Segment) bool { return g.Status == core.SegmentLanded })},
		{"Segment.Status voided", anySegment(func(g core.Segment) bool { return g.Status == core.SegmentVoided })},
		{"Segment.Urgent", anySegment(func(g core.Segment) bool { return g.Urgent })},
		{"Segment.CheckRequest", anySegment(func(g core.Segment) bool { return g.CheckRequest != "" })},
		{"Segment.CheckRequestLink", anySegment(func(g core.Segment) bool { return g.CheckRequestLink != "" })},
		{"Check.Ref", anyCheck(func(c core.Check) bool { return c.Ref != "" })},
		{"Check.Link", anyCheck(func(c core.Check) bool { return c.Link != "" })},
		{"Check.Started", anyCheck(func(c core.Check) bool { return !c.Started.IsZero() })},
		{"Check.Finished", anyCheck(func(c core.Check) bool { return !c.Finished.IsZero() })},
		{"Segment.Retries", anySegment(func(g core.Segment) bool { return g.Retries != 0 })},
		{"Waiver.Reason", anySegment(func(g core.Segment) bool { return g.Waiver != nil && g.Waiver.Reason != "" })},
		{"Waiver.By", anySegment(func(g core.Segment) bool { return g.Waiver != nil && g.Waiver.By != "" })},
		{"Segment.WaitingForAhead", anySegment(func(g core.Segment) bool { return g.WaitingForAhead })},
		{"Segment.VoidReason", anySegment(func(g core.Segment) bool { return g.VoidReason != "" })},
		{"Segment.StatusTimes", anySegment(func(g core.Segment) bool { return len(g.StatusTimes) > 1 })},
		{"Segment.CheckKey", anySegment(func(g core.Segment) bool { return g.CheckKey != "" })},
		{"Segment.Landing", anySegment(func(g core.Segment) bool { return g.Landing != "" })},
		{"TrainReport.Number", anyReport(func(r core.TrainReport) bool { return r.Number != 0 })},
		{"TrainReport.Entry", anyReport(func(r core.TrainReport) bool { return r.Entry != 0 })},
		{"TrainReport.Reason", anyReport(func(r core.TrainReport) bool { return r.Reason != "" })},
		{"TrainReport.Answer unanswered", anyReport(func(r core.TrainReport) bool { return r.Answer == nil })},
		{"Answer.Kind", anyReport(func(r core.TrainReport) bool { return r.Answer != nil && r.Answer.Kind != "" })},
		{"Answer.Fix", anyReport(func(r core.TrainReport) bool { return r.Answer != nil && r.Answer.Fix != nil })},
		{"Answer.Waiver", anyReport(func(r core.TrainReport) bool { return r.Answer != nil && r.Answer.Waiver != nil })},
		{"TrainReport.IssuedAt", anyReport(func(r core.TrainReport) bool { return !r.IssuedAt.IsZero() })},
		{"TrainReport.Stopped", anyReport(func(r core.TrainReport) bool { return r.Stopped != 0 })},
		{"Evidence.Base", anyEvidence(func(e core.Evidence) bool { return e.Base != "" })},
		{"Evidence.ConflictCommits", anyEvidence(func(e core.Evidence) bool { return len(e.ConflictCommits) > 0 })},
		{"Evidence.ConflictFiles", anyEvidence(func(e core.Evidence) bool { return len(e.ConflictFiles) > 0 })},
		{"Evidence.Output", anyEvidence(func(e core.Evidence) bool { return e.Output != "" })},
		{"CheckFailure.Check", anyFailure(func(f core.CheckFailure) bool { return f.Check != "" })},
		{"CheckFailure.Test", anyFailure(func(f core.CheckFailure) bool { return f.Test != "" })},
		{"CheckFailure.Link", anyFailure(func(f core.CheckFailure) bool { return f.Link != "" })},
		{"CheckFailure.Files", anyFailure(func(f core.CheckFailure) bool { return len(f.Files) > 0 })},
		{"Evidence.ChangedFiles", anyEvidence(func(e core.Evidence) bool { return len(e.ChangedFiles) > 0 })},
		{"Evidence.Basis", anyEvidence(func(e core.Evidence) bool { return e.Basis != "" })},
		{"Evidence.Retryable", anyEvidence(func(e core.Evidence) bool { return e.Retryable })},
		{"Evidence.Waivable", anyEvidence(func(e core.Evidence) bool { return e.Waivable })},
		{"Evidence.UnlandedInBase", anyEvidence(func(e core.Evidence) bool { return e.UnlandedInBase })},
		{"TrainParams.BasicCheckCommand", anyState(func(s core.State) bool { return s.Params.BasicCheckCommand != "" })},
		{"TrainParams.BuildCredentials", anyState(func(s core.State) bool { return len(s.Params.BuildCredentials) > 0 })},
		{"TrainParams.MaxSegments", anyState(func(s core.State) bool { return s.Params.MaxSegments != defaults.MaxSegments })},
		{"TrainParams.PollInterval", anyState(func(s core.State) bool { return s.Params.PollInterval != defaults.CheckPollInterval })},
		{"TrainParams.MaxCheckRetries", anyState(func(s core.State) bool { return s.Params.MaxCheckRetries != defaults.MaxCheckRetries })},
		{"TrainParams.MaxStepFailures", anyState(func(s core.State) bool { return s.Params.MaxStepFailures != defaults.MaxLocalFailures })},
		{"TrainParams.StepTimeout", anyState(func(s core.State) bool { return s.Params.StepTimeout != defaults.StepTimeout })},
		{"TrainParams.FailureDeadline", anyState(func(s core.State) bool { return s.Params.FailureDeadline != defaults.FailureDeadline })},
		{"State.Paused", anyState(func(s core.State) bool { return s.Paused })},
		{"State.PausedAt", anyState(func(s core.State) bool { return !s.PausedAt.IsZero() })},
		{"SandboxCondition.RefusedMount", anyState(func(s core.State) bool { return s.Sandbox.RefusedMount != "" })},
		{"SandboxCondition.MissingCredentials", anyState(func(s core.State) bool { return len(s.Sandbox.MissingCredentials) > 0 })},
		{"State.NextSequence", anyState(func(s core.State) bool { return s.NextSequence > 1 })},
		{"State.NextReport", anyState(func(s core.State) bool { return s.NextReport > 1 })},
		{"State.NextSegment", anyState(func(s core.State) bool { return s.NextSegment > 1 })},
		{"State.ForeignLanded", anyState(func(s core.State) bool { return slices.Contains(mapValues(s.ForeignLanded), true) })},
	}
}

func mapValues[K comparable, V any](m map[K]V) []V {
	var vs []V
	for _, v := range m {
		vs = append(vs, v)
	}
	return vs
}

// TestSnapshotRoundTrip checks that a project's records converted to core
// states and back give the same records, and the states converted to records
// and back give the same states, with every field of the core covered.
func TestSnapshotRoundTrip(t *testing.T) {
	loaded := fullSnapshot()
	states := mustStates(t, loaded)
	if len(states) != 2 || states[0].Branch.Name != "main" || states[1].Branch.Name != "release/1" {
		t.Fatalf("States gave branches %v, want main and release/1 in that order", branchNames(states))
	}
	checkSet(t, "core fields", coreFieldsSet(states))
	records := mustRecords(t, loaded, states, at(99))
	checkEqual(t, "records to states and back", records, loaded)
	checkEqual(t, "states to records and back", mustStates(t, records), states)
}

// notStored names the fields of the core's state the store does not keep: the
// capacity is granted per processing and ForeignLanded is derived.
var notStored = []string{"State.Capacity", "State.ForeignLanded"}

var corePackage = reflect.TypeFor[core.State]().PkgPath()

// coreFields returns every field, as "Type.Field", of the struct types of the
// core reachable from core.State, without descending into notStored.
func coreFields() []string {
	var names []string
	seen := map[reflect.Type]bool{}
	var walk func(t reflect.Type)
	walk = func(t reflect.Type) {
		for t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice || t.Kind() == reflect.Map {
			t = t.Elem()
		}
		if t.Kind() != reflect.Struct || t.PkgPath() != corePackage || seen[t] {
			return
		}
		seen[t] = true
		for i := range t.NumField() {
			name := t.Name() + "." + t.Field(i).Name
			names = append(names, name)
			if !slices.Contains(notStored, name) {
				walk(t.Field(i).Type)
			}
		}
	}
	walk(reflect.TypeFor[core.State]())
	return names
}

// markSet adds to set every field, as "Type.Field", of the core's struct
// values reachable from v that is not zero.
func markSet(v reflect.Value, set map[string]bool) {
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			markSet(v.Elem(), set)
		}
	case reflect.Slice:
		for i := range v.Len() {
			markSet(v.Index(i), set)
		}
	case reflect.Map:
		for it := v.MapRange(); it.Next(); {
			markSet(it.Value(), set)
		}
	case reflect.Struct:
		if v.Type().PkgPath() != corePackage {
			return
		}
		for i := range v.NumField() {
			if f := v.Field(i); !f.IsZero() {
				set[v.Type().Name()+"."+v.Type().Field(i).Name] = true
				markSet(f, set)
			}
		}
	}
}

// TestMappingCoversEveryCoreField checks that the round-trip fixture gives
// every field of the core's state a non-zero value somewhere through the
// mapping, unless the field is one the store does not keep, so a field the
// core gains fails here until the mapping and the fixture carry it.
func TestMappingCoversEveryCoreField(t *testing.T) {
	set := map[string]bool{}
	markSet(reflect.ValueOf(mustStates(t, fullSnapshot())), set)
	fields := coreFields()
	for _, name := range fields {
		if !set[name] && !slices.Contains(notStored, name) {
			t.Errorf("%s is zero in every state of the round-trip fixture", name)
		}
	}
	for _, name := range notStored {
		if !slices.Contains(fields, name) {
			t.Errorf("%s is listed as not stored but the core has no such field", name)
		}
	}
}

func branchNames(states []core.State) []core.BranchRef {
	var names []core.BranchRef
	for _, s := range states {
		names = append(names, s.Branch.Name)
	}
	return names
}

func find[R any](t *testing.T, what string, rs []R, match func(R) bool) R {
	t.Helper()
	i := slices.IndexFunc(rs, match)
	if i < 0 {
		t.Fatalf("no %s in %+v", what, rs)
	}
	return rs[i]
}

// TestRecordsKeepFieldsTheCoreLacks checks that writing states back keeps
// the stored values of the record fields the core does not carry while the
// core's own fields change, and gives new records the values the store needs.
func TestRecordsKeepFieldsTheCoreLacks(t *testing.T) {
	t.Run("loaded records", func(t *testing.T) {
		loaded := fullSnapshot()
		checkSet(t, "fields the core lacks", []field{
			{"ProjectRecord.Known", loaded.Project.Known},
			{"Counters.NextEventSeq", loaded.Project.Counters.NextEventSeq > 1},
			{"EntryRecord.SubmittedAt", !loaded.Entries[0].SubmittedAt.Equal(loaded.Entries[0].StateSince)},
			{"Build.BaseCheckDigest", loaded.Entries[14].Build.BaseCheckDigest != ""},
			{"SegmentRecord.BranchLink", loaded.Segments[0].BranchLink != ""},
			{"SegmentRecord.BuildStartedAt", !loaded.Segments[0].BuildStartedAt.IsZero()},
			{"ReportRecord.Segment", loaded.Reports[0].Segment != 0},
			{"ReportRecord.AnsweredAt", !loaded.Reports[0].AnsweredAt.IsZero()},
			{"Waiver.Evidence", loaded.Reports[0].Answer.Waiver.Evidence.Base != ""},
		})
		states := mustStates(t, loaded)
		for i := range states {
			s := &states[i]
			s.Branch.RecordedTip = "moved"
			for j := range s.Entries {
				s.Entries[j].Held = !s.Entries[j].Held
			}
			for j := range s.Segments {
				s.Segments[j].Retries++
			}
			for j := range s.Reports {
				s.Reports[j].Stopped += time.Minute
			}
		}
		want := fullSnapshot()
		for i := range want.Targets {
			want.Targets[i].Tip = "moved"
		}
		for i := range want.Entries {
			want.Entries[i].Held = !want.Entries[i].Held
		}
		for i := range want.Segments {
			want.Segments[i].Retries++
		}
		for i := range want.Reports {
			want.Reports[i].Stopped += time.Minute
		}
		checkEqual(t, "records written back", mustRecords(t, loaded, states, at(99)), want)
	})

	t.Run("new records", func(t *testing.T) {
		loaded := fullSnapshot()
		states := mustStates(t, loaded)
		mainState, release := &states[0], &states[1]
		mainState.Entries = append(mainState.Entries, core.BoardingEntry{
			Sequence: 20, Unit: "u20", Approval: "u20-approval", Priority: core.PriorityRegular,
			Commits: core.CommitRange{From: "f20", To: "t20"}, Location: "loc-u20", Status: core.EntryQueued, Since: at(60),
		})
		release.Segments = append(release.Segments, core.Segment{
			ID: 36, Entry: 11, Position: 2, Base: "base-11", Tip: "tip-11", Branch: "train/36",
			Status: core.SegmentAwaitingCheck, StatusTimes: map[core.SegmentStatus]time.Time{core.SegmentAwaitingCheck: at(61)},
		})
		mainState.Reports = append(mainState.Reports, core.TrainReport{Number: 8, Entry: 2, Reason: core.ReasonRetriesExhausted, IssuedAt: at(62)})
		release.Reports = append(release.Reports, core.TrainReport{
			Number: 9, Entry: 10, Reason: core.ReasonBasicCheckFailed, Evidence: core.Evidence{Output: "fails"}, IssuedAt: at(63),
		})
		for i := range mainState.Reports {
			if mainState.Reports[i].Number == 4 {
				mainState.Reports[i].Answer = &core.Answer{Kind: core.AnswerRebuild}
			}
		}
		for i := range release.Reports {
			if release.Reports[i].Number == 5 {
				release.Reports[i].Answer = &core.Answer{Kind: core.AnswerWaive, Waiver: &core.Waiver{Reason: "flaky", By: "run-9", Report: 5}}
			}
		}
		for i := range release.Entries {
			if b := release.Entries[i].Build; b != nil && b.Step == core.StepBaseCheck {
				b.StepKey = ""
			}
		}
		next := release.Clone()
		next.Branch = core.TargetBranch{Name: "next", RecordedTip: "tip-next"}
		next.Entries, next.Segments, next.Reports, next.ForeignLanded = nil, nil, nil, nil
		states = append(states, next)

		got := mustRecords(t, loaded, states, at(99))
		checkEqual(t, "new target", find(t, "target next", got.Targets, func(r store.TargetRecord) bool { return r.Target == "next" }),
			store.TargetRecord{Project: proj, Target: "next", Tip: "tip-next", TargetExists: true})
		checkEqual(t, "new entry", find(t, "entry 20", got.Entries, func(r store.EntryRecord) bool { return r.Seq == 20 }),
			store.EntryRecord{
				Project: proj, Seq: 20, Unit: "u20", Approval: "u20-approval", Target: "main", Priority: train.PriorityNormal,
				Range: train.CommitRange{From: "f20", To: "t20"}, Location: "loc-u20", State: train.EntryQueued,
				StateSince: at(60), SubmittedAt: at(60),
			})
		checkEqual(t, "new segment", find(t, "segment 36", got.Segments, func(r store.SegmentRecord) bool { return r.Number == 36 }),
			store.SegmentRecord{
				Project: proj, Number: 36, Entry: 11, Target: "release/1", Position: 2, Base: "base-11", Tip: "tip-11",
				Branch: "train/36", State: train.SegmentAwaitingCheck, StateTimes: store.StateTimes{train.SegmentAwaitingCheck: at(61)},
				BuildStartedAt: loaded.Entries[10].StateSince,
			})
		checkEqual(t, "new report on an entry with a segment on the train",
			find(t, "report 8", got.Reports, func(r store.ReportRecord) bool { return r.Number == 8 }),
			store.ReportRecord{
				Project: proj, Number: 8, Entry: 2, Segment: 21, Kind: train.ReportNeedsJudgement,
				Reason: train.ReasonRetryLimit, IssuedAt: at(62),
			})
		checkEqual(t, "new report on an entry without a segment on the train",
			find(t, "report 9", got.Reports, func(r store.ReportRecord) bool { return r.Number == 9 }),
			store.ReportRecord{
				Project: proj, Number: 9, Entry: 10, Kind: train.ReportNeedsAuthor, Reason: train.ReasonBasicCheckFailed,
				Evidence: train.Evidence{BasicCheckOutput: "fails"}, IssuedAt: at(63),
			})
		answered := loaded.Reports[2]
		answered.AnswerKind, answered.AnsweredAt = train.AnswerRebuild, at(99)
		checkEqual(t, "newly answered report", find(t, "report 4", got.Reports, func(r store.ReportRecord) bool { return r.Number == 4 }), answered)
		waived := loaded.Reports[3]
		waived.AnswerKind, waived.AnsweredAt = train.AnswerWaive, at(99)
		waived.Answer = store.ReportAnswer{Waiver: &train.Waiver{Reason: "flaky", By: "run-9", Report: 5, Evidence: waived.Evidence}}
		checkEqual(t, "newly waived report", find(t, "report 5", got.Reports, func(r store.ReportRecord) bool { return r.Number == 5 }), waived)
		checked := find(t, "entry 15", got.Entries, func(r store.EntryRecord) bool { return r.Seq == 15 })
		if checked.Build == nil || checked.Build.StepKey != "" || checked.Build.BaseCheckDigest != "" || !checked.Build.OnBase {
			t.Errorf("build of entry 15 after its check on the base ended = %+v, want on the base with no key and no digest", checked.Build)
		}
	})
}

// TestUnmappableRecordsRefused checks that records the core cannot hold and
// states the store cannot keep are refused with an error naming them.
func TestUnmappableRecordsRefused(t *testing.T) {
	for name, tc := range map[string]struct {
		records func(*Snapshot)
		want    []string
	}{
		"entry without a target row": {func(s *Snapshot) { s.Entries[0].Target = "gone" }, []string{"entry 1", `"gone"`}},
		"report without its entry":   {func(s *Snapshot) { s.Reports[3].Entry = 77 }, []string{"report 5", "77"}},
		"unknown entry state":        {func(s *Snapshot) { s.Entries[0].State = "parked" }, []string{"entry 1", `"parked"`}},
		"unknown void reason":        {func(s *Snapshot) { s.Segments[3].VoidReason = "lost" }, []string{"segment 26", `"lost"`}},
		"unknown failure class":      {func(s *Snapshot) { s.Reports[2].Evidence.FailedChecks[0].Class = "flaky" }, []string{"report 4", `"flaky"`}},
	} {
		t.Run(name, func(t *testing.T) {
			s := fullSnapshot()
			tc.records(&s)
			_, err := States(s)
			for _, want := range tc.want {
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("States error %v does not name %s", err, want)
				}
			}
		})
	}
	for name, tc := range map[string]struct {
		states func([]core.State)
		want   []string
	}{
		"pause without its time": {func(s []core.State) { s[1].PausedAt = time.Time{} }, []string{"pause"}},
		"new segment whose entry was not loaded building it": {func(s []core.State) {
			s[0].Segments = append(s[0].Segments, core.Segment{ID: 37, Entry: 2, Status: core.SegmentAwaitingCheck})
		}, []string{"segment 37", "entry 2"}},
	} {
		t.Run(name, func(t *testing.T) {
			loaded := fullSnapshot()
			states := mustStates(t, loaded)
			tc.states(states)
			_, err := Records(loaded, states, at(99))
			for _, want := range tc.want {
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("Records error %v does not name %s", err, want)
				}
			}
		})
	}
}

// TestEvidenceRoundTrip checks that a report's evidence goes between the core
// and the contract without loss, and that more than one conflict commit is
// refused naming the report.
func TestEvidenceRoundTrip(t *testing.T) {
	full := core.Evidence{
		Base: "base", ConflictCommits: []core.CommitRef{"conflict"}, ConflictFiles: []string{"a.go", "b.go"},
		Output: "output", Failures: []core.CheckFailure{
			{
				Check: "unit", Test: "TestRace", Link: "https://host/log/1", Class: core.FailureTestOrCode, Retryable: true,
				Files: []string{"c.go"}, FilesKnown: true,
			},
			{Check: "lint", Link: "https://host/log/2", Class: core.FailureTimeout},
			{Check: "e2e"},
		},
		ChangedFiles: []string{"c.go"}, Basis: "basis", Retryable: true, Waivable: true, UnlandedInBase: true, NotRestored: true,
	}
	stored, err := evidenceRecord(full)
	if err != nil {
		t.Fatalf("evidenceRecord: %v", err)
	}
	checkEqual(t, "core to record and back", mustCoreEvidence(t, stored, true, true), full)
	checkEqual(t, "record to core and back", mustEvidenceRecord(t, mustCoreEvidence(t, stored, false, false)), stored)

	loaded := fullSnapshot()
	states := mustStates(t, loaded)
	for i := range states[0].Reports {
		if states[0].Reports[i].Number == 4 {
			states[0].Reports[i].Evidence.ConflictCommits = []core.CommitRef{"conflict-1", "conflict-2"}
		}
	}
	if _, err := Records(loaded, states, at(99)); err == nil || !strings.Contains(err.Error(), "report 4") {
		t.Errorf("Records with two conflict commits: error %v does not name report 4", err)
	}
}

func mustCoreEvidence(t *testing.T, e train.Evidence, retryable, waivable bool) core.Evidence {
	t.Helper()
	ev, err := coreEvidence(e, retryable, waivable)
	if err != nil {
		t.Fatalf("coreEvidence: %v", err)
	}
	return ev
}

func mustEvidenceRecord(t *testing.T, e core.Evidence) train.Evidence {
	t.Helper()
	r, err := evidenceRecord(e)
	if err != nil {
		t.Fatalf("evidenceRecord: %v", err)
	}
	return r
}

func minimalSnapshot(targets ...string) Snapshot {
	s := Snapshot{Project: store.ProjectRecord{
		Project: proj, Params: train.DefaultParams(),
		Counters: store.Counters{NextEntrySeq: 1, NextReportNumber: 1, NextSegmentNumber: 1, NextEventSeq: 1},
	}}
	for _, target := range targets {
		s.Targets = append(s.Targets, store.TargetRecord{Project: proj, Target: target, TargetExists: true})
	}
	return s
}

// TestEntryEndedRule checks that an entry is stored as ended at its Since
// when it is landed, or alighted with no build in flight, and as unfinished
// otherwise.
func TestEntryEndedRule(t *testing.T) {
	build := &core.Build{Segment: 1, Base: "base", Step: core.StepFetch, StepKey: "fetch/1"}
	cases := []struct {
		status core.EntryStatus
		build  *core.Build
		ended  bool
	}{
		{core.EntryQueued, nil, false},
		{core.EntryBuilding, build, false},
		{core.EntryOnTrain, nil, false},
		{core.EntryAwaitingAnswer, nil, false},
		{core.EntryLanded, nil, true},
		{core.EntryAlighted, nil, true},
		{core.EntryAlighted, build, false},
	}
	loaded := minimalSnapshot("main")
	states := mustStates(t, loaded)
	for i, c := range cases {
		states[0].Entries = append(states[0].Entries, core.BoardingEntry{
			Sequence: core.SequenceNumber(i + 1), Unit: core.UnitRef(fmt.Sprintf("u%d", i)), Priority: core.PriorityRegular,
			Status: c.status, Since: at(i + 1), Build: c.build,
		})
	}
	got := mustRecords(t, loaded, states, at(99))
	for i, c := range cases {
		want := time.Time{}
		if c.ended {
			want = at(i + 1)
		}
		if r := got.Entries[i]; !r.EndedAt.Equal(want) {
			t.Errorf("entry %s, build %v: EndedAt = %v, want %v", c.status, c.build != nil, r.EndedAt, want)
		}
	}
}

// TestForeignLandedDerived checks that each branch's state tells, for every
// dependency unit whose latest entry in the project is on another target
// branch, whether that entry has landed, and says nothing of other units.
func TestForeignLandedDerived(t *testing.T) {
	s := minimalSnapshot("main", "release")
	s.Entries = []store.EntryRecord{
		testEntry(1, "a", "main", train.EntryQueued, func(r *store.EntryRecord) {
			r.Dependencies = []train.Dependency{
				{Unit: "v", Until: train.StepLanded},
				{Unit: "w", Until: train.StepBoarded},
				{Unit: "x", Until: train.StepBoarded},
				{Unit: "y", Until: train.StepLanded},
				{Unit: "z", Until: train.StepLanded},
			}
		}),
		testEntry(2, "x", "release", train.EntryLanded, endedAtSince),
		testEntry(3, "y", "release", train.EntryQueued, func(r *store.EntryRecord) {
			r.Dependencies = []train.Dependency{{Unit: "a", Until: train.StepBoarded}}
		}),
		testEntry(4, "z", "release", train.EntryLanded, endedAtSince),
		testEntry(5, "z", "main", train.EntryQueued, nil),
		testEntry(6, "v", "main", train.EntryLanded, endedAtSince),
		testEntry(7, "v", "release", train.EntryAlighted, endedAtSince),
	}
	states := mustStates(t, s)
	checkEqual(t, "main", states[0].ForeignLanded, map[core.UnitRef]bool{"x": true, "y": false, "v": false})
	checkEqual(t, "release", states[1].ForeignLanded, map[core.UnitRef]bool{"a": false})
}

// TestBaseChecksByCommand checks that every state holds, in base order, the
// stored results of the basic check on bases whose command is the project's
// current one, so a change of the command drops the others.
func TestBaseChecksByCommand(t *testing.T) {
	s := fullSnapshot()
	for _, c := range []struct {
		command string
		want    []core.BaseCheck
	}{
		{"make check", []core.BaseCheck{{Base: "base-15"}, {Base: "base-6", Passed: true}}},
		{"make lint", []core.BaseCheck{{Base: "base-15", Passed: true}}},
		{"make verify", nil},
	} {
		s.Project.Params.BasicCheckCommand = c.command
		for _, st := range mustStates(t, s) {
			checkEqual(t, fmt.Sprintf("base checks of %s with command %q", st.Branch.Name, c.command), st.BaseChecks, c.want)
		}
	}
}

// stepFailureSnapshot is a project whose one entry is building on main with
// the script step of step in flight under key, after failures of the two
// local failures the params allow.
func stepFailureSnapshot(step train.ActionKind, onBase bool, key string, failures int) Snapshot {
	s := minimalSnapshot("main")
	s.Project.Params.BasicCheckCommand, s.Project.Params.MaxLocalFailures = "make check", 2
	s.Project.Counters.NextEntrySeq, s.Project.Counters.NextSegmentNumber = 2, 2
	s.Targets[0].Tip = "tip-main"
	s.Entries = []store.EntryRecord{testEntry(1, "u1", "main", train.EntryBuilding, func(r *store.EntryRecord) {
		r.Build = &store.Build{Segment: 1, Base: "tip-main", Step: step, OnBase: onBase, StepKey: ids.IdempotencyKey(key)}
		if step != train.ActionFetch && step != train.ActionReplay {
			r.Build.Tip = "tip-1"
		}
		r.LocalFailures = failures
	})}
	return s
}

// decided applies in to s and runs the round that follows, as a processing
// does, then writes the state over loaded and reads it back, failing unless
// it comes back unchanged; it returns the state and the records written.
func decided(t *testing.T, what string, loaded Snapshot, s core.State, in core.Input, now time.Time) (core.State, Snapshot) {
	t.Helper()
	after := core.Round(core.Apply(s, in, now).State, now).State
	records, err := Records(loaded, []core.State{after}, now)
	if err != nil {
		t.Fatalf("%s: Records: %v", what, err)
	}
	checkEqual(t, what+": written and read back", mustStates(t, records), []core.State{after})
	return after, records
}

// TestStepFailureStatesRoundTrip checks that each state the core leaves when a
// script step of a build ends without a result goes to records and back
// unchanged, at every step a build runs: the fetch or push to be done again,
// the new build after a lost step, the restore at the limit of failures, and
// the new build answered after a restore that failed at the limit.
func TestStepFailureStatesRoundTrip(t *testing.T) {
	for _, c := range []struct {
		step   train.ActionKind
		onBase bool
		key    string
	}{
		{train.ActionFetch, false, "fetch/1/1"},
		{train.ActionReplay, false, "replay/1/1"},
		{train.ActionBasicCheck, false, "basic_check/1/1"},
		{train.ActionBasicCheck, true, "base_check/1/1"},
		{train.ActionPush, false, "push/1/1"},
	} {
		for _, failures := range []int{0, 1} {
			for _, neverStarted := range []bool{false, true} {
				name := fmt.Sprintf("%s on base %v after %d failures never started %v", c.step, c.onBase, failures, neverStarted)
				t.Run(name, func(t *testing.T) {
					loaded := stepFailureSnapshot(c.step, c.onBase, c.key, failures)
					in := core.StepFailed{Key: core.ActionKey(c.key), NeverStarted: neverStarted}
					decided(t, "step failed", loaded, mustStates(t, loaded)[0], in, at(50))
				})
			}
		}
	}

	t.Run("rebuild answered after a restore that failed at the limit", func(t *testing.T) {
		loaded := stepFailureSnapshot(train.ActionReplay, false, "replay/1/1", 1)
		s := mustStates(t, loaded)[0]
		s, loaded = decided(t, "replay lost at the limit", loaded, s, core.StepFailed{Key: "replay/1/1"}, at(50))
		s, loaded = decided(t, "restore failed", loaded, s, core.RestoreDone{Key: "restore/1/1"}, at(51))
		if e := s.Entries[0]; e.Status != core.EntryAwaitingAnswer || !e.RestorePending || e.Report == 0 {
			t.Fatalf("entry %+v, want awaiting the answer to its report with the restore pending", e)
		}
		s, _ = decided(t, "rebuild answered", loaded, s, core.RebuildAnswer{Report: s.Entries[0].Report}, at(52))
		if b := s.Entries[0].Build; b == nil || b.Segment != 2 || b.StepKey != "restore/1/2" {
			t.Fatalf("build %+v, want the new build restoring the location first", b)
		}
	})
}
