package store

import (
	"cmp"
	"encoding/json"
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

var timeType = reflect.TypeFor[time.Time]()

// equalDeep reports whether a and b, values of one type, are deeply equal,
// comparing every time.Time they hold with Equal.
func equalDeep(a, b reflect.Value) bool {
	if a.Type() == timeType {
		return a.Interface().(time.Time).Equal(b.Interface().(time.Time))
	}
	switch a.Kind() {
	case reflect.Pointer, reflect.Interface:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() == b.IsNil()
		}
		if a.Kind() == reflect.Interface && a.Elem().Type() != b.Elem().Type() {
			return false
		}
		return equalDeep(a.Elem(), b.Elem())
	case reflect.Struct:
		for i := range a.NumField() {
			if !equalDeep(a.Field(i), b.Field(i)) {
				return false
			}
		}
		return true
	case reflect.Slice:
		if a.IsNil() != b.IsNil() || a.Len() != b.Len() {
			return false
		}
		for i := range a.Len() {
			if !equalDeep(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	case reflect.Map:
		if a.IsNil() != b.IsNil() || a.Len() != b.Len() {
			return false
		}
		for _, k := range a.MapKeys() {
			v := b.MapIndex(k)
			if !v.IsValid() || !equalDeep(a.MapIndex(k), v) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(a.Interface(), b.Interface())
	}
}

// checkRoundTrip inserts the row of each record, reads every row of the table
// back in the given order, and compares the records read with want.
func checkRoundTrip[R, Rec any](t *testing.T, handle *gorm.DB, order string, records, want []Rec, row func(Rec) R, record func(R) Rec) {
	t.Helper()
	for _, r := range records {
		insertRow(t, handle, row(r))
	}
	var rows []R
	if err := handle.Order(order).Find(&rows).Error; err != nil {
		t.Fatalf("read %T: %v", rows, err)
	}
	got := convertSlice(rows, record)
	if len(got) != len(want) {
		t.Fatalf("read %d records of %T, want %d", len(got), got, len(want))
	}
	for i := range want {
		if !equalDeep(reflect.ValueOf(got[i]), reflect.ValueOf(want[i])) {
			t.Errorf("%T %d:\n got %+v\nwant %+v", got[i], i, got[i], want[i])
		}
	}
}

// children reads every child row of a table in the given order and groups the
// converted values by their parent's key.
func children[R, V any](t *testing.T, handle *gorm.DB, order string, parent func(R) int64, value func(R) V) map[int64][]V {
	t.Helper()
	var rows []R
	if err := handle.Order(order).Find(&rows).Error; err != nil {
		t.Fatalf("read %T: %v", rows, err)
	}
	out := make(map[int64][]V)
	for _, r := range rows {
		out[parent(r)] = append(out[parent(r)], value(r))
	}
	return out
}

func sortedDependencies(deps []train.Dependency) []train.Dependency {
	if deps == nil {
		return nil
	}
	return slices.SortedFunc(slices.Values(deps), func(a, b train.Dependency) int { return cmp.Compare(a.Unit, b.Unit) })
}

// TestRowsRoundTrip checks that each record comes back from its rows as it was
// written: nil lists, nil JSON, nil pointers, zero and set times, typed JSON
// values with every field, an event's entry id, and child rows. An empty list
// or raw JSON value in a column of its own reads back nil.
func TestRowsRoundTrip(t *testing.T) {
	tn := openTenants(t)
	handle := tn.db.WithContext(tn.first)
	zone := time.FixedZone("UTC+8", 8*60*60)
	at := func(minute int) time.Time { return time.Date(2027, 1, 1, 8, minute, 0, 123456789, zone) }
	project := ids.New[ids.ProjectID]()
	commit := func(c byte) train.Commit { return train.Commit(slices.Repeat([]byte{c}, 40)) }
	evidence := train.Evidence{
		Base: commit('a'), ConflictCommit: commit('b'), ConflictFiles: []string{"z.go", "a.go"},
		BasicCheckOutput: "FAIL ./...",
		FailedChecks: []train.FailedCheck{
			{Name: "test", Link: "https://ci/1", Class: train.FailureTestOrCode, Retryable: true, Files: []string{"x.go"}, FilesKnown: true},
			{Name: "lint", Class: train.FailureTimeout, Files: []string{}},
		},
		ChangedFiles: []string{"y.go"}, Basis: "files overlap", UnlandedInBase: true,
	}

	t.Run("projects", func(t *testing.T) {
		params := train.Params{
			BasicCheckCommand: "make check", BuildCredentials: []string{"NPM_KEY", "GH_KEY"}, MaxSegments: 3,
			CheckPollInterval: time.Minute, MaxCheckRetries: 1, MaxLocalFailures: 2, StepTimeout: time.Hour,
			FailureDeadline: 2 * time.Hour,
		}
		emptyLists := train.DefaultParams()
		emptyLists.BuildCredentials = []string{}
		records := []ProjectRecord{
			{Project: "project-b", Known: true, Params: train.DefaultParams(), Counters: Counters{1, 1, 1, 1}},
			{
				Project: "project-a", Known: true, Params: params, PausedSince: at(1),
				Sandbox:  &SandboxRecord{Cause: train.SandboxCredentialsMissing, Directory: "/data/src", Credentials: []string{"Z_KEY", "A_KEY"}},
				Counters: Counters{NextEntrySeq: 5, NextReportNumber: 3, NextSegmentNumber: 7, NextEventSeq: 9},
			},
			{
				Project: "project-c", Known: true, Params: emptyLists,
				Sandbox:  &SandboxRecord{Cause: train.SandboxMountRejected, Directory: "/data/cache", Credentials: []string{}},
				Counters: Counters{6, 6, 6, 6},
			},
		}
		want := slices.Clone(records)
		want[2].Sandbox = &SandboxRecord{Cause: train.SandboxMountRejected, Directory: "/data/cache"}
		checkRoundTrip(t, handle, "next_entry_seq", records, want, newProjectRow, projectRow.record)

		insertRow(t, handle, projectRow{ProjectID: "project-d", NextEntrySeq: 1, NextReportNumber: 1, NextSegmentNumber: 1, NextEventSeq: 1})
		var row projectRow
		if err := handle.Take(&row, "project_id = ?", "project-d").Error; err != nil {
			t.Fatalf("read the project without params: %v", err)
		}
		if got := row.record(); !reflect.DeepEqual(got.Params, train.DefaultParams()) || !got.Known || got.Sandbox != nil {
			t.Errorf("project without params = %+v, want the default params, known, no sandbox condition", got)
		}
	})

	t.Run("targets", func(t *testing.T) {
		records := []TargetRecord{
			{Project: project, Target: "release"},
			{
				Project: project, Target: "main", Tip: commit('c'), TargetExists: true, Broken: true,
				FailingCommit: commit('d'), LastPassingCommit: commit('e'), TipCheckRetries: 2, WaiveRefused: true,
				TipReadKey: "read-tip-1", TipUpdates: 5, CheckUsage: 3, TipFailedChecks: []string{"test", "lint"},
				LandedSincePass: []ids.ItemID{"unit-z", "unit-a"}, LandedWhileBroken: 1,
				FetchedTip: commit('7'), FetchedAgainst: commit('c'),
				YieldPreparation: &YieldPreparation{
					Entry: 4, Segment: 6, ResumeKey: "resume-4", Resumed: true, CredentialsKey: "credentials-4", CredentialsChecked: true,
				},
				RollbackWalk: &RollbackWalk{
					From: commit('c'), Tip: commit('b'), Start: 5, Below: 3, First: 4,
					Gone: []GoneUnit{
						{Entry: 4, Unit: "unit-z", Approval: "approval-z", LandedTip: commit('9')},
						{Entry: 2, Unit: "unit-a", Approval: "approval-a", LandedTip: commit('8'), AsLanded: true},
					},
				},
			},
			{
				Project: project, Target: "next", Tip: commit('f'), RollbackWalk: &RollbackWalk{Gone: []GoneUnit{}},
				TipFailedChecks: []string{}, LandedSincePass: []ids.ItemID{}, YieldPreparation: &YieldPreparation{},
			},
		}
		want := slices.Clone(records)
		want[2].TipFailedChecks, want[2].LandedSincePass = nil, nil
		checkRoundTrip(t, handle, "tip", records, want, newTargetRow, targetRow.record)
	})

	t.Run("entries", func(t *testing.T) {
		base := EntryRecord{
			Project: project, Target: "main", Priority: train.PriorityNormal,
			Range: train.CommitRange{From: commit('1'), To: commit('2')}, Location: "/work/unit",
			State: train.EntryQueued, StateSince: at(2), SubmittedAt: at(1),
		}
		full := base
		full.Seq, full.Unit, full.Approval = 2, "unit-a", "approval-a"
		full.Urgent, full.Priority, full.State = true, train.PriorityHigh, train.EntryLanded
		full.Held, full.HeldAt, full.HoldYieldPending, full.BlockingSince = true, at(3), true, at(4)
		full.Fix = &FixedSegment{Base: commit('3'), Tip: commit('4'), Fixes: []train.Commit{commit('6'), commit('5')}}
		full.Report, full.LandAsLandedBase = 4, commit('7')
		full.Build = &Build{
			Segment: 9, Base: commit('8'), Step: train.ActionBasicCheck, StepKey: "check-9", Tip: commit('9'), Branch: "train/main/9",
			CompareFetchedTip: true, Redo: true, ChangedFiles: []string{"z.go", "a.go"}, BasicCheckOutput: "FAIL ./...",
			ContainsKey: "contains-9", CredentialsKey: "credentials-9", Urgent: true, OnBase: true, BaseCheckDigest: "digest-9",
		}
		full.LocalFailures, full.GoneReported, full.EndedAt, full.LandedTipUpdate = 2, true, at(5), 6
		full.RestorePending = true
		full.Dependencies = []train.Dependency{{Unit: "unit-z", Until: train.StepLanded}, {Unit: "unit-m", Until: train.StepBoarded}}
		empty := base
		empty.Seq, empty.Unit, empty.Approval = 3, "unit-c", "approval-c"
		empty.Fix, empty.Build, empty.Dependencies = &FixedSegment{Fixes: []train.Commit{}}, &Build{ChangedFiles: []string{}}, []train.Dependency{}
		minimal := base
		minimal.Seq, minimal.Unit, minimal.Approval = 1, "unit-b", "approval-b"
		records := []EntryRecord{minimal, full, empty}
		want := slices.Clone(records)
		want[2].Dependencies = nil

		for _, e := range records {
			insertRow(t, handle, newEntryRow(e))
			for _, d := range newDependencyRows(e) {
				insertRow(t, handle, d)
			}
		}
		deps := children(t, handle, "entry_seq", func(r dependencyRow) int64 { return r.EntrySeq }, dependencyRow.dependency)
		var rows []entryRow
		if err := handle.Order("seq").Find(&rows).Error; err != nil {
			t.Fatalf("read entries: %v", err)
		}
		if len(rows) != len(want) {
			t.Fatalf("read %d entries, want %d", len(rows), len(want))
		}
		for i, r := range rows {
			got := r.record()
			got.Dependencies = sortedDependencies(deps[r.Seq])
			w := want[i]
			w.Dependencies = sortedDependencies(w.Dependencies)
			if !equalDeep(reflect.ValueOf(got), reflect.ValueOf(w)) {
				t.Errorf("entry %d:\n got %+v\nwant %+v", i, got, w)
			}
		}
	})

	t.Run("segments", func(t *testing.T) {
		base := SegmentRecord{
			Project: project, Entry: 2, Target: "main", Base: commit('a'), Tip: commit('b'), Branch: "train/main/1",
			State: train.SegmentAwaitingCheck, BuildStartedAt: at(1),
		}
		full := base
		full.Number, full.Position, full.BranchLink = 2, 1, "https://forge/branch"
		full.State, full.Urgent = train.SegmentLanded, true
		full.CheckRequestRef, full.CheckRequestLink, full.Retries = "check-9", "https://forge/check-9", 2
		full.WaiverReason, full.WaiverBy, full.WaiverReport = "flaky", "run-1", 4
		full.WaitingForAhead, full.LandingKey, full.CheckKey, full.LandingUnknown = true, "land-2", "check-2", true
		full.VoidReason, full.ChangedFiles, full.PolledAt = train.VoidCascaded, []string{"z.go", "a.go"}, at(5)
		full.FailedChecks, full.RetryDue = []string{"lint", "test"}, true
		full.StateTimes = StateTimes{train.SegmentAwaitingCheck: at(2), train.SegmentChecking: at(3), train.SegmentLanded: at(4)}
		full.Checks = []train.CheckRun{
			{Name: "test", Link: "https://ci/2", StartedAt: at(3), EndedAt: at(4)},
			{Name: "build", StartedAt: at(3)},
		}
		empty := base
		empty.Number, empty.StateTimes, empty.Checks = 3, StateTimes{}, []train.CheckRun{}
		empty.ChangedFiles, empty.FailedChecks = []string{}, []string{}
		minimal := base
		minimal.Number = 1
		records := []SegmentRecord{minimal, full, empty}
		want := slices.Clone(records)
		want[2].StateTimes, want[2].Checks, want[2].ChangedFiles, want[2].FailedChecks = nil, nil, nil, nil

		for _, s := range records {
			insertRow(t, handle, newSegmentRow(s))
			for _, c := range newCheckRunRows(s) {
				insertRow(t, handle, c)
			}
		}
		checks := children(t, handle, "segment_number, ordinal", func(r checkRunRow) int64 { return r.SegmentNumber }, checkRunRow.check)
		var rows []segmentRow
		if err := handle.Order("number").Find(&rows).Error; err != nil {
			t.Fatalf("read segments: %v", err)
		}
		if len(rows) != len(want) {
			t.Fatalf("read %d segments, want %d", len(rows), len(want))
		}
		for i, r := range rows {
			got := r.record()
			got.Checks = checks[r.Number]
			if !equalDeep(reflect.ValueOf(got), reflect.ValueOf(want[i])) {
				t.Errorf("segment %d:\n got %+v\nwant %+v", i, got, want[i])
			}
		}
	})

	t.Run("reports", func(t *testing.T) {
		records := []ReportRecord{
			{Project: project, Number: 1, Entry: 3, Kind: train.ReportNeedsAuthor, Reason: train.ReasonReplayConflict, IssuedAt: at(1)},
			{
				Project: project, Number: 2, Entry: 2, Segment: 2, Kind: train.ReportNeedsJudgement,
				Reason: train.ReasonCheckFailedUnrelated, Evidence: evidence, CanRetry: true, CanWaive: true,
				IssuedAt: at(2), Stopped: 90 * time.Second, StoppedSince: at(3), AnswerKind: train.AnswerFix,
				Answer:     ReportAnswer{Fix: &FixedSegment{Base: commit('c'), Tip: commit('d'), Fixes: []train.Commit{commit('d')}}},
				AnsweredAt: at(3),
			},
			{
				Project: project, Number: 3, Entry: 2, Segment: 2, Kind: train.ReportNeedsJudgement,
				Reason: train.ReasonRetryLimit, Evidence: train.Evidence{ConflictFiles: []string{}}, CanWaive: true,
				IssuedAt: at(4), AnswerKind: train.AnswerWaive,
				Answer:     ReportAnswer{Waiver: &train.Waiver{Reason: "known flake", By: "run-2", Report: 3, Evidence: evidence}},
				AnsweredAt: at(5),
			},
			{
				Project: project, Number: 4, Entry: 4, Kind: train.ReportNeedsJudgement, Reason: train.ReasonCheckNotRetryable,
				IssuedAt: at(6), AnswerKind: train.AnswerRetry, AnsweredAt: at(7),
			},
		}
		checkRoundTrip(t, handle, "number", records, records, newReportRow, reportRow.record)
	})

	t.Run("actions", func(t *testing.T) {
		records := []ActionRecord{
			{Project: project, Key: "key-b", Seq: 1, Kind: train.ActionFetch, CreatedAt: at(1)},
			{
				Project: project, Key: "key-a", Seq: 2, Kind: train.ActionPush, Target: "main", Entry: 2, Segment: 3,
				CommandID: "command-1", Step: "pushed", Payload: json.RawMessage(`{"b": 1, "a": [1, 2]}`),
				Result: json.RawMessage(`{"ok":true}`), Attempts: 4, NextTryAt: at(3), FirstFailedAt: at(2),
				BlockedClass: train.BlockedCredential, BlockedDirectory: "/data/src",
				BlockedCredentials: []string{"Z_KEY", "A_KEY"}, LastError: "credential missing", CreatedAt: at(1),
				FinishedAt: at(4),
			},
			{
				Project: project, Key: "key-c", Seq: 3, Kind: train.ActionReadTip, Payload: json.RawMessage{},
				Result: json.RawMessage(""), BlockedCredentials: []string{}, CreatedAt: at(5),
			},
		}
		want := slices.Clone(records)
		want[2].Payload, want[2].Result, want[2].BlockedCredentials = nil, nil, nil
		checkRoundTrip(t, handle, "seq", records, want, newActionRow, actionRow.record)
	})

	t.Run("events", func(t *testing.T) {
		entry := &train.EntryRef{ID: EntryIDOf(2), Unit: "unit-a", Approval: "approval-a", Target: "main"}
		records := []train.Event{
			{
				Project: project, Seq: 1, Kind: train.EventTargetBroken, At: at(1),
				Payload: train.TargetBrokenPayload{
					Target: "main", FailedChecks: evidence.FailedChecks, FailedCommit: commit('e'),
					LastPassed: commit('f'), LandedSince: []ids.ItemID{"unit-z", "unit-a"}, Continued: true,
				},
			},
			{
				Project: project, Seq: 2, Kind: train.EventLanded, At: at(2), Entry: entry,
				Segment: &train.SegmentRef{ID: SegmentIDOf(2), Base: commit('a'), Tip: commit('b')},
				Payload: train.LandedPayload{
					CheckRequest: &train.CheckRequestRef{Ref: "check-9", Link: "https://forge/check-9"},
					Checks:       []train.CheckRun{{Name: "test", StartedAt: at(1), EndedAt: at(2)}},
					Waiver:       &train.Waiver{Reason: "flaky", By: "run-1", Report: 2, Evidence: evidence},
				},
			},
			{
				Project: project, Seq: 3, Kind: train.EventVoided, At: at(3), Entry: entry,
				Payload: train.VoidedPayload{Reason: train.VoidAnswered, Next: train.NextQueued},
			},
		}
		row := func(e train.Event) eventRow {
			r, err := newEventRow(e)
			if err != nil {
				t.Fatalf("event row %d: %v", e.Seq, err)
			}
			return r
		}
		event := func(r eventRow) train.Event {
			e, err := r.event()
			if err != nil {
				t.Errorf("event %d: %v", r.Seq, err)
			}
			return e
		}
		checkRoundTrip(t, handle, "seq", records, records, row, event)
	})

	t.Run("periods and base checks", func(t *testing.T) {
		periods := []PeriodRecord{
			{Project: project, No: 1, Target: "main", Reason: train.UnavailableBroken, StartedAt: at(1), EndedAt: at(2)},
			{Project: project, No: 2, Reason: train.UnavailablePaused, StartedAt: at(3)},
		}
		checkRoundTrip(t, handle, `"no"`, periods, periods, newPeriodRow, periodRow.record)
		checks := []BaseCheckRecord{
			{Project: project, Base: commit('b'), CommandDigest: "digest-1", Passed: true, RecordedAt: at(1)},
			{Project: project, Base: commit('a'), CommandDigest: "digest-1", FailureSummary: "vet failed", RecordedAt: at(2)},
		}
		checkRoundTrip(t, handle, "recorded_at", checks, checks, newBaseCheckRow, baseCheckRow.record)
	})
}

// TestSegmentIDText checks that segment ids are the decimal text of positive
// numbers, round-trip through SegmentNumberOf, and that any other text is
// refused.
func TestSegmentIDText(t *testing.T) {
	for _, n := range []int64{1, 9, 10, 42, math.MaxInt64} {
		id := SegmentIDOf(n)
		if got, ok := SegmentNumberOf(id); !ok || got != n {
			t.Errorf("SegmentNumberOf(SegmentIDOf(%d) = %q) = %d, %v; want %d, true", n, id, got, ok, n)
		}
	}
	if id := SegmentIDOf(42); id != "42" {
		t.Errorf("SegmentIDOf(42) = %q, want \"42\"", id)
	}
	for _, n := range []int64{0, -1, math.MinInt64} {
		if id := SegmentIDOf(n); id != "" {
			t.Errorf("SegmentIDOf(%d) = %q, want the empty id", n, id)
		}
	}
	for _, id := range []train.SegmentID{"", "0", "00", "01", "-1", "+1", " 1", "1 ", "1.0", "1e3", "x", "9223372036854775808"} {
		if n, ok := SegmentNumberOf(id); ok {
			t.Errorf("SegmentNumberOf(%q) = %d, true; want false", id, n)
		}
	}
}
