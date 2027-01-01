package store

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// openPeriod opens p and keeps what OpenPeriod returned in got and added.
func openPeriod(s *Store, p PeriodRecord, got *PeriodRecord, added *bool) writeFn {
	return func(ctx context.Context, tx *gorm.DB) (err error) {
		*got, *added, err = s.OpenPeriod(ctx, tx, p)
		return err
	}
}

func closePeriod(s *Store, project ids.ProjectID, target string, reason train.UnavailableReason, at time.Time, closed *bool) writeFn {
	return func(ctx context.Context, tx *gorm.DB) (err error) {
		*closed, err = s.ClosePeriod(ctx, tx, project, target, reason, at)
		return err
	}
}

func putBaseCheck(s *Store, b BaseCheckRecord, got *BaseCheckRecord, added *bool) writeFn {
	return func(ctx context.Context, tx *gorm.DB) (err error) {
		*got, *added, err = s.PutBaseCheck(ctx, tx, b)
		return err
	}
}

// TestPeriodOpenClose checks that OpenPeriod opens a period numbered in its
// project and tenant whatever number it is given, returns the open period of
// a target and reason with false instead of opening a second one, and opens
// a new one after ClosePeriod closed it; that ClosePeriod reports whether it
// closed one; and that the empty target, the whole project, is apart from
// every named target.
func TestPeriodOpenClose(t *testing.T) {
	s, tn := openSeqStore(t)
	open := func(ctx context.Context, p PeriodRecord, wantNo int64, wantAdded bool) PeriodRecord {
		t.Helper()
		var got PeriodRecord
		var added bool
		mustCommit(t, s, ctx, openPeriod(s, p, &got, &added))
		want := p
		want.No = wantNo
		if added != wantAdded {
			t.Errorf("OpenPeriod(%+v) returned %v, want %v", p, added, wantAdded)
		}
		checkRecord(t, "OpenPeriod", got, want)
		return want
	}
	end := func(target string, reason train.UnavailableReason, at time.Time, want bool) {
		t.Helper()
		var closed bool
		mustCommit(t, s, tn.first, closePeriod(s, projA, target, reason, at, &closed))
		if closed != want {
			t.Errorf("ClosePeriod(%q, %s) = %v, want %v", target, reason, closed, want)
		}
	}

	brokenMain := PeriodRecord{Project: projA, No: 9, Target: "main", Reason: train.UnavailableBroken, StartedAt: minutes(1)}
	first := open(tn.first, brokenMain, 1, true)
	again := brokenMain
	again.StartedAt = minutes(2)
	var got PeriodRecord
	var added bool
	mustCommit(t, s, tn.first, openPeriod(s, again, &got, &added))
	if added {
		t.Error("OpenPeriod of an open period returned true")
	}
	checkRecord(t, "OpenPeriod of an open period", got, first)
	paused := open(tn.first, PeriodRecord{Project: projA, Reason: train.UnavailablePaused, StartedAt: minutes(3)}, 2, true)
	pausedMain := open(tn.first, PeriodRecord{Project: projA, Target: "main", Reason: train.UnavailablePaused, StartedAt: minutes(3)}, 3, true)
	open(tn.first, PeriodRecord{Project: projB, Target: "main", Reason: train.UnavailableBroken, StartedAt: minutes(1)}, 1, true)
	other := open(tn.second, brokenMain, 1, true)

	end("main", train.UnavailableBroken, minutes(4), true)
	end("main", train.UnavailableBroken, minutes(5), false)
	end("release", train.UnavailableBroken, minutes(5), false)
	end("", train.UnavailableBroken, minutes(5), false)
	brokenMain.StartedAt = minutes(5)
	reopened := open(tn.first, brokenMain, 4, true)

	first.EndedAt = minutes(4)
	periods, err := s.Periods(tn.first, nil, PeriodFilter{Projects: []ids.ProjectID{projA}})
	if err != nil {
		t.Fatalf("Periods: %v", err)
	}
	want := []PeriodRecord{first, paused, pausedMain, reopened}
	checkRecord(t, "periods", periods, want)
	periods, err = s.Periods(tn.second, nil, PeriodFilter{Open: true})
	if err != nil {
		t.Fatalf("Periods of the other tenant: %v", err)
	}
	checkRecord(t, "open periods of the other tenant", periods, []PeriodRecord{other})
}

// TestBaseCheckInsertOrGet checks that PutBaseCheck records a result once per
// base and command digest in a project and tenant, and returns the first
// result with false instead of replacing it; and that DigestCommand is the
// lowercase hex SHA-256 of the command.
func TestBaseCheckInsertOrGet(t *testing.T) {
	for command, want := range map[string]string{
		"":    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		"abc": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
	} {
		if got := DigestCommand(command); got != want {
			t.Errorf("DigestCommand(%q) = %s, want %s", command, got, want)
		}
	}

	s, tn := openSeqStore(t)
	put := func(ctx context.Context, b BaseCheckRecord) (BaseCheckRecord, bool) {
		t.Helper()
		var got BaseCheckRecord
		var added bool
		mustCommit(t, s, ctx, putBaseCheck(s, b, &got, &added))
		return got, added
	}
	check := DigestCommand("make check")
	first := BaseCheckRecord{Project: projA, Base: "b1", CommandDigest: check, FailureSummary: "lint failed", RecordedAt: minutes(1)}
	if got, added := put(tn.first, first); !added {
		t.Error("PutBaseCheck of a new result returned false")
	} else {
		checkRecord(t, "PutBaseCheck of a new result", got, first)
	}
	if got, added := put(tn.first, BaseCheckRecord{Project: projA, Base: "b1", CommandDigest: check, Passed: true, RecordedAt: minutes(2)}); added {
		t.Error("PutBaseCheck of a recorded result returned true")
	} else {
		checkRecord(t, "PutBaseCheck of a recorded result", got, first)
	}
	otherCommand := BaseCheckRecord{Project: projA, Base: "b1", CommandDigest: DigestCommand("make all"), Passed: true, RecordedAt: minutes(3)}
	otherProject := BaseCheckRecord{Project: projB, Base: "b1", CommandDigest: check, Passed: true, RecordedAt: minutes(3)}
	otherTenant := BaseCheckRecord{Project: projA, Base: "b1", CommandDigest: check, Passed: true, RecordedAt: minutes(4)}
	for _, c := range []struct {
		ctx context.Context
		b   BaseCheckRecord
	}{{tn.first, otherCommand}, {tn.first, otherProject}, {tn.second, otherTenant}} {
		if _, added := put(c.ctx, c.b); !added {
			t.Errorf("PutBaseCheck(%+v) returned false", c.b)
		}
	}

	for _, c := range []struct {
		ctx  context.Context
		want BaseCheckRecord
	}{{tn.first, first}, {tn.first, otherCommand}, {tn.first, otherProject}, {tn.second, otherTenant}} {
		got, ok, err := s.BaseCheck(c.ctx, nil, c.want.Project, c.want.Base, c.want.CommandDigest)
		if err != nil || !ok {
			t.Errorf("BaseCheck(%+v): %v, %v", c.want, ok, err)
			continue
		}
		checkRecord(t, "BaseCheck", got, c.want)
	}
}

// TestActionPeriodWritesValidate checks that the writes of actions, periods
// and base check results refuse a record or argument without a required
// field, or with a JSON field that is not JSON, with ErrInvalid naming the
// field, and write nothing, not even the project's row.
func TestActionPeriodWritesValidate(t *testing.T) {
	s, tn := openSeqStore(t)
	action := func(change func(*ActionRecord)) ActionRecord {
		a := testAction(projA, "key-a")
		change(&a)
		return a
	}
	period := func(change func(*PeriodRecord)) PeriodRecord {
		p := PeriodRecord{Project: projA, Target: "main", Reason: train.UnavailableBroken, StartedAt: minutes(1)}
		change(&p)
		return p
	}
	check := func(change func(*BaseCheckRecord)) BaseCheckRecord {
		b := BaseCheckRecord{Project: projA, Base: "b1", CommandDigest: "digest", RecordedAt: minutes(1)}
		change(&b)
		return b
	}
	var (
		a     ActionRecord
		p     PeriodRecord
		b     BaseCheckRecord
		added bool
		n     int
	)
	notJSON := json.RawMessage(`{"a":`)
	cases := []struct {
		field string
		write writeFn
	}{
		{"ActionRecord.Project", addAction(s, action(func(a *ActionRecord) { a.Project = "" }), &a, &added)},
		{"ActionRecord.Key", addAction(s, action(func(a *ActionRecord) { a.Key = "" }), &a, &added)},
		{"ActionRecord.Kind", addAction(s, action(func(a *ActionRecord) { a.Kind = "" }), &a, &added)},
		{"ActionRecord.CreatedAt", addAction(s, action(func(a *ActionRecord) { a.CreatedAt = time.Time{} }), &a, &added)},
		{"ActionRecord.Payload", addAction(s, action(func(a *ActionRecord) { a.Payload = notJSON }), &a, &added)},
		{"ActionRecord.Result", addAction(s, action(func(a *ActionRecord) { a.Result = json.RawMessage("done") }), &a, &added)},
		{"ActionRecord.Project", updateAction(s, action(func(a *ActionRecord) { a.Project = "" }), &a)},
		{"ActionRecord.Key", updateAction(s, action(func(a *ActionRecord) { a.Key = "" }), &a)},
		{"ActionRecord.Result", updateAction(s, action(func(a *ActionRecord) { a.Result = notJSON }), &a)},
		{"project", pruneActions(s, "", minutes(1), &n)},
		{"PeriodRecord.Project", openPeriod(s, period(func(p *PeriodRecord) { p.Project = "" }), &p, &added)},
		{"PeriodRecord.Reason", openPeriod(s, period(func(p *PeriodRecord) { p.Reason = "" }), &p, &added)},
		{"PeriodRecord.StartedAt", openPeriod(s, period(func(p *PeriodRecord) { p.StartedAt = time.Time{} }), &p, &added)},
		{"PeriodRecord.EndedAt", openPeriod(s, period(func(p *PeriodRecord) { p.EndedAt = minutes(2) }), &p, &added)},
		{"project", closePeriod(s, "", "main", train.UnavailableBroken, minutes(2), &added)},
		{"reason", closePeriod(s, projA, "main", "", minutes(2), &added)},
		{"endedAt", closePeriod(s, projA, "main", train.UnavailableBroken, time.Time{}, &added)},
		{"BaseCheckRecord.Project", putBaseCheck(s, check(func(b *BaseCheckRecord) { b.Project = "" }), &b, &added)},
		{"BaseCheckRecord.Base", putBaseCheck(s, check(func(b *BaseCheckRecord) { b.Base = "" }), &b, &added)},
		{"BaseCheckRecord.CommandDigest", putBaseCheck(s, check(func(b *BaseCheckRecord) { b.CommandDigest = "" }), &b, &added)},
		{"BaseCheckRecord.RecordedAt", putBaseCheck(s, check(func(b *BaseCheckRecord) { b.RecordedAt = time.Time{} }), &b, &added)},
	}
	for _, c := range cases {
		checkRefused(t, "write without "+c.field, commit(t, s, tn.first, c.write), ErrInvalid, c.field)
	}

	projects, err := s.Projects(tn.first, nil)
	checkNames(t, "projects", projects, err, func(p ProjectRecord) string { return string(p.Project) })
	actions, err := s.Actions(tn.first, nil, ActionFilter{})
	checkNames(t, "actions", actions, err, actionName)
	periods, err := s.Periods(tn.first, nil, PeriodFilter{})
	checkNames(t, "periods", periods, err, func(p PeriodRecord) string { return short(p.Project, p.No) })
	if _, ok, err := s.BaseCheck(tn.first, nil, projA, "b1", "digest"); ok || err != nil {
		t.Errorf("BaseCheck after the refused writes: %v, %v; want none", ok, err)
	}
}
