package store_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/internal/store/storetest"
)

// The page tests seed two projects and name a record by its project's last
// letter and its number, such as "a3", or for a base check by the letter,
// base and digest, such as "a:b1/d2".
const (
	pageA = ids.ProjectID("project-a")
	pageB = ids.ProjectID("project-b")
)

var pageEpoch = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

func at(minutes int) time.Time { return pageEpoch.Add(time.Duration(minutes) * time.Minute) }

type pageRig struct {
	db            *gorm.DB
	store         *store.Store
	first, second context.Context
}

func openPageRig(t *testing.T) pageRig {
	t.Helper()
	db := storetest.Open(t)
	s, err := store.New(store.Config{DB: db, Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	return pageRig{
		db: db, store: s,
		first:  tenanttest.Enter(t, t.Context(), "tenant-one"),
		second: tenanttest.Enter(t, t.Context(), "tenant-two"),
	}
}

func seedEntry(project ids.ProjectID, seq int64, target string, state train.EntryState) store.EntryRecord {
	return store.EntryRecord{
		Project: project, Seq: seq, Unit: ids.ItemID(fmt.Sprintf("unit-%s", positionName(store.Position{Project: project, Number: seq}))),
		Approval: "approval", Target: target, Priority: train.PriorityNormal, Range: train.CommitRange{From: "from", To: "to"},
		State: state, StateSince: pageEpoch, SubmittedAt: pageEpoch,
	}
}

// seed writes in ctx's tenant the records of every family the page reads
// read, for two projects, each family out of key order.
func (r pageRig) seed(t *testing.T, ctx context.Context) {
	t.Helper()
	a1, a4 := seedEntry(pageA, 1, "main", train.EntryLanded), seedEntry(pageA, 4, "main", train.EntryAlighted)
	a1.EndedAt, a4.EndedAt = at(60), at(180)
	a2 := seedEntry(pageA, 2, "main", train.EntryOnTrain)
	a2.Dependencies = []train.Dependency{{Unit: "unit-z", Until: train.StepLanded}, {Unit: "unit-y", Until: train.StepBoarded}}
	b1 := seedEntry(pageB, 1, "main", train.EntryOnTrain)
	b1.Dependencies = []train.Dependency{{Unit: "unit-x", Until: train.StepLanded}}
	entries := []store.EntryRecord{
		seedEntry(pageA, 5, "main", train.EntryBuilding), seedEntry(pageB, 2, "release", train.EntryQueued),
		a1, seedEntry(pageA, 3, "release", train.EntryQueued), b1, a2, a4,
	}

	segment := func(project ids.ProjectID, number, entry int64, target string, state train.SegmentState, checks ...string) store.SegmentRecord {
		s := store.SegmentRecord{
			Project: project, Number: number, Entry: entry, Target: target, Base: "base", Tip: "tip",
			Branch: fmt.Sprintf("train/%s/%d", target, number), State: state, BuildStartedAt: pageEpoch,
		}
		for i, name := range checks {
			s.Checks = append(s.Checks, train.CheckRun{Name: name, StartedAt: at(i)})
		}
		return s
	}
	segments := []store.SegmentRecord{
		segment(pageB, 2, 2, "release", train.SegmentPassed), segment(pageA, 3, 5, "main", train.SegmentVoided),
		segment(pageA, 1, 1, "main", train.SegmentLanded), segment(pageA, 2, 2, "main", train.SegmentChecking, "lint", "unit"),
		segment(pageB, 1, 1, "main", train.SegmentChecking, "race"), segment(pageA, 4, 2, "main", train.SegmentAwaitingCheck),
	}

	report := func(project ids.ProjectID, number, entry int64, answeredAt time.Time) store.ReportRecord {
		rep := store.ReportRecord{
			Project: project, Number: train.ReportNumber(number), Entry: entry,
			Kind: train.ReportNeedsAuthor, Reason: train.ReasonReplayConflict, IssuedAt: pageEpoch, AnsweredAt: answeredAt,
		}
		if !answeredAt.IsZero() {
			rep.AnswerKind = train.AnswerRetry
		}
		return rep
	}
	reports := []store.ReportRecord{
		report(pageB, 2, 2, at(7)), report(pageA, 3, 3, time.Time{}), report(pageA, 1, 1, at(5)),
		report(pageB, 1, 1, time.Time{}), report(pageA, 2, 2, time.Time{}),
	}

	action := func(project ids.ProjectID, key ids.IdempotencyKey, kind train.ActionKind, entry int64) store.ActionRecord {
		return store.ActionRecord{Project: project, Key: key, Kind: kind, Entry: entry, CreatedAt: pageEpoch}
	}
	a1Action, a2Action, a4Action := action(pageA, "a-1", train.ActionFetch, 0), action(pageA, "a-2", train.ActionPush, 2), action(pageA, "a-4", train.ActionReplay, 0)
	a1Action.FinishedAt, a4Action.FinishedAt, a2Action.BlockedClass = at(1), at(2), train.BlockedOther
	b2Action := action(pageB, "b-2", train.ActionPush, 0)
	b2Action.BlockedClass = train.BlockedPlatformToken
	actions := []store.ActionRecord{
		action(pageB, "b-1", train.ActionFetch, 0), a1Action, a2Action, b2Action, action(pageA, "a-3", train.ActionFetch, 2), a4Action,
	}

	yielded := func(minute int, target string) train.Event {
		return train.Event{
			Kind: train.EventYielded, At: at(minute), Payload: train.YieldedPayload{Cause: train.YieldHold},
			Entry: &train.EntryRef{Unit: "unit-e", Approval: "approval", Target: target},
		}
	}
	broken := train.Event{Kind: train.EventTargetBroken, At: at(2), Payload: train.TargetBrokenPayload{Target: "main"}}
	recovered := train.Event{Kind: train.EventTargetRecovered, At: at(4), Payload: train.TargetRecoveredPayload{Target: "main"}}
	events := map[ids.ProjectID][]train.Event{
		pageB: {yielded(1, "main"), broken},
		pageA: {yielded(1, "main"), broken, yielded(3, "release"), recovered},
	}

	periods := []store.PeriodRecord{
		{Project: pageB, Target: "main", Reason: train.UnavailableBroken, StartedAt: at(1)},
		{Project: pageA, Target: "main", Reason: train.UnavailableFull, StartedAt: at(10)},
		{Project: pageA, Reason: train.UnavailablePaused, StartedAt: at(30)},
		{Project: pageA, Target: "release", Reason: train.UnavailableFull, StartedAt: at(5)},
	}
	baseCheck := func(project ids.ProjectID, base train.Commit, digest string, passed bool) store.BaseCheckRecord {
		return store.BaseCheckRecord{Project: project, Base: base, CommandDigest: digest, Passed: passed, RecordedAt: pageEpoch}
	}
	baseChecks := []store.BaseCheckRecord{
		baseCheck(pageB, "b1", "d1", false), baseCheck(pageA, "b2", "d1", true),
		baseCheck(pageA, "b1", "d2", false), baseCheck(pageA, "b1", "d1", true),
	}

	err := r.store.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		var errs []error
		for _, e := range entries {
			errs = append(errs, r.store.PutEntry(ctx, tx, e))
		}
		for _, s := range segments {
			errs = append(errs, r.store.PutSegment(ctx, tx, s))
		}
		for _, rep := range reports {
			errs = append(errs, r.store.PutReport(ctx, tx, rep))
		}
		for _, a := range actions {
			_, _, addErr := r.store.AddAction(ctx, tx, a)
			errs = append(errs, addErr)
		}
		for _, project := range []ids.ProjectID{pageB, pageA} {
			_, appendErr := r.store.AppendEvents(ctx, tx, project, events[project])
			errs = append(errs, appendErr)
		}
		for _, p := range periods {
			_, _, openErr := r.store.OpenPeriod(ctx, tx, p)
			errs = append(errs, openErr)
		}
		_, closeErr := r.store.ClosePeriod(ctx, tx, pageA, "main", train.UnavailableFull, at(20))
		errs = append(errs, closeErr)
		for _, b := range baseChecks {
			_, _, putErr := r.store.PutBaseCheck(ctx, tx, b)
			errs = append(errs, putErr)
		}
		return errors.Join(errs...)
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
}

func positionName(p store.Position) string {
	letter := string(p.Project[len(p.Project)-1:])
	if p.Base != "" {
		return fmt.Sprintf("%s:%s/%s", letter, p.Base, p.Digest)
	}
	return fmt.Sprintf("%s%d", letter, p.Number)
}

func entryPosition(e store.EntryRecord) store.Position {
	return store.Position{Project: e.Project, Number: e.Seq}
}

func segmentPosition(s store.SegmentRecord) store.Position {
	return store.Position{Project: s.Project, Number: s.Number}
}

func reportPosition(r store.ReportRecord) store.Position {
	return store.Position{Project: r.Project, Number: int64(r.Number)}
}

func actionPosition(a store.ActionRecord) store.Position {
	return store.Position{Project: a.Project, Number: a.Seq}
}

func eventPosition(e train.Event) store.Position {
	return store.Position{Project: e.Project, Number: e.Seq}
}

func periodPosition(p store.PeriodRecord) store.Position {
	return store.Position{Project: p.Project, Number: p.No}
}

func baseCheckPosition(b store.BaseCheckRecord) store.Position {
	return store.Position{Project: b.Project, Base: b.Base, Digest: b.CommandDigest}
}

// pageCase is a filter and the names of the records it selects, in key order.
type pageCase[F any] struct {
	name   string
	filter F
	want   []string
}

// checkPageCases walks, for each case, every page of two records that page
// reads and checks that the pages hold the named records of all in order,
// equal to them, and that each page counts every selected record.
func checkPageCases[F, Rec any](t *testing.T, family string, all []Rec, pos func(Rec) store.Position, cases []pageCase[F],
	page func(f F, after *store.Position, limit int) ([]Rec, int, error),
) {
	t.Helper()
	byName := make(map[string]Rec, len(all))
	for _, rec := range all {
		byName[positionName(pos(rec))] = rec
	}
	for _, c := range cases {
		what := family + " " + c.name
		var got []Rec
		var after *store.Position
		for n := 0; ; n++ {
			records, total, err := page(c.filter, after, 2)
			if err != nil {
				t.Errorf("%s, page %d: %v", what, n, err)
				break
			}
			if total != len(c.want) {
				t.Errorf("%s, page %d: total %d, want %d", what, n, total, len(c.want))
			}
			if len(records) > 2 || n > len(c.want) {
				t.Errorf("%s, page %d: %d records after %d", what, n, len(records), len(got))
				break
			}
			got = append(got, records...)
			if len(records) < 2 {
				break
			}
			last := pos(records[len(records)-1])
			after = &last
		}
		names := make([]string, len(got))
		for i, rec := range got {
			names[i] = positionName(pos(rec))
		}
		if !slices.Equal(names, c.want) {
			t.Errorf("%s = %v, want %v", what, names, c.want)
			continue
		}
		for i, rec := range got {
			if want := byName[names[i]]; !reflect.DeepEqual(rec, want) {
				t.Errorf("%s, record %s:\n got %+v\nwant %+v", what, names[i], rec, want)
			}
		}
	}
}

// TestEntryPage checks that EntryPage walks the entries each filter selects
// in key order, with their dependencies, as Entries reads them.
func TestEntryPage(t *testing.T) {
	r := openPageRig(t)
	r.seed(t, r.first)
	all, err := r.store.Entries(r.first, nil, store.EntryFilter{})
	if err != nil {
		t.Fatalf("Entries: %v", err)
	}
	checkPageCases(t, "EntryPage", all, entryPosition, []pageCase[store.EntryFilter]{
		{"no filter", store.EntryFilter{}, []string{"a1", "a2", "a3", "a4", "a5", "b1", "b2"}},
		{"projects", store.EntryFilter{Projects: []ids.ProjectID{pageB}}, []string{"b1", "b2"}},
		{"empty projects", store.EntryFilter{Projects: []ids.ProjectID{}}, nil},
		{"targets and unfinished", store.EntryFilter{Targets: []string{"main"}, Unfinished: true}, []string{"a2", "a5", "b1"}},
		{"units and seqs", store.EntryFilter{Units: []ids.ItemID{"unit-a2", "unit-b2"}, Seqs: []int64{2}}, []string{"a2", "b2"}},
		{"states", store.EntryFilter{States: []train.EntryState{train.EntryQueued}}, []string{"a3", "b2"}},
		{"ended after", store.EntryFilter{EndedAfter: at(120)}, []string{"a4"}},
	}, func(f store.EntryFilter, after *store.Position, limit int) ([]store.EntryRecord, int, error) {
		return r.store.EntryPage(r.first, nil, f, after, limit)
	})
}

// TestSegmentPage checks that SegmentPage walks the segments each filter
// selects in key order, with their check runs, as Segments reads them.
func TestSegmentPage(t *testing.T) {
	r := openPageRig(t)
	r.seed(t, r.first)
	all, err := r.store.Segments(r.first, nil, store.SegmentFilter{})
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	checkPageCases(t, "SegmentPage", all, segmentPosition, []pageCase[store.SegmentFilter]{
		{"no filter", store.SegmentFilter{}, []string{"a1", "a2", "a3", "a4", "b1", "b2"}},
		{"targets", store.SegmentFilter{Targets: []string{"release"}}, []string{"b2"}},
		{"entries", store.SegmentFilter{Entries: []int64{2}}, []string{"a2", "a4", "b2"}},
		{"numbers and states", store.SegmentFilter{Numbers: []int64{1, 2}, States: []train.SegmentState{train.SegmentChecking}}, []string{"a2", "b1"}},
		{"on train", store.SegmentFilter{OnTrain: true}, []string{"a2", "a4", "b1", "b2"}},
	}, func(f store.SegmentFilter, after *store.Position, limit int) ([]store.SegmentRecord, int, error) {
		return r.store.SegmentPage(r.first, nil, f, after, limit)
	})
}

// TestReportPage checks that ReportPage walks the reports each filter selects
// in key order, as Reports reads them.
func TestReportPage(t *testing.T) {
	r := openPageRig(t)
	r.seed(t, r.first)
	all, err := r.store.Reports(r.first, nil, store.ReportFilter{})
	if err != nil {
		t.Fatalf("Reports: %v", err)
	}
	checkPageCases(t, "ReportPage", all, reportPosition, []pageCase[store.ReportFilter]{
		{"no filter", store.ReportFilter{}, []string{"a1", "a2", "a3", "b1", "b2"}},
		{"projects and numbers", store.ReportFilter{Projects: []ids.ProjectID{pageA}, Numbers: []train.ReportNumber{1, 3}}, []string{"a1", "a3"}},
		{"entries", store.ReportFilter{Entries: []int64{2}}, []string{"a2", "b2"}},
		{"unanswered", store.ReportFilter{Unanswered: true}, []string{"a2", "a3", "b1"}},
	}, func(f store.ReportFilter, after *store.Position, limit int) ([]store.ReportRecord, int, error) {
		return r.store.ReportPage(r.first, nil, f, after, limit)
	})
}

// TestActionPage checks that ActionPage walks the action records each filter
// selects in key order, as Actions reads them.
func TestActionPage(t *testing.T) {
	r := openPageRig(t)
	r.seed(t, r.first)
	all, err := r.store.Actions(r.first, nil, store.ActionFilter{})
	if err != nil {
		t.Fatalf("Actions: %v", err)
	}
	checkPageCases(t, "ActionPage", all, actionPosition, []pageCase[store.ActionFilter]{
		{"no filter", store.ActionFilter{}, []string{"a1", "a2", "a3", "a4", "b1", "b2"}},
		{"keys", store.ActionFilter{Keys: []ids.IdempotencyKey{"a-3", "b-1"}}, []string{"a3", "b1"}},
		{"kinds", store.ActionFilter{Kinds: []train.ActionKind{train.ActionFetch}}, []string{"a1", "a3", "b1"}},
		{"entries", store.ActionFilter{Entries: []int64{2}}, []string{"a2", "a3"}},
		{"unfinished", store.ActionFilter{Unfinished: true}, []string{"a2", "a3", "b1", "b2"}},
		{"due by", store.ActionFilter{DueBy: at(1)}, []string{"a2", "a3", "b1", "b2"}},
		{"blocked", store.ActionFilter{Blocked: true}, []string{"a2", "b2"}},
	}, func(f store.ActionFilter, after *store.Position, limit int) ([]store.ActionRecord, int, error) {
		return r.store.ActionPage(r.first, nil, f, after, limit)
	})
}

// TestEventPage checks that EventPage walks the events each filter selects in
// key order, as Events reads them.
func TestEventPage(t *testing.T) {
	r := openPageRig(t)
	r.seed(t, r.first)
	var all []train.Event
	for _, project := range []ids.ProjectID{pageA, pageB} {
		events, err := r.store.Events(r.first, nil, project, 0, 100)
		if err != nil {
			t.Fatalf("Events of %s: %v", project, err)
		}
		all = append(all, events...)
	}
	checkPageCases(t, "EventPage", all, eventPosition, []pageCase[store.EventFilter]{
		{"no filter", store.EventFilter{}, []string{"a1", "a2", "a3", "a4", "b1", "b2"}},
		{"projects", store.EventFilter{Projects: []ids.ProjectID{pageB}}, []string{"b1", "b2"}},
		{"kinds", store.EventFilter{Kinds: []train.EventKind{train.EventYielded, train.EventTargetRecovered}}, []string{"a1", "a3", "a4", "b1"}},
		{"empty kinds", store.EventFilter{Kinds: []train.EventKind{}}, nil},
		{"targets", store.EventFilter{Targets: []string{"main"}}, []string{"a1", "a2", "a4", "b1", "b2"}},
		{"release target", store.EventFilter{Targets: []string{"release"}}, []string{"a3"}},
	}, func(f store.EventFilter, after *store.Position, limit int) ([]train.Event, int, error) {
		return r.store.EventPage(r.first, nil, f, after, limit)
	})
}

// TestEventPageTargetBranchEvents checks that a target filter of EventPage
// selects the events of the boarding entries of the target and the events
// that belong to the target branch itself, whose target is in the payload,
// and never a sandbox event; the count agrees with the rows.
func TestEventPageTargetBranchEvents(t *testing.T) {
	r := openPageRig(t)
	entry := func(target string) *train.EntryRef {
		return &train.EntryRef{Unit: "unit-e", Approval: "approval", Target: target}
	}
	events := map[ids.ProjectID][]train.Event{
		pageA: {
			{Kind: train.EventYielded, At: at(1), Entry: entry("main"), Payload: train.YieldedPayload{Cause: train.YieldHold}},
			{Kind: train.EventTargetBroken, At: at(2), Payload: train.TargetBrokenPayload{Target: "release"}},
			{Kind: train.EventLandedContentGone, At: at(3), Payload: train.LandedContentGonePayload{Target: "main", OldTip: "old", NewTip: "new"}},
			{Kind: train.EventSandboxUnusable, At: at(4), Payload: train.SandboxUnusablePayload{Cause: train.SandboxCredentialsMissing}},
			{Kind: train.EventTargetRecovered, At: at(5), Payload: train.TargetRecoveredPayload{Target: "main"}},
			{Kind: train.EventYielded, At: at(6), Entry: entry("release"), Payload: train.YieldedPayload{Cause: train.YieldHold}},
		},
		pageB: {
			{Kind: train.EventLandedContentGone, At: at(1), Payload: train.LandedContentGonePayload{Target: "main", OldTip: "old", NewTip: "new"}},
			{Kind: train.EventTargetBroken, At: at(2), Payload: train.TargetBrokenPayload{Target: "other"}},
		},
	}
	err := r.store.Transact(r.first, func(ctx context.Context, tx *gorm.DB) error {
		var errs []error
		for _, project := range []ids.ProjectID{pageA, pageB} {
			_, appendErr := r.store.AppendEvents(ctx, tx, project, events[project])
			errs = append(errs, appendErr)
		}
		return errors.Join(errs...)
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	var all []train.Event
	for _, project := range []ids.ProjectID{pageA, pageB} {
		read, err := r.store.Events(r.first, nil, project, 0, 100)
		if err != nil {
			t.Fatalf("Events of %s: %v", project, err)
		}
		all = append(all, read...)
	}
	checkPageCases(t, "EventPage", all, eventPosition, []pageCase[store.EventFilter]{
		{"main", store.EventFilter{Targets: []string{"main"}}, []string{"a1", "a3", "a5", "b1"}},
		{"release", store.EventFilter{Targets: []string{"release"}}, []string{"a2", "a6"}},
		{"both", store.EventFilter{Targets: []string{"main", "release"}}, []string{"a1", "a2", "a3", "a5", "a6", "b1"}},
		{"no target", store.EventFilter{Targets: []string{}}, nil},
		{"unknown target", store.EventFilter{Targets: []string{"none"}}, nil},
		{"target and kind", store.EventFilter{Targets: []string{"main"}, Kinds: []train.EventKind{train.EventLandedContentGone}}, []string{"a3", "b1"}},
		{"target and project", store.EventFilter{Targets: []string{"main"}, Projects: []ids.ProjectID{pageB}}, []string{"b1"}},
	}, func(f store.EventFilter, after *store.Position, limit int) ([]train.Event, int, error) {
		return r.store.EventPage(r.first, nil, f, after, limit)
	})
}

// TestPeriodPage checks that PeriodPage walks the unavailable periods each
// filter selects in key order, as Periods reads them.
func TestPeriodPage(t *testing.T) {
	r := openPageRig(t)
	r.seed(t, r.first)
	all, err := r.store.Periods(r.first, nil, store.PeriodFilter{})
	if err != nil {
		t.Fatalf("Periods: %v", err)
	}
	checkPageCases(t, "PeriodPage", all, periodPosition, []pageCase[store.PeriodFilter]{
		{"no filter", store.PeriodFilter{}, []string{"a1", "a2", "a3", "b1"}},
		{"whole project", store.PeriodFilter{Targets: []string{""}}, []string{"a2"}},
		{"projects and reasons", store.PeriodFilter{Projects: []ids.ProjectID{pageA}, Reasons: []train.UnavailableReason{train.UnavailableFull}}, []string{"a1", "a3"}},
		{"open", store.PeriodFilter{Open: true}, []string{"a2", "a3", "b1"}},
		{"since and until", store.PeriodFilter{Since: at(15), Until: at(8)}, []string{"a3", "b1"}},
		{"since", store.PeriodFilter{Since: at(25)}, []string{"a2", "a3", "b1"}},
	}, func(f store.PeriodFilter, after *store.Position, limit int) ([]store.PeriodRecord, int, error) {
		return r.store.PeriodPage(r.first, nil, f, after, limit)
	})
}

// TestBaseCheckPage checks that BaseCheckPage walks the basic check results
// each filter selects in key order, as BaseChecks reads them.
func TestBaseCheckPage(t *testing.T) {
	r := openPageRig(t)
	r.seed(t, r.first)
	var all []store.BaseCheckRecord
	for _, q := range []struct {
		project ids.ProjectID
		digest  string
	}{{pageA, "d1"}, {pageA, "d2"}, {pageB, "d1"}} {
		checks, err := r.store.BaseChecks(r.first, nil, q.project, q.digest, []train.Commit{"b1", "b2"})
		if err != nil {
			t.Fatalf("BaseChecks: %v", err)
		}
		all = append(all, checks...)
	}
	passed, failed := true, false
	checkPageCases(t, "BaseCheckPage", all, baseCheckPosition, []pageCase[store.BaseCheckFilter]{
		{"no filter", store.BaseCheckFilter{}, []string{"a:b1/d1", "a:b1/d2", "a:b2/d1", "b:b1/d1"}},
		{"projects", store.BaseCheckFilter{Projects: []ids.ProjectID{pageB}}, []string{"b:b1/d1"}},
		{"passed", store.BaseCheckFilter{Passed: &passed}, []string{"a:b1/d1", "a:b2/d1"}},
		{"failed", store.BaseCheckFilter{Passed: &failed}, []string{"a:b1/d2", "b:b1/d1"}},
	}, func(f store.BaseCheckFilter, after *store.Position, limit int) ([]store.BaseCheckRecord, int, error) {
		return r.store.BaseCheckPage(r.first, nil, f, after, limit)
	})
}

// pageRead calls one page read with its family's zero filter and returns
// how many records it gave, its count and its error.
type pageRead func(ctx context.Context, tx *gorm.DB, after *store.Position, limit int) (int, int, error)

func counted[Rec any](records []Rec, total int, err error) (int, int, error) {
	return len(records), total, err
}

func pageReads(s store.ReadRepository) map[string]pageRead {
	return map[string]pageRead{
		"EntryPage": func(ctx context.Context, tx *gorm.DB, after *store.Position, limit int) (int, int, error) {
			return counted(s.EntryPage(ctx, tx, store.EntryFilter{}, after, limit))
		},
		"SegmentPage": func(ctx context.Context, tx *gorm.DB, after *store.Position, limit int) (int, int, error) {
			return counted(s.SegmentPage(ctx, tx, store.SegmentFilter{}, after, limit))
		},
		"ReportPage": func(ctx context.Context, tx *gorm.DB, after *store.Position, limit int) (int, int, error) {
			return counted(s.ReportPage(ctx, tx, store.ReportFilter{}, after, limit))
		},
		"ActionPage": func(ctx context.Context, tx *gorm.DB, after *store.Position, limit int) (int, int, error) {
			return counted(s.ActionPage(ctx, tx, store.ActionFilter{}, after, limit))
		},
		"EventPage": func(ctx context.Context, tx *gorm.DB, after *store.Position, limit int) (int, int, error) {
			return counted(s.EventPage(ctx, tx, store.EventFilter{}, after, limit))
		},
		"PeriodPage": func(ctx context.Context, tx *gorm.DB, after *store.Position, limit int) (int, int, error) {
			return counted(s.PeriodPage(ctx, tx, store.PeriodFilter{}, after, limit))
		},
		"BaseCheckPage": func(ctx context.Context, tx *gorm.DB, after *store.Position, limit int) (int, int, error) {
			return counted(s.BaseCheckPage(ctx, tx, store.BaseCheckFilter{}, after, limit))
		},
	}
}

// seededTotals is how many records of each family seed writes in a tenant.
var seededTotals = map[string]int{
	"EntryPage": 7, "SegmentPage": 6, "ReportPage": 5, "ActionPage": 6, "EventPage": 6, "PeriodPage": 4, "BaseCheckPage": 4,
}

// TestPagesRefuseBadRequests checks that every page read refuses a limit
// outside 1 to 1000, and a filter field that sets its own order or page, with
// ErrInvalid naming it.
func TestPagesRefuseBadRequests(t *testing.T) {
	r := openPageRig(t)
	reads := pageReads(r.store)
	for _, name := range slices.Sorted(maps.Keys(reads)) {
		for _, limit := range []int{0, -1, 1001} {
			if _, _, err := reads[name](r.first, nil, nil, limit); !errors.Is(err, store.ErrInvalid) || !strings.Contains(err.Error(), "limit") {
				t.Errorf("%s with limit %d: error %v, want ErrInvalid naming the limit", name, limit, err)
			}
		}
		for _, limit := range []int{1, 1000} {
			if _, _, err := reads[name](r.first, nil, nil, limit); err != nil {
				t.Errorf("%s with limit %d: %v", name, limit, err)
			}
		}
	}
	for _, c := range []struct {
		field string
		read  func() error
	}{
		{"EntryFilter.NewestFirst", func() error {
			_, _, err := r.store.EntryPage(r.first, nil, store.EntryFilter{NewestFirst: true}, nil, 2)
			return err
		}},
		{"EntryFilter.Limit", func() error {
			_, _, err := r.store.EntryPage(r.first, nil, store.EntryFilter{Limit: 1}, nil, 2)
			return err
		}},
		{"ActionFilter.After", func() error {
			_, _, err := r.store.ActionPage(r.first, nil, store.ActionFilter{After: 1}, nil, 2)
			return err
		}},
		{"ActionFilter.Limit", func() error {
			_, _, err := r.store.ActionPage(r.first, nil, store.ActionFilter{Limit: 1}, nil, 2)
			return err
		}},
	} {
		if err := c.read(); !errors.Is(err, store.ErrInvalid) || !strings.Contains(err.Error(), c.field) {
			t.Errorf("a page read with %s set: error %v, want ErrInvalid naming it", c.field, err)
		}
	}
}

// TestPagesTenantAndTransaction checks that every page read sees and counts
// only its tenant's records, needs a tenant, runs its statements in the
// caller's read-only or write transaction when given one, and otherwise runs
// them all in one transaction of its own.
func TestPagesTenantAndTransaction(t *testing.T) {
	r := openPageRig(t)
	r.seed(t, r.first)
	r.seed(t, r.second)
	reads := pageReads(r.store)
	names := slices.Sorted(maps.Keys(reads))

	for _, name := range names {
		for tenantName, ctx := range map[string]context.Context{"first": r.first, "second": r.second} {
			if n, total, err := reads[name](ctx, nil, nil, 1000); n != seededTotals[name] || total != seededTotals[name] || err != nil {
				t.Errorf("%s in the %s tenant = %d records, total %d, %v; want %d", name, tenantName, n, total, err, seededTotals[name])
			}
		}
		if _, _, err := reads[name](t.Context(), nil, nil, 2); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s without a tenant: error %v, want tenant.ErrNoTenantInContext", name, err)
		}
		if _, _, err := reads[name](r.first, r.db, nil, 2); !errors.Is(err, dbtx.ErrNotTransaction) {
			t.Errorf("%s with a handle that is not a transaction: error %v, want dbtx.ErrNotTransaction", name, err)
		}
	}
	entries, _, entriesErr := r.store.EntryPage(r.first, nil, store.EntryFilter{}, nil, 1000)
	segments, _, segmentsErr := r.store.SegmentPage(r.first, nil, store.SegmentFilter{}, nil, 1000)
	var deps, checks int
	for _, e := range entries {
		deps += len(e.Dependencies)
	}
	for _, s := range segments {
		checks += len(s.Checks)
	}
	if entriesErr != nil || segmentsErr != nil || deps != 3 || checks != 3 {
		t.Errorf("first tenant's pages hold %d dependencies and %d check runs (%v, %v), want 3 each", deps, checks, entriesErr, segmentsErr)
	}

	var pools []gorm.ConnPool
	if err := r.db.Callback().Query().After("gorm:query").Register("train-pages-test:pool", func(tx *gorm.DB) {
		if !tx.DryRun {
			pools = append(pools, tx.Statement.ConnPool)
		}
	}); err != nil {
		t.Fatalf("register the statement recorder: %v", err)
	}
	inPool := func(what string, want gorm.ConnPool) {
		t.Helper()
		if len(pools) < 2 {
			t.Errorf("%s ran %d statements, want the count and the page", what, len(pools))
		}
		for i, p := range pools {
			if _, isTx := p.(gorm.TxCommitter); !isTx || p != want {
				t.Errorf("%s: statement %d ran outside the transaction", what, i)
			}
		}
	}
	for _, name := range names {
		pools = nil
		if _, _, err := reads[name](r.first, nil, nil, 2); err != nil {
			t.Errorf("%s without a transaction: %v", name, err)
		}
		var own gorm.ConnPool
		if len(pools) > 0 {
			own = pools[0]
		}
		inPool(name+" without a transaction", own)
	}
	if err := dbtx.ReadOnly(r.first, r.db, nil, func(ro *gorm.DB) error {
		for _, name := range names {
			pools = nil
			if _, _, err := reads[name](r.first, ro, nil, 2); err != nil {
				t.Errorf("%s in a read-only transaction: %v", name, err)
			}
			inPool(name+" in a read-only transaction", ro.Statement.ConnPool)
		}
		return nil
	}); err != nil {
		t.Fatalf("ReadOnly: %v", err)
	}
	rollBack := errors.New("roll back")
	txErr := r.store.Transact(r.first, func(ctx context.Context, tx *gorm.DB) error {
		if err := r.store.PutEntry(ctx, tx, seedEntry(pageA, 6, "main", train.EntryQueued)); err != nil {
			return err
		}
		for _, name := range names {
			pools = nil
			want := seededTotals[name]
			if name == "EntryPage" {
				want++
			}
			if _, total, err := reads[name](ctx, tx, nil, 2); total != want || err != nil {
				t.Errorf("%s in a write transaction = total %d, %v; want %d", name, total, err, want)
			}
			inPool(name+" in a write transaction", tx.Statement.ConnPool)
		}
		return rollBack
	})
	if !errors.Is(txErr, rollBack) {
		t.Fatalf("Transact: %v", txErr)
	}
}
