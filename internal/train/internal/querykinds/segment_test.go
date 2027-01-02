package querykinds_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/querykinds"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/traintest"
)

// durationsFake scripts the durations of projectA's main branch: builds of
// segments 1 and 2, a first check of segment 2 only.
func durationsFake(seenTx *[]*gorm.DB) *traintest.Fake {
	record := func(tx *gorm.DB) {
		if seenTx != nil {
			*seenTx = append(*seenTx, tx)
		}
	}
	return &traintest.Fake{
		BuildDurationsFunc: func(_ context.Context, tx *gorm.DB, _ train.Filter) ([]train.BuildDuration, error) {
			record(tx)
			return []train.BuildDuration{
				{Project: projectA, Target: "main", Segment: "1", Start: at(0), End: at(2)},
				{Project: projectA, Target: "main", Segment: "2", Start: at(8), End: at(9)},
			}, nil
		},
		CheckDurationsFunc: func(_ context.Context, tx *gorm.DB, _ train.Filter) ([]train.CheckDuration, error) {
			record(tx)
			return []train.CheckDuration{{Project: projectA, Target: "main", Segment: "2", Start: at(10), End: at(12)}}, nil
		},
	}
}

func TestSegmentKind(t *testing.T) {
	f := newFixture(t)
	k := querykinds.SegmentKind(f.store, durationsFake(nil))
	if err := querykind.Validate(k.Descriptor()); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	a1, a2, a3, b1 := recID(projectA, "1"), recID(projectA, "2"), recID(projectA, "3"), recID(projectB, "1")
	all := []string{a1, a2, a3, b1}

	t.Run("list and paging", func(t *testing.T) {
		// A list reads no durations, so it works with an unscripted reader.
		lk := querykinds.SegmentKind(f.store, &traintest.Fake{})
		page, err := list(f.ctx, lk, "", "", 10)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if page.Total != 4 || page.Next != "" || !slices.Equal(itemsOf(page), all) {
			t.Fatalf("List = %v (total %d, next %q), want %v", itemsOf(page), page.Total, page.Next, all)
		}
		want := []querykind.Summary{
			{ID: a1, Title: "main", Status: "landed", Time: at(5)},
			{ID: a2, Title: "main", Status: "checking", Time: at(10)},
			{ID: a3, Title: "main", Status: "voided", Time: at(170)},
			{ID: b1, Title: "main", Status: "checking", Time: at(0)},
		}
		if !slices.Equal(page.Items, want) {
			t.Errorf("summaries = %+v, want %+v", page.Items, want)
		}
		var walked []string
		cursor := ""
		for range 10 {
			p, err := list(f.ctx, k, "", cursor, 3)
			if err != nil {
				t.Fatalf("List page at %q: %v", cursor, err)
			}
			if p.Total != 4 {
				t.Errorf("page total = %d, want 4", p.Total)
			}
			walked = append(walked, itemsOf(p)...)
			if cursor = p.Next; cursor == "" {
				break
			}
		}
		if !slices.Equal(walked, all) {
			t.Errorf("pages of 3 walk %v, want %v", walked, all)
		}
	})

	t.Run("filters", func(t *testing.T) {
		cases := []struct {
			filter string
			want   []string
		}{
			{`{"project": "` + string(projectB) + `"}`, []string{b1}},
			{`{"target": "release"}`, nil},
			{`{"target": ["main", "release"]}`, all},
			{`{"state": "landed"}`, []string{a1}},
			{`{"state": ["voided", "landed"]}`, []string{a1, a3}},
			{`{"on_train": true}`, []string{a2, b1}},
			{`{"on_train": false}`, all},
			{`{"on_train": true, "project": "` + string(projectA) + `"}`, []string{a2}},
			{`{"state": []}`, nil},
		}
		for _, c := range cases {
			page, err := list(f.ctx, k, c.filter, "", 10)
			if err != nil {
				t.Errorf("List %s: %v", c.filter, err)
				continue
			}
			if !slices.Equal(itemsOf(page), c.want) || page.Total != len(c.want) {
				t.Errorf("List %s = %v (total %d), want %v", c.filter, itemsOf(page), page.Total, c.want)
			}
		}
		for _, bad := range []string{`{"nope": 1}`, `{"state": "running"}`, `{"project": "x"}`, `{"on_train": 1}`} {
			if _, err := list(f.ctx, k, bad, "", 10); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("List %s: want ErrInvalidFilter, got %v", bad, err)
			}
		}
		foreign := querykinds.EncodeCursor("train.entry", store.Position{Project: projectA, Number: 1})
		for _, cursor := range []string{"junk", foreign} {
			if _, err := list(f.ctx, k, "", cursor, 10); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("List with cursor %q: want ErrInvalidFilter, got %v", cursor, err)
			}
		}
	})

	t.Run("tenants", func(t *testing.T) {
		page, err := list(f.other, k, "", "", 10)
		if err != nil || !slices.Equal(itemsOf(page), []string{recID(projectC, "1")}) {
			t.Fatalf("List in tenant-b = %v, %v, want only segment 1 of the project", itemsOf(page), err)
		}
		if _, err := list(t.Context(), k, "", "", 10); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("List without a tenant: want ErrNoTenantInContext, got %v", err)
		}
	})

	t.Run("get a waived segment", func(t *testing.T) {
		fake := durationsFake(nil)
		wk := querykinds.SegmentKind(f.store, fake)
		rec, err := wk.Get(f.ctx, nil, a1)
		if err != nil {
			t.Fatalf("Get 1: %v", err)
		}
		wantDeclaredKeys(t, wk, rec)
		m := decoded(t, rec)
		wantValue(t, m, string(projectA), "project")
		wantValue(t, m, "1", "id")
		wantValue(t, m, "1", "entry")
		wantValue(t, m, "main", "target")
		wantValue(t, m, 0, "position")
		wantValue(t, m, commit('1'), "base")
		wantValue(t, m, commit('2'), "tip")
		wantValue(t, m, "train/main/1", "branch")
		wantValue(t, m, "https://example.test/branches/train/main/1", "branch_link")
		wantValue(t, m, "landed", "state")
		wantValue(t, m, timeText(at(1)), "state_times", "awaiting-check")
		wantValue(t, m, timeText(at(5)), "state_times", "landed")
		wantValue(t, m, nil, "state_times", "voided")
		wantValue(t, m, false, "urgent")
		wantValue(t, m, "check-request-1", "check_request_ref")
		wantValue(t, m, "https://example.test/checks/1", "check_request_link")
		wantValue(t, m, 1, "retries")
		wantValue(t, m, "flaky network test", "waiver", "reason")
		wantValue(t, m, "00000000-0000-4000-b000-000000000001", "waiver", "by")
		wantValue(t, m, 1, "waiver", "report")
		wantValue(t, m, commit('1'), "waiver", "evidence", "base")
		wantValue(t, m, "net/dial.go", "waiver", "evidence", "changed_files", 0)
		wantValue(t, m, "TestDial", "waiver", "evidence", "failed_checks", 0, "test")
		wantValue(t, m, "the failing test touches no changed file", "waiver", "evidence", "basis")
		wantValue(t, m, "land/1", "landing_key")
		wantValue(t, m, timeText(at(0)), "build_started_at")
		wantValue(t, m, timeText(at(0)), "build_duration", "started_at")
		wantValue(t, m, timeText(at(2)), "build_duration", "ended_at")
		wantValue(t, m, "2m0s", "build_duration", "duration")
		wantValue(t, m, nil, "check_duration")
		wantValue(t, m, 2, "check_runs_total")
		wantValue(t, m, "unit", "check_runs", 0, "name")
		wantValue(t, m, "https://example.test/checks/1/unit", "check_runs", 0, "link")
		wantValue(t, m, timeText(at(2)), "check_runs", 0, "started_at")
		wantValue(t, m, timeText(at(3)), "check_runs", 0, "ended_at")
		wantValue(t, m, "lint", "check_runs", 1, "name")
		wantValue(t, m, 2, "changed_files_total")
		wantValue(t, m, "net/dial_test.go", "changed_files", 1)
		wantValue(t, m, 1, "failed_checks_total")
		wantValue(t, m, "unit", "failed_checks", 0)
		wantValue(t, m, timeText(at(3)), "polled_at")
		wantValue(t, m, false, "retry_due")

		calls := fake.Calls()
		want := train.Filter{Project: projectA, Target: "main"}
		if len(calls) != 2 || calls[0].Method != "BuildDurations" || calls[1].Method != "CheckDurations" ||
			calls[0].Args[0] != want || calls[1].Args[0] != want {
			t.Errorf("calls = %+v, want BuildDurations and CheckDurations of %+v", calls, want)
		}
	})

	t.Run("get a segment on the train", func(t *testing.T) {
		rec, err := k.Get(f.ctx, nil, a2)
		if err != nil {
			t.Fatalf("Get 2: %v", err)
		}
		wantDeclaredKeys(t, k, rec)
		m := decoded(t, rec)
		wantValue(t, m, "2", "entry")
		wantValue(t, m, 1, "position")
		wantValue(t, m, true, "urgent")
		wantValue(t, m, true, "waiting_for_ahead")
		wantValue(t, m, true, "landing_unknown")
		wantValue(t, m, "check/2", "check_key")
		wantValue(t, m, true, "retry_due")
		wantValue(t, m, nil, "waiver")
		wantValue(t, m, timeText(at(8)), "build_duration", "started_at")
		wantValue(t, m, "1m0s", "build_duration", "duration")
		wantValue(t, m, timeText(at(10)), "check_duration", "started_at")
		wantValue(t, m, timeText(at(12)), "check_duration", "ended_at")
		wantValue(t, m, "2m0s", "check_duration", "duration")
		wantValue(t, m, "race", "check_runs", 0, "name")
		wantValue(t, m, nil, "check_runs", 0, "ended_at")
		wantValue(t, m, nil, "polled_at")
		wantValue(t, m, 0, "changed_files_total")

		rec, err = k.Get(f.ctx, nil, a3)
		if err != nil {
			t.Fatalf("Get 3: %v", err)
		}
		m = decoded(t, rec)
		wantValue(t, m, string(train.VoidAlighted), "void_reason")
		wantValue(t, m, nil, "build_duration")
		wantValue(t, m, nil, "check_duration")
	})

	t.Run("get passes the transaction", func(t *testing.T) {
		var seen []*gorm.DB
		tk := querykinds.SegmentKind(f.store, durationsFake(&seen))
		var callerTx *gorm.DB
		err := f.store.ReadOnly(f.ctx, func(tx *gorm.DB) error {
			callerTx = tx
			_, err := tk.Get(f.ctx, tx, a1)
			return err
		})
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if len(seen) != 2 || seen[0] != callerTx || seen[1] != callerTx {
			t.Errorf("the reader got transactions %v, want the caller's %p twice", seen, callerTx)
		}
		seen = nil
		if _, err := tk.Get(f.ctx, nil, a1); err != nil {
			t.Fatalf("Get without a transaction: %v", err)
		}
		if len(seen) != 2 || seen[0] == nil || seen[0] != seen[1] {
			t.Errorf("without a caller's tx the reader got %v, want one opened transaction", seen)
		}
	})

	t.Run("not found", func(t *testing.T) {
		unknown := ids.ProjectID("00000000-0000-4000-8000-0000000000ff")
		for _, id := range []string{
			recID(projectA, "4"), recID(projectA, "0"), recID(projectA, "-1"), recID(projectA, "01"), recID(projectA, "x"),
			recID(projectA, "1/2"), string(projectA), string(projectA) + "/", "1", "", recID(unknown, "1"), recID(projectC, "1"),
		} {
			if _, err := k.Get(f.ctx, nil, id); !errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("Get(%q): want ErrNotFound, got %v", id, err)
			}
		}
		if _, err := k.Get(f.other, nil, a1); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get of another tenant's segment: want ErrNotFound, got %v", err)
		}
	})

	t.Run("failures are not not-found", func(t *testing.T) {
		fail := errors.New("injected")
		notFound := func(err error) bool { return errors.Is(err, querykind.ErrNotFound) }
		broken := querykinds.SegmentKind(segmentFailingReads{ReadRepository: f.store, err: fail}, durationsFake(nil))
		if _, err := broken.Get(f.ctx, nil, a1); !errors.Is(err, fail) || notFound(err) {
			t.Errorf("Get with a failing store = %v, want the store's error and not ErrNotFound", err)
		}
		if _, err := list(f.ctx, broken, "", "", 3); !errors.Is(err, fail) {
			t.Errorf("List with a failing store = %v, want the store's error", err)
		}
		for _, method := range []string{"BuildDurations", "CheckDurations"} {
			fake := durationsFake(nil)
			switch method {
			case "BuildDurations":
				fake.BuildDurationsFunc = func(context.Context, *gorm.DB, train.Filter) ([]train.BuildDuration, error) { return nil, fail }
			default:
				fake.CheckDurationsFunc = func(context.Context, *gorm.DB, train.Filter) ([]train.CheckDuration, error) { return nil, fail }
			}
			if _, err := querykinds.SegmentKind(f.store, fake).Get(f.ctx, nil, a1); !errors.Is(err, fail) || notFound(err) {
				t.Errorf("Get with a failing %s = %v, want the reader's error and not ErrNotFound", method, err)
			}
		}
	})

	t.Run("a waiver whose report is gone has no evidence", func(t *testing.T) {
		lone := ids.ProjectID("00000000-0000-4000-8000-0000000000d4")
		s := seed{project: lone, params: train.DefaultParams(), entries: []store.EntryRecord{seedEntry(lone, 1, "main", train.EntryLanded)}}
		s.segments = []store.SegmentRecord{{
			Project: lone, Number: 1, Entry: 1, Target: "main", Base: commit('1'), Tip: commit('2'), Branch: "train/main/1", State: train.SegmentLanded, BuildStartedAt: at(0),
			WaiverReason: "accepted", WaiverBy: "00000000-0000-4000-b000-000000000002", WaiverReport: 9,
		}}
		f.put(t, f.ctx, s)
		rec, err := k.Get(f.ctx, nil, recID(lone, "1"))
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		m := decoded(t, rec)
		wantValue(t, m, "accepted", "waiver", "reason")
		wantValue(t, m, 9, "waiver", "report")
		wantValue(t, m, nil, "waiver", "evidence")
	})

	t.Run("lists are cut with totals", func(t *testing.T) {
		big := ids.ProjectID("00000000-0000-4000-8000-0000000000d5")
		ev := train.Evidence{Base: commit('1'), BasicCheckOutput: strings.Repeat("é", 50000)}
		sg := store.SegmentRecord{
			Project: big, Number: 1, Entry: 1, Target: "main", Base: commit('1'), Tip: commit('2'), State: train.SegmentLanded, BuildStartedAt: at(0), Branch: strings.Repeat("b", 20000),
			WaiverReason: strings.Repeat("r", 20000), WaiverBy: "00000000-0000-4000-b000-000000000002", WaiverReport: 1,
		}
		for i := range 300 {
			name := fmt.Sprintf("internal/some/long/path/file%04d.go", i)
			ev.ConflictFiles = append(ev.ConflictFiles, name)
			ev.ChangedFiles = append(ev.ChangedFiles, name)
			ev.FailedChecks = append(ev.FailedChecks, train.FailedCheck{Name: name, Test: name, Link: "https://example.test/" + name, Files: ev.ChangedFiles[:min(5, len(ev.ChangedFiles))]})
			sg.Checks = append(sg.Checks, train.CheckRun{Name: name, Link: "https://example.test/" + name, StartedAt: at(1), EndedAt: at(2)})
			sg.FailedChecks = append(sg.FailedChecks, name)
		}
		for i := range 2000 {
			sg.ChangedFiles = append(sg.ChangedFiles, fmt.Sprintf("internal/some/long/path/changed%04d.go", i))
		}
		s := seed{project: big, params: train.DefaultParams(), entries: []store.EntryRecord{seedEntry(big, 1, "main", train.EntryLanded)}, segments: []store.SegmentRecord{sg}}
		s.reports = []store.ReportRecord{{Project: big, Number: 1, Entry: 1, Segment: 1, Kind: train.ReportNeedsJudgement, Reason: train.ReasonCheckFailedUnrelated, Evidence: ev, IssuedAt: at(1)}}
		f.put(t, f.ctx, s)
		rec, err := k.Get(f.ctx, nil, recID(big, "1"))
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		m := decoded(t, rec)
		wantValue(t, m, 300, "check_runs_total")
		wantValue(t, m, 2000, "changed_files_total")
		wantValue(t, m, 300, "failed_checks_total")
		wantValue(t, m, 300, "waiver", "evidence", "failed_checks_total")
		for _, key := range []string{"check_runs", "changed_files", "failed_checks"} {
			if n := len(m[key].([]any)); n == 0 || n >= 300 {
				t.Errorf("%d of %s kept, want some but not all", n, key)
			}
		}
		if b, _ := json.Marshal(rec); len(b) > 32<<10 {
			t.Errorf("the record takes %d bytes, want at most 32 KiB", len(b))
		}
	})
}

// segmentFailingReads is a ReadRepository whose reads of segments fail with
// err.
type segmentFailingReads struct {
	store.ReadRepository
	err error
}

func (r segmentFailingReads) Segments(context.Context, *gorm.DB, store.SegmentFilter) ([]store.SegmentRecord, error) {
	return nil, r.err
}

func (r segmentFailingReads) SegmentPage(context.Context, *gorm.DB, store.SegmentFilter, *store.Position, int) ([]store.SegmentRecord, int, error) {
	return nil, 0, r.err
}
