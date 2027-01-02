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
)

// recID is the id of a record of project p.
func recID(p ids.ProjectID, rest string) string { return string(p) + "/" + rest }

func TestEntryKind(t *testing.T) {
	f := newFixture(t)
	k := querykinds.EntryKind(f.store)
	if err := querykind.Validate(k.Descriptor()); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	a1, a2, a3, a4, a5 := recID(projectA, "1"), recID(projectA, "2"), recID(projectA, "3"), recID(projectA, "4"), recID(projectA, "5")
	b1, b2 := recID(projectB, "1"), recID(projectB, "2")
	all := []string{a1, a2, a3, a4, a5, b1, b2}

	t.Run("list and paging", func(t *testing.T) {
		page, err := list(f.ctx, k, "", "", 10)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if page.Total != 7 || page.Next != "" || !slices.Equal(itemsOf(page), all) {
			t.Fatalf("List = %v (total %d, next %q), want %v", itemsOf(page), page.Total, page.Next, all)
		}
		want := querykind.Summary{ID: a1, Title: string(itemID(1)), Status: "landed", Time: at(1)}
		if page.Items[0] != want {
			t.Errorf("summary of entry 1 = %+v, want %+v", page.Items[0], want)
		}

		var walked []string
		cursor := ""
		for range 10 {
			p, pageErr := list(f.ctx, k, "", cursor, 3)
			if pageErr != nil {
				t.Fatalf("List page at %q: %v", cursor, pageErr)
			}
			if p.Total != 7 {
				t.Errorf("page total = %d, want 7", p.Total)
			}
			walked = append(walked, itemsOf(p)...)
			if cursor = p.Next; cursor == "" {
				break
			}
		}
		if !slices.Equal(walked, all) {
			t.Errorf("pages of 3 walk %v, want %v", walked, all)
		}
		exact, err := list(f.ctx, k, `{"project": "`+string(projectA)+`"}`, "", 5)
		if err != nil || exact.Next != "" || len(exact.Items) != 5 {
			t.Errorf("a page that ends the list = %d items, next %q, %v; want 5 items and no cursor", len(exact.Items), exact.Next, err)
		}
	})

	t.Run("filters", func(t *testing.T) {
		pa, pb := string(projectA), string(projectB)
		cases := []struct {
			filter string
			want   []string
		}{
			{`{"project": "` + pb + `"}`, []string{b1, b2}},
			{`{"project": ["` + pa + `", "` + pb + `"], "target": "release"}`, []string{a3, b2}},
			{`{"target": ["main", "release"]}`, all},
			{`{"unit": "` + string(itemID(2)) + `"}`, []string{a2, b2}},
			{`{"state": ["landed", "alighted"]}`, []string{a1, a4}},
			{`{"state": "queued"}`, []string{b2}},
			{`{"unfinished": true}`, []string{a2, a3, a5, b1, b2}},
			{`{"unfinished": false}`, all},
			{`{"ended_after": "` + at(100).Format("2006-01-02T15:04:05Z07:00") + `"}`, []string{a4}},
			{`{"project": []}`, nil},
			{`{"state": [], "unit": "` + string(itemID(1)) + `"}`, nil},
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
		for _, bad := range []string{
			`{"nope": 1}`, `{"project": "x"}`, `{"unit": "x"}`, `{"state": "flying"}`, `{"unfinished": "yes"}`,
			`{"ended_after": "yesterday"}`, `{"target": 5}`,
		} {
			if _, err := list(f.ctx, k, bad, "", 10); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("List %s: want ErrInvalidFilter, got %v", bad, err)
			}
		}
		foreign := querykinds.EncodeCursor("train.report", store.Position{Project: projectA, Number: 1})
		for _, cursor := range []string{"junk", foreign} {
			if _, err := list(f.ctx, k, "", cursor, 10); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("List with cursor %q: want ErrInvalidFilter, got %v", cursor, err)
			}
		}
	})

	t.Run("tenants", func(t *testing.T) {
		page, err := list(f.other, k, "", "", 10)
		want := []string{recID(projectC, "1"), recID(projectC, "2")}
		if err != nil || !slices.Equal(itemsOf(page), want) || page.Total != 2 {
			t.Fatalf("List in tenant-b = %v (total %d), %v, want %v", itemsOf(page), page.Total, err, want)
		}
		if _, err := list(t.Context(), k, "", "", 10); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("List without a tenant: want ErrNoTenantInContext, got %v", err)
		}
	})

	t.Run("get", func(t *testing.T) {
		rec, err := k.Get(f.ctx, nil, a5)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		wantDeclaredKeys(t, k, rec)
		m := decoded(t, rec)
		wantValue(t, m, string(projectA), "project")
		wantValue(t, m, "5", "id")
		wantValue(t, m, itemID(5), "unit")
		wantValue(t, m, approvalID(5), "approval")
		wantValue(t, m, "main", "target")
		wantValue(t, m, true, "urgent")
		wantValue(t, m, "high", "priority")
		wantValue(t, m, commit('0'), "range", "from")
		wantValue(t, m, commit('9'), "range", "to")
		wantValue(t, m, "builds/5", "location")
		wantValue(t, m, "building", "state")
		wantValue(t, m, timeText(at(5)), "state_since")
		wantValue(t, m, true, "held")
		wantValue(t, m, timeText(at(40)), "held_at")
		wantValue(t, m, true, "hold_yield_pending")
		wantValue(t, m, timeText(at(41)), "blocking_since")
		wantValue(t, m, nil, "fix")
		wantValue(t, m, nil, "report")
		wantValue(t, m, commit('d'), "land_as_landed_base")
		wantValue(t, m, 1, "local_failures")
		wantValue(t, m, false, "gone_reported")
		wantValue(t, m, timeText(at(0)), "submitted_at")
		wantValue(t, m, nil, "ended_at")
		wantValue(t, m, 0, "landed_tip_update")
		wantValue(t, m, true, "restore_pending")
		wantValue(t, m, 4, "build", "segment")
		wantValue(t, m, commit('e'), "build", "base")
		wantValue(t, m, "basic-check", "build", "step")
		wantValue(t, m, "build/5/basic-check", "build", "step_key")
		wantValue(t, m, commit('f'), "build", "tip")
		wantValue(t, m, "train/main/4", "build", "branch")
		wantValue(t, m, true, "build", "compare_fetched_tip")
		wantValue(t, m, true, "build", "redo")
		wantValue(t, m, "go.mod", "build", "changed_files", 0)
		wantValue(t, m, 2, "build", "changed_files_total")
		wantValue(t, m, "FAIL: TestBuild\n", "build", "basic_check_output")
		wantValue(t, m, "contains/5", "build", "contains_key")
		wantValue(t, m, "credentials/5", "build", "credentials_key")
		wantValue(t, m, true, "build", "urgent")
		wantValue(t, m, true, "build", "on_base")
		wantValue(t, m, "digest-1", "build", "base_check_digest")
		wantValue(t, m, 0, "dependencies_total")
		wantValue(t, m, 0, "segments_total")
		wantValue(t, m, 0, "reports_total")
		if m["dependencies"] == nil || m["segments"] == nil || m["reports"] == nil {
			t.Errorf("empty lists must encode as arrays: %v %v %v", m["dependencies"], m["segments"], m["reports"])
		}

		rec, err = k.Get(f.ctx, nil, a2)
		if err != nil {
			t.Fatalf("Get 2: %v", err)
		}
		wantDeclaredKeys(t, k, rec)
		m = decoded(t, rec)
		wantValue(t, m, nil, "build")
		wantValue(t, m, 2, "dependencies_total")
		wantValue(t, m, itemID(91), "dependencies", 0, "unit")
		wantValue(t, m, "landed", "dependencies", 0, "until")
		wantValue(t, m, itemID(92), "dependencies", 1, "unit")
		wantValue(t, m, "boarded", "dependencies", 1, "until")
		wantValue(t, m, commit('a'), "fix", "base")
		wantValue(t, m, commit('b'), "fix", "tip")
		wantValue(t, m, commit('c'), "fix", "fixes", 0)
		wantValue(t, m, 1, "fix", "fixes_total")
		wantValue(t, m, 1, "segments_total")
		wantValue(t, m, "2", "segments", 0, "id")
		wantValue(t, m, "checking", "segments", 0, "state")
		wantValue(t, m, 1, "reports_total")
		wantValue(t, m, 3, "reports", 0, "number")
		wantValue(t, m, "needs-author", "reports", 0, "kind")
		wantValue(t, m, "fix", "reports", 0, "answer_kind")

		rec, err = k.Get(f.ctx, nil, a1)
		if err != nil {
			t.Fatalf("Get 1: %v", err)
		}
		m = decoded(t, rec)
		wantValue(t, m, timeText(at(60)), "ended_at")
		wantValue(t, m, 6, "landed_tip_update")
		wantValue(t, m, true, "gone_reported")
		wantValue(t, m, "landed", "segments", 0, "state")
		wantValue(t, m, "waive", "reports", 0, "answer_kind")

		rec, err = k.Get(f.ctx, nil, a3)
		if err != nil {
			t.Fatalf("Get 3: %v", err)
		}
		m = decoded(t, rec)
		wantValue(t, m, 2, "report")
		wantValue(t, m, 2, "reports", 0, "number")
		wantValue(t, m, nil, "reports", 0, "answer_kind")
		wantValue(t, m, 0, "segments_total")
		wantValue(t, m, "release", "target")

		rec, err = k.Get(f.ctx, nil, a4)
		if err != nil {
			t.Fatalf("Get 4: %v", err)
		}
		wantValue(t, decoded(t, rec), "voided", "segments", 0, "state")
	})

	t.Run("not found", func(t *testing.T) {
		unknown := "00000000-0000-4000-8000-0000000000ff"
		for _, c := range []struct {
			ctx context.Context
			id  string
		}{
			{f.ctx, recID(projectA, "99")},
			{f.ctx, recID(projectA, "0")},
			{f.ctx, recID(projectA, "-1")},
			{f.ctx, recID(projectA, "01")},
			{f.ctx, recID(projectA, "x")},
			{f.ctx, recID(projectA, "1/2")},
			{f.ctx, string(projectA)},
			{f.ctx, string(projectA) + "/"},
			{f.ctx, "1"},
			{f.ctx, ""},
			{f.ctx, recID(ids.ProjectID(unknown), "1")},
			{f.ctx, recID(projectC, "1")},
			{f.other, a1},
		} {
			if _, err := k.Get(c.ctx, nil, c.id); !errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("Get(%q): want ErrNotFound, got %v", c.id, err)
			}
		}
	})

	t.Run("failures are not not-found", func(t *testing.T) {
		fail := errors.New("injected")
		broken := querykinds.EntryKind(failingReads{ReadRepository: f.store, err: fail})
		if _, err := broken.Get(f.ctx, nil, a1); !errors.Is(err, fail) || errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get with a failing store = %v, want the store's error and not ErrNotFound", err)
		}
		if _, err := list(f.ctx, broken, "", "", 3); !errors.Is(err, fail) {
			t.Errorf("List with a failing store = %v, want the store's error", err)
		}
	})

	t.Run("records are cut with totals", func(t *testing.T) {
		big := ids.ProjectID("00000000-0000-4000-8000-0000000000d2")
		s := seed{project: big, params: train.DefaultParams()}
		e := seedEntry(big, 1, "main", train.EntryBuilding)
		for i := range 400 {
			e.Dependencies = append(e.Dependencies, train.Dependency{Unit: itemID(1000 + i), Until: train.StepLanded})
		}
		e.Build = &store.Build{Segment: 1, Base: commit('e'), Step: train.ActionBasicCheck, BasicCheckOutput: strings.Repeat("é", 50000)}
		for i := range 2000 {
			e.Build.ChangedFiles = append(e.Build.ChangedFiles, fmt.Sprintf("internal/some/long/path/file%04d.go", i))
		}
		s.entries = []store.EntryRecord{e}
		for n := int64(1); n <= 300; n++ {
			s.segments = append(s.segments, store.SegmentRecord{
				Project: big, Number: n, Entry: 1, Target: "main", Base: commit('1'), Tip: commit('2'), Branch: "b", State: train.SegmentVoided,
				VoidReason: train.VoidAlighted, BuildStartedAt: at(0),
			})
			s.reports = append(s.reports, store.ReportRecord{
				Project: big, Number: train.ReportNumber(n), Entry: 1, Kind: train.ReportNeedsAuthor, Reason: train.ReasonReplayConflict, IssuedAt: at(1),
				AnswerKind: train.AnswerRetry, AnsweredAt: at(2),
			})
		}
		f.put(t, f.ctx, s)
		rec, err := k.Get(f.ctx, nil, recID(big, "1"))
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		m := decoded(t, rec)
		wantValue(t, m, 400, "dependencies_total")
		wantValue(t, m, 300, "segments_total")
		wantValue(t, m, 300, "reports_total")
		wantValue(t, m, 2000, "build", "changed_files_total")
		for _, key := range []string{"dependencies", "segments", "reports"} {
			if n := len(m[key].([]any)); n == 0 || n >= 300 {
				t.Errorf("%d %s kept, want some but not all", n, key)
			}
		}
		out := m["build"].(map[string]any)["basic_check_output"].(string)
		if len(out) == 0 || len(out) > 4<<10 || !json.Valid([]byte(fmt.Sprintf("%q", out))) {
			t.Errorf("basic check output has %d bytes, want a valid text of at most 4 KiB", len(out))
		}
		if b, _ := json.Marshal(rec); len(b) > 32<<10 {
			t.Errorf("the record takes %d bytes, want at most 32 KiB", len(b))
		}
	})
}

// failingReads is a ReadRepository whose reads of entries and reports fail
// with err.
type failingReads struct {
	store.ReadRepository
	err error
}

func (r failingReads) Entries(context.Context, *gorm.DB, store.EntryFilter) ([]store.EntryRecord, error) {
	return nil, r.err
}

func (r failingReads) EntryPage(context.Context, *gorm.DB, store.EntryFilter, *store.Position, int) ([]store.EntryRecord, int, error) {
	return nil, 0, r.err
}

func (r failingReads) Reports(context.Context, *gorm.DB, store.ReportFilter) ([]store.ReportRecord, error) {
	return nil, r.err
}

func (r failingReads) ReportPage(context.Context, *gorm.DB, store.ReportFilter, *store.Position, int) ([]store.ReportRecord, int, error) {
	return nil, 0, r.err
}
