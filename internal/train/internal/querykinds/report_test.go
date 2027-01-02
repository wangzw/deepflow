package querykinds_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/querykinds"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

func TestReportKind(t *testing.T) {
	f := newFixture(t)
	k := querykinds.ReportKind(f.store)
	if err := querykind.Validate(k.Descriptor()); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	a1, a2, a3, b1 := recID(projectA, "1"), recID(projectA, "2"), recID(projectA, "3"), recID(projectB, "1")
	all := []string{a1, a2, a3, b1}

	t.Run("list and paging", func(t *testing.T) {
		page, err := list(f.ctx, k, "", "", 10)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if page.Total != 4 || page.Next != "" || !slices.Equal(itemsOf(page), all) {
			t.Fatalf("List = %v (total %d, next %q), want %v", itemsOf(page), page.Total, page.Next, all)
		}
		want := []querykind.Summary{
			{ID: a1, Title: "check-failed-unrelated", Status: "waive", Time: at(3)},
			{ID: a2, Title: "replay-conflict", Status: "unanswered", Time: at(30)},
			{ID: a3, Title: "basic-check-failed", Status: "fix", Time: at(8)},
		}
		if !slices.Equal(page.Items[:3], want) {
			t.Errorf("summaries = %+v, want %+v", page.Items[:3], want)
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
			{`{"unanswered": true}`, []string{a2, b1}},
			{`{"unanswered": false}`, all},
			{`{"unanswered": true, "project": "` + string(projectA) + `"}`, []string{a2}},
			{`{"project": []}`, nil},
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
		for _, bad := range []string{`{"nope": 1}`, `{"project": "x"}`, `{"unanswered": 1}`} {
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
			t.Fatalf("List in tenant-b = %v, %v, want only report 1 of the project", itemsOf(page), err)
		}
		if _, err := list(t.Context(), k, "", "", 10); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("List without a tenant: want ErrNoTenantInContext, got %v", err)
		}
	})

	t.Run("get", func(t *testing.T) {
		rec, err := k.Get(f.ctx, nil, a1)
		if err != nil {
			t.Fatalf("Get 1: %v", err)
		}
		wantDeclaredKeys(t, k, rec)
		m := decoded(t, rec)
		wantValue(t, m, string(projectA), "project")
		wantValue(t, m, 1, "number")
		wantValue(t, m, "1", "entry")
		wantValue(t, m, "1", "segment")
		wantValue(t, m, "needs-judgement", "kind")
		wantValue(t, m, "check-failed-unrelated", "reason")
		wantValue(t, m, commit('1'), "evidence", "base")
		wantValue(t, m, "net/dial.go", "evidence", "changed_files", 0)
		wantValue(t, m, 1, "evidence", "changed_files_total")
		wantValue(t, m, "the failing test touches no changed file", "evidence", "basis")
		wantValue(t, m, "unit", "evidence", "failed_checks", 0, "name")
		wantValue(t, m, "TestDial", "evidence", "failed_checks", 0, "test")
		wantValue(t, m, "https://example.test/checks/1/unit", "evidence", "failed_checks", 0, "link")
		wantValue(t, m, string(train.FailureTestOrCode), "evidence", "failed_checks", 0, "class")
		wantValue(t, m, true, "evidence", "failed_checks", 0, "retryable")
		wantValue(t, m, "net/dial_test.go", "evidence", "failed_checks", 0, "files", 0)
		wantValue(t, m, true, "evidence", "failed_checks", 0, "files_known")
		wantValue(t, m, true, "evidence", "unlanded_in_base")
		wantValue(t, m, true, "evidence", "not_restored")
		wantValue(t, m, true, "can_retry")
		wantValue(t, m, true, "can_waive")
		wantValue(t, m, timeText(at(3)), "issued_at")
		wantValue(t, m, "2m0s", "stopped")
		wantValue(t, m, nil, "stopped_since")
		wantValue(t, m, "waive", "answer_kind")
		wantValue(t, m, "flaky network test", "answer", "waiver", "reason")
		wantValue(t, m, "00000000-0000-4000-b000-000000000001", "answer", "waiver", "by")
		wantValue(t, m, 1, "answer", "waiver", "report")
		wantValue(t, m, commit('1'), "answer", "waiver", "evidence", "base")
		wantValue(t, m, nil, "answer", "fix")
		wantValue(t, m, timeText(at(4)), "answered_at")

		rec, err = k.Get(f.ctx, nil, a2)
		if err != nil {
			t.Fatalf("Get 2: %v", err)
		}
		wantDeclaredKeys(t, k, rec)
		m = decoded(t, rec)
		wantValue(t, m, "3", "entry")
		wantValue(t, m, nil, "segment")
		wantValue(t, m, "needs-author", "kind")
		wantValue(t, m, commit('4'), "evidence", "conflict_commit")
		wantValue(t, m, "go.sum", "evidence", "conflict_files", 0)
		wantValue(t, m, false, "can_retry")
		wantValue(t, m, timeText(at(31)), "stopped_since")
		wantValue(t, m, nil, "answer_kind")
		wantValue(t, m, nil, "answer")
		wantValue(t, m, nil, "answered_at")

		rec, err = k.Get(f.ctx, nil, a3)
		if err != nil {
			t.Fatalf("Get 3: %v", err)
		}
		m = decoded(t, rec)
		wantValue(t, m, "vet: unreachable code\n", "evidence", "basic_check_output")
		wantValue(t, m, "fix", "answer_kind")
		wantValue(t, m, commit('a'), "answer", "fix", "base")
		wantValue(t, m, commit('b'), "answer", "fix", "tip")
		wantValue(t, m, commit('c'), "answer", "fix", "fixes", 0)
		wantValue(t, m, nil, "answer", "waiver")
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
			t.Errorf("Get of another tenant's report: want ErrNotFound, got %v", err)
		}
	})

	t.Run("failures are not not-found", func(t *testing.T) {
		fail := errors.New("injected")
		broken := querykinds.ReportKind(failingReads{ReadRepository: f.store, err: fail})
		if _, err := broken.Get(f.ctx, nil, a1); !errors.Is(err, fail) || errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get with a failing store = %v, want the store's error and not ErrNotFound", err)
		}
		if _, err := list(f.ctx, broken, "", "", 3); !errors.Is(err, fail) {
			t.Errorf("List with a failing store = %v, want the store's error", err)
		}
	})

	t.Run("evidence is cut with totals", func(t *testing.T) {
		big := ids.ProjectID("00000000-0000-4000-8000-0000000000d3")
		ev := train.Evidence{Base: commit('1'), BasicCheckOutput: strings.Repeat("é", 50000)}
		for i := range 200 {
			name := fmt.Sprintf("internal/some/long/path/file%04d.go", i)
			ev.ConflictFiles = append(ev.ConflictFiles, name)
			ev.ChangedFiles = append(ev.ChangedFiles, name)
			ev.FailedChecks = append(ev.FailedChecks, train.FailedCheck{Name: name, Test: name, Link: "https://example.test/" + name, Files: ev.ChangedFiles[:min(5, len(ev.ChangedFiles))]})
		}
		waiver := train.Waiver{Reason: strings.Repeat("r", 20000), By: "00000000-0000-4000-b000-000000000001", Report: 1, Evidence: ev}
		s := seed{project: big, params: train.DefaultParams(), entries: []store.EntryRecord{seedEntry(big, 1, "main", train.EntryLanded)}}
		s.reports = []store.ReportRecord{{
			Project: big, Number: 1, Entry: 1, Kind: train.ReportNeedsJudgement, Reason: train.ReasonCheckFailedUnrelated, Evidence: ev, IssuedAt: at(1),
			AnswerKind: train.AnswerWaive, Answer: store.ReportAnswer{Waiver: &waiver}, AnsweredAt: at(2),
		}}
		f.put(t, f.ctx, s)
		rec, err := k.Get(f.ctx, nil, recID(big, "1"))
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		m := decoded(t, rec)
		wantValue(t, m, 200, "evidence", "conflict_files_total")
		wantValue(t, m, 200, "evidence", "changed_files_total")
		wantValue(t, m, 200, "evidence", "failed_checks_total")
		wantValue(t, m, 200, "answer", "waiver", "evidence", "failed_checks_total")
		if n := len(m["evidence"].(map[string]any)["failed_checks"].([]any)); n == 0 || n >= 200 {
			t.Errorf("%d failed checks kept, want some but not all", n)
		}
		if out := m["evidence"].(map[string]any)["basic_check_output"].(string); len(out) == 0 || len(out) > 4<<10 {
			t.Errorf("basic check output has %d bytes, want 1 to 4096", len(out))
		}
		if b, _ := json.Marshal(rec); len(b) > 32<<10 {
			t.Errorf("the record takes %d bytes, want at most 32 KiB", len(b))
		}
	})
}
