package querykinds_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/querykinds"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// timeText is the text the kinds give for an instant.
func timeText(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// list calls k.List with the JSON filter text.
func list(ctx context.Context, k querykind.Kind, filter, cursor string, limit int) (querykind.Page, error) {
	var f map[string]any
	if filter != "" {
		if err := json.Unmarshal([]byte(filter), &f); err != nil {
			return querykind.Page{}, err
		}
	}
	return k.List(ctx, nil, querykind.ListRequest{Filter: f, Cursor: cursor, Limit: limit})
}

// decoded returns rec as the generic JSON value a caller of intake sees.
func decoded(t *testing.T, rec querykind.Record) map[string]any {
	t.Helper()
	b, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("encoding the record: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("decoding the record: %v", err)
	}
	return m
}

// wantDeclaredKeys fails the test when the keys of rec are not exactly the
// field names that k declares.
func wantDeclaredKeys(t *testing.T, k querykind.Kind, rec querykind.Record) {
	t.Helper()
	var declared, got []string
	for _, fd := range k.Descriptor().Fields {
		declared = append(declared, fd.Name)
	}
	for key := range rec {
		got = append(got, key)
	}
	slices.Sort(declared)
	slices.Sort(got)
	if !slices.Equal(got, declared) {
		t.Errorf("%s record has keys %v, want exactly %v", k.Descriptor().Name, got, declared)
	}
}

// wantValue fails the test when the JSON value at path in m differs from
// want; a path step is an object key or an array index.
func wantValue(t *testing.T, m any, want any, path ...any) {
	t.Helper()
	cur := m
	for _, step := range path {
		switch s := step.(type) {
		case string:
			obj, ok := cur.(map[string]any)
			if !ok {
				t.Errorf("%v: %v is not an object", path, cur)
				return
			}
			cur = obj[s]
		case int:
			arr, ok := cur.([]any)
			if !ok || s >= len(arr) {
				t.Errorf("%v: no element %d", path, s)
				return
			}
			cur = arr[s]
		}
	}
	if fmt.Sprint(cur) != fmt.Sprint(want) {
		t.Errorf("%v = %v, want %v", path, cur, want)
	}
}

func itemsOf(page querykind.Page) []string {
	var out []string
	for _, it := range page.Items {
		out = append(out, it.ID)
	}
	return out
}

func TestProjectKind(t *testing.T) {
	f := newFixture(t)
	k := querykinds.ProjectKind(f.store)
	if err := querykind.Validate(k.Descriptor()); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	a, b, c := string(projectA), string(projectB), string(projectC)

	t.Run("list and paging", func(t *testing.T) {
		page, err := list(f.ctx, k, "", "", 10)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if page.Total != 2 || page.Next != "" || !slices.Equal(itemsOf(page), []string{a, b}) {
			t.Fatalf("List = %+v, want projects %s and %s", page, a, b)
		}
		wantA := querykind.Summary{ID: a, Title: a, Status: "paused", Time: at(50)}
		if page.Items[0] != wantA {
			t.Errorf("summary of A = %+v, want %+v", page.Items[0], wantA)
		}
		if got := page.Items[1]; got.Status != "active" || !got.Time.IsZero() {
			t.Errorf("summary of B = %+v, want an active project without a time", got)
		}

		first, err := list(f.ctx, k, "", "", 1)
		if err != nil {
			t.Fatalf("List page 1: %v", err)
		}
		if first.Total != 2 || first.Next == "" || !slices.Equal(itemsOf(first), []string{a}) {
			t.Fatalf("page 1 = %+v, want %s and a cursor", first, a)
		}
		second, err := list(f.ctx, k, "", first.Next, 1)
		if err != nil {
			t.Fatalf("List page 2: %v", err)
		}
		if second.Total != 2 || second.Next != "" || !slices.Equal(itemsOf(second), []string{b}) {
			t.Fatalf("page 2 = %+v, want %s and no cursor", second, b)
		}
	})

	t.Run("filters", func(t *testing.T) {
		cases := []struct {
			filter string
			want   []string
		}{
			{`{"project": "` + b + `"}`, []string{b}},
			{`{"project": ["` + a + `", "` + b + `", "` + c + `"]}`, []string{a, b}},
			{`{"project": []}`, nil},
			{`{"paused": true}`, []string{a}},
			{`{"paused": false}`, []string{b}},
			{`{"paused": true, "project": "` + b + `"}`, nil},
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
		for _, bad := range []string{`{"nope": 1}`, `{"project": "x"}`, `{"paused": "yes"}`} {
			if _, err := list(f.ctx, k, bad, "", 10); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("List %s: want ErrInvalidFilter, got %v", bad, err)
			}
		}
		foreign := querykinds.EncodeCursor("train.view", store.Position{Project: projectA})
		for _, cursor := range []string{"junk", foreign} {
			if _, err := list(f.ctx, k, "", cursor, 10); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("List with cursor %q: want ErrInvalidFilter, got %v", cursor, err)
			}
		}
	})

	t.Run("tenants", func(t *testing.T) {
		page, err := list(f.other, k, "", "", 10)
		if err != nil || !slices.Equal(itemsOf(page), []string{c}) {
			t.Fatalf("List in tenant-b = %v, %v, want only %s", itemsOf(page), err, c)
		}
		if _, err := list(t.Context(), k, "", "", 10); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("List without a tenant: want ErrNoTenantInContext, got %v", err)
		}
	})

	t.Run("get", func(t *testing.T) {
		rec, err := k.Get(f.ctx, nil, a)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		wantDeclaredKeys(t, k, rec)
		m := decoded(t, rec)
		wantValue(t, m, a, "project")
		wantValue(t, m, "make check", "params", "basic_check_command")
		wantValue(t, m, "NPM_TOKEN", "params", "build_credentials", 0)
		wantValue(t, m, 2, "params", "build_credentials_total")
		wantValue(t, m, 4, "params", "max_segments")
		wantValue(t, m, "30s", "params", "check_poll_interval")
		wantValue(t, m, "20m0s", "params", "step_timeout")
		wantValue(t, m, "40m0s", "params", "failure_deadline")
		wantValue(t, m, true, "paused")
		wantValue(t, m, timeText(at(50)), "paused_since")
		wantValue(t, m, "credentials-missing", "sandbox", "cause")
		wantValue(t, m, "cache", "sandbox", "directory")
		wantValue(t, m, "NPM_TOKEN", "sandbox", "credentials", 0)
		wantValue(t, m, 6, "counters", "next_entry_seq")
		wantValue(t, m, 4, "counters", "next_report_number")
		wantValue(t, m, 4, "counters", "next_segment_number")
		wantValue(t, m, 7, "counters", "next_event_seq")
		wantValue(t, m, 2, "targets_total")
		wantValue(t, m, "main", "targets", 0, "target")
		wantValue(t, m, commit('2'), "targets", 0, "tip")
		wantValue(t, m, true, "targets", 0, "broken")
		wantValue(t, m, commit('6'), "targets", 0, "failing_commit")
		wantValue(t, m, "read-tip/main/7", "targets", 0, "tip_read_key")
		wantValue(t, m, 7, "targets", 0, "tip_updates")
		wantValue(t, m, "unit", "targets", 0, "tip_failed_checks", 0)
		wantValue(t, m, itemID(1), "targets", 0, "landed_since_pass", 0)
		wantValue(t, m, commit('7'), "targets", 0, "rollback_walk", "from")
		wantValue(t, m, 2, "targets", 0, "rollback_walk", "gone_total")
		wantValue(t, m, true, "targets", 0, "rollback_walk", "gone", 1, "as_landed")
		wantValue(t, m, "resume/5", "targets", 0, "yield_preparation", "resume_key")
		wantValue(t, m, commit('8'), "targets", 0, "fetched_tip")
		wantValue(t, m, "release", "targets", 1, "target")
		wantValue(t, m, nil, "targets", 1, "rollback_walk")
		wantValue(t, m, nil, "targets", 1, "yield_preparation")

		rec, err = k.Get(f.ctx, nil, b)
		if err != nil {
			t.Fatalf("Get B: %v", err)
		}
		wantDeclaredKeys(t, k, rec)
		m = decoded(t, rec)
		wantValue(t, m, false, "paused")
		wantValue(t, m, nil, "paused_since")
		wantValue(t, m, nil, "sandbox")
		wantValue(t, m, "8", "params", "max_segments")
	})

	t.Run("not found", func(t *testing.T) {
		unknown := "00000000-0000-4000-8000-0000000000ff"
		for _, c := range []struct {
			ctx context.Context
			id  string
		}{
			{f.ctx, unknown},
			{f.ctx, "not-a-project"},
			{f.ctx, ""},
			{f.ctx, a + "/x"},
			{f.ctx, c},
			{f.other, a},
		} {
			if _, err := k.Get(c.ctx, nil, c.id); !errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("Get(%q): want ErrNotFound, got %v", c.id, err)
			}
		}
	})

	t.Run("targets are cut with their total", func(t *testing.T) {
		many := ids.ProjectID("00000000-0000-4000-8000-0000000000d1")
		s := seed{project: many, params: train.DefaultParams()}
		for i := range 200 {
			name := fmt.Sprintf("release/%04d", i)
			s.targets = append(s.targets, store.TargetRecord{Project: many, Target: name, Tip: commit('2'), TargetExists: true})
		}
		f.put(t, f.ctx, s)
		rec, err := k.Get(f.ctx, nil, string(many))
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		m := decoded(t, rec)
		wantValue(t, m, 200, "targets_total")
		got := m["targets"].([]any)
		if len(got) == 0 || len(got) >= 200 {
			t.Fatalf("%d targets kept, want some but not all", len(got))
		}
		if b, _ := json.Marshal(got); len(b) > 8<<10 {
			t.Errorf("kept targets take %d bytes, want at most 8 KiB", len(b))
		}
		wantValue(t, m, "release/0000", "targets", 0, "target")
	})
}

// TestProjectCommandCut checks that the basic check command of a project is
// cut like the other texts of a record.
func TestProjectCommandCut(t *testing.T) {
	f := newFixture(t)
	long := ids.ProjectID("00000000-0000-4000-8000-0000000000d2")
	params := train.DefaultParams()
	params.BasicCheckCommand = strings.Repeat("make check ", 1000)
	f.put(t, f.ctx, seed{project: long, params: params})
	rec, err := querykinds.ProjectKind(f.store).Get(f.ctx, nil, string(long))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, _ := decoded(t, rec)["params"].(map[string]any)["basic_check_command"].(string)
	if len(got) == 0 || len(got) > 4<<10 || !strings.HasPrefix(params.BasicCheckCommand, got) {
		t.Errorf("basic_check_command has %d bytes, want a non-empty prefix of at most 4 KiB", len(got))
	}
}
