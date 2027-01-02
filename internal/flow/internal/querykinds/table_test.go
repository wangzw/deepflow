package querykinds_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/internal/querykinds"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// putPolicy writes the policy of project in the tenant of ctx.
func putPolicy(t *testing.T, f *fixture, ctx context.Context, project, document, control string, at time.Time) {
	t.Helper()
	f.write(t, ctx, func(ctx context.Context, tx *gorm.DB) error {
		return f.store.PutPolicy(ctx, tx, store.Policy{
			Project: ids.ProjectID(project), Document: json.RawMessage(document),
			Control: ids.IdempotencyKey(control), UpdatedAt: at,
		})
	})
}

// addPause writes the next pause of project in the tenant of ctx, ended
// unless open.
func addPause(t *testing.T, f *fixture, ctx context.Context, project string, at time.Time, open bool) {
	t.Helper()
	f.write(t, ctx, func(ctx context.Context, tx *gorm.DB) error {
		p := ids.ProjectID(project)
		if _, err := f.store.StartPause(ctx, tx, p, at, "pause"); err != nil || open {
			return err
		}
		_, err := f.store.EndPause(ctx, tx, p, at.Add(30*time.Minute), "resume")
		return err
	})
}

// pages lists k page by page with limit and returns the identifiers in order
// and the number of pages, checking Total on every page.
func pages(t *testing.T, f *fixture, ctx context.Context, k querykind.Kind, filter map[string]any, limit, total int) ([]string, int) {
	t.Helper()
	var got []string
	req := querykind.ListRequest{Filter: filter, Limit: limit}
	for n := 1; ; n++ {
		page, err := f.list(t, ctx, k, req)
		if err != nil {
			t.Fatalf("page %d: %v", n, err)
		}
		if page.Total != total {
			t.Errorf("page %d: Total = %d, want %d", n, page.Total, total)
		}
		if len(page.Items) > limit {
			t.Errorf("page %d: %d items, limit %d", n, len(page.Items), limit)
		}
		got = append(got, summaryIDs(page)...)
		if page.Next == "" {
			return got, n
		}
		if n > total {
			t.Fatalf("more pages than rows: %v", got)
		}
		req.Cursor = page.Next
	}
}

// TestTableKind checks the table kind: its descriptor, pages in the order of
// the key with Total and Next, a filter, refused requests, Get with a child
// table, decoded JSON, and the scope of the tenant of ctx.
func TestTableKind(t *testing.T) {
	f := newFixture(t)
	docs := []string{`{"limits":{"sessions":3},"names":["a","b"],"on":true}`, "", `{"n":2}`, `{"n":3}`, `{"n":4}`}
	for i, doc := range docs {
		putPolicy(t, f, f.ctxA, fmt.Sprintf("p%d", i+1), doc, fmt.Sprintf("c-%d", i+1), t0.Add(time.Duration(i+1)*time.Minute))
	}
	putPolicy(t, f, f.ctxB, "p1", `{"tenant":"b"}`, "c-b", t0)
	putPolicy(t, f, f.ctxB, "p9", `{}`, "c-b", t0)
	for i := range 11 {
		addPause(t, f, f.ctxA, "p1", t0.Add(time.Duration(i)*time.Hour), false)
	}
	addPause(t, f, f.ctxA, "p2", t0, true)
	addPause(t, f, f.ctxB, "p1", t0, false)

	t.Run("descriptor", func(t *testing.T) {
		d := querykinds.PolicyTestKind.Descriptor()
		if err := querykind.Validate(d); err != nil {
			t.Fatal(err)
		}
		if d.Module != flow.ModuleName || d.OwnTransaction {
			t.Errorf("module %q, own transaction %v; want %q, false", d.Module, d.OwnTransaction, flow.ModuleName)
		}
		if len(d.Fields) == 0 || d.Fields[0] != (querykind.Field{Name: "id", Type: querykind.FieldID, Description: d.Fields[0].Description}) {
			t.Errorf("fields %v do not start with the identifier", d.Fields)
		}
		if want := []string{"flow_policies", "flow_project_pauses"}; !slices.Equal(d.Tables, want) {
			t.Errorf("tables %v, want %v", d.Tables, want)
		}
	})

	t.Run("pages", func(t *testing.T) {
		got, n := pages(t, f, f.ctxA, querykinds.PolicyTestKind, nil, 2, 5)
		if want := []string{"p1", "p2", "p3", "p4", "p5"}; !slices.Equal(got, want) || n != 3 {
			t.Errorf("%d pages of %v, want 3 of %v", n, got, want)
		}
		page, err := f.list(t, f.ctxA, querykinds.PolicyTestKind, querykind.ListRequest{Limit: 1})
		if err != nil {
			t.Fatal(err)
		}
		want := querykind.Summary{ID: "p1", Title: "policy of p1", Status: "c-1", Time: t0.Add(time.Minute)}
		if len(page.Items) != 1 || page.Items[0] != want {
			t.Errorf("first summary %+v, want %+v", page.Items, want)
		}
	})

	t.Run("integer key", func(t *testing.T) {
		got, n := pages(t, f, f.ctxA, querykinds.PauseTestKind, nil, 4, 12)
		var want []string
		for i := 1; i <= 11; i++ {
			want = append(want, fmt.Sprintf("p1:%d", i))
		}
		want = append(want, "p2:1")
		if !slices.Equal(got, want) || n != 3 {
			t.Errorf("%d pages of %v, want 3 of %v", n, got, want)
		}
	})

	t.Run("filter", func(t *testing.T) {
		for _, c := range []struct {
			value any
			want  []string
		}{
			{[]any{"p4", "p2"}, []string{"p2", "p4"}},
			{"p3", []string{"p3"}},
			{[]any{}, []string{}},
			{"p9", []string{}},
		} {
			got, _ := pages(t, f, f.ctxA, querykinds.PolicyTestKind, map[string]any{"project": c.value}, 10, len(c.want))
			if !slices.Equal(got, c.want) {
				t.Errorf("project %v: got %v, want %v", c.value, got, c.want)
			}
		}
	})

	t.Run("refused", func(t *testing.T) {
		pausePage, err := f.list(t, f.ctxA, querykinds.PauseTestKind, querykind.ListRequest{Limit: 1})
		if err != nil || pausePage.Next == "" {
			t.Fatalf("pause page: %+v, %v", pausePage, err)
		}
		policyPage, err := f.list(t, f.ctxA, querykinds.PolicyTestKind, querykind.ListRequest{Limit: 1})
		if err != nil || policyPage.Next == "" {
			t.Fatalf("policy page: %+v, %v", policyPage, err)
		}
		altered := []byte(policyPage.Next)
		altered[len(altered)-1] ^= 1
		for name, c := range map[string]struct {
			kind querykind.Kind
			req  querykind.ListRequest
		}{
			"unknown key":      {querykinds.PolicyTestKind, querykind.ListRequest{Filter: map[string]any{"owner": "x"}, Limit: 1}},
			"value type":       {querykinds.PolicyTestKind, querykind.ListRequest{Filter: map[string]any{"project": 1.0}, Limit: 1}},
			"limit":            {querykinds.PolicyTestKind, querykind.ListRequest{}},
			"other kind":       {querykinds.PolicyTestKind, querykind.ListRequest{Cursor: pausePage.Next, Limit: 1}},
			"altered":          {querykinds.PolicyTestKind, querykind.ListRequest{Cursor: string(altered), Limit: 1}},
			"key parts":        {querykinds.PauseTestKind, querykind.ListRequest{Cursor: policyPage.Next, Limit: 1}},
			"integer":          {querykinds.PauseTestKind, querykind.ListRequest{Cursor: querykinds.EncodeCursor("flow.pause_test", "p1", "x"), Limit: 1}},
			"integer notation": {querykinds.PauseTestKind, querykind.ListRequest{Cursor: querykinds.EncodeCursor("flow.pause_test", "p1", "010"), Limit: 1}},
		} {
			if _, err := f.list(t, f.ctxA, c.kind, c.req); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("%s: got %v, want ErrInvalidFilter", name, err)
			}
		}
	})

	t.Run("get", func(t *testing.T) {
		rec, err := f.get(t, f.ctxA, querykinds.PolicyTestKind, "p1")
		if err != nil {
			t.Fatal(err)
		}
		want := querykind.Record{
			"id": "p1", "project": "p1", "control": "c-1", "updated_at": "2027-01-01T00:01:00Z",
			"document": map[string]any{"limits": map[string]any{"sessions": 3.0}, "names": []any{"a", "b"}, "on": true},
			"pauses":   []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11},
		}
		if !reflect.DeepEqual(rec, want) {
			t.Errorf("p1: got %#v, want %#v", rec, want)
		}
		var fields []string
		for _, fd := range querykinds.PolicyTestKind.Descriptor().Fields {
			fields = append(fields, fd.Name)
		}
		if got := slices.Sorted(maps.Keys(rec)); !slices.Equal(got, slices.Sorted(slices.Values(fields))) {
			t.Errorf("record keys %v, declared fields %v", got, fields)
		}
		rec, err = f.get(t, f.ctxA, querykinds.PolicyTestKind, "p2")
		if err != nil || rec["document"] != nil || !reflect.DeepEqual(rec["pauses"], []int64{1}) {
			t.Errorf("p2: got %#v, %v; want a null document and pause 1", rec, err)
		}
		rec, err = f.get(t, f.ctxA, querykinds.PauseTestKind, "p1:10")
		want = querykind.Record{
			"id": "p1:10", "project": "p1", "no": int64(10),
			"started_at": "2027-01-01T09:00:00Z", "ended_at": "2027-01-01T09:30:00Z",
		}
		if err != nil || !reflect.DeepEqual(rec, want) {
			t.Errorf("p1:10: got %#v, %v; want %#v", rec, err, want)
		}
		for _, c := range []struct {
			kind querykind.Kind
			id   string
		}{
			{querykinds.PolicyTestKind, "p9"},
			{querykinds.PolicyTestKind, "nope"},
			{querykinds.PauseTestKind, "p1:010"},
			{querykinds.PauseTestKind, "p1"},
			{querykinds.PauseTestKind, "p1:x"},
			{querykinds.PauseTestKind, "p1:10:1"},
			{querykinds.PauseTestKind, "p1:12"},
		} {
			if _, err := f.get(t, f.ctxA, c.kind, c.id); !errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("%s %q: got %v, want ErrNotFound", c.kind.Descriptor().Name, c.id, err)
			}
		}
	})

	t.Run("tenant", func(t *testing.T) {
		got, _ := pages(t, f, f.ctxB, querykinds.PolicyTestKind, nil, 10, 2)
		if want := []string{"p1", "p9"}; !slices.Equal(got, want) {
			t.Errorf("tenant B lists %v, want %v", got, want)
		}
		rec, err := f.get(t, f.ctxB, querykinds.PolicyTestKind, "p1")
		if err != nil || !reflect.DeepEqual(rec["document"], map[string]any{"tenant": "b"}) ||
			!reflect.DeepEqual(rec["pauses"], []int64{1}) {
			t.Errorf("tenant B's p1: got %#v, %v", rec, err)
		}
		bare := context.Background()
		if _, err := f.list(t, bare, querykinds.PolicyTestKind, querykind.ListRequest{Limit: 1}); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("List without a tenant: got %v, want tenant.ErrNoTenantInContext", err)
		}
		if _, err := f.get(t, bare, querykinds.PolicyTestKind, "p1"); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("Get without a tenant: got %v, want tenant.ErrNoTenantInContext", err)
		}
	})
}
