package querykinds_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train/internal/querykinds"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// wantList fails the test when the records k lists under filter are not
// want, in order, with a total of len(want).
func wantList(t *testing.T, ctx context.Context, k querykind.Kind, filter string, want []string) {
	t.Helper()
	page, err := list(ctx, k, filter, "", 20)
	if err != nil {
		t.Errorf("List %s: %v", filter, err)
		return
	}
	if !slices.Equal(itemsOf(page), want) || page.Total != len(want) {
		t.Errorf("List %s = %v (total %d), want %v", filter, itemsOf(page), page.Total, want)
	}
}

// wantBadRequests fails the test when List accepts one of the filters or
// cursors that it must refuse with ErrInvalidFilter.
func wantBadRequests(t *testing.T, ctx context.Context, k querykind.Kind, filters []string) {
	t.Helper()
	for _, bad := range filters {
		if _, err := list(ctx, k, bad, "", 10); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("List %s: want ErrInvalidFilter, got %v", bad, err)
		}
	}
	foreign := querykinds.EncodeCursor("train.entry", store.Position{Project: projectA, Number: 1})
	for _, cursor := range []string{"junk", foreign} {
		if _, err := list(ctx, k, "", cursor, 10); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("List with cursor %q: want ErrInvalidFilter, got %v", cursor, err)
		}
	}
}

// wantPagesWalk fails the test when pages of size 3 of k do not walk want.
func wantPagesWalk(t *testing.T, ctx context.Context, k querykind.Kind, want []string) {
	t.Helper()
	var walked []string
	cursor := ""
	for range 20 {
		p, err := list(ctx, k, "", cursor, 3)
		if err != nil {
			t.Fatalf("List page at %q: %v", cursor, err)
		}
		if p.Total != len(want) {
			t.Errorf("page total = %d, want %d", p.Total, len(want))
		}
		walked = append(walked, itemsOf(p)...)
		if cursor = p.Next; cursor == "" {
			break
		}
	}
	if !slices.Equal(walked, want) {
		t.Errorf("pages of 3 walk %v, want %v", walked, want)
	}
}

// wantNotFound fails the test when Get finds a record under one of ids.
func wantNotFound(t *testing.T, ctx context.Context, k querykind.Kind, idList ...string) {
	t.Helper()
	for _, id := range idList {
		if _, err := k.Get(ctx, nil, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q): want ErrNotFound, got %v", id, err)
		}
	}
}

func TestActionKind(t *testing.T) {
	f := newFixture(t)
	k := querykinds.ActionKind(f.store)
	if err := querykind.Validate(k.Descriptor()); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	fetch, build, land, bFetch := recID(projectA, "fetch/main/1"), recID(projectA, "build/5/basic-check"), recID(projectA, "land/1"), recID(projectB, "fetch/main/1")
	all := []string{fetch, build, land, bFetch}

	t.Run("list and paging", func(t *testing.T) {
		wantList(t, f.ctx, k, "", all)
		page, _ := list(f.ctx, k, "", "", 10)
		want := []querykind.Summary{
			{ID: fetch, Title: "fetch", Status: "finished", Time: at(0)},
			{ID: build, Title: "basic-check", Status: "blocked", Time: at(41)},
			{ID: land, Title: "fast-forward", Status: "finished", Time: at(4)},
			{ID: bFetch, Title: "fetch", Status: "unfinished", Time: at(0)},
		}
		if !slices.Equal(page.Items, want) {
			t.Errorf("summaries = %+v, want %+v", page.Items, want)
		}
		wantPagesWalk(t, f.ctx, k, all)
	})

	t.Run("filters", func(t *testing.T) {
		wantList(t, f.ctx, k, `{"project": "`+string(projectB)+`"}`, []string{bFetch})
		wantList(t, f.ctx, k, `{"kind": "fetch"}`, []string{fetch, bFetch})
		wantList(t, f.ctx, k, `{"kind": ["basic-check", "fast-forward"]}`, []string{build, land})
		wantList(t, f.ctx, k, `{"kind": []}`, nil)
		wantList(t, f.ctx, k, `{"unfinished": true}`, []string{build, bFetch})
		wantList(t, f.ctx, k, `{"unfinished": false}`, all)
		wantList(t, f.ctx, k, `{"blocked": true}`, []string{build})
		wantList(t, f.ctx, k, `{"blocked": true, "unfinished": true, "kind": "fetch"}`, nil)
		wantBadRequests(t, f.ctx, k, []string{`{"nope": 1}`, `{"kind": "run"}`, `{"project": "x"}`, `{"blocked": "yes"}`})
	})

	t.Run("tenants", func(t *testing.T) {
		wantList(t, f.other, k, "", []string{recID(projectC, "fetch/main/1")})
		if _, err := list(t.Context(), k, "", "", 10); err == nil {
			t.Error("List without a tenant: want an error")
		}
		wantNotFound(t, f.other, k, fetch)
	})

	t.Run("get", func(t *testing.T) {
		rec, err := k.Get(f.ctx, nil, build)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		wantDeclaredKeys(t, k, rec)
		m := decoded(t, rec)
		for key, want := range map[string]any{
			"project": projectA, "key": "build/5/basic-check", "seq": 2, "kind": "basic-check", "stage": "build",
			"uses_platform": false, "uses_sandbox": true, "target": "main", "entry": store.EntryIDOf(5), "segment": nil,
			"command_id": "00000000-0000-4000-c000-000000000001", "step": "running", "payload": `{"base":"eeee"}`, "result": nil,
			"attempts": 2, "next_try_at": timeText(at(45)), "first_failed_at": timeText(at(42)), "blocked_class": "credential",
			"blocked_directory": "cache", "last_error": "credential", "created_at": timeText(at(41)), "finished_at": nil,
		} {
			wantValue(t, m, want, key)
		}
		wantValue(t, m, "NPM_TOKEN", "blocked_credentials", 0)
		rec, err = k.Get(f.ctx, nil, land)
		if err != nil {
			t.Fatalf("Get land: %v", err)
		}
		m = decoded(t, rec)
		wantValue(t, m, store.SegmentIDOf(1), "segment")
		wantValue(t, m, "land", "stage")
		wantValue(t, m, `{"landed":true}`, "result")
		wantValue(t, m, nil, "entry")
		wantValue(t, m, timeText(at(5)), "finished_at")
	})

	t.Run("not found", func(t *testing.T) {
		wantNotFound(t, f.ctx, k, recID(projectA, "nope"), string(projectA), string(projectA)+"/", "x/fetch/main/1", recID(projectB, "build/5/basic-check"), recID(projectC, "fetch/main/1"))
		wantNotFound(t, f.other, k, fetch)
	})

	t.Run("a payload is cut", func(t *testing.T) {
		s := smallSeed("00000000-0000-4000-8000-0000000000a1")
		s.actions[0].Payload = []byte(`{"text":"` + repeat("x", 10000) + `"}`)
		f.put(t, f.ctx, s)
		rec, err := k.Get(f.ctx, nil, recID(s.project, "fetch/main/1"))
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if n := len(rec["payload"].(string)); n > 4<<10+8 {
			t.Errorf("payload is %d bytes, want it cut near 4 KiB", n)
		}
	})

	t.Run("failures are not not-found", func(t *testing.T) {
		fail := errors.New("store down")
		broken := querykinds.ActionKind(actionFailingReads{ReadRepository: f.store, err: fail})
		if _, err := broken.Get(f.ctx, nil, fetch); !errors.Is(err, fail) || errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get with a failing store = %v, want the store's error and not ErrNotFound", err)
		}
		if _, err := list(f.ctx, broken, "", "", 3); !errors.Is(err, fail) {
			t.Errorf("List with a failing store = %v, want the store's error", err)
		}
	})
}

// repeat returns s n times.
func repeat(s string, n int) string {
	b := make([]byte, 0, len(s)*n)
	for range n {
		b = append(b, s...)
	}
	return string(b)
}

// actionFailingReads is a ReadRepository whose reads of actions fail with
// err.
type actionFailingReads struct {
	store.ReadRepository
	err error
}

func (r actionFailingReads) Actions(context.Context, *gorm.DB, store.ActionFilter) ([]store.ActionRecord, error) {
	return nil, r.err
}

func (r actionFailingReads) ActionPage(context.Context, *gorm.DB, store.ActionFilter, *store.Position, int) ([]store.ActionRecord, int, error) {
	return nil, 0, r.err
}
