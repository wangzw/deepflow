package store

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/external"
)

func TestKindDescriptorsValid(t *testing.T) {
	kinds := Kinds()
	if len(kinds) != 10 {
		t.Fatalf("got %d kinds, want 10", len(kinds))
	}
	names := map[string]bool{}
	for _, k := range kinds {
		d := k.Descriptor()
		if err := querykind.Validate(d); err != nil {
			t.Error(err)
		}
		if d.Module != external.ModuleName || d.OwnTransaction || len(d.Tables) != 1 || len(d.Fields) == 0 {
			t.Errorf("descriptor %+v", d)
		}
		if names[d.Name] {
			t.Errorf("kind %s is listed twice", d.Name)
		}
		names[d.Name] = true
		for _, f := range d.Fields {
			if f.Name == "token" || f.Name == "body" {
				t.Errorf("kind %s declares field %s", d.Name, f.Name)
			}
		}
	}
}

func TestEveryTableHasQueryKind(t *testing.T) {
	f := newFixture(t)
	var tables []string
	err := f.db.DB().Raw(`SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'external\_%' ESCAPE '\'`).Scan(&tables).Error
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) != 10 {
		t.Fatalf("tables %v, want ten", tables)
	}
	if err := querykind.Coverage(tables, Kinds()); err != nil {
		t.Fatal(err)
	}
}

// kindCase seeds three rows of one kind, two in tenantA and one in tenantB
// (the latter's id is not listed), and states what the kind must show.
type kindCase struct {
	name string
	// seed writes the rows through the handle, whose context carries the tenant.
	seed func(t *testing.T, h *gorm.DB, a, b context.Context)
	// ids lists the tenantA rows in the kind's order.
	ids []string
	// other is the id of the tenantB row.
	other string
	// filter narrows the two rows to want.
	filter map[string]any
	want   string
	// record is a field of the first row and its value.
	field string
	value any
}

func kindCases() []kindCase {
	at := time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)
	later := at.Add(time.Hour)
	create := func(t *testing.T, h *gorm.DB, ctx context.Context, rows ...any) {
		t.Helper()
		for _, r := range rows {
			if err := h.WithContext(ctx).Create(r).Error; err != nil {
				t.Fatal(err)
			}
		}
	}
	return []kindCase{
		{
			name: "external.projects",
			seed: func(t *testing.T, h *gorm.DB, a, b context.Context) {
				create(t, h, a,
					&ProjectRow{ID: "p2", Name: "zeta", ForgeURL: "https://one", RepoID: "2", ConfirmedAt: at},
					&ProjectRow{ID: "p1", Name: "alpha", ForgeURL: "https://two", RepoID: "1", ConfirmedAt: later})
				create(t, h, b, &ProjectRow{ID: "p9", Name: "beta", ForgeURL: "https://one", RepoID: "9"})
			},
			ids: []string{"p1", "p2"}, other: "p9",
			filter: map[string]any{"forge": "https://one"}, want: "p2",
			field: "name", value: "alpha",
		},
		{
			name: "external.pending_registrations",
			seed: func(t *testing.T, h *gorm.DB, a, b context.Context) {
				create(t, h, a,
					&PendingRegistrationRow{ProjectID: "p1", ForgeURL: "f", RepoID: "1", IsNew: true, CreatedAt: at},
					&PendingRegistrationRow{ProjectID: "p2", ForgeURL: "f", RepoID: "2", CreatedAt: later})
				create(t, h, b, &PendingRegistrationRow{ProjectID: "p9", ForgeURL: "f", RepoID: "9", CreatedAt: later})
			},
			ids: []string{"p2", "p1"}, other: "p9",
			filter: map[string]any{"project": "p1"}, want: "p1",
			field: "is_new", value: false,
		},
		{
			name: "external.target_branches",
			seed: func(t *testing.T, h *gorm.DB, a, b context.Context) {
				create(t, h, a,
					&TargetBranchRow{ProjectID: "p1", Branch: "release/1", CheckState: "failure", ObservedAt: &at},
					&TargetBranchRow{ProjectID: "p1", Branch: "main", CheckState: "success", ObservedAt: &later})
				create(t, h, b, &TargetBranchRow{ProjectID: "p1", Branch: "other", ObservedAt: &later})
			},
			ids: []string{"p1/main", "p1/release/1"}, other: "p1/other",
			filter: map[string]any{"check_state": "failure"}, want: "p1/release/1",
			field: "check_state", value: "success",
		},
		{
			name: "external.issues",
			seed: func(t *testing.T, h *gorm.DB, a, b context.Context) {
				create(t, h, a,
					&IssueRow{ProjectID: "p1", ItemID: "i2", IssueRef: "r#2", Open: true},
					&IssueRow{ProjectID: "p1", ItemID: "i1", IssueRef: "r#1"})
				create(t, h, b, &IssueRow{ProjectID: "p1", ItemID: "i9", IssueRef: "r#9"})
			},
			ids: []string{"p1/i1", "p1/i2"}, other: "p1/i9",
			filter: map[string]any{"open": true}, want: "p1/i2",
			field: "issue_ref", value: "r#1",
		},
		{
			name: "external.comments",
			seed: func(t *testing.T, h *gorm.DB, a, b context.Context) {
				create(t, h, a,
					&CommentRow{ProjectID: "p1", CommentID: "c1", IssueRef: "r#1", Author: "ann", WrittenAt: at},
					&CommentRow{ProjectID: "p1", CommentID: "c2", IssueRef: "r#2", Author: "bob", WrittenAt: later})
				create(t, h, b, &CommentRow{ProjectID: "p1", CommentID: "c9", IssueRef: "r#9", WrittenAt: later})
			},
			ids: []string{"p1/c2", "p1/c1"}, other: "p1/c9",
			filter: map[string]any{"issue_ref": "r#1"}, want: "p1/c1",
			field: "author", value: "bob",
		},
		{
			name: "external.observation_progress",
			seed: func(t *testing.T, h *gorm.DB, a, b context.Context) {
				create(t, h, a,
					&ObservationProgressRow{ProjectID: "p1", LastRoundStartedAt: &at},
					&ObservationProgressRow{ProjectID: "p2", LastRoundStartedAt: &later, LastRoundSucceeded: true})
				create(t, h, b, &ObservationProgressRow{ProjectID: "p9", LastRoundStartedAt: &later})
			},
			ids: []string{"p2", "p1"}, other: "p9",
			filter: map[string]any{"project": "p1"}, want: "p1",
			field: "last_round_succeeded", value: true,
		},
		{
			name: "external.changes",
			seed: func(t *testing.T, h *gorm.DB, a, b context.Context) {
				create(t, h, a,
					&ChangeRow{Number: 2, ProjectID: "p1", Kind: "token-restored", AppendedAt: later},
					&ChangeRow{Number: 1, ProjectID: "p2", Kind: "issue-closed", AppendedAt: at, Content: `{"x":1}`})
				create(t, h, b, &ChangeRow{Number: 7, ProjectID: "p9", Kind: "issue-closed", AppendedAt: at})
			},
			ids: []string{"1", "2"}, other: "7",
			filter: map[string]any{"kind": "token-restored"}, want: "2",
			field: "content", value: `{"x":1}`,
		},
		{
			name: "external.write_records",
			seed: func(t *testing.T, h *gorm.DB, a, b context.Context) {
				create(t, h, a,
					&WriteRecordRow{IdempotencyKey: "k1", ProjectID: "p1", OpKind: "open-issue", Digest: "d", Op: "SECRET-BODY", State: "sent", SentAt: at},
					&WriteRecordRow{IdempotencyKey: "k2", ProjectID: "p1", OpKind: "retry-check", Digest: "d", Op: "SECRET-BODY", State: "failed", SentAt: later})
				create(t, h, b, &WriteRecordRow{IdempotencyKey: "k9", ProjectID: "p1", OpKind: "x", Op: "o", State: "sent", SentAt: later})
			},
			ids: []string{"k2", "k1"}, other: "k9",
			filter: map[string]any{"state": "sent"}, want: "k1",
			field: "op_kind", value: "retry-check",
		},
		{
			name: "external.token_states",
			seed: func(t *testing.T, h *gorm.DB, a, b context.Context) {
				create(t, h, a,
					&TokenStateRow{ForgeURL: "https://one", Invalid: true, Failure: "revoked", Since: at},
					&TokenStateRow{ForgeURL: "https://two", Since: later})
				create(t, h, b, &TokenStateRow{ForgeURL: "https://nine", Since: later})
			},
			ids: []string{"https://two", "https://one"}, other: "https://nine",
			filter: map[string]any{"invalid": true}, want: "https://one",
			field: "invalid", value: false,
		},
		{
			name: "external.forge_credentials",
			seed: func(t *testing.T, h *gorm.DB, a, b context.Context) {
				create(t, h, a,
					&ForgeCredentialRow{ForgeURL: "https://two", CredentialID: "c2"},
					&ForgeCredentialRow{ForgeURL: "https://one", CredentialID: "c1"})
				create(t, h, b, &ForgeCredentialRow{ForgeURL: "https://nine", CredentialID: "c9"})
			},
			ids: []string{"https://one", "https://two"}, other: "https://nine",
			filter: map[string]any{"forge": "https://two"}, want: "https://two",
			field: "credential_id", value: "c1",
		},
	}
}

func TestKindListAndGet(t *testing.T) {
	byName := map[string]querykind.Kind{}
	for _, k := range Kinds() {
		byName[k.Descriptor().Name] = k
	}
	for _, c := range kindCases() {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t)
			h := f.db.DB()
			ctxB := enter(t, tenantB)
			c.seed(t, h, f.ctx, ctxB)
			kind := byName[c.name]
			if kind == nil {
				t.Fatalf("no kind %s", c.name)
			}
			run := func(ctx context.Context, fn func(tx *gorm.DB)) {
				t.Helper()
				if err := dbtx.ReadOnly(ctx, h, nil, func(tx *gorm.DB) error { fn(tx); return nil }); err != nil {
					t.Fatal(err)
				}
			}
			ids := func(p querykind.Page) []string {
				var out []string
				for _, s := range p.Items {
					out = append(out, s.ID)
				}
				return out
			}

			run(f.ctx, func(tx *gorm.DB) {
				page, err := kind.List(f.ctx, tx, querykind.ListRequest{Limit: 10})
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(ids(page), c.ids) || page.Total != len(c.ids) || page.Next != "" {
					t.Errorf("list %v total %d next %q, want %v", ids(page), page.Total, page.Next, c.ids)
				}

				first, err := kind.List(f.ctx, tx, querykind.ListRequest{Limit: 1})
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(ids(first), c.ids[:1]) || first.Total != 2 || first.Next == "" {
					t.Fatalf("first page %v total %d next %q", ids(first), first.Total, first.Next)
				}
				second, err := kind.List(f.ctx, tx, querykind.ListRequest{Limit: 1, Cursor: first.Next})
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(ids(second), c.ids[1:]) || second.Next != "" {
					t.Errorf("second page %v next %q", ids(second), second.Next)
				}

				narrowed, err := kind.List(f.ctx, tx, querykind.ListRequest{Limit: 10, Filter: c.filter})
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(ids(narrowed), []string{c.want}) || narrowed.Total != 1 {
					t.Errorf("filter %v gave %v total %d, want %s", c.filter, ids(narrowed), narrowed.Total, c.want)
				}

				for _, bad := range []querykind.ListRequest{
					{Limit: 10, Filter: map[string]any{"nonsense": "x"}},
					{Limit: 10, Cursor: "garbage"},
					{Limit: 10, Cursor: "o-1"},
				} {
					if _, berr := kind.List(f.ctx, tx, bad); !errors.Is(berr, querykind.ErrInvalidFilter) {
						t.Errorf("request %+v: err %v, want ErrInvalidFilter", bad, berr)
					}
				}

				rec, err := kind.Get(f.ctx, tx, c.ids[0])
				if err != nil {
					t.Fatal(err)
				}
				if rec[c.field] != c.value {
					t.Errorf("field %s is %v, want %v", c.field, rec[c.field], c.value)
				}
				declared := map[string]bool{}
				for _, fd := range kind.Descriptor().Fields {
					declared[fd.Name] = true
				}
				for key := range rec {
					if !declared[key] {
						t.Errorf("record holds undeclared field %s", key)
					}
				}
				if len(rec) != len(declared) {
					t.Errorf("record has %d fields, descriptor %d", len(rec), len(declared))
				}

				for _, id := range []string{"missing", "", c.other} {
					if _, err := kind.Get(f.ctx, tx, id); !errors.Is(err, querykind.ErrNotFound) {
						t.Errorf("Get(%q) err %v, want ErrNotFound", id, err)
					}
				}
			})

			run(ctxB, func(tx *gorm.DB) {
				page, err := kind.List(ctxB, tx, querykind.ListRequest{Limit: 10})
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(ids(page), []string{c.other}) {
					t.Errorf("tenant B sees %v, want only %s", ids(page), c.other)
				}
				if _, err := kind.Get(ctxB, tx, c.ids[0]); !errors.Is(err, querykind.ErrNotFound) {
					t.Errorf("tenant B got tenant A's row: %v", err)
				}
			})

			if _, err := kind.List(f.ctx, nil, querykind.ListRequest{Limit: 1}); err == nil {
				t.Error("List without a transaction succeeded")
			}
			if _, err := kind.Get(f.ctx, nil, c.ids[0]); err == nil || errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("Get without a transaction: %v", err)
			}
		})
	}
}

func TestKindWriteRecordsHideContent(t *testing.T) {
	f := newFixture(t)
	h := f.db.DB()
	row := &WriteRecordRow{IdempotencyKey: "k", ProjectID: "p", OpKind: "open-issue", Digest: "d", Op: "SECRET-BODY", State: "sent", SentAt: time.Now()}
	if err := h.WithContext(f.ctx).Create(row).Error; err != nil {
		t.Fatal(err)
	}
	var kind querykind.Kind
	for _, k := range Kinds() {
		if k.Descriptor().Name == "external.write_records" {
			kind = k
		}
	}
	err := dbtx.ReadOnly(f.ctx, h, nil, func(tx *gorm.DB) error {
		rec, err := kind.Get(f.ctx, tx, "k")
		if err != nil {
			return err
		}
		for key, v := range rec {
			if s, ok := v.(string); ok && s == "SECRET-BODY" {
				t.Errorf("field %s leaks the operation content", key)
			}
		}
		if _, ok := rec["op"]; ok {
			t.Error("record has an op field")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
