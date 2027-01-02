package querykinds_test

import (
	"context"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestGrantKind checks flow.grant: credential names only, expired, revoked
// and pre-identifier grants listed, the filters, the record and the tenant.
func TestGrantKind(t *testing.T) {
	f := newFixture(t)
	k := kindNamed(t, "flow.grant")
	f.write(t, f.ctxA, func(ctx context.Context, tx *gorm.DB) error {
		expired := t0.Add(-time.Hour)
		for _, g := range []store.Grant{
			{
				ID: "g-1", Project: "p1", Words: "may publish", Scope: "npm", ExpiresAt: &expired,
				Credentials: []string{"npm", "pypi"}, Source: "user", Control: "c-1", GrantedAt: t0.Add(time.Minute),
			},
			{ID: "g-2", Project: "p1", Words: "use the token", Source: "pending", Pending: "pend-1", GrantedAt: t0.Add(2 * time.Minute)},
			{ID: "g-3", Project: "p2", Words: "deploy", Source: "user", GrantedAt: t0.Add(3 * time.Minute)},
		} {
			if _, _, err := f.store.AddGrant(ctx, tx, g); err != nil {
				return err
			}
		}
		if _, err := f.store.RevokeGrant(ctx, tx, "p1", "g-2", t0.Add(time.Hour), "c-r"); err != nil {
			return err
		}
		return tx.Exec(`INSERT INTO flow_grants (tenant_id, project_id, no, words, source, granted_at)
			VALUES ('tenant-a', 'p3', 1, 'old grant', 'user', ?)`, t0).Error
	})
	f.write(t, f.ctxB, func(ctx context.Context, tx *gorm.DB) error {
		_, _, err := f.store.AddGrant(ctx, tx, store.Grant{ID: "g-1", Project: "p1", Words: "other tenant", Source: "user", GrantedAt: t0})
		return err
	})

	wantIDs(t, f, f.ctxA, k, nil, "p1:1", "p1:2", "p2:1", "p3:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"project": "p1"}, "p1:1", "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"revoked": true}, "p1:2")
	wantIDs(t, f, f.ctxA, k, map[string]any{"revoked": false}, "p1:1", "p2:1", "p3:1")
	wantIDs(t, f, f.ctxA, k, map[string]any{"source": "pending"}, "p1:2")
	wantIDs(t, f, f.ctxB, k, nil, "p1:1")
	wantSummary(t, f, f.ctxA, k, map[string]any{"revoked": true},
		querykind.Summary{ID: "p1:2", Title: "use the token", Status: "revoked", Time: t0.Add(2 * time.Minute)})
	wantRecord(t, f, f.ctxA, k, "p1:1", querykind.Record{
		"id": "p1:1", "grant": "g-1", "project": "p1", "no": int64(1), "words": "may publish", "scope": "npm",
		"expires_at": "2026-12-31T23:00:00Z", "credentials": []any{"npm", "pypi"}, "source": "user",
		"pending": "", "control": "c-1", "granted_at": "2027-01-01T00:01:00Z", "revoked_at": nil, "revoke_control": "",
	})
	rec, err := f.get(t, f.ctxA, k, "p1:2")
	if err != nil || rec["pending"] != "pend-1" || rec["revoked_at"] != "2027-01-01T01:00:00Z" ||
		rec["revoke_control"] != "c-r" || rec["credentials"] != nil {
		t.Errorf("p1:2: got %#v, %v; want its pending item, revocation and no credentials", rec, err)
	}
	rec, err = f.get(t, f.ctxA, k, "p3:1")
	if err != nil || rec["grant"] != "" || rec["words"] != "old grant" {
		t.Errorf("p3:1: got %#v, %v; want the grant stored before identifiers", rec, err)
	}
	for own, id := range map[string]string{"g-1": "p1:1", "g-2": "p1:2", "g-3": "p2:1"} {
		got, getErr := f.get(t, f.ctxA, k, own)
		if getErr != nil || got["id"] != id || got["grant"] != own {
			t.Errorf("Get %q: got %#v, %v; want the grant listed as %s", own, got, getErr, id)
		}
	}
	rec, err = f.get(t, f.ctxB, k, "g-1")
	if err != nil || rec["id"] != "p1:1" || rec["words"] != "other tenant" {
		t.Errorf("Get g-1 in tenant B: got %#v, %v; want tenant B's own grant", rec, err)
	}
	wantNotFound(t, f, f.ctxA, k, "p1:3", "p1", "p1:01", "g-4", "")
	wantNotFound(t, f, f.ctxB, k, "p2:1", "g-2")
}
