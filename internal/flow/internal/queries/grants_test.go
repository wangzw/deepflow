package queries_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestGrants checks the list of grants: expired and revoked ones are listed
// and not active, both sources are told apart, a row without an identifier is
// left out, and the list pages by project and number.
func TestGrants(t *testing.T) {
	r := open(t)
	until := at(10)
	revoked := at(3)
	pending := ids.PendingID(uid(700))
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		for _, g := range []store.Grant{
			{ID: uid(1), Project: projectA, Words: "until revoked", Scope: "deploy", Credentials: []string{"token-a"}, Source: "user", Control: "g1", GrantedAt: at(1)},
			{ID: uid(2), Project: projectA, Words: "expired", Scope: "read", ExpiresAt: &until, Source: "pending", Pending: pending, GrantedAt: at(1)},
			{ID: uid(3), Project: projectA, Words: "revoked", Scope: "write", Source: "user", GrantedAt: at(1)},
			{ID: uid(5), Project: projectA, Words: "before ids", Scope: "old", Source: "user", GrantedAt: at(1)},
			{ID: uid(4), Project: projectB, Words: "other project", Scope: "x", Source: "user", GrantedAt: at(2)},
		} {
			if _, _, err := r.store.AddGrant(ctx, tx, g); err != nil {
				return err
			}
		}
		if _, err := r.store.RevokeGrant(ctx, tx, projectA, uid(3), revoked, "r3"); err != nil {
			return err
		}
		// A row stored before migration 0005 has no identifier.
		return tx.Exec("UPDATE flow_grants SET id = '' WHERE words = ?", "before ids").Error
	})
	now := at(20)

	page, err := r.q.Grants(r.ctx, nil, flow.GrantQuery{Project: projectA, Limit: 10})
	if err != nil || len(page.Grants) != 3 || page.Next != "" {
		t.Fatalf("Grants of A = %+v, %v; want three, the one without an identifier left out", page, err)
	}
	for _, g := range page.Grants {
		if g.Words == "before ids" {
			t.Error("a grant stored without an identifier was listed")
		}
	}
	active, revokedGrant := page.Grants[0], page.Grants[2]
	wantActive := flow.GrantView{
		ID: flow.GrantID(uid(1)), Project: projectA, Words: "until revoked",
		Terms:  flow.GrantTerms{Scope: "deploy", UntilRevoked: true, Credentials: []string{"token-a"}},
		Source: flow.GrantSourceUser, Control: "g1", GivenAt: at(1),
	}
	active.GivenAt = at(1)
	if !reflect.DeepEqual(active, wantActive) || !active.Active(now) {
		t.Errorf("first grant = %+v (active %v), want %+v active", active, active.Active(now), wantActive)
	}
	expired := page.Grants[1]
	if expired.Source != flow.GrantSourcePendingAnswer || expired.Pending != pending || expired.Terms.UntilRevoked ||
		expired.Terms.Until == nil || !expired.Terms.Until.Equal(until) || expired.Active(now) || !expired.Active(at(5)) {
		t.Errorf("expired grant = %+v; want the pending source, until %v, not active at %v", expired, until, now)
	}
	if revokedGrant.RevokedAt == nil || !revokedGrant.RevokedAt.Equal(revoked) || revokedGrant.RevokeControl != "r3" ||
		revokedGrant.Active(now) || !revokedGrant.Active(at(2)) {
		t.Errorf("revoked grant = %+v; want revoked at %v, inactive after it", revokedGrant, revoked)
	}
	for _, g := range page.Grants {
		if termsErr := g.Terms.Validate(); termsErr != nil {
			t.Errorf("grant %s terms: %v", g.ID, termsErr)
		}
	}

	all, err := r.q.Grants(r.ctx, nil, flow.GrantQuery{Limit: 10})
	if err != nil || len(all.Grants) != 4 || all.Grants[3].Project != projectB {
		t.Errorf("Grants of every project = %+v, %v; want four, project B last", all, err)
	}
	if none, err := r.q.Grants(r.ctx, nil, flow.GrantQuery{Project: projectC, Limit: 10}); err != nil || len(none.Grants) != 0 {
		t.Errorf("Grants of an unregistered project = %+v, %v; want none", none, err)
	}

	var got []flow.GrantID
	cursor := ""
	for pages := 0; pages < 4; pages++ {
		p, err := r.q.Grants(r.ctx, nil, flow.GrantQuery{Cursor: cursor, Limit: 3})
		if err != nil {
			t.Fatalf("page %d: %v", pages, err)
		}
		for _, g := range p.Grants {
			got = append(got, g.ID)
		}
		if cursor = p.Next; cursor == "" {
			break
		}
	}
	if want := []flow.GrantID{flow.GrantID(uid(1)), flow.GrantID(uid(2)), flow.GrantID(uid(3)), flow.GrantID(uid(4))}; !reflect.DeepEqual(got, want) || cursor != "" {
		t.Errorf("pages gave %v (next %q), want %v", got, cursor, want)
	}
	for name, q := range map[string]flow.GrantQuery{
		"garbage":    {Cursor: "garbage", Limit: 2},
		"limit zero": {Limit: 0},
	} {
		if _, err := r.q.Grants(r.ctx, nil, q); !errors.Is(err, flow.ErrInvalidRequest) {
			t.Errorf("%s: err = %v, want ErrInvalidRequest", name, err)
		}
	}
}

// TestInstructions checks that the instructions are listed by project and
// then in the order they were added, a deleted one and a row without an
// identifier are left out, and a project is selected alone.
func TestInstructions(t *testing.T) {
	r := open(t)
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		for _, d := range []store.Directive{
			{ID: uid(1), Project: projectB, Words: "b first", Control: "d1", AddedAt: at(1)},
			{ID: uid(2), Project: projectA, Words: "a first", Control: "d2", AddedAt: at(2)},
			{ID: uid(3), Project: projectA, Words: "a deleted", AddedAt: at(3)},
			{ID: uid(5), Project: projectA, Words: "before ids", AddedAt: at(3)},
			{ID: uid(4), Project: projectA, Words: "a second", AddedAt: at(4)},
		} {
			if _, _, err := r.store.AddDirective(ctx, tx, d); err != nil {
				return err
			}
		}
		if _, err := r.store.DeleteDirective(ctx, tx, projectA, uid(3), at(5), "dd"); err != nil {
			return err
		}
		return tx.Exec("UPDATE flow_directives SET id = '' WHERE words = ?", "before ids").Error
	})
	got, err := r.q.Instructions(r.ctx, nil, projectA)
	if err != nil || len(got) != 2 || got[0].Words != "a first" || got[1].Words != "a second" {
		t.Fatalf("Instructions of A = %+v, %v; want the two not deleted, in order", got, err)
	}
	want := flow.InstructionView{ID: flow.InstructionID(uid(2)), Project: projectA, Words: "a first", Control: "d2", AddedAt: at(2)}
	if !got[0].AddedAt.Equal(at(2)) {
		t.Errorf("AddedAt = %v, want %v", got[0].AddedAt, at(2))
	}
	got[0].AddedAt = at(2)
	if got[0] != want {
		t.Errorf("first instruction = %+v, want %+v", got[0], want)
	}
	all, err := r.q.Instructions(r.ctx, nil, "")
	if err != nil || len(all) != 3 || all[0].Project != projectA || all[2].Project != projectB {
		t.Errorf("Instructions of every project = %+v, %v; want A's two, then B's", all, err)
	}
	if none, err := r.q.Instructions(r.ctx, nil, projectC); err != nil || len(none) != 0 {
		t.Errorf("Instructions of an unregistered project = %+v, %v; want none", none, err)
	}
	if _, err := r.q.Instructions(r.ctx, nil, "p1"); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("Instructions of a malformed project: %v, want ErrInvalidRequest", err)
	}
}
