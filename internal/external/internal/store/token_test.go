package store

import (
	"context"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
)

const otherForge = "https://git.example.com"

// confirmedOn saves and confirms a project of repository repoID on the forge
// forgeURL at base.
func confirmedOn(t *testing.T, s *Store, ctx context.Context, forgeURL, name, repoID string) registration {
	t.Helper()
	r := firstRegistration(name, repoID)
	p := external.Project{ID: r.id, Name: r.name, Root: r.root(), MemoryDir: r.memoryDir(), DefaultBranch: r.branch}
	if err := s.SavePending(ctx, p, r.remote, forgeURL, r.repo(), true, base); err != nil {
		t.Fatalf("SavePending %s: %v", name, err)
	}
	mustConfirm(t, s, ctx, r.id, base)
	return r
}

func changeRows(t *testing.T, f fixture, ctx context.Context) []ChangeRow {
	t.Helper()
	return rowsOf[ChangeRow](t, f, ctx, "number")
}

func mustSetState(t *testing.T, s *Store, ctx context.Context, forgeURL string, invalid bool, failure external.TokenFailure, at time.Time) bool {
	t.Helper()
	flipped, err := s.SetTokenState(ctx, forgeURL, invalid, failure, at)
	if err != nil {
		t.Fatalf("SetTokenState(%s, %v, %q): %v", forgeURL, invalid, failure, err)
	}
	return flipped
}

func wantState(t *testing.T, s *Store, ctx context.Context, forgeURL string, invalid bool, failure external.TokenFailure) {
	t.Helper()
	gotInvalid, gotFailure, err := s.TokenState(ctx, forgeURL)
	if err != nil || gotInvalid != invalid || gotFailure != failure {
		t.Errorf("TokenState(%s) = %v, %q, %v; want %v, %q", forgeURL, gotInvalid, gotFailure, err, invalid, failure)
	}
}

// TestForgeCredentialRecord checks that a forge without a recorded credential
// gives "" and that recording replaces the id, per forge.
func TestForgeCredentialRecord(t *testing.T) {
	s, f := openStore(t)
	got, err := s.ForgeCredential(f.ctx, testForge)
	if err != nil || got != "" {
		t.Fatalf("ForgeCredential before recording = %q, %v; want empty", got, err)
	}
	for _, id := range []string{"cred-1", "cred-2"} {
		if err := s.RecordForgeCredential(f.ctx, testForge, id); err != nil {
			t.Fatalf("RecordForgeCredential %s: %v", id, err)
		}
		if got, err := s.ForgeCredential(f.ctx, testForge); err != nil || got != id {
			t.Errorf("ForgeCredential = %q, %v; want %q", got, err, id)
		}
	}
	if err := s.RecordForgeCredential(f.ctx, otherForge, "cred-x"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.ForgeCredential(f.ctx, testForge); got != "cred-2" {
		t.Errorf("ForgeCredential of the first forge = %q, want cred-2", got)
	}
	if n := len(rowsOf[ForgeCredentialRow](t, f, f.ctx, "forge_url")); n != 2 {
		t.Errorf("credential rows = %d, want 2", n)
	}
}

// TestTokenStateFlipAppendsPerProject checks that a flip appends one change
// per confirmed project of the forge in one commit with one bump, and none for
// pending first registrations or other forges' projects.
func TestTokenStateFlipAppendsPerProject(t *testing.T) {
	s, f := openStore(t)
	seq := s.ChangesAppended()
	var want []ids.ProjectID
	for i, repo := range []string{"R_1", "R_2", "R_3"} {
		want = append(want, confirmedOn(t, s, f.ctx, testForge, "acme/p"+string(rune('a'+i)), repo).id)
	}
	confirmedOn(t, s, f.ctx, otherForge, "acme/elsewhere", "R_9")
	firstRegistration("acme/waiting", "R_4").save(t, s, f.ctx, base)

	wantState(t, s, f.ctx, testForge, false, "")
	at := base.Add(time.Hour).In(time.FixedZone("CST", 8*3600))
	if !mustSetState(t, s, f.ctx, testForge, true, external.TokenRejected, at) {
		t.Fatal("first invalid did not flip")
	}
	wantState(t, s, f.ctx, testForge, true, external.TokenRejected)
	rows := changeRows(t, f, f.ctx)
	if len(rows) != len(want) {
		t.Fatalf("changes = %+v, want %d", rows, len(want))
	}
	got := map[string]bool{}
	for i, row := range rows {
		got[row.ProjectID] = true
		if row.Number != int64(i+1) || row.Kind != string(external.ChangeTokenInvalid) || !row.AppendedAt.Equal(at) ||
			row.Content != `{"token_failure":"rejected"}` {
			t.Errorf("change %d = %+v", i, row)
		}
	}
	for _, id := range want {
		if !got[string(id)] {
			t.Errorf("no change for project %s", id)
		}
	}
	if n := seq.ChangeSeq(); n != 1 {
		t.Errorf("sequence after the flip = %d, want 1", n)
	}

	if !mustSetState(t, s, f.ctx, testForge, false, external.TokenRejected, at.Add(time.Hour)) {
		t.Fatal("restoring did not flip")
	}
	wantState(t, s, f.ctx, testForge, false, "")
	rows = changeRows(t, f, f.ctx)
	if len(rows) != 2*len(want) {
		t.Fatalf("changes after the restore = %d, want %d", len(rows), 2*len(want))
	}
	for _, row := range rows[len(want):] {
		if row.Kind != string(external.ChangeTokenRestored) || row.Content != "{}" {
			t.Errorf("restore change = %+v", row)
		}
	}
	if n := seq.ChangeSeq(); n != 2 {
		t.Errorf("sequence after the restore = %d, want 2", n)
	}

	before := len(changeRows(t, f, f.ctx))
	if !mustSetState(t, s, f.ctx, otherForge, true, external.TokenUnobtainable, at) {
		t.Fatal("other forge did not flip")
	}
	if n := len(changeRows(t, f, f.ctx)) - before; n != 1 {
		t.Errorf("changes for the other forge = %d, want 1", n)
	}
}

// TestTokenStateNoFlip checks that repeating a state, or changing only the
// failure of an invalid token, appends nothing and bumps nothing.
func TestTokenStateNoFlip(t *testing.T) {
	s, f := openStore(t)
	seq := s.ChangesAppended()
	confirmedOn(t, s, f.ctx, testForge, "acme/deepflow", "R_1")

	if mustSetState(t, s, f.ctx, testForge, false, "", base) {
		t.Error("a never recorded forge set valid flipped")
	}
	if !mustSetState(t, s, f.ctx, testForge, true, external.TokenUnobtainable, base.Add(time.Minute)) {
		t.Fatal("invalid did not flip")
	}
	if n := seq.ChangeSeq(); n != 1 {
		t.Fatalf("sequence after the flip = %d, want 1", n)
	}
	if mustSetState(t, s, f.ctx, testForge, true, external.TokenRejected, base.Add(2*time.Minute)) {
		t.Error("invalid to invalid flipped")
	}
	wantState(t, s, f.ctx, testForge, true, external.TokenRejected)
	if mustSetState(t, s, f.ctx, testForge, true, external.TokenRejected, base.Add(3*time.Minute)) {
		t.Error("the same state flipped")
	}
	rows := rowsOf[TokenStateRow](t, f, f.ctx, "forge_url")
	if len(rows) != 1 || !rows[0].Since.Equal(base.Add(time.Minute)) {
		t.Errorf("state rows = %+v, want one since the flip", rows)
	}
	if n := len(changeRows(t, f, f.ctx)); n != 1 {
		t.Errorf("changes = %d, want 1", n)
	}
	if n := seq.ChangeSeq(); n != 1 {
		t.Errorf("sequence = %d, want 1", n)
	}
}

// TestTokenStateRollback checks that a failing append leaves the state, the
// changes and the sequence as they were.
func TestTokenStateRollback(t *testing.T) {
	s, f := openStore(t)
	seq := s.ChangesAppended()
	confirmedOn(t, s, f.ctx, testForge, "acme/deepflow", "R_1")
	if err := f.db.DB().Exec("DROP TABLE external_changes").Error; err != nil {
		t.Fatalf("drop the changes table: %v", err)
	}
	if _, err := s.SetTokenState(f.ctx, testForge, true, external.TokenRejected, base); err == nil {
		t.Fatal("SetTokenState succeeded without a changes table")
	}
	wantState(t, s, f.ctx, testForge, false, "")
	if n := len(rowsOf[TokenStateRow](t, f, f.ctx, "forge_url")); n != 0 {
		t.Errorf("state rows after the rollback = %d, want 0", n)
	}
	if n := seq.ChangeSeq(); n != 0 {
		t.Errorf("sequence after the rollback = %d, want 0", n)
	}
}

// TestTokenStateTenantIsolation checks that credentials and token states of
// one tenant are invisible to another and that a flip appends changes only for
// the tenant's own projects.
func TestTokenStateTenantIsolation(t *testing.T) {
	s, f := openStore(t)
	other := enter(t, tenantB)
	confirmedOn(t, s, f.ctx, testForge, "acme/deepflow", "R_1")
	confirmedOn(t, s, other, testForge, "acme/deepflow", "R_1")

	if err := s.RecordForgeCredential(f.ctx, testForge, "cred-a"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ForgeCredential(other, testForge); err != nil || got != "" {
		t.Errorf("other tenant's credential = %q, %v; want empty", got, err)
	}
	if err := s.RecordForgeCredential(other, testForge, "cred-b"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.ForgeCredential(f.ctx, testForge); got != "cred-a" {
		t.Errorf("credential after the other tenant recorded = %q, want cred-a", got)
	}

	mustSetState(t, s, f.ctx, testForge, true, external.TokenRejected, base)
	wantState(t, s, f.ctx, testForge, true, external.TokenRejected)
	wantState(t, s, other, testForge, false, "")
	if n := len(changeRows(t, f, f.ctx)); n != 1 {
		t.Errorf("changes of the first tenant = %d, want 1", n)
	}
	if n := len(changeRows(t, f, other)); n != 0 {
		t.Errorf("changes of the other tenant = %d, want 0", n)
	}
}
