package store

import (
	"reflect"
	"testing"
	"time"
)

// inUTC sets every time.Time and *time.Time field of the struct v points to,
// embedded structs included, to UTC, so rows read back compare equal.
func inUTC(v reflect.Value) {
	for i := range v.NumField() {
		f := v.Field(i)
		switch x := f.Addr().Interface().(type) {
		case *time.Time:
			*x = x.UTC()
		case **time.Time:
			if *x != nil {
				u := (*x).UTC()
				*x = &u
			}
		default:
			if f.Kind() == reflect.Struct {
				inUTC(f)
			}
		}
	}
}

// TestModelsRoundTrip checks that one row of every model, with every column
// set, is written and read back unchanged under a tenant and is invisible
// under another.
func TestModelsRoundTrip(t *testing.T) {
	f := newFixture(t)
	h := f.db.DB()
	at := time.Date(2026, 12, 1, 9, 30, 0, 123456000, time.UTC)
	t1, t2, t3 := at.Add(time.Minute), at.Add(2*time.Minute), at.Add(3*time.Minute)

	rows := []any{
		&ProjectRow{
			ID: "p1", Name: "deepflow", Root: "/srv/deepflow", MemoryDir: "/var/lib/memory/p1",
			RemoteURL: "https://github.com/acme/deepflow.git", ForgeURL: "https://github.com",
			RepoID: "R_1", RepoPath: "acme/deepflow", DefaultBranch: "main",
			ObserveInterval: 90 * time.Second, RegisteredAt: at, ConfirmedAt: t1,
		},
		&PendingRegistrationRow{
			ProjectID: "p2", Name: "speed", Root: "/srv/speed", MemoryDir: "/var/lib/memory/p2",
			RemoteURL: "git@github.com:acme/speed.git", ForgeURL: "https://github.com",
			RepoID: "R_2", RepoPath: "acme/speed", DefaultBranch: "trunk", ObserveInterval: 45 * time.Second,
			IsNew: true, CreatedAt: at,
		},
		&TargetBranchRow{
			ProjectID: "p1", Branch: "main", Observed: true, Head: "abc123", BranchExists: true,
			CheckState: "success", CheckURL: "https://github.com/acme/deepflow/commit/abc123/checks",
			RecordedAt: &at, ObservedAt: &t1,
		},
		&IssueRow{
			ProjectID: "p1", ItemID: "i1", IssueRef: "acme/deepflow#12",
			IssueURL: "https://github.com/acme/deepflow/issues/12", Open: true,
		},
		&CommentRow{
			ProjectID: "p1", CommentID: "IC_1", IssueRef: "acme/deepflow#12",
			URL: "https://github.com/acme/deepflow/issues/12#issuecomment-1", Author: "octocat", WrittenAt: at,
		},
		&ObservationProgressRow{
			ProjectID: "p1", IssuePosition: &at, CommentPosition: &t1, LastSuccessAt: &t2,
			LastRoundStartedAt: &t3, LastRoundSucceeded: true, LastRoundCause: "rate-limited",
			LastRoundText: "quota exhausted", LastRoundResumeAt: &t3,
		},
		&ChangeRow{
			Number: 7, ProjectID: "p1", Kind: "issue-closed", AppendedAt: at,
			Content: `{"issue":{"ref":"acme/deepflow#12"},"close_reason":"completed"}`,
		},
		&WriteRecordRow{
			IdempotencyKey: "k1", ProjectID: "p1", OpKind: "retry-check", ItemID: "i1",
			RequestRef: "acme/deepflow#40", Digest: "sha256:00ff", Op: `{"kind":"retry-check"}`,
			State: "failed", SentAt: at, Reruns: 2, Outcome: `{}`, FailureCause: "rejected",
			FailureText: "not allowed", FinishedAt: &t1, UpdatedAt: &t2,
		},
		&TokenStateRow{ForgeURL: "https://github.com", Invalid: true, Failure: "rejected", Since: at},
		&ForgeCredentialRow{ForgeURL: "https://github.com", CredentialID: "cred-1"},
	}

	other := enter(t, tenantB)
	for _, row := range rows {
		typ := reflect.TypeOf(row).Elem()
		t.Run(typ.Name(), func(t *testing.T) {
			if err := h.WithContext(f.ctx).Create(row).Error; err != nil {
				t.Fatalf("create: %v", err)
			}
			if got := reflect.ValueOf(row).Elem().FieldByName("TenantID").Interface(); got != tenantA {
				t.Errorf("TenantID after create = %v, want %v", got, tenantA)
			}

			found := reflect.New(reflect.SliceOf(typ))
			if err := h.WithContext(f.ctx).Find(found.Interface()).Error; err != nil {
				t.Fatalf("read under %s: %v", tenantA, err)
			}
			if n := found.Elem().Len(); n != 1 {
				t.Fatalf("rows under %s = %d, want 1", tenantA, n)
			}
			got := found.Elem().Index(0)
			inUTC(got)
			if want := reflect.ValueOf(row).Elem().Interface(); !reflect.DeepEqual(got.Interface(), want) {
				t.Errorf("read back\n got %+v\nwant %+v", got.Interface(), want)
			}

			hidden := reflect.New(reflect.SliceOf(typ))
			if err := h.WithContext(other).Find(hidden.Interface()).Error; err != nil {
				t.Fatalf("read under %s: %v", tenantB, err)
			}
			if n := hidden.Elem().Len(); n != 0 {
				t.Errorf("rows under %s = %d, want 0", tenantB, n)
			}
		})
	}
}
