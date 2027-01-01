package observetest

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// Port has the method set of observe.Store. It is declared here because
// observetest must not import observe: the tests of observe use it.
type Port interface {
	Interval(ctx context.Context, project ids.ProjectID) (time.Duration, error)
	Progress(ctx context.Context, project ids.ProjectID) (issues, comments time.Time, err error)
	Issues(ctx context.Context, project ids.ProjectID) ([]external.IssueState, error)
	StoredComments(ctx context.Context, project ids.ProjectID, commentIDs []string) ([]string, error)
	TargetBranches(ctx context.Context, project ids.ProjectID) ([]string, error)
	Branches(ctx context.Context, project ids.ProjectID) ([]external.BranchState, error)

	SaveIssues(ctx context.Context, project ids.ProjectID, issues []external.IssueState, changes []external.Change, position time.Time) error
	SaveComments(ctx context.Context, project ids.ProjectID, comments []forge.Comment, changes []external.Change, position time.Time) error
	SaveBranches(ctx context.Context, project ids.ProjectID, branches []external.BranchState, changes []external.Change) error
	SaveRound(ctx context.Context, project ids.ProjectID, round external.Round) error

	Changes(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]external.Change, error)
	State(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (external.State, error)
}

// Fixture is a store under test with the means to set it up.
type Fixture struct {
	// Store is the store under test; it satisfies observe.Store.
	Store Port
	// Setup writes the rows other units write.
	Setup Setup
	// Enter returns a context carrying tenant id. The caller's test file
	// builds it with speed's tenanttest.Enter, which observetest may not
	// import.
	Enter func(t *testing.T, id tenant.ID) context.Context
}

const (
	tenantA tenant.ID     = "contract-tenant-a"
	tenantB tenant.ID     = "contract-tenant-b"
	projP   ids.ProjectID = "contract-p"
	projQ   ids.ProjectID = "contract-q"
)

var t0 = time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

var sentinels = []error{
	external.ErrInvalid, external.ErrProjectNotFound, external.ErrRegistrationRefused,
	external.ErrUnknownForge, external.ErrTokenInvalid, external.ErrRateLimited,
	external.ErrUnreachable, external.ErrUnknown, external.ErrNotFound,
	external.ErrRejected, external.ErrMismatch, external.ErrNotApplied,
}

// RunStoreContract checks an implementation of observe.Store against the rules
// of its port. open returns a fresh, empty fixture for each subtest.
func RunStoreContract(t *testing.T, open func(t *testing.T) Fixture) {
	t.Helper()
	cases := []struct {
		name string
		run  func(t *testing.T, f Fixture)
	}{
		{"ContextWithoutTenant", contractNoTenant},
		{"UnknownProject", contractUnknownProject},
		{"TenantsAreIsolated", contractIsolation},
		{"ProgressDefaultsToSince", contractProgress},
		{"SaveIssues", contractSaveIssues},
		{"SaveComments", contractSaveComments},
		{"SaveBranches", contractSaveBranches},
		{"SaveWritesAllOrNothing", contractAtomic},
		{"ChangeNumbers", contractNumbers},
		{"ChangesPaging", contractPaging},
		{"SaveRound", contractRound},
		{"State", contractState},
		{"PendingProject", contractPending},
		{"IntervalZeroUntilSet", contractInterval},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.run(t, open(t)) })
	}
}

// confirmed confirms projP in tenant A and returns the tenant's context.
func confirmed(t *testing.T, f Fixture) context.Context {
	t.Helper()
	ctx := f.Enter(t, tenantA)
	if err := f.Setup.AddProject(ctx, projP, t0); err != nil {
		t.Fatalf("AddProject: %v", err)
	}
	return ctx
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func change(p ids.ProjectID, kind external.ChangeKind, ref string) external.Change {
	return external.Change{Project: p, Kind: kind, At: t0.Add(time.Hour), Issue: external.IssueRef{Ref: ref, URL: "https://x/" + ref}}
}

func issue(ref string, open bool) external.IssueState {
	return external.IssueState{Item: ids.ItemID("item-" + ref), Issue: external.IssueRef{Ref: ref, URL: "https://x/" + ref}, Open: open}
}

func comment(id, ref, author string, at time.Time) forge.Comment {
	return forge.Comment{
		Comment: external.Comment{ID: id, URL: "https://x/c/" + id, Author: author, At: at},
		Issue:   external.IssueRef{Ref: ref},
		Updated: at,
	}
}

func allChanges(t *testing.T, f Fixture, ctx context.Context, p ids.ProjectID) []external.Change {
	t.Helper()
	cs, err := f.Store.Changes(ctx, nil, p, 0, 1000)
	must(t, err)
	return cs
}

// calls runs every method of the port with one project and returns the errors
// by method name.
func calls(ctx context.Context, s Port, p ids.ProjectID) map[string]error {
	out := map[string]error{}
	_, err := s.Interval(ctx, p)
	out["Interval"] = err
	_, _, err = s.Progress(ctx, p)
	out["Progress"] = err
	_, err = s.Issues(ctx, p)
	out["Issues"] = err
	_, err = s.StoredComments(ctx, p, []string{"c"})
	out["StoredComments"] = err
	_, err = s.TargetBranches(ctx, p)
	out["TargetBranches"] = err
	_, err = s.Branches(ctx, p)
	out["Branches"] = err
	out["SaveIssues"] = s.SaveIssues(ctx, p, nil, nil, t0)
	out["SaveComments"] = s.SaveComments(ctx, p, nil, nil, t0)
	out["SaveBranches"] = s.SaveBranches(ctx, p, nil, nil)
	out["SaveRound"] = s.SaveRound(ctx, p, external.Round{Started: t0, Succeeded: true})
	_, err = s.Changes(ctx, nil, p, 0, 10)
	out["Changes"] = err
	_, err = s.State(ctx, nil, p)
	out["State"] = err
	return out
}

func contractNoTenant(t *testing.T, f Fixture) {
	confirmed(t, f)
	for name, err := range calls(context.Background(), f.Store, projP) {
		if err == nil {
			t.Errorf("%s without a tenant: nil error", name)
			continue
		}
		for _, s := range sentinels {
			if errors.Is(err, s) {
				t.Errorf("%s without a tenant: error matches sentinel %q: %v", name, s, err)
			}
		}
	}
}

func contractUnknownProject(t *testing.T, f Fixture) {
	ctx := f.Enter(t, tenantA)
	for name, err := range calls(ctx, f.Store, "contract-none") {
		if !errors.Is(err, external.ErrProjectNotFound) {
			t.Errorf("%s of an unknown project: %v, want ErrProjectNotFound", name, err)
		}
	}
}

func contractIsolation(t *testing.T, f Fixture) {
	a := confirmed(t, f)
	must(t, f.Setup.AddIssue(a, projP, issue("1", true)))
	must(t, f.Setup.AddTargetBranch(a, projP, "main"))
	must(t, f.Store.SaveComments(a, projP, []forge.Comment{comment("c1", "1", "u", t0)},
		[]external.Change{change(projP, external.ChangeIssueCommented, "1")}, t0))
	b := f.Enter(t, tenantB)
	for name, err := range calls(b, f.Store, projP) {
		if !errors.Is(err, external.ErrProjectNotFound) {
			t.Errorf("%s from another tenant: %v, want ErrProjectNotFound", name, err)
		}
	}
	must(t, f.Setup.AddProject(b, projP, t0.Add(time.Hour)))
	got, err := f.Store.Issues(b, projP)
	must(t, err)
	if len(got) != 0 {
		t.Errorf("issues of another tenant: %v", got)
	}
	if bs, err := f.Store.TargetBranches(b, projP); err != nil || len(bs) != 0 {
		t.Errorf("target branches of another tenant: %v, %v", bs, err)
	}
	if got, err := f.Store.StoredComments(b, projP, []string{"c1"}); err != nil || len(got) != 0 {
		t.Errorf("comments of another tenant: %v, %v", got, err)
	}
	if cs := allChanges(t, f, b, projP); len(cs) != 0 {
		t.Errorf("changes of another tenant: %v", cs)
	}
	if cs := allChanges(t, f, a, projP); len(cs) != 1 {
		t.Errorf("changes of the first tenant: %v", cs)
	}
}

func contractProgress(t *testing.T, f Fixture) {
	ctx := confirmed(t, f)
	is, cm, err := f.Store.Progress(ctx, projP)
	must(t, err)
	if !is.Equal(t0) || !cm.Equal(t0) {
		t.Fatalf("Progress of a project never observed = %v, %v; want %v", is, cm, t0)
	}
	must(t, f.Store.SaveIssues(ctx, projP, nil, nil, t0.Add(time.Minute)))
	is, cm, err = f.Store.Progress(ctx, projP)
	must(t, err)
	if !is.Equal(t0.Add(time.Minute)) || !cm.Equal(t0) {
		t.Fatalf("Progress after SaveIssues = %v, %v", is, cm)
	}
	must(t, f.Store.SaveComments(ctx, projP, nil, nil, t0.Add(2*time.Minute)))
	is, cm, err = f.Store.Progress(ctx, projP)
	must(t, err)
	if !is.Equal(t0.Add(time.Minute)) || !cm.Equal(t0.Add(2*time.Minute)) {
		t.Fatalf("Progress after SaveComments = %v, %v", is, cm)
	}
}

func contractSaveIssues(t *testing.T, f Fixture) {
	ctx := confirmed(t, f)
	must(t, f.Setup.AddIssue(ctx, projP, issue("1", true)))
	must(t, f.Setup.AddIssue(ctx, projP, issue("2", true)))
	must(t, f.Store.SaveIssues(ctx, projP,
		[]external.IssueState{issue("1", false), issue("unknown", false)},
		[]external.Change{change(projP, external.ChangeIssueClosed, "1")}, t0.Add(time.Minute)))
	got, err := f.Store.Issues(ctx, projP)
	must(t, err)
	open := map[string]bool{}
	for _, is := range got {
		open[is.Issue.Ref] = is.Open
		if is.Comments != nil {
			t.Errorf("Issues returned comments for %s", is.Issue.Ref)
		}
	}
	if len(got) != 2 || open["1"] || !open["2"] {
		t.Errorf("Issues = %v; want issue 1 closed, issue 2 open, no unknown issue", got)
	}
	if cs := allChanges(t, f, ctx, projP); len(cs) != 1 || cs[0].Kind != external.ChangeIssueClosed {
		t.Errorf("changes = %v", cs)
	}
}

func contractSaveComments(t *testing.T, f Fixture) {
	ctx := confirmed(t, f)
	must(t, f.Setup.AddIssue(ctx, projP, issue("1", true)))
	must(t, f.Store.SaveComments(ctx, projP, []forge.Comment{comment("c1", "1", "first", t0.Add(time.Minute))}, nil, t0))
	must(t, f.Store.SaveComments(ctx, projP, []forge.Comment{
		comment("c1", "1", "edited", t0.Add(time.Hour)),
		comment("c2", "1", "second", t0.Add(time.Second)),
	}, nil, t0))
	stored, err := f.Store.StoredComments(ctx, projP, []string{"c1", "c2", "c3"})
	must(t, err)
	if len(stored) != 2 {
		t.Errorf("StoredComments = %v; want c1 and c2", stored)
	}
	st, err := f.Store.State(ctx, nil, projP)
	must(t, err)
	if len(st.Issues) != 1 || len(st.Issues[0].Comments) != 2 {
		t.Fatalf("State issues = %v", st.Issues)
	}
	cs := st.Issues[0].Comments
	if cs[0].ID != "c2" || cs[1].ID != "c1" || cs[1].Author != "first" || !cs[1].At.Equal(t0.Add(time.Minute)) {
		t.Errorf("comments = %v; want c2 then c1 stored once as first written", cs)
	}
}

func contractSaveBranches(t *testing.T, f Fixture) {
	ctx := confirmed(t, f)
	must(t, f.Setup.AddTargetBranch(ctx, projP, "release"))
	must(t, f.Setup.AddTargetBranch(ctx, projP, "main"))
	bs, err := f.Store.TargetBranches(ctx, projP)
	must(t, err)
	if !reflect.DeepEqual(bs, []string{"main", "release"}) {
		t.Fatalf("TargetBranches = %v", bs)
	}
	none, err := f.Store.Branches(ctx, projP)
	if err != nil || len(none) != 0 {
		t.Fatalf("Branches before any save = %v, %v", none, err)
	}
	main := external.BranchState{
		Branch: "main", Head: "h1", Exists: true,
		Check: external.CheckSummary{State: external.ConclusionPassed, URL: "https://x/run"},
	}
	must(t, f.Store.SaveBranches(ctx, projP, []external.BranchState{main},
		[]external.Change{{Project: projP, Kind: external.ChangeBranchMoved, At: t0, Branch: "main", NewHead: "h1"}}))
	main.Head = "h2"
	must(t, f.Store.SaveBranches(ctx, projP, []external.BranchState{main}, nil))
	got, err := f.Store.Branches(ctx, projP)
	must(t, err)
	if !reflect.DeepEqual(got, []external.BranchState{main}) {
		t.Errorf("Branches = %+v; want %+v", got, main)
	}
}

// contractAtomic gives each Save method a good change followed by a bad one.
func contractAtomic(t *testing.T, f Fixture) {
	ctx := confirmed(t, f)
	must(t, f.Setup.AddProject(ctx, projQ, t0))
	must(t, f.Setup.AddIssue(ctx, projP, issue("1", true)))
	must(t, f.Setup.AddTargetBranch(ctx, projP, "main"))
	good := change(projP, external.ChangeIssueClosed, "1")
	bad := map[string]external.Change{
		"other project": change(projQ, external.ChangeIssueClosed, "1"),
		"invalid kind":  {Project: projP, Kind: "no-such-kind", At: t0},
	}
	for name, b := range bad {
		changes := []external.Change{good, b}
		later := t0.Add(time.Hour)
		for _, save := range []struct {
			method string
			call   func() error
		}{
			{"SaveIssues", func() error {
				return f.Store.SaveIssues(ctx, projP, []external.IssueState{issue("1", false)}, changes, later)
			}},
			{"SaveComments", func() error {
				return f.Store.SaveComments(ctx, projP, []forge.Comment{comment("c1", "1", "u", t0)}, changes, later)
			}},
			{"SaveBranches", func() error {
				return f.Store.SaveBranches(ctx, projP, []external.BranchState{{Branch: "main", Head: "h", Exists: true}}, changes)
			}},
		} {
			if err := save.call(); !errors.Is(err, external.ErrInvalid) {
				t.Errorf("%s with %s: %v, want ErrInvalid", save.method, name, err)
			}
		}
	}
	is, cm, err := f.Store.Progress(ctx, projP)
	must(t, err)
	if !is.Equal(t0) || !cm.Equal(t0) {
		t.Errorf("a refused save moved the read positions to %v, %v", is, cm)
	}
	if got, _ := f.Store.Issues(ctx, projP); len(got) != 1 || !got[0].Open {
		t.Errorf("a refused save changed the issues: %v", got)
	}
	if got, _ := f.Store.StoredComments(ctx, projP, []string{"c1"}); len(got) != 0 {
		t.Errorf("a refused save stored a comment")
	}
	if got, _ := f.Store.Branches(ctx, projP); len(got) != 0 {
		t.Errorf("a refused save stored a branch: %v", got)
	}
	for _, p := range []ids.ProjectID{projP, projQ} {
		if cs := allChanges(t, f, ctx, p); len(cs) != 0 {
			t.Errorf("a refused save appended changes to %s: %v", p, cs)
		}
	}
}

func contractNumbers(t *testing.T, f Fixture) {
	ctx := confirmed(t, f)
	must(t, f.Setup.AddProject(ctx, projQ, t0))
	mk := func(p ids.ProjectID, number int64, ref string) external.Change {
		c := change(p, external.ChangeIssueCommented, ref)
		c.Number = number
		c.Comment = &external.Comment{ID: "c" + ref, Author: "u", At: t0}
		return c
	}
	must(t, f.Store.SaveIssues(ctx, projP, nil, []external.Change{mk(projP, 900, "a"), mk(projP, 0, "b")}, t0))
	must(t, f.Store.SaveIssues(ctx, projQ, nil, []external.Change{mk(projQ, 1, "c")}, t0))
	must(t, f.Store.SaveIssues(ctx, projP, nil, []external.Change{mk(projP, 5, "d")}, t0))
	var all []external.Change
	for _, p := range []ids.ProjectID{projP, projQ} {
		cs := allChanges(t, f, ctx, p)
		for _, c := range cs {
			if c.Project != p {
				t.Errorf("Changes(%s) returned a change of %s", p, c.Project)
			}
		}
		all = append(all, cs...)
	}
	if len(all) != 4 {
		t.Fatalf("changes = %v", all)
	}
	order := map[string]int64{}
	for _, c := range all {
		order[c.Issue.Ref] = c.Number
		if c.Comment == nil || c.Comment.ID != "c"+c.Issue.Ref || !c.At.Equal(t0.Add(time.Hour)) {
			t.Errorf("change fields not kept: %+v", c)
		}
	}
	if order["a"] <= 0 || order["a"] >= order["b"] || order["b"] >= order["c"] || order["c"] >= order["d"] {
		t.Errorf("numbers do not follow commit order across projects: %v", order)
	}
	p := allChanges(t, f, ctx, projP)
	if p[0].Issue.Ref != "a" || p[1].Issue.Ref != "b" || p[2].Issue.Ref != "d" {
		t.Errorf("changes of %s = %v; want a, b, d", projP, p)
	}
}

func contractPaging(t *testing.T, f Fixture) {
	ctx := confirmed(t, f)
	var cs []external.Change
	for _, r := range []string{"1", "2", "3", "4"} {
		cs = append(cs, change(projP, external.ChangeIssueReopened, r))
	}
	must(t, f.Store.SaveIssues(ctx, projP, nil, cs, t0))
	all := allChanges(t, f, ctx, projP)
	if len(all) != 4 {
		t.Fatalf("changes = %v", all)
	}
	got, err := f.Store.Changes(ctx, nil, projP, all[0].Number, 2)
	must(t, err)
	if len(got) != 2 || got[0].Number != all[1].Number || got[1].Number != all[2].Number {
		t.Errorf("after the first, limit 2 = %v", got)
	}
	got, err = f.Store.Changes(ctx, nil, projP, all[3].Number, 10)
	must(t, err)
	if len(got) != 0 {
		t.Errorf("after the last = %v", got)
	}
	for _, limit := range []int{0, -1} {
		if _, err := f.Store.Changes(ctx, nil, projP, 0, limit); !errors.Is(err, external.ErrInvalid) {
			t.Errorf("limit %d: %v, want ErrInvalid", limit, err)
		}
	}
}

func contractRound(t *testing.T, f Fixture) {
	ctx := confirmed(t, f)
	okRound := external.Round{Started: t0.Add(time.Minute), Succeeded: true}
	must(t, f.Store.SaveRound(ctx, projP, okRound))
	failed := external.Round{Started: t0.Add(2 * time.Minute), Failure: &external.RoundFailure{
		Cause: external.CauseRateLimited, Text: "slow down", ResumeAt: t0.Add(time.Hour),
	}}
	must(t, f.Store.SaveRound(ctx, projP, failed))
	st, err := f.Store.State(ctx, nil, projP)
	must(t, err)
	if !st.LastSuccess.Equal(okRound.Started) {
		t.Errorf("LastSuccess = %v after a failed round; want %v", st.LastSuccess, okRound.Started)
	}
	if !reflect.DeepEqual(st.LastRound, failed) {
		t.Errorf("LastRound = %+v; want %+v", st.LastRound, failed)
	}
	later := external.Round{Started: t0.Add(3 * time.Minute), Succeeded: true}
	must(t, f.Store.SaveRound(ctx, projP, later))
	st, err = f.Store.State(ctx, nil, projP)
	must(t, err)
	if !st.LastSuccess.Equal(later.Started) || !reflect.DeepEqual(st.LastRound, later) {
		t.Errorf("after a succeeded round: LastSuccess %v, LastRound %+v", st.LastSuccess, st.LastRound)
	}
}

func contractState(t *testing.T, f Fixture) {
	ctx := confirmed(t, f)
	must(t, f.Setup.AddIssue(ctx, projP, issue("1", true)))
	must(t, f.Setup.AddIssue(ctx, projP, issue("2", false)))
	must(t, f.Setup.AddTargetBranch(ctx, projP, "main"))
	must(t, f.Setup.AddTargetBranch(ctx, projP, "dev"))
	must(t, f.Store.SaveComments(ctx, projP, []forge.Comment{comment("c1", "2", "u", t0)}, nil, t0))
	br := external.BranchState{Branch: "main", Head: "h", Exists: true}
	must(t, f.Store.SaveBranches(ctx, projP, []external.BranchState{br}, nil))
	st, err := f.Store.State(ctx, nil, projP)
	must(t, err)
	if st.Project != projP || !st.Since.Equal(t0) || !st.LastSuccess.IsZero() || !reflect.DeepEqual(st.LastRound, external.Round{}) {
		t.Errorf("State header = %+v", st)
	}
	if !reflect.DeepEqual(st.Branches, []external.BranchState{br}) {
		t.Errorf("State branches = %+v; want only the observed branch", st.Branches)
	}
	if len(st.Issues) != 2 {
		t.Fatalf("State issues = %v", st.Issues)
	}
	for _, is := range st.Issues {
		wantComments := 0
		if is.Issue.Ref == "2" {
			wantComments = 1
		}
		if len(is.Comments) != wantComments {
			t.Errorf("issue %s has %d comments; want %d", is.Issue.Ref, len(is.Comments), wantComments)
		}
		if is.Issue.Ref == "1" && !is.Open || is.Issue.Ref == "2" && is.Open {
			t.Errorf("issue %s open = %v", is.Issue.Ref, is.Open)
		}
	}
}

func contractPending(t *testing.T, f Fixture) {
	ctx := f.Enter(t, tenantA)
	must(t, f.Setup.AddPending(ctx, projP))
	st, err := f.Store.State(ctx, nil, projP)
	must(t, err)
	if !reflect.DeepEqual(st, external.State{Project: projP}) {
		t.Errorf("State of a pending project = %+v", st)
	}
	cs, err := f.Store.Changes(ctx, nil, projP, 0, 10)
	if err != nil || len(cs) != 0 {
		t.Errorf("Changes of a pending project = %v, %v", cs, err)
	}
}

func contractInterval(t *testing.T, f Fixture) {
	ctx := confirmed(t, f)
	if d, err := f.Store.Interval(ctx, projP); err != nil || d != 0 {
		t.Fatalf("Interval before it is set = %v, %v", d, err)
	}
	must(t, f.Setup.SetInterval(ctx, projP, 90*time.Second))
	if d, err := f.Store.Interval(ctx, projP); err != nil || d != 90*time.Second {
		t.Fatalf("Interval = %v, %v", d, err)
	}
}
