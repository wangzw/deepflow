package reads

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/external"
)

const (
	branchAPI = repoAPI + "/branches/main"
	rulesAPI  = repoAPI + "/rules/branches/main"
	rscAPI    = branchAPI + "/protection/required_status_checks"

	getBranch = "GET " + branchAPI
	getRules  = "GET " + rulesAPI + "?page=1&per_page=100"
	getRepo   = "GET " + repoAPI
	getRSC    = "GET " + rscAPI
)

var (
	firstPage = values("per_page", "100", "page", "1")

	probeRequired    = RequiredCheck{Context: "probe-required", AppID: 15368}
	probeStatus      = RequiredCheck{Context: "probe-status"}
	probeRulesetOnly = RequiredCheck{Context: "probe-ruleset-only"}

	allReads = []string{getBranch, getRules, getRepo, getRSC}
)

// requiredScript names the testdata files answering one required-checks
// read of branch main. An empty name leaves that request unscripted; rules
// "[]" answers an empty list and rsc "404" not found.
type requiredScript struct {
	branch, rules, repo, rsc string
}

func (s requiredScript) apply(f *fakeTransport) {
	f.t.Helper()
	if s.branch != "" {
		f.replyFile(branchAPI, nil, s.branch)
	}
	switch s.rules {
	case "":
	case "[]":
		f.replyJSON(rulesAPI, firstPage, []any{})
	default:
		f.replyFile(rulesAPI, firstPage, s.rules)
	}
	if s.repo != "" {
		f.replyFile(repoAPI, nil, s.repo)
	}
	switch s.rsc {
	case "":
	case "404":
		f.fail(rscAPI, nil, http.StatusNotFound, errNotFound)
	default:
		f.replyFile(rscAPI, nil, s.rsc)
	}
}

// repoReply is a repository reply; permissions is left out when nil.
func repoReply(permissions map[string]bool) map[string]any {
	reply := map[string]any{"id": 1520141958, "full_name": "probe-owner/probe-repo", "default_branch": "main"}
	if permissions != nil {
		reply["permissions"] = permissions
	}
	return reply
}

var memberPermissions = map[string]bool{"admin": false, "maintain": false, "push": true, "triage": true, "pull": true}

func readRequired(t *testing.T, f *fakeTransport, branch string) ([]RequiredCheck, error) {
	t.Helper()
	return New(f, nil).requiredChecks(t.Context(), repoAPI, branch)
}

func wantChecks(t *testing.T, got []RequiredCheck, want ...RequiredCheck) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("required checks = %+v; want %+v", got, want)
	}
}

func wantAdminRefusal(t *testing.T, got []RequiredCheck, err error) {
	t.Helper()
	if !errors.Is(err, external.ErrRejected) {
		t.Fatalf("error = %v; want one matching ErrRejected", err)
	}
	var rejected *external.RejectedError
	if !errors.As(err, &rejected) || !strings.Contains(rejected.Text, "admin permission") {
		t.Errorf("error = %v; want a *RejectedError naming admin permission", err)
	}
	if got != nil {
		t.Errorf("required checks = %+v; want none with the refusal", got)
	}
}

// TestRequiredChecksAdminConfigurations checks the required checks and the
// reads made for the probe's configurations C0 to C5 read with admin
// permission, and that failed reads are returned unchanged.
func TestRequiredChecksAdminConfigurations(t *testing.T) {
	// C3's replies equal C1's branch and classic replies and C2's rules reply
	// apart from the ruleset id; C4's branch reply equals C0's.
	tests := []struct {
		name   string
		script requiredScript
		want   []RequiredCheck
		reads  []string
	}{
		{
			name:   "C0 unprotected",
			script: requiredScript{branch: "q1-c0-admin-branch"},
			reads:  []string{getBranch},
		},
		{
			name:   "C1 classic only",
			script: requiredScript{branch: "q1-c1-admin-branch", rules: "[]", repo: "q0-admin-repo", rsc: "q1-c1-admin-protection-rsc"},
			want:   []RequiredCheck{probeRequired, probeStatus},
			reads:  allReads,
		},
		{
			name:   "C2 ruleset only",
			script: requiredScript{branch: "q1-c2-admin-branch", rules: "q1-c2-admin-rules-branch"},
			want:   []RequiredCheck{probeRequired, probeRulesetOnly},
			reads:  []string{getBranch, getRules},
		},
		{
			name:   "C3 both merged",
			script: requiredScript{branch: "q1-c1-admin-branch", rules: "q1-c2-admin-rules-branch", repo: "q0-admin-repo", rsc: "q1-c1-admin-protection-rsc"},
			want:   []RequiredCheck{probeRequired, probeRulesetOnly, probeStatus},
			reads:  allReads,
		},
		{
			name:   "C4 disabled ruleset",
			script: requiredScript{branch: "q1-c0-admin-branch"},
			reads:  []string{getBranch},
		},
		{
			name:   "C5 classic without required checks",
			script: requiredScript{branch: "q1-c5-admin-branch", rules: "[]", repo: "q0-admin-repo", rsc: "404"},
			reads:  allReads,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake(t)
			tc.script.apply(f)
			got, err := readRequired(t, f, "main")
			if err != nil {
				t.Fatalf("requiredChecks: %v", err)
			}
			wantChecks(t, got, tc.want...)
			wantRequests(t, f, tc.reads...)
		})
	}

	t.Run("branch with slash", func(t *testing.T) {
		f := newFake(t)
		f.replyFile(repoAPI+"/branches/release/v1", nil, "q1-c0-admin-branch")
		got, err := readRequired(t, f, "release/v1")
		if err != nil {
			t.Fatalf("requiredChecks: %v", err)
		}
		wantChecks(t, got)
		wantRequests(t, f, "GET "+repoAPI+"/branches/release/v1")
	})

	failures := []struct {
		name   string
		script requiredScript
		path   string
		query  url.Values
		err    error
		reads  []string
	}{
		{"absent branch", requiredScript{}, branchAPI, nil, errNotFound, []string{getBranch}},
		{"rules rate limited", requiredScript{branch: "q1-c2-admin-branch"}, rulesAPI, firstPage, errRateLimited, []string{getBranch, getRules}},
		{"repository unreachable", requiredScript{branch: "q1-c1-admin-branch", rules: "[]"}, repoAPI, nil, errUnreachable, []string{getBranch, getRules, getRepo}},
		{"classic rejected", requiredScript{branch: "q1-c1-admin-branch", rules: "[]", repo: "q0-admin-repo"}, rscAPI, nil, errRejected, allReads},
	}
	for _, tc := range failures {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake(t)
			tc.script.apply(f)
			f.fail(tc.path, tc.query, 0, tc.err)
			got, err := readRequired(t, f, "main")
			checkErr(t, err, tc.err)
			if got != nil {
				t.Errorf("required checks = %+v; want none with the error", got)
			}
			wantRequests(t, f, tc.reads...)
		})
	}
}

// TestRequiredChecksWithoutAdmin checks that classic protection that is on,
// read without admin permission, is refused with a *external.RejectedError
// naming the admin requirement and is not read.
func TestRequiredChecksWithoutAdmin(t *testing.T) {
	for _, tc := range []struct {
		name string
		repo map[string]any
	}{
		{"admin false", repoReply(memberPermissions)},
		{"no permissions", repoReply(nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake(t)
			requiredScript{branch: "q1-c1-admin-branch", rules: "q1-c2-admin-rules-branch"}.apply(f)
			f.replyJSON(repoAPI, nil, tc.repo)
			got, err := readRequired(t, f, "main")
			wantAdminRefusal(t, got, err)
			wantRequests(t, f, getBranch, getRules, getRepo)
		})
	}
}

// TestRequiredChecksRulesetOnlyWithoutAdmin checks that a branch protected
// only by rulesets is read without reading the repository, so a login without
// admin permission gets the rulesets' checks and no refusal.
func TestRequiredChecksRulesetOnlyWithoutAdmin(t *testing.T) {
	f := newFake(t)
	requiredScript{branch: "q1-c2-admin-branch", rules: "q1-c2-admin-rules-branch"}.apply(f)
	f.replyJSON(repoAPI, nil, repoReply(memberPermissions))
	got, err := readRequired(t, f, "main")
	if err != nil {
		t.Fatalf("requiredChecks: %v", err)
	}
	wantChecks(t, got, probeRequired, probeRulesetOnly)
	wantRequests(t, f, getBranch, getRules)
}

// TestRequiredChecksProtectionObjectMissing checks that a protected branch
// whose reply does not say classic protection is off is treated as possibly
// under classic protection, and that a reply without protected is an error.
func TestRequiredChecksProtectionObjectMissing(t *testing.T) {
	for _, tc := range []struct {
		name   string
		branch map[string]any
	}{
		{"protection missing", map[string]any{"name": "main", "protected": true}},
		{"enabled missing", map[string]any{"name": "main", "protected": true, "protection": map[string]any{}}},
	} {
		t.Run(tc.name+" with admin", func(t *testing.T) {
			f := newFake(t)
			f.replyJSON(branchAPI, nil, tc.branch)
			requiredScript{rules: "[]", repo: "q0-admin-repo", rsc: "q1-c1-admin-protection-rsc"}.apply(f)
			got, err := readRequired(t, f, "main")
			if err != nil {
				t.Fatalf("requiredChecks: %v", err)
			}
			wantChecks(t, got, probeRequired, probeStatus)
			wantRequests(t, f, allReads...)
		})
		t.Run(tc.name+" without admin", func(t *testing.T) {
			f := newFake(t)
			f.replyJSON(branchAPI, nil, tc.branch)
			requiredScript{rules: "[]"}.apply(f)
			f.replyJSON(repoAPI, nil, repoReply(memberPermissions))
			got, err := readRequired(t, f, "main")
			wantAdminRefusal(t, got, err)
			wantRequests(t, f, getBranch, getRules, getRepo)
		})
	}

	t.Run("protected missing", func(t *testing.T) {
		f := newFake(t)
		f.replyJSON(branchAPI, nil, map[string]any{"name": "main", "protection": map[string]any{"enabled": false}})
		got, err := readRequired(t, f, "main")
		if err == nil || !strings.Contains(err.Error(), "protected") {
			t.Errorf("error = %v; want one naming protected", err)
		}
		if got != nil {
			t.Errorf("required checks = %+v; want none with the error", got)
		}
		wantRequests(t, f, getBranch)
	})
}

// TestRequiredChecksSources checks how the sources of required checks are
// read from both kinds of rule, that classic contexts without a check entry
// count for any source, and that the merged result is sorted and has no
// duplicates.
func TestRequiredChecksSources(t *testing.T) {
	check := func(name string, id int64) RequiredCheck { return RequiredCheck{Context: name, AppID: id} }
	statusRule := func(checks ...map[string]any) map[string]any {
		return map[string]any{"type": "required_status_checks", "parameters": map[string]any{"required_status_checks": checks}}
	}
	entry := func(name, idField string, id any) map[string]any {
		e := map[string]any{"context": name}
		if idField != "" {
			e[idField] = id
		}
		return e
	}
	tests := []struct {
		name  string
		rules []any
		rsc   any
		want  []RequiredCheck
	}{
		{
			name:  "app_id null, a number and -1",
			rules: []any{},
			rsc: map[string]any{
				"contexts": []string{"probe-a", "probe-b", "probe-c"},
				"checks":   []any{entry("probe-a", "app_id", nil), entry("probe-b", "app_id", 15368), entry("probe-c", "app_id", -1)},
			},
			want: []RequiredCheck{check("probe-a", 0), check("probe-b", 15368), check("probe-c", 0)},
		},
		{
			name:  "integration_id absent and present",
			rules: []any{statusRule(entry("probe-a", "", nil), entry("probe-b", "integration_id", 15368))},
			want:  []RequiredCheck{check("probe-a", 0), check("probe-b", 15368)},
		},
		{
			name:  "contexts without checks",
			rules: []any{},
			rsc:   map[string]any{"contexts": []string{"probe-b", "probe-a"}},
			want:  []RequiredCheck{check("probe-a", 0), check("probe-b", 0)},
		},
		{
			name: "duplicates removed",
			rules: []any{
				statusRule(entry("probe-b", "integration_id", 15368), entry("probe-a", "", nil), entry("probe-b", "integration_id", 15368)),
				map[string]any{"type": "pull_request", "parameters": map[string]any{"required_approving_review_count": 1}},
				statusRule(entry("probe-b", "integration_id", 99)),
			},
			rsc: map[string]any{
				"contexts": []string{"probe-a", "probe-b", "probe-c", "probe-c"},
				"checks":   []any{entry("probe-b", "app_id", 15368)},
			},
			want: []RequiredCheck{check("probe-a", 0), check("probe-b", 99), check("probe-b", 15368), check("probe-c", 0)},
		},
	}
	protected := map[string]any{"name": "main", "protected": true, "protection": map[string]any{"enabled": true}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake(t)
			f.replyJSON(branchAPI, nil, protected)
			f.replyJSON(rulesAPI, firstPage, tc.rules)
			f.replyFile(repoAPI, nil, "q0-admin-repo")
			if tc.rsc == nil {
				f.fail(rscAPI, nil, http.StatusNotFound, errNotFound)
			} else {
				f.replyJSON(rscAPI, nil, tc.rsc)
			}
			got, err := readRequired(t, f, "main")
			if err != nil {
				t.Fatalf("requiredChecks: %v", err)
			}
			wantChecks(t, got, tc.want...)
			wantRequests(t, f, allReads...)
		})
	}

	t.Run("rules over two pages", func(t *testing.T) {
		f := newFake(t)
		f.replyJSON(branchAPI, nil, protected)
		var page1 []any
		var want []RequiredCheck
		for i := range perPage {
			name := fmt.Sprintf("probe-%03d", i)
			page1 = append(page1, statusRule(entry(name, "", nil)))
			want = append(want, check(name, 0))
		}
		f.replyJSON(rulesAPI, firstPage, page1)
		f.replyJSON(rulesAPI, values("per_page", "100", "page", "2"), []any{statusRule(entry("probe-100", "integration_id", 7))})
		f.replyFile(repoAPI, nil, "q0-admin-repo")
		f.fail(rscAPI, nil, http.StatusNotFound, errNotFound)
		got, err := readRequired(t, f, "main")
		if err != nil {
			t.Fatalf("requiredChecks: %v", err)
		}
		wantChecks(t, got, append(want, check("probe-100", 7))...)
		wantRequests(t, f, getBranch, getRules, "GET "+rulesAPI+"?page=2&per_page=100", getRepo, getRSC)
	})
}
