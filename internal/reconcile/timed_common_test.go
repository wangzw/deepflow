package reconcile

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// TestTimedLimitMustBeResolved checks that each limit is read from the
// project's own limits or the service default, and that a limit that is zero
// or negative is an error naming the limit.
func TestTimedLimitMustBeResolved(t *testing.T) {
	own := ResolvedLimits{
		SilentFor: 1 * time.Minute, StopGrace: 2 * time.Minute,
		SegmentBuild: 3 * time.Minute, SegmentCheck: 4 * time.Minute,
		ActionBlocked: 5 * time.Minute, Retrying: 6 * time.Minute,
		Mismatch: 7 * time.Minute, PlatformUnreadable: 8 * time.Minute,
	}
	def := ResolvedLimits{
		SilentFor: 11 * time.Minute, StopGrace: 12 * time.Minute,
		SegmentBuild: 13 * time.Minute, SegmentCheck: 14 * time.Minute,
		ActionBlocked: 15 * time.Minute, Retrying: 16 * time.Minute,
		Mismatch: 17 * time.Minute, PlatformUnreadable: 18 * time.Minute,
	}
	negative := ResolvedLimits{
		SilentFor: -1, StopGrace: -1, SegmentBuild: -1, SegmentCheck: -1,
		ActionBlocked: -1, Retrying: -1, Mismatch: -1, PlatformUnreadable: -1,
	}
	limits := LimitSet{
		Default: Limits{Resolved: def},
		Projects: map[ids.ProjectID]Limits{
			"p-own":      {Resolved: own},
			"p-zero":     {},
			"p-negative": {Resolved: negative},
		},
	}
	fields := []struct {
		f        timedLimitField
		own, def time.Duration
	}{
		{timedLimitSilentFor, own.SilentFor, def.SilentFor},
		{timedLimitStopGrace, own.StopGrace, def.StopGrace},
		{timedLimitSegmentBuild, own.SegmentBuild, def.SegmentBuild},
		{timedLimitSegmentCheck, own.SegmentCheck, def.SegmentCheck},
		{timedLimitActionBlocked, own.ActionBlocked, def.ActionBlocked},
		{timedLimitRetrying, own.Retrying, def.Retrying},
		{timedLimitMismatch, own.Mismatch, def.Mismatch},
		{timedLimitPlatformUnreadable, own.PlatformUnreadable, def.PlatformUnreadable},
	}
	for _, c := range fields {
		t.Run(c.f.name, func(t *testing.T) {
			for project, want := range map[ids.ProjectID]time.Duration{"p-own": c.own, "p-other": c.def, "": c.def} {
				got, err := timedLimit(limits, project, c.f)
				if err != nil || got != want {
					t.Errorf("timedLimit(%q) = %v, %v; want %v, nil", project, got, err, want)
				}
			}
			for _, project := range []ids.ProjectID{"p-zero", "p-negative"} {
				got, err := timedLimit(limits, project, c.f)
				if err == nil || got != 0 {
					t.Fatalf("timedLimit(%q) = %v, %v; want 0 and an error", project, got, err)
				}
				if msg := err.Error(); !strings.Contains(msg, c.f.name) || !strings.Contains(msg, string(project)) {
					t.Errorf("timedLimit(%q) error %q does not name the limit and the project", project, msg)
				}
			}
			_, err := timedLimit(LimitSet{}, "", c.f)
			if err == nil || !strings.Contains(err.Error(), c.f.name) || !strings.Contains(err.Error(), "service default") {
				t.Errorf("unresolved service default: error %v, want one naming %s and the service default", err, c.f.name)
			}
		})
	}
}

// TestTimedExclusion checks that every exclusion counts the time the service
// did not run, besides the kinds and scope of the row.
func TestTimedExclusion(t *testing.T) {
	got := timedExclusion("p1", "main", "i1", PeriodHold, PeriodProjectPaused)
	want := Exclusion{
		Kinds:   []PeriodKind{PeriodServiceNotRunning, PeriodHold, PeriodProjectPaused},
		Project: "p1", Branch: "main", Item: "i1",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("timedExclusion = %+v, want %+v", got, want)
	}
	if got := timedExclusion("", "", ""); !reflect.DeepEqual(got, Exclusion{Kinds: []PeriodKind{PeriodServiceNotRunning}}) {
		t.Errorf("timedExclusion without kinds = %+v, want only service-not-running", got)
	}
}

// TestTimedActionKey checks that a failing action takes its cause as the key
// when the cause is a shared marker and its own action-blocked key otherwise,
// and that a malformed id or cause is an error.
func TestTimedActionKey(t *testing.T) {
	cause := func(s string) *CauseKey { k := CauseKey(s); return &k }
	cases := []struct {
		name  string
		id    string
		cause *CauseKey
		want  CauseKey
	}{
		{"no cause", "a1", nil, "action-blocked:a1"},
		{"bare shared marker", "a1", cause("sandbox-capacity"), CauseSandboxCapacity},
		{"platform marker", "a1", cause("platform-rate-limit"), CausePlatformRateLimit},
		{"credential marker", "a1", cause("credential:build-token"), "credential:build-token"},
		{"project sandbox marker", "a1", cause("project-sandbox:p1"), "project-sandbox:p1"},
		{"cause that is not shared", "a1", cause("stall-retry-limit:a1"), "action-blocked:a1"},
	}
	for _, c := range cases {
		got, err := timedActionKey(c.id, c.cause)
		if err != nil || got != c.want {
			t.Errorf("%s: timedActionKey = %q, %v; want %q, nil", c.name, got, err, c.want)
		}
	}

	bad := []struct {
		name  string
		id    string
		cause *CauseKey
	}{
		{"empty id", "", nil},
		{"empty id with a shared cause", "", cause("sandbox-capacity")},
		{"id with a blank", "a 1", nil},
		{"credential without a name", "a1", cause("credential:")},
		{"unknown cause name", "a1", cause("Sandbox-Capacity")},
	}
	for _, c := range bad {
		got, err := timedActionKey(c.id, c.cause)
		if !errors.Is(err, ErrInvalidCauseKey) || got != "" {
			t.Errorf("%s: timedActionKey = %q, %v; want an ErrInvalidCauseKey error", c.name, got, err)
		}
	}
}

// TestTimedCredentialWithPending checks that only an action blocked by a
// credential marker, in a project with an unanswered pending item that names
// the credential, waits for the user.
func TestTimedCredentialWithPending(t *testing.T) {
	credential := CauseKey("credential:build-token")
	answered := CauseKey("credential:answered-token")
	unnamed := CauseKey("credential:")
	capacity := CauseSandboxCapacity
	pending := []PendingFact{
		{Project: "p1", ID: "pd1", Unanswered: true, Credential: "build-token"},
		{Project: "p1", ID: "pd2", Credential: "answered-token"},
		{Project: "p1", ID: "pd3", Unanswered: true, Items: []ids.ItemID{"i1"}},
	}
	cases := []struct {
		name    string
		cause   *CauseKey
		project ids.ProjectID
		want    bool
	}{
		{"credential with an unanswered pending item of the project", &credential, "p1", true},
		{"credential with a pending item of another project", &credential, "p2", false},
		{"credential with an answered pending item", &answered, "p1", false},
		{"credential marker without a name", &unnamed, "p1", false},
		{"other shared marker with a pending item", &capacity, "p1", false},
		{"no cause", nil, "p1", false},
	}
	for _, c := range cases {
		if got := timedWaitsForUser(c.cause, c.project, pending); got != c.want {
			t.Errorf("%s: timedWaitsForUser = %v, want %v", c.name, got, c.want)
		}
	}
}

// TestTimedDueOrCandidate checks the shape of a timed anomaly and that it is
// found above its limit, a candidate at or below it when its key is shared,
// and dropped otherwise.
func TestTimedDueOrCandidate(t *testing.T) {
	since := time.Date(2027, 1, 1, 10, 0, 0, 0, time.UTC)
	waits := []WaitFact{{Target: WaitTarget{Kind: WaitMergeSegment}, Since: since, Detail: "build"}}
	affected := Affected{
		Object:    Object{Project: "p1", Kind: ObjectTrainEntry, ID: "e1"},
		Waiting:   waits,
		Since:     since,
		LastError: "boom",
	}
	own := timedAnomaly("action-blocked:a1", affected)
	want := Anomaly{Key: "action-blocked:a1", Source: SourceReconcile, Affected: []Affected{affected}, Since: since}
	if !reflect.DeepEqual(own, want) {
		t.Fatalf("timedAnomaly = %+v, want %+v", own, want)
	}
	waits[0].Detail = "changed"
	if own.Affected[0].Waiting[0].Detail != "build" {
		t.Error("timedAnomaly shares its waits with the fact")
	}
	shared := timedAnomaly(CauseSandboxCapacity, affected)
	stopping := timedAnomaly(CauseSandboxBackend, affected)

	const limit = 30 * time.Minute
	cases := []struct {
		name             string
		a                Anomaly
		waited           time.Duration
		found, candidate bool
	}{
		{"own key over the limit", own, limit + time.Second, true, false},
		{"shared key over the limit", shared, limit + time.Second, true, false},
		{"dispatch-stopping key over the limit", stopping, limit + time.Second, false, true},
		{"own key at the limit", own, limit, false, false},
		{"shared key at the limit", shared, limit, false, true},
		{"own key below the limit", own, time.Minute, false, false},
		{"shared key below the limit", shared, 0, false, true},
		{"dispatch-stopping key below the limit", stopping, 0, false, true},
	}
	for _, c := range cases {
		var res TimedResult
		timedDueOrCandidate(&res, c.a, c.waited, limit)
		if got := len(res.Found) == 1 && reflect.DeepEqual(res.Found[0], c.a); got != c.found || len(res.Found) > 1 {
			t.Errorf("%s: Found = %+v, want found %v", c.name, res.Found, c.found)
		}
		if got := len(res.Candidates) == 1 && reflect.DeepEqual(res.Candidates[0], c.a); got != c.candidate || len(res.Candidates) > 1 {
			t.Errorf("%s: Candidates = %+v, want candidate %v", c.name, res.Candidates, c.candidate)
		}
		if res.Propose != nil || res.Clear != nil {
			t.Errorf("%s: runs changed: %+v", c.name, res)
		}
	}
}
