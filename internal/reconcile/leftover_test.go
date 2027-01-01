package reconcile_test

import (
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// TestLeftoverSandboxes checks that a listed sandbox is left over only when
// its destroyed record, or the latest end of the sessions that used it, lies
// more than the grace back, never while a session that has not ended or a run
// in progress uses it, never when no record names it and never while the
// backend is unreachable, and that the result is sorted with each sandbox
// once.
func TestLeftoverSandboxes(t *testing.T) {
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	const grace = 10 * time.Minute
	past, within, longPast := now.Add(-grace-time.Nanosecond), now.Add(-grace), now.Add(-time.Hour)
	sandbox := func(id ids.SandboxID, state reconcile.SandboxRecordState, destroyedAt *time.Time) reconcile.SandboxFact {
		return reconcile.SandboxFact{ID: id, Label: "label-" + string(id), State: state, DestroyedAt: destroyedAt}
	}
	destroyed := func(id ids.SandboxID, at time.Time) reconcile.SandboxFact {
		return sandbox(id, reconcile.SandboxRecordDestroyed, &at)
	}
	valid := func(id ids.SandboxID) reconcile.SandboxFact { return sandbox(id, reconcile.SandboxRecordValid, nil) }
	sessionOf := func(id string, sb ids.SandboxID, ended *time.Time) reconcile.SessionFact {
		return reconcile.SessionFact{
			Object: reconcile.Object{Project: "p1", Kind: reconcile.ObjectSession, ID: id},
			Kind:   "engineer", State: "idle", EndedAt: ended, Sandbox: sb,
		}
	}
	session := func(sb ids.SandboxID, ended *time.Time) reconcile.SessionFact {
		return sessionOf("s-"+string(sb), sb, ended)
	}

	cases := []struct {
		name        string
		unreachable bool
		sandboxes   []reconcile.SandboxFact
		sessions    []reconcile.SessionFact
		runs        []reconcile.RunFact
		want        []ids.SandboxID
	}{
		{name: "destroyed past the grace", sandboxes: []reconcile.SandboxFact{destroyed("sb1", past)}, want: []ids.SandboxID{"sb1"}},
		{name: "destroyed within the grace", sandboxes: []reconcile.SandboxFact{destroyed("sb1", within)}},
		{
			name:      "session ended past the grace",
			sandboxes: []reconcile.SandboxFact{valid("sb1")},
			sessions:  []reconcile.SessionFact{session("sb1", &past)},
			want:      []ids.SandboxID{"sb1"},
		},
		{
			name:      "session ended within the grace",
			sandboxes: []reconcile.SandboxFact{valid("sb1")},
			sessions:  []reconcile.SessionFact{session("sb1", &within)},
		},
		{
			name:      "session not ended",
			sandboxes: []reconcile.SandboxFact{valid("sb1")},
			sessions:  []reconcile.SessionFact{session("sb1", nil)},
		},
		{
			name:      "another session not ended",
			sandboxes: []reconcile.SandboxFact{valid("sb1")},
			sessions:  []reconcile.SessionFact{sessionOf("s1", "sb1", &past), sessionOf("s2", "sb1", nil)},
		},
		{
			name:      "destroyed, a session not ended",
			sandboxes: []reconcile.SandboxFact{destroyed("sb1", past)},
			sessions:  []reconcile.SessionFact{sessionOf("s2", "sb1", nil)},
		},
		{
			name:      "session ended, its run in progress",
			sandboxes: []reconcile.SandboxFact{valid("sb1")},
			sessions:  []reconcile.SessionFact{sessionOf("s1", "sb1", &past)},
			runs:      []reconcile.RunFact{{ID: "r1", Project: "p1", Session: "s1", StartedAt: longPast}},
		},
		{
			name:      "latest of two ends within the grace",
			sandboxes: []reconcile.SandboxFact{valid("sb1")},
			sessions:  []reconcile.SessionFact{sessionOf("s1", "sb1", &within), sessionOf("s2", "sb1", &longPast)},
		},
		{
			name:      "latest of two ends past the grace",
			sandboxes: []reconcile.SandboxFact{valid("sb1")},
			sessions:  []reconcile.SessionFact{sessionOf("s1", "sb1", &past), sessionOf("s2", "sb1", &longPast)},
			runs:      []reconcile.RunFact{{ID: "r9", Project: "p1", Session: "s9", StartedAt: longPast}},
			want:      []ids.SandboxID{"sb1"},
		},
		{name: "dedicated sandbox", sandboxes: []reconcile.SandboxFact{valid("sb1")}},
		{
			name:      "no record",
			sandboxes: []reconcile.SandboxFact{sandbox("sb1", reconcile.SandboxRecordNone, &past)},
			sessions:  []reconcile.SessionFact{session("sb1", &past)},
		},
		{name: "backend unreachable", unreachable: true, sandboxes: []reconcile.SandboxFact{destroyed("sb1", past)}},
		{
			name:      "sorted, each once",
			sandboxes: []reconcile.SandboxFact{valid("sb3"), destroyed("sb2", within), destroyed("sb1", past), valid("sb3")},
			sessions:  []reconcile.SessionFact{session("sb3", &past)},
			want:      []ids.SandboxID{"sb1", "sb3"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := reconcile.Snapshot{
				Now:       now,
				Agent:     reconcile.AgentFacts{Sessions: tc.sessions, Runs: tc.runs},
				Sandboxes: reconcile.SandboxFacts{Sandboxes: tc.sandboxes, BackendReachable: !tc.unreachable},
			}
			if got := reconcile.LeftoverSandboxes(s, grace); !slices.Equal(got, tc.want) {
				t.Errorf("LeftoverSandboxes = %v, want %v", got, tc.want)
			}
		})
	}
}
