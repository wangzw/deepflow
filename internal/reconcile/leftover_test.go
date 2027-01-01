package reconcile_test

import (
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// TestLeftoverSandboxes checks that a listed sandbox is left over only when
// its destroyed record or its ended session lies more than the grace back,
// never when no record names it and never while the backend is unreachable,
// and that the result is sorted with each sandbox once.
func TestLeftoverSandboxes(t *testing.T) {
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	const grace = 10 * time.Minute
	past, within := now.Add(-grace-time.Nanosecond), now.Add(-grace)
	sandbox := func(id ids.SandboxID, state reconcile.SandboxRecordState, destroyedAt *time.Time) reconcile.SandboxFact {
		return reconcile.SandboxFact{ID: id, Label: "label-" + string(id), State: state, DestroyedAt: destroyedAt}
	}
	destroyed := func(id ids.SandboxID, at time.Time) reconcile.SandboxFact {
		return sandbox(id, reconcile.SandboxRecordDestroyed, &at)
	}
	valid := func(id ids.SandboxID) reconcile.SandboxFact { return sandbox(id, reconcile.SandboxRecordValid, nil) }
	session := func(sb ids.SandboxID, ended *time.Time) reconcile.SessionFact {
		return reconcile.SessionFact{
			Object: reconcile.Object{Project: "p1", Kind: reconcile.ObjectSession, ID: "s-" + string(sb)},
			Kind:   "engineer", State: "idle", EndedAt: ended, Sandbox: sb,
		}
	}

	cases := []struct {
		name        string
		unreachable bool
		sandboxes   []reconcile.SandboxFact
		sessions    []reconcile.SessionFact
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
				Agent:     reconcile.AgentFacts{Sessions: tc.sessions},
				Sandboxes: reconcile.SandboxFacts{Sandboxes: tc.sandboxes, BackendReachable: !tc.unreachable},
			}
			if got := reconcile.LeftoverSandboxes(s, grace); !slices.Equal(got, tc.want) {
				t.Errorf("LeftoverSandboxes = %v, want %v", got, tc.want)
			}
		})
	}
}
