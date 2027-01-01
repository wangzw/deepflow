package reconcile

import (
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// LeftoverSandboxes returns the listed sandboxes of s to destroy, sorted by id,
// each once: a sandbox whose record says it was destroyed more than grace
// before s.Now, and a sandbox with a valid record whose sessions in
// s.Agent.Sessions have all ended, the latest more than grace before s.Now.
// A sandbox used by a session that has not ended, or by the session of a run
// in progress, is never returned; neither is one no record names, and nothing
// is returned while the backend is unreachable.
func LeftoverSandboxes(s Snapshot, grace time.Duration) []ids.SandboxID {
	if !s.Sandboxes.BackendReachable {
		return nil
	}
	ended := make(map[ids.SandboxID]time.Time)
	inUse := make(map[ids.SandboxID]bool)
	sandboxOf := make(map[string]ids.SandboxID, len(s.Agent.Sessions))
	for _, f := range s.Agent.Sessions {
		sandboxOf[f.Object.ID] = f.Sandbox
		switch {
		case f.EndedAt == nil:
			inUse[f.Sandbox] = true
		case f.EndedAt.After(ended[f.Sandbox]):
			ended[f.Sandbox] = *f.EndedAt
		}
	}
	for _, r := range s.Agent.Runs {
		if sb, ok := sandboxOf[string(r.Session)]; ok {
			inUse[sb] = true
		}
	}
	var out []ids.SandboxID
	for _, b := range s.Sandboxes.Sandboxes {
		if inUse[b.ID] {
			continue
		}
		var since time.Time
		switch b.State {
		case SandboxRecordDestroyed:
			if b.DestroyedAt != nil {
				since = *b.DestroyedAt
			}
		case SandboxRecordValid:
			since = ended[b.ID]
		}
		if !since.IsZero() && s.Now.Sub(since) > grace {
			out = append(out, b.ID)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}
