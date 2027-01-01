package reconcile

import (
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// LeftoverSandboxes returns the listed sandboxes of s to destroy, sorted by id,
// each once: a sandbox whose record says it was destroyed more than grace
// before s.Now, and a sandbox with a valid record whose session in
// s.Agent.Sessions ended more than grace before s.Now. A sandbox no record
// names is never returned, and nothing is while the backend is unreachable.
func LeftoverSandboxes(s Snapshot, grace time.Duration) []ids.SandboxID {
	if !s.Sandboxes.BackendReachable {
		return nil
	}
	ended := make(map[ids.SandboxID]time.Time)
	for _, f := range s.Agent.Sessions {
		if f.EndedAt != nil {
			ended[f.Sandbox] = *f.EndedAt
		}
	}
	var out []ids.SandboxID
	for _, b := range s.Sandboxes.Sandboxes {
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
