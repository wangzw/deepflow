package reconcile

import (
	"context"
	"errors"
	"fmt"
	"sort"
)

// collectSandboxes lists the sandboxes of the backend, ordered by id. An
// unreachable backend is not an error: the result has BackendReachable false
// and no sandboxes. Any other source error is returned wrapped.
func collectSandboxes(ctx context.Context, source SandboxSource) (SandboxFacts, error) {
	listed, err := source.List(ctx)
	if errors.Is(err, ErrSandboxBackendUnreachable) {
		return SandboxFacts{}, nil
	}
	if err != nil {
		return SandboxFacts{}, fmt.Errorf("reconcile: sandboxes: %w", err)
	}
	sandboxes := append([]SandboxFact(nil), listed...)
	sort.SliceStable(sandboxes, func(i, j int) bool { return sandboxes[i].ID < sandboxes[j].ID })
	return SandboxFacts{Sandboxes: sandboxes, BackendReachable: true}, nil
}
