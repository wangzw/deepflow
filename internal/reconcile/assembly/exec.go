package assembly

import (
	"context"
	"errors"
	"fmt"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/reconcile"
)

var _ reconcile.SandboxSource = (*sandboxSource)(nil)

// sandboxSource is reconcile's SandboxSource over exec's sandboxes.
type sandboxSource struct{ sandboxes exec.Sandboxes }

func newSandboxSource(s exec.Sandboxes) *sandboxSource { return &sandboxSource{sandboxes: s} }

var recordStates = map[exec.RecordStatus]reconcile.SandboxRecordState{
	exec.RecordValid: reconcile.SandboxRecordValid, exec.RecordDestroyed: reconcile.SandboxRecordDestroyed,
	exec.RecordNone: reconcile.SandboxRecordNone,
}

// List lists every sandbox of the backend. A sandbox no record names has the
// sandbox module's id as its id; every sandbox has it as its label. An
// unreachable backend gives reconcile.ErrSandboxBackendUnreachable, any other
// failure exec's error unchanged; a listing that cannot be converted fails
// the list with an error naming the sandbox.
func (s *sandboxSource) List(ctx context.Context) ([]reconcile.SandboxFact, error) {
	listed, err := s.sandboxes.List(ctx, exec.ListQuery{})
	if errors.Is(err, exec.ErrBackendUnavailable) {
		return nil, reconcile.ErrSandboxBackendUnreachable
	}
	if err != nil {
		return nil, err
	}
	return convertAll(listed, sandboxFact)
}

func sandboxFact(l exec.ListedSandbox) (reconcile.SandboxFact, error) {
	state, ok := recordStates[l.Record]
	if !ok {
		return reconcile.SandboxFact{}, fmt.Errorf("reconcile exec adapter: sandbox %s: unknown record status %q", l.BackendID, l.Record)
	}
	f := reconcile.SandboxFact{ID: l.ID, Label: l.BackendID, State: state}
	switch state {
	case reconcile.SandboxRecordNone:
		f.ID = ids.SandboxID(l.BackendID)
	case reconcile.SandboxRecordDestroyed:
		if l.DestroyedAt == nil || l.DestroyedAt.IsZero() {
			return reconcile.SandboxFact{}, fmt.Errorf("reconcile exec adapter: sandbox %s: destroyed without a time", l.ID)
		}
		f.DestroyedAt = instant(*l.DestroyedAt)
	}
	return f, nil
}

// Destroy destroys the sandbox through exec, which counts a sandbox already
// gone as success, and returns exec's error unchanged.
func (s *sandboxSource) Destroy(ctx context.Context, id ids.SandboxID) error {
	return s.sandboxes.Destroy(ctx, id)
}
