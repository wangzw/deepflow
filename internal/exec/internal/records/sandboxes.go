package records

import (
	"context"
	"errors"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/lifecycle"
	"github.com/wangzw/deepflow/internal/exec/internal/store"
)

// Sandboxes is lifecycle.Records over exec's store. Safe for concurrent use.
type Sandboxes struct{ h *gorm.DB }

var _ lifecycle.Records = (*Sandboxes)(nil)

// NewSandboxes returns the sandbox records on the database handle h.
func NewSandboxes(h *gorm.DB) *Sandboxes { return &Sandboxes{h: h} }

// Update runs fn in one write transaction, committed when fn returns nil and
// rolled back otherwise, and returns fn's error as it is.
func (s *Sandboxes) Update(ctx context.Context, fn func(ctx context.Context, tx lifecycle.RecordTx) error) error {
	return db.Transact(ctx, s.h, func(ctx context.Context, tx *gorm.DB) error {
		return fn(ctx, sandboxTx{ctx: ctx, tx: tx})
	})
}

// View runs fn in one read-only transaction and returns fn's error as it is.
func (s *Sandboxes) View(ctx context.Context, fn func(ctx context.Context, tx lifecycle.RecordTx) error) error {
	return dbtx.ReadOnly(ctx, s.h, nil, func(tx *gorm.DB) error {
		return fn(ctx, sandboxTx{ctx: ctx, tx: tx})
	})
}

// sandboxTx is one transaction of Sandboxes; ctx carries the tenant of every
// statement.
type sandboxTx struct {
	ctx context.Context
	tx  *gorm.DB
}

func (t sandboxTx) CreateSandbox(s lifecycle.SandboxRecord) (lifecycle.SandboxRecord, bool, error) {
	got, created, err := store.CreateSandbox(t.ctx, t.tx, store.Sandbox{
		ID:          s.ID,
		Key:         s.Key,
		Project:     s.Project,
		Kind:        s.Kind,
		Labels:      s.Labels,
		Declaration: s.Declaration,
		CreatedAt:   s.CreatedAt,
	})
	return sandboxRecord(got), created, lifecycleErr(err)
}

func (t sandboxTx) GetSandbox(id ids.SandboxID) (lifecycle.SandboxRecord, error) {
	got, err := store.GetSandbox(t.ctx, t.tx, id)
	return sandboxRecord(got), lifecycleErr(err)
}

func (t sandboxTx) DedicatedSandbox(project ids.ProjectID) (lifecycle.SandboxRecord, error) {
	got, err := store.DedicatedSandbox(t.ctx, t.tx, project)
	return sandboxRecord(got), lifecycleErr(err)
}

func (t sandboxTx) SandboxByBackend(backendID string) (lifecycle.SandboxRecord, error) {
	got, err := store.SandboxByBackend(t.ctx, t.tx, backendID)
	return sandboxRecord(got), lifecycleErr(err)
}

func (t sandboxTx) Backends(id ids.SandboxID) ([]lifecycle.BackendRecord, error) {
	got, err := store.Backends(t.ctx, t.tx, id)
	if err != nil {
		return nil, lifecycleErr(err)
	}
	out := make([]lifecycle.BackendRecord, len(got))
	for i, b := range got {
		out[i] = lifecycle.BackendRecord{Seq: b.Seq, BackendID: b.BackendID, CreatedAt: b.CreatedAt, RetiredAt: b.RetiredAt}
	}
	return out, nil
}

func (t sandboxTx) SetBackend(id ids.SandboxID, backendID string, at time.Time) error {
	return lifecycleErr(store.SetBackend(t.ctx, t.tx, id, backendID, at))
}

func (t sandboxTx) SetSigner(id ids.SandboxID, commandID string) error {
	return lifecycleErr(store.SetSigner(t.ctx, t.tx, id, commandID))
}

func (t sandboxTx) TransitionSandbox(id ids.SandboxID, from []lifecycle.RecordState, to lifecycle.RecordState, at time.Time) error {
	states := make([]store.SandboxState, len(from))
	for i, s := range from {
		states[i] = store.SandboxState(s)
	}
	return lifecycleErr(store.TransitionSandbox(t.ctx, t.tx, id, states, store.SandboxState(to), at))
}

func (t sandboxTx) BeginSuspend(id ids.SandboxID) error {
	return lifecycleErr(store.BeginSuspend(t.ctx, t.tx, id))
}

// EndUnfinishedCommands fails with exec.ErrNoSuchSandbox for an unknown or
// empty sandbox id, for which the store would read every sandbox's commands.
func (t sandboxTx) EndUnfinishedCommands(sandbox ids.SandboxID, at time.Time) (int, error) {
	if _, err := store.GetSandbox(t.ctx, t.tx, sandbox); err != nil {
		return 0, lifecycleErr(err)
	}
	unfinished, err := store.UnfinishedCommands(t.ctx, t.tx, sandbox)
	if err != nil {
		return 0, err
	}
	finished, reason := exec.CommandFinished, exec.EndSandboxDestroyed
	for _, c := range unfinished {
		_, err = store.UpdateCommand(t.ctx, t.tx, c.ID, []exec.CommandState{c.State},
			store.CommandUpdate{State: &finished, Reason: &reason, FinishedAt: &at})
		if err != nil {
			return 0, lifecycleErr(err)
		}
	}
	return len(unfinished), nil
}

func sandboxRecord(s store.Sandbox) lifecycle.SandboxRecord {
	return lifecycle.SandboxRecord{
		ID:              s.ID,
		Key:             s.Key,
		Project:         s.Project,
		Kind:            s.Kind,
		Labels:          s.Labels,
		Declaration:     s.Declaration,
		State:           lifecycle.RecordState(s.State),
		CreatedAt:       s.CreatedAt,
		RunningSince:    s.RunningSince,
		SuspendedAt:     s.SuspendedAt,
		DestroyedAt:     s.DestroyedAt,
		BackendID:       s.BackendID,
		SignerCommandID: s.SignerCommandID,
	}
}

func lifecycleErr(err error) error {
	var se *store.StateError
	if errors.As(err, &se) {
		return &lifecycle.StateError{Record: se.Record, State: se.State}
	}
	return err
}
