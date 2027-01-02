package exectest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

const defaultBackendIDFormat = "fake-backend-%d"

type sandboxRec struct {
	id  ids.SandboxID
	req exec.CreateRequest
	// state is what exec's record says; backendState is what the sandbox module has, while present.
	state        exec.SandboxState
	backendState exec.SandboxState
	present      bool
	backendID    string
	rebuilds     int
	createdAt    time.Time
	runningSince *time.Time
	suspendedAt  *time.Time
	destroyedAt  *time.Time
}

// SandboxRecord is what the Fake holds about a sandbox, for inspection.
type SandboxRecord struct {
	ID        ids.SandboxID
	Request   exec.CreateRequest
	State     exec.SandboxState
	BackendID string
	// Rebuilds counts how often a lost sandbox was rebuilt by Resume.
	Rebuilds int
}

func cloneCreate(r exec.CreateRequest) exec.CreateRequest {
	r.Labels = cloneMap(r.Labels)
	r.Declaration.Mounts = slices.Clone(r.Declaration.Mounts)
	r.Declaration.Env = cloneMap(r.Declaration.Env)
	return r
}

func sameCreate(a, b exec.CreateRequest) bool {
	return a.Key == b.Key && a.Project == b.Project && a.Kind == b.Kind &&
		maps.Equal(a.Labels, b.Labels) &&
		a.Declaration.Image == b.Declaration.Image &&
		slices.Equal(a.Declaration.Mounts, b.Declaration.Mounts) &&
		maps.Equal(a.Declaration.Env, b.Declaration.Env)
}

func (f *Fake) newBackendID() string {
	f.backendCounter++
	return fmt.Sprintf(defaultBackendIDFormat, f.backendCounter)
}

func (f *Fake) sandboxByID(id ids.SandboxID) *sandboxRec {
	for _, s := range f.sandboxes {
		if s.id == id {
			return s
		}
	}
	return nil
}

func (f *Fake) resolve(ref exec.SandboxRef) (*sandboxRec, error) {
	if ref.ID != "" {
		if s := f.sandboxByID(ref.ID); s != nil {
			return s, nil
		}
		return nil, fmt.Errorf("%w: %s", exec.ErrNoSuchSandbox, ref.ID)
	}
	for _, s := range f.sandboxes {
		if s.req.Kind == exec.KindDedicated && s.req.Project == ref.DedicatedOf && s.state != exec.SandboxDestroyed {
			return s, nil
		}
	}
	return nil, fmt.Errorf("%w: no dedicated sandbox of project %s", exec.ErrNoSuchSandbox, ref.DedicatedOf)
}

func (f *Fake) unfinished(id ids.SandboxID) bool {
	for _, c := range f.commands {
		if c.info.Sandbox == id && c.info.State != exec.CommandFinished {
			return true
		}
	}
	return false
}

func (f *Fake) setRunning(s *sandboxRec) {
	now := f.now()
	s.state = exec.SandboxRunning
	s.backendState = exec.SandboxRunning
	s.runningSince = &now
	s.suspendedAt = nil
}

type sandboxesView struct{ f *Fake }

func (v sandboxesView) Create(_ context.Context, r exec.CreateRequest) (ids.SandboxID, error) {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := r.Validate(); err != nil {
		f.calls = append(f.calls, MethodCreate)
		return "", err
	}
	if err := f.enter(MethodCreate); err != nil {
		return "", err
	}
	if r.Project != "" && !f.projects[r.Project] {
		return "", fmt.Errorf("%w: %s", exec.ErrNoSuchProject, r.Project)
	}
	for _, s := range f.sandboxes {
		if s.req.Key != r.Key {
			continue
		}
		if !sameCreate(s.req, r) {
			return "", fmt.Errorf("%w: sandbox key %s", exec.ErrIdempotencyConflict, r.Key)
		}
		switch s.state {
		case exec.SandboxDestroyed:
			return "", fmt.Errorf("%w: %s", exec.ErrSandboxDestroyed, s.id)
		case exec.SandboxSuspended:
			if f.unreachable {
				return "", exec.ErrBackendUnavailable
			}
			f.rebuildIfLost(s)
			f.setRunning(s)
			f.notify()
		}
		return s.id, nil
	}
	if f.unreachable {
		return "", exec.ErrBackendUnavailable
	}
	if r.Kind == exec.KindDedicated {
		for _, s := range f.sandboxes {
			if s.req.Kind == exec.KindDedicated && s.req.Project == r.Project && s.state != exec.SandboxDestroyed {
				return "", fmt.Errorf("%w: project %s", exec.ErrDedicatedExists, r.Project)
			}
		}
	}
	s := &sandboxRec{
		id:        ids.New[ids.SandboxID](),
		req:       cloneCreate(r),
		present:   true,
		backendID: f.newBackendID(),
		createdAt: f.now(),
	}
	f.setRunning(s)
	f.sandboxes = append(f.sandboxes, s)
	f.notify()
	return s.id, nil
}

// rebuildIfLost makes a lost sandbox a new backend sandbox; the caller holds f.mu.
func (f *Fake) rebuildIfLost(s *sandboxRec) {
	if s.present {
		return
	}
	s.present = true
	s.backendID = f.newBackendID()
	s.rebuilds++
}

func (v sandboxesView) Resume(_ context.Context, ref exec.SandboxRef) error {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := ref.Validate(); err != nil {
		f.calls = append(f.calls, MethodResume)
		return err
	}
	if err := f.enter(MethodResume); err != nil {
		return err
	}
	s, err := f.resolve(ref)
	if err != nil {
		return err
	}
	switch s.state {
	case exec.SandboxDestroyed:
		return fmt.Errorf("%w: %s", exec.ErrSandboxDestroyed, s.id)
	case exec.SandboxRunning:
		return nil
	}
	if f.unreachable {
		return exec.ErrBackendUnavailable
	}
	f.rebuildIfLost(s)
	f.setRunning(s)
	f.notify()
	return nil
}

func (v sandboxesView) Suspend(_ context.Context, ref exec.SandboxRef) error {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := ref.Validate(); err != nil {
		f.calls = append(f.calls, MethodSuspend)
		return err
	}
	if err := f.enter(MethodSuspend); err != nil {
		return err
	}
	s, err := f.resolve(ref)
	if err != nil {
		return err
	}
	switch s.state {
	case exec.SandboxDestroyed:
		return fmt.Errorf("%w: %s", exec.ErrSandboxDestroyed, s.id)
	case exec.SandboxSuspended:
		return nil
	}
	if f.unfinished(s.id) {
		return fmt.Errorf("%w: %s", exec.ErrCommandsRunning, s.id)
	}
	if f.unreachable {
		return exec.ErrBackendUnavailable
	}
	now := f.now()
	s.state = exec.SandboxSuspended
	s.backendState = exec.SandboxSuspended
	s.suspendedAt = &now
	s.runningSince = nil
	f.notify()
	return nil
}

func (v sandboxesView) Destroy(_ context.Context, id ids.SandboxID) error {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodDestroy); err != nil {
		return err
	}
	s := f.sandboxByID(id)
	if s == nil {
		return fmt.Errorf("%w: %s", exec.ErrNoSuchSandbox, id)
	}
	return f.destroy(s)
}

func (v sandboxesView) DestroyDedicated(_ context.Context, project ids.ProjectID) error {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	ref := exec.DedicatedOf(project)
	if err := ref.Validate(); err != nil {
		f.calls = append(f.calls, MethodDestroyDedicated)
		return err
	}
	if err := f.enter(MethodDestroyDedicated); err != nil {
		return err
	}
	s, err := f.resolve(ref)
	if errors.Is(err, exec.ErrNoSuchSandbox) {
		return nil
	}
	if err != nil {
		return err
	}
	return f.destroy(s)
}

// destroy records the sandbox destroyed, ends its unfinished commands and, unless the backend is
// unreachable, removes it from the sandbox module; the caller holds f.mu.
func (f *Fake) destroy(s *sandboxRec) error {
	if s.state != exec.SandboxDestroyed {
		now := f.now()
		s.state = exec.SandboxDestroyed
		s.destroyedAt = &now
		s.runningSince = nil
		s.suspendedAt = nil
		for _, c := range f.commands {
			if c.info.Sandbox == s.id && c.info.State != exec.CommandFinished {
				f.finish(c, exec.EndSandboxDestroyed, nil)
			}
		}
		f.notify()
	}
	if f.unreachable {
		return exec.ErrBackendUnavailable
	}
	s.present = false
	return nil
}

func (v sandboxesView) List(_ context.Context, q exec.ListQuery) ([]exec.ListedSandbox, error) {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := q.Validate(); err != nil {
		f.calls = append(f.calls, MethodListSandboxes)
		return nil, err
	}
	if err := f.enter(MethodListSandboxes); err != nil {
		return nil, err
	}
	if f.unreachable {
		return nil, exec.ErrBackendUnavailable
	}
	var out []exec.ListedSandbox
	for _, s := range f.sandboxes {
		if !s.present || !matches(s.req.Labels, q.Labels) || (q.Project != "" && s.req.Project != q.Project) {
			continue
		}
		rec := exec.RecordValid
		if s.state == exec.SandboxDestroyed {
			rec = exec.RecordDestroyed
		}
		out = append(out, exec.ListedSandbox{
			Record:       rec,
			ID:           s.id,
			BackendID:    s.backendID,
			Project:      s.req.Project,
			Kind:         s.req.Kind,
			Labels:       cloneMap(s.req.Labels),
			State:        s.backendState,
			CreatedAt:    s.createdAt,
			RunningSince: cloneTime(s.runningSince),
			SuspendedAt:  cloneTime(s.suspendedAt),
			DestroyedAt:  cloneTime(s.destroyedAt),
		})
	}
	for _, l := range f.foreign {
		if q.Project == "" && matches(l.Labels, q.Labels) {
			out = append(out, cloneListed(l))
		}
	}
	return out, nil
}

func matches(have, want map[string]string) bool {
	for k, v := range want {
		if got, ok := have[k]; !ok || got != v {
			return false
		}
	}
	return true
}

func cloneListed(l exec.ListedSandbox) exec.ListedSandbox {
	l.Labels = cloneMap(l.Labels)
	l.RunningSince = cloneTime(l.RunningSince)
	l.SuspendedAt = cloneTime(l.SuspendedAt)
	l.DestroyedAt = cloneTime(l.DestroyedAt)
	return l
}

// SeedBackendSandbox adds a sandbox the sandbox module has and exec has no record of. Record is set to
// exec.RecordNone, and ID, Project and Kind are cleared.
func (f *Fake) SeedBackendSandbox(l exec.ListedSandbox) {
	f.mu.Lock()
	defer f.mu.Unlock()
	l = cloneListed(l)
	l.Record = exec.RecordNone
	l.ID, l.Project, l.Kind = "", "", ""
	f.foreign = append(f.foreign, l)
}

// LoseSandbox makes the sandbox module lose the sandbox's instance: the sandbox is suspended, its
// unfinished commands end lost, and a command that was never confirmed as started stays marked so. The
// next Resume rebuilds the sandbox.
func (f *Fake) LoseSandbox(id ids.SandboxID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.sandboxByID(id)
	if s == nil {
		return fmt.Errorf("%w: %s", errUnknownID, id)
	}
	if s.state == exec.SandboxDestroyed {
		return fmt.Errorf("exectest: sandbox %s is destroyed", id)
	}
	now := f.now()
	s.state = exec.SandboxSuspended
	s.backendState = exec.SandboxSuspended
	s.suspendedAt = &now
	s.runningSince = nil
	s.present = false
	for _, c := range f.commands {
		if c.info.Sandbox == id && c.info.State != exec.CommandFinished {
			f.finish(c, exec.EndLost, nil)
		}
	}
	f.notify()
	return nil
}

// SandboxRecord returns what the Fake holds about a sandbox.
func (f *Fake) SandboxRecord(id ids.SandboxID) (SandboxRecord, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.sandboxByID(id)
	if s == nil {
		return SandboxRecord{}, false
	}
	return s.record(), true
}

// SandboxRecords returns every sandbox in creation order.
func (f *Fake) SandboxRecords() []SandboxRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]SandboxRecord, len(f.sandboxes))
	for i, s := range f.sandboxes {
		out[i] = s.record()
	}
	return out
}

func (s *sandboxRec) record() SandboxRecord {
	return SandboxRecord{ID: s.id, Request: cloneCreate(s.req), State: s.state, BackendID: s.backendID, Rebuilds: s.rebuilds}
}
