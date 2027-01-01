package command

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync/atomic"

	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/output"
)

// reachability wraps the sandbox module and notes whether its last call that goes to the backend
// could reach it.
type reachability struct {
	sandbox.Sandboxes
	down atomic.Bool
}

func (r *reachability) note(err error) {
	r.down.Store(errors.Is(err, sandbox.ErrRuntimeUnavailable))
}

func (r *reachability) Run(ctx context.Context, id string, spec sandbox.CommandSpec) (sandbox.Command, error) {
	cmd, err := r.Sandboxes.Run(ctx, id, spec)
	r.note(err)
	return cmd, err
}

func (r *reachability) Command(ctx context.Context, id string) (sandbox.Command, error) {
	cmd, err := r.Sandboxes.Command(ctx, id)
	r.note(err)
	return cmd, err
}

func (r *reachability) Commands(ctx context.Context, id string, q sandbox.CommandQuery) ([]sandbox.Command, error) {
	cmds, err := r.Sandboxes.Commands(ctx, id, q)
	r.note(err)
	return cmds, err
}

func (r *reachability) Output(ctx context.Context, id string, q sandbox.OutputQuery) (sandbox.OutputReader, error) {
	rd, err := r.Sandboxes.Output(ctx, id, q)
	r.note(err)
	return rd, err
}

// Get returns the record of the command, its fetch records, the saved end and gaps of each stream
// and whether the backend is reachable, as exec.Commands.Get.
func (s *Service) Get(ctx context.Context, id ids.CommandID) (exec.CommandInfo, error) {
	tid, ok := tenant.FromContext(ctx)
	if !ok {
		return exec.CommandInfo{}, fmt.Errorf("command: get: %w", tenant.ErrNoTenantInContext)
	}
	rec, err := s.records.Command(ctx, id)
	if err != nil {
		return exec.CommandInfo{}, err
	}
	fetches, err := s.records.Fetches(ctx, []ids.CommandID{id})
	if err != nil {
		return exec.CommandInfo{}, err
	}
	return s.describe(tid, rec, fetches[id])
}

// List returns the commands of the sandbox in creation order after q.After, as exec.Commands.List.
// Only exec's records appear. An After that names no command of the sandbox is exec.ErrInvalidRequest.
func (s *Service) List(ctx context.Context, ref exec.SandboxRef, q exec.CommandQuery) ([]exec.CommandInfo, error) {
	tid, ok := tenant.FromContext(ctx)
	if !ok {
		return nil, fmt.Errorf("command: list: %w", tenant.ErrNoTenantInContext)
	}
	if err := ref.Validate(); err != nil {
		return nil, err
	}
	sb, err := s.sandboxOf(ctx, ref)
	if err != nil {
		return nil, err
	}
	if err = q.Validate(); err != nil {
		return nil, err
	}
	recs, err := s.records.ListCommands(ctx, sb.ID, q)
	if errors.Is(err, exec.ErrNoSuchCommand) {
		return nil, fmt.Errorf("%w: After names no command of the sandbox", exec.ErrInvalidRequest)
	}
	if err != nil {
		return nil, err
	}
	if len(recs) == 0 {
		return nil, nil
	}
	want := make([]ids.CommandID, len(recs))
	for i, r := range recs {
		want[i] = r.ID
	}
	fetches, err := s.records.Fetches(ctx, want)
	if err != nil {
		return nil, err
	}
	out := make([]exec.CommandInfo, len(recs))
	for i, r := range recs {
		if out[i], err = s.describe(tid, r, fetches[r.ID]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// describe makes the caller's view of a record. A stream file with a corrupt record fails the call
// with an error that matches no sentinel.
func (s *Service) describe(tid tenant.ID, r Record, fetches []Fetch) (exec.CommandInfo, error) {
	info := exec.CommandInfo{
		ID:               r.ID,
		Sandbox:          r.Sandbox,
		Project:          r.Project,
		Key:              r.Key,
		Origin:           r.Origin,
		Argv:             slices.Clone(r.Argv),
		Dir:              r.Dir,
		Env:              maps.Clone(r.Env),
		Credentials:      slices.Clone(r.Credentials),
		KeepStdin:        r.KeepStdin,
		Timeout:          r.Timeout,
		MainClone:        r.MainClone,
		State:            r.State,
		CreatedAt:        r.CreatedAt,
		StartedAt:        r.StartedAt,
		FinishedAt:       r.FinishedAt,
		Reason:           r.Reason,
		ExitCode:         r.ExitCode,
		ConfirmedStarted: r.ConfirmedStarted,
		LastOutputAt:     r.LastOutputAt,
		BackendReachable: !s.reach.down.Load(),
	}
	for _, f := range fetches {
		info.Fetches = append(info.Fetches, exec.CredentialFetch{At: f.At, Names: slices.Clone(f.Names), OK: f.OK, Missing: slices.Clone(f.Missing)})
	}
	if t := s.trackers.get(trackKey{tenant: tid, id: r.ID}); t != nil {
		t.mu.Lock()
		last, reachable := t.lastOutput, t.reachable
		t.mu.Unlock()
		if !last.IsZero() && (info.LastOutputAt == nil || last.After(*info.LastOutputAt)) {
			info.LastOutputAt = &last
		}
		info.BackendReachable = reachable
	}
	var err error
	if info.Stdout, err = s.streamInfo(tid, r.ID, exec.Stdout); err != nil {
		return exec.CommandInfo{}, err
	}
	if info.Stderr, err = s.streamInfo(tid, r.ID, exec.Stderr); err != nil {
		return exec.CommandInfo{}, err
	}
	return info, nil
}

// streamInfo is the saved end and the gaps of a stream; a stream without a file is empty.
func (s *Service) streamInfo(tid tenant.ID, id ids.CommandID, name exec.Stream) (exec.StreamInfo, error) {
	in, err := s.output.Info(output.Key{Tenant: string(tid), Command: string(id), Stream: string(name)})
	if errors.Is(err, output.ErrNotExist) {
		return exec.StreamInfo{}, nil
	}
	if err != nil {
		return exec.StreamInfo{}, fmt.Errorf("command: the %s of %s: %w", name, id, err)
	}
	out := exec.StreamInfo{End: in.End}
	for _, g := range in.Gaps {
		out.Gaps = append(out.Gaps, exec.Gap{From: g.From, To: g.To})
	}
	return out, nil
}
