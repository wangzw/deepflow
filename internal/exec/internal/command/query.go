package command

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/output"
)

// backendNow asks the sandbox module's Pinger whether the backend is reachable, at most once per query,
// for the commands whose output is not being read.
type backendNow struct {
	ctx    context.Context
	pinger sandbox.Pinger
	asked  bool
	up     bool
}

func (b *backendNow) reachable() bool {
	if !b.asked {
		b.up, b.asked = b.pinger.Ping(b.ctx) == nil, true
	}
	return b.up
}

// Get returns the record of the command, its fetch records, the saved end and gaps of each stream
// and whether the backend is reachable, as exec.Commands.Get. For a command whose output is being
// read, the backend is reachable when its last read worked; for any other command the sandbox
// module's Pinger is asked.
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
	return s.describe(tid, rec, fetches[id], &backendNow{ctx: ctx, pinger: s.pinger})
}

// List returns the commands of the sandbox in creation order after q.After, as exec.Commands.List.
// Only exec's records appear. An After that names no command of the sandbox is exec.ErrInvalidRequest.
// Whether the backend is reachable is found as Get finds it, with the Pinger asked at most once.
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
	now := &backendNow{ctx: ctx, pinger: s.pinger}
	out := make([]exec.CommandInfo, len(recs))
	for i, r := range recs {
		if out[i], err = s.describe(tid, r, fetches[r.ID], now); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// describe makes the caller's view of a record; now answers whether the backend is reachable for a
// command whose output is not being read. A stream file with a corrupt record fails the call with an
// error that matches no sentinel.
func (s *Service) describe(tid tenant.ID, r Record, fetches []Fetch, now *backendNow) (exec.CommandInfo, error) {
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
	} else {
		info.BackendReachable = now.reachable()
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
		return exec.StreamInfo{}, outputFailure("reading", id, string(name), err)
	}
	out := exec.StreamInfo{End: in.End}
	for _, g := range in.Gaps {
		out.Gaps = append(out.Gaps, exec.Gap{From: g.From, To: g.To})
	}
	return out, nil
}
