package store

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// listSeed holds sandboxes and commands with shared and distinct creation
// times, so that ties on the time are ordered by id.
type listSeed struct {
	ctx       context.Context
	db        *gorm.DB
	project   ids.ProjectID
	other     ids.ProjectID
	sandboxes []Sandbox
	commands  []Command
}

func seedLists(t *testing.T, ctx context.Context, db *gorm.DB) listSeed {
	t.Helper()
	fx := listSeed{ctx: ctx, db: db, project: ids.New[ids.ProjectID](), other: ids.New[ids.ProjectID]()}
	specs := []struct {
		key     ids.IdempotencyKey
		project ids.ProjectID
		kind    exec.SandboxKind
		at      time.Duration
		state   SandboxState
	}{
		{"s1", fx.project, exec.KindSession, 0, SandboxRunning},
		{"s2", fx.project, exec.KindDedicated, time.Minute, SandboxCreating},
		{"s3", fx.other, exec.KindSession, time.Minute, SandboxSuspended},
		{"s4", "", exec.KindSession, time.Minute, SandboxRunning},
		{"s5", fx.project, exec.KindSession, 2 * time.Minute, SandboxDestroyed},
	}
	for _, s := range specs {
		sb := newTestSandbox(s.key, s.project, s.kind)
		sb.CreatedAt = listEpoch.Add(s.at)
		sb.State = SandboxCreating
		sb = mustCreateSandbox(t, ctx, db, sb)
		if s.state != SandboxCreating {
			if err := TransitionSandbox(ctx, db, sb.ID, []SandboxState{SandboxCreating}, s.state, listEpoch); err != nil {
				t.Fatal(err)
			}
			sb.State = s.state
		}
		fx.sandboxes = append(fx.sandboxes, sb)
	}
	cmds := []struct {
		key    ids.IdempotencyKey
		sb     int
		origin exec.OriginID
		clone  string
		state  exec.CommandState
		at     time.Duration
	}{
		{"c1", 0, "o1", "/a", exec.CommandStarting, 0},
		{"c2", 0, "o2", "/b", exec.CommandStarting, time.Minute},
		{"c3", 3, "o1", "/a", exec.CommandStarting, time.Minute},
		{"c4", 3, "o1", "/a", exec.CommandStarting, time.Minute},
		{"c5", 0, "o2", "/b", exec.CommandStarting, 2 * time.Minute},
		{"c6", 0, "o1", "/b", exec.CommandStarting, time.Minute},
	}
	for _, c := range cmds {
		cmd := newTestCommand(c.key, fx.sandboxes[c.sb].ID, c.state)
		cmd.Project = fx.sandboxes[c.sb].Project
		cmd.Origin, cmd.MainClone = c.origin, c.clone
		cmd.CreatedAt = listEpoch.Add(c.at)
		fx.commands = append(fx.commands, mustInsertCommand(t, ctx, db, cmd))
	}
	return fx
}

func newestFirst[T any](in []T, keep func(T) bool, at func(T) time.Time, id func(T) string) []T {
	var out []T
	for _, v := range in {
		if keep(v) {
			out = append(out, v)
		}
	}
	slices.SortFunc(out, func(a, b T) int {
		switch {
		case at(a).After(at(b)):
			return -1
		case at(a).Before(at(b)):
			return 1
		}
		return -compareStrings(id(a), id(b))
	})
	return out
}

func (fx listSeed) wantSandboxes(keep func(Sandbox) bool) []Sandbox {
	return newestFirst(fx.sandboxes, keep, func(s Sandbox) time.Time { return s.CreatedAt }, func(s Sandbox) string { return string(s.ID) })
}

func (fx listSeed) wantCommands(keep func(Command) bool) []Command {
	return newestFirst(fx.commands, keep, func(c Command) time.Time { return c.CreatedAt }, func(c Command) string { return string(c.ID) })
}

func sandboxIDs(in []Sandbox) []ids.SandboxID {
	out := make([]ids.SandboxID, len(in))
	for i, s := range in {
		out[i] = s.ID
	}
	return out
}

func commandIDs(in []Command) []ids.CommandID {
	out := make([]ids.CommandID, len(in))
	for i, c := range in {
		out[i] = c.ID
	}
	return out
}

func TestListSandboxesFilters(t *testing.T) {
	tn := openTenants(t)
	fx := seedLists(t, tn.first, tn.db)
	cases := []struct {
		name string
		f    SandboxFilter
		keep func(Sandbox) bool
	}{
		{"all", SandboxFilter{}, func(Sandbox) bool { return true }},
		{"project", SandboxFilter{Project: fx.project}, func(s Sandbox) bool { return s.Project == fx.project }},
		{"kind", SandboxFilter{Kind: exec.KindDedicated}, func(s Sandbox) bool { return s.Kind == exec.KindDedicated }},
		{"state", SandboxFilter{State: SandboxRunning}, func(s Sandbox) bool { return s.State == SandboxRunning }},
		{"combined", SandboxFilter{Project: fx.project, Kind: exec.KindSession, State: SandboxDestroyed}, func(s Sandbox) bool {
			return s.Project == fx.project && s.Kind == exec.KindSession && s.State == SandboxDestroyed
		}},
		{"none", SandboxFilter{Project: fx.other, Kind: exec.KindDedicated}, func(Sandbox) bool { return false }},
	}
	for _, c := range cases {
		want := fx.wantSandboxes(c.keep)
		got, err := ListSandboxes(fx.ctx, fx.db, c.f, nil, 100)
		if err != nil || !slices.Equal(sandboxIDs(got), sandboxIDs(want)) {
			t.Errorf("%s: ListSandboxes = %v, %v; want %v", c.name, sandboxIDs(got), err, sandboxIDs(want))
		}
		if n, err := CountSandboxes(fx.ctx, fx.db, c.f); err != nil || n != len(want) {
			t.Errorf("%s: CountSandboxes = %d, %v; want %d", c.name, n, err, len(want))
		}
	}
	for _, limit := range []int{0, -1} {
		if _, err := ListSandboxes(fx.ctx, fx.db, SandboxFilter{}, nil, limit); !errors.Is(err, exec.ErrInvalidRequest) {
			t.Errorf("limit %d: error %v, want exec.ErrInvalidRequest", limit, err)
		}
	}
}

func TestListCommandsByFilters(t *testing.T) {
	tn := openTenants(t)
	fx := seedLists(t, tn.first, tn.db)
	from, to := listEpoch.Add(time.Minute), listEpoch.Add(2*time.Minute)
	cases := []struct {
		name string
		f    CommandFilter
		keep func(Command) bool
	}{
		{"all", CommandFilter{}, func(Command) bool { return true }},
		{"sandbox", CommandFilter{Sandbox: fx.sandboxes[0].ID}, func(c Command) bool { return c.Sandbox == fx.sandboxes[0].ID }},
		{"project", CommandFilter{Project: fx.project}, func(c Command) bool { return c.Project == fx.project }},
		{"state", CommandFilter{State: exec.CommandStarting}, func(Command) bool { return true }},
		{"origin", CommandFilter{Origin: "o2"}, func(c Command) bool { return c.Origin == "o2" }},
		{"main clone", CommandFilter{MainClone: "/a"}, func(c Command) bool { return c.MainClone == "/a" }},
		{"from inclusive", CommandFilter{From: from}, func(c Command) bool { return !c.CreatedAt.Before(from) }},
		{"to exclusive", CommandFilter{To: to}, func(c Command) bool { return c.CreatedAt.Before(to) }},
		{"window", CommandFilter{From: from, To: to}, func(c Command) bool { return !c.CreatedAt.Before(from) && c.CreatedAt.Before(to) }},
		{"combined", CommandFilter{Project: fx.project, Origin: "o1", MainClone: "/b"}, func(c Command) bool {
			return c.Project == fx.project && c.Origin == "o1" && c.MainClone == "/b"
		}},
		{"none", CommandFilter{State: exec.CommandRunning}, func(Command) bool { return false }},
	}
	for _, c := range cases {
		want := fx.wantCommands(c.keep)
		got, err := ListCommandsBy(fx.ctx, fx.db, c.f, nil, 100)
		if err != nil || !slices.Equal(commandIDs(got), commandIDs(want)) {
			t.Errorf("%s: ListCommandsBy = %v, %v; want %v", c.name, commandIDs(got), err, commandIDs(want))
		}
		if n, err := CountCommands(fx.ctx, fx.db, c.f); err != nil || n != len(want) {
			t.Errorf("%s: CountCommands = %d, %v; want %d", c.name, n, err, len(want))
		}
	}
	if len(fx.wantCommands(func(c Command) bool { return c.Project == "" })) == 0 {
		t.Fatal("fixture has no service-level command")
	}
	for _, limit := range []int{0, -1} {
		if _, err := ListCommandsBy(fx.ctx, fx.db, CommandFilter{}, nil, limit); !errors.Is(err, exec.ErrInvalidRequest) {
			t.Errorf("limit %d: error %v, want exec.ErrInvalidRequest", limit, err)
		}
	}
	zoned := from.In(time.FixedZone("UTC+8", 8*3600))
	got, err := ListCommandsBy(fx.ctx, fx.db, CommandFilter{From: zoned}, nil, 100)
	want := fx.wantCommands(func(c Command) bool { return !c.CreatedAt.Before(from) })
	if err != nil || !slices.Equal(commandIDs(got), commandIDs(want)) {
		t.Errorf("zoned from: %v, %v; want %v", commandIDs(got), err, commandIDs(want))
	}
}

// TestListsKeysetStable pages both lists at several sizes: with several
// records sharing one creation time, no record is repeated or skipped.
func TestListsKeysetStable(t *testing.T) {
	tn := openTenants(t)
	fx := seedLists(t, tn.first, tn.db)
	wantS := fx.wantSandboxes(func(Sandbox) bool { return true })
	wantC := fx.wantCommands(func(Command) bool { return true })
	for _, size := range []int{1, 2, 3, len(wantS), len(wantC) + 1} {
		var gotS []Sandbox
		var after *SandboxPosition
		for range 100 {
			page, err := ListSandboxes(fx.ctx, fx.db, SandboxFilter{}, after, size)
			if err != nil {
				t.Fatal(err)
			}
			gotS = append(gotS, page...)
			if len(page) < size {
				break
			}
			last := page[len(page)-1]
			after = &SandboxPosition{At: last.CreatedAt, ID: last.ID}
		}
		if !slices.Equal(sandboxIDs(gotS), sandboxIDs(wantS)) {
			t.Errorf("sandbox paging size %d = %v, want %v", size, sandboxIDs(gotS), sandboxIDs(wantS))
		}
		var gotC []Command
		var afterC *CommandPosition
		for range 100 {
			page, err := ListCommandsBy(fx.ctx, fx.db, CommandFilter{}, afterC, size)
			if err != nil {
				t.Fatal(err)
			}
			gotC = append(gotC, page...)
			if len(page) < size {
				break
			}
			last := page[len(page)-1]
			afterC = &CommandPosition{At: last.CreatedAt, ID: last.ID}
		}
		if !slices.Equal(commandIDs(gotC), commandIDs(wantC)) {
			t.Errorf("command paging size %d = %v, want %v", size, commandIDs(gotC), commandIDs(wantC))
		}
	}
}

func TestListsTenantIsolation(t *testing.T) {
	tn := openTenants(t)
	fx := seedLists(t, tn.first, tn.db)
	if got, err := ListSandboxes(tn.first, tn.db, SandboxFilter{}, nil, 100); err != nil || len(got) != len(fx.sandboxes) {
		t.Fatalf("own tenant lists %d sandboxes, %v; want %d", len(got), err, len(fx.sandboxes))
	}
	if got, err := ListSandboxes(tn.second, tn.db, SandboxFilter{}, nil, 100); err != nil || len(got) != 0 {
		t.Errorf("other tenant lists %+v, %v; want none", got, err)
	}
	if got, err := ListCommandsBy(tn.second, tn.db, CommandFilter{}, nil, 100); err != nil || len(got) != 0 {
		t.Errorf("other tenant lists %+v, %v; want none", got, err)
	}
	if n, err := CountSandboxes(tn.second, tn.db, SandboxFilter{}); err != nil || n != 0 {
		t.Errorf("other tenant counts %d, %v; want 0", n, err)
	}
	if n, err := CountCommands(tn.second, tn.db, CommandFilter{}); err != nil || n != 0 {
		t.Errorf("other tenant counts %d, %v; want 0", n, err)
	}
	if _, err := ListSandboxes(t.Context(), tn.db, SandboxFilter{}, nil, 1); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("ListSandboxes without a tenant: error %v", err)
	}
	if _, err := ListCommandsBy(t.Context(), tn.db, CommandFilter{}, nil, 1); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("ListCommandsBy without a tenant: error %v", err)
	}
	if _, err := CountSandboxes(t.Context(), tn.db, SandboxFilter{}); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("CountSandboxes without a tenant: error %v", err)
	}
	if _, err := CountCommands(t.Context(), tn.db, CommandFilter{}); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("CountCommands without a tenant: error %v", err)
	}
}
