package records

import (
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/command"
	"github.com/wangzw/deepflow/internal/exec/internal/cred"
	"github.com/wangzw/deepflow/internal/exec/internal/startup"
)

func wantCommandStateError(t *testing.T, what string, err error, record, state string) {
	t.Helper()
	var se *command.StateError
	if !errors.As(err, &se) || se.Record != record || se.State != state {
		t.Errorf("%s: error %v, want *command.StateError for %s %s", what, err, record, state)
	}
}

func commandIDs(rs []command.Record) []ids.CommandID {
	out := make([]ids.CommandID, len(rs))
	for i, r := range rs {
		out[i] = r.ID
	}
	return out
}

// TestCommandRecordsAdapter checks each method of command.Records over the
// store, with the errors the port names and the store's state errors mapped
// to command's.
func TestCommandRecordsAdapter(t *testing.T) {
	f := newFixture(t)
	ctx := f.first
	sb := f.runningSandbox(t, ctx, "backend-1")

	t.Run("sandbox", func(t *testing.T) {
		want := command.Sandbox{ID: sb.ID, Project: sb.Project, Kind: exec.KindDedicated, State: command.SandboxRunning, BackendID: "backend-1"}
		got, err := f.commands.Sandbox(ctx, sb.ID)
		if err != nil || got != want {
			t.Errorf("Sandbox = %+v, %v; want %+v", got, err, want)
		}
		got, err = f.commands.DedicatedSandbox(ctx, sb.Project)
		if err != nil || got != want {
			t.Errorf("DedicatedSandbox = %+v, %v; want %+v", got, err, want)
		}
		_, err = f.commands.Sandbox(ctx, ids.New[ids.SandboxID]())
		wantIs(t, "unknown sandbox", err, exec.ErrNoSuchSandbox)
		_, err = f.commands.DedicatedSandbox(ctx, ids.New[ids.ProjectID]())
		wantIs(t, "project without a dedicated sandbox", err, exec.ErrNoSuchSandbox)
	})

	t.Run("insert and read", func(t *testing.T) {
		r := newCommandRecord(ids.New[ids.CommandID](), sb.ID, exec.CommandStarting)
		got, created, err := f.commands.InsertCommand(ctx, r)
		want := r
		want.Project = sb.Project
		if err != nil || !created || !reflect.DeepEqual(got, want) {
			t.Fatalf("InsertCommand = %+v, %v, %v; want %+v, true", got, created, err, want)
		}
		again, created, err := f.commands.InsertCommand(ctx, r)
		if err != nil || created || !reflect.DeepEqual(again, want) {
			t.Errorf("InsertCommand again = %+v, %v, %v; want the record and false", again, created, err)
		}
		read, err := f.commands.Command(ctx, r.ID)
		if err != nil || !reflect.DeepEqual(read, want) {
			t.Errorf("Command = %+v, %v; want %+v", read, err, want)
		}
		_, err = f.commands.Command(ctx, ids.New[ids.CommandID]())
		wantIs(t, "unknown command", err, exec.ErrNoSuchCommand)

		other := r
		other.Argv = []string{"git", "log"}
		_, _, err = f.commands.InsertCommand(ctx, other)
		wantIs(t, "same key, other request", err, exec.ErrIdempotencyConflict)
		finished := newCommandRecord(ids.New[ids.CommandID](), sb.ID, exec.CommandFinished)
		_, _, err = f.commands.InsertCommand(ctx, finished)
		wantIs(t, "new finished command", err, exec.ErrInvalidRequest)
		_, _, err = f.commands.InsertCommand(ctx, newCommandRecord(ids.New[ids.CommandID](), ids.New[ids.SandboxID](), exec.CommandStarting))
		wantIs(t, "unknown sandbox", err, exec.ErrNoSuchSandbox)
		creating := f.createSandbox(t, ctx, newSandboxRecord(ids.New[ids.ProjectID](), exec.KindSession))
		_, _, err = f.commands.InsertCommand(ctx, newCommandRecord(ids.New[ids.CommandID](), creating.ID, exec.CommandStarting))
		wantCommandStateError(t, "sandbox not running", err, "sandbox", "creating")
	})

	t.Run("list", func(t *testing.T) {
		list := f.runningSandbox(t, ctx, "backend-list")
		a := f.insert(t, ctx, list.ID, exec.CommandQueued)
		b := f.insert(t, ctx, list.ID, exec.CommandStarting)
		c := f.insert(t, ctx, list.ID, exec.CommandQueued)
		for _, tc := range []struct {
			name string
			q    exec.CommandQuery
			want []ids.CommandID
		}{
			{"all", exec.CommandQuery{}, []ids.CommandID{a.ID, b.ID, c.ID}},
			{"by state", exec.CommandQuery{State: exec.CommandQueued}, []ids.CommandID{a.ID, c.ID}},
			{"after", exec.CommandQuery{After: a.ID}, []ids.CommandID{b.ID, c.ID}},
			{"limit", exec.CommandQuery{Limit: 1}, []ids.CommandID{a.ID}},
		} {
			got, err := f.commands.ListCommands(ctx, list.ID, tc.q)
			if err != nil || !reflect.DeepEqual(commandIDs(got), tc.want) {
				t.Errorf("%s: ListCommands = %v, %v; want %v", tc.name, commandIDs(got), err, tc.want)
			}
		}
		_, err := f.commands.ListCommands(ctx, list.ID, exec.CommandQuery{After: ids.New[ids.CommandID]()})
		wantIs(t, "after an unknown command", err, exec.ErrNoSuchCommand)
	})

	t.Run("update", func(t *testing.T) {
		r := f.insert(t, ctx, sb.ID, exec.CommandStarting)
		started := t0.Add(time.Second)
		got := f.move(t, ctx, r.ID, exec.CommandStarting, exec.CommandRunning, command.Update{
			StartedAt:        &started,
			ConfirmedStarted: ptr(true),
			BackendCommandID: ptr("backend-command"),
		})
		if got.State != exec.CommandRunning || got.StartedAt == nil || !got.StartedAt.Equal(started) ||
			!got.ConfirmedStarted || got.BackendCommandID != "backend-command" {
			t.Errorf("UpdateCommand = %+v; want running, started at %v, confirmed, with the backend id", got, started)
		}
		_, err := f.commands.UpdateCommand(ctx, r.ID, []exec.CommandState{exec.CommandQueued}, command.Update{State: ptr(exec.CommandStarting)})
		wantCommandStateError(t, "update from another state", err, "command", "running")
		_, err = f.commands.UpdateCommand(ctx, r.ID, []exec.CommandState{exec.CommandRunning}, command.Update{State: ptr(exec.CommandFinished)})
		wantIs(t, "finished without a reason", err, exec.ErrInvalidRequest)
		_, err = f.commands.UpdateCommand(ctx, ids.New[ids.CommandID](), []exec.CommandState{exec.CommandRunning}, command.Update{})
		wantIs(t, "unknown command", err, exec.ErrNoSuchCommand)
	})

	t.Run("delete", func(t *testing.T) {
		r := f.insert(t, ctx, sb.ID, exec.CommandStarting)
		if err := f.commands.DeleteCommand(ctx, r.ID); err != nil {
			t.Fatalf("DeleteCommand: %v", err)
		}
		_, err := f.commands.Command(ctx, r.ID)
		wantIs(t, "deleted command", err, exec.ErrNoSuchCommand)
		q := f.insert(t, ctx, sb.ID, exec.CommandQueued)
		wantCommandStateError(t, "delete a queued command", f.commands.DeleteCommand(ctx, q.ID), "command", "queued")
		wantIs(t, "delete an unknown command", f.commands.DeleteCommand(ctx, r.ID), exec.ErrNoSuchCommand)
	})

	t.Run("touch output", func(t *testing.T) {
		r := f.insert(t, ctx, sb.ID, exec.CommandStarting)
		later := t0.Add(time.Minute)
		for _, at := range []time.Time{later, t0} {
			if err := f.commands.TouchOutput(ctx, r.ID, at); err != nil {
				t.Fatalf("TouchOutput(%v): %v", at, err)
			}
		}
		if got := f.command(t, ctx, r.ID); got.LastOutputAt == nil || !got.LastOutputAt.Equal(later) {
			t.Errorf("LastOutputAt = %v, want %v", got.LastOutputAt, later)
		}
		wantIs(t, "unknown command", f.commands.TouchOutput(ctx, ids.New[ids.CommandID](), t0), exec.ErrNoSuchCommand)
	})

	t.Run("fetches", func(t *testing.T) {
		kept := f.insert(t, ctx, sb.ID, exec.CommandStarting)
		deleted := f.insert(t, ctx, sb.ID, exec.CommandStarting)
		missing := []exec.MissingCredential{{Name: "NAMED_TOKEN", Reason: exec.MissingAbsent}}
		fetches := []cred.Fetch{
			{Command: kept.ID, Origin: "origin-1", At: t0, Names: []string{"NAMED_TOKEN"}, OK: true},
			{Command: deleted.ID, Origin: "origin-1", At: t0, Names: []string{"NAMED_TOKEN"}, Missing: missing},
			{Command: kept.ID, Origin: "origin-1", At: t0.Add(time.Second), Names: []string{"NAMED_TOKEN"}, Missing: missing},
		}
		for _, fe := range fetches {
			if err := f.delivery.InsertFetch(ctx, fe); err != nil {
				t.Fatalf("InsertFetch: %v", err)
			}
		}
		if err := f.commands.DeleteCommand(ctx, deleted.ID); err != nil {
			t.Fatalf("DeleteCommand: %v", err)
		}
		got, err := f.commands.Fetches(ctx, []ids.CommandID{kept.ID, deleted.ID, ids.New[ids.CommandID]()})
		if err != nil {
			t.Fatalf("Fetches: %v", err)
		}
		if len(got) != 2 || len(got[kept.ID]) != 2 || len(got[deleted.ID]) != 1 {
			t.Fatalf("Fetches = %+v; want two records of the kept command and one of the deleted", got)
		}
		first, second := got[kept.ID][0], got[kept.ID][1]
		if !first.At.Equal(t0) || !first.OK || len(first.Missing) != 0 || !reflect.DeepEqual(first.Names, []string{"NAMED_TOKEN"}) {
			t.Errorf("first fetch = %+v, want taken at %v", first, t0)
		}
		if !second.At.Equal(t0.Add(time.Second)) || second.OK || !reflect.DeepEqual(second.Missing, missing) {
			t.Errorf("second fetch = %+v, want missing %+v", second, missing)
		}
	})
}

// TestStartupRecordsAdapter checks that startup.Records lists the unfinished
// commands of every sandbox in creation order, not in id order, and that
// EndQueued ends only a queued record and fails with startup.ErrNotQueued for
// one that is no longer queued.
func TestStartupRecordsAdapter(t *testing.T) {
	f := newFixture(t)
	ctx := f.first
	a := f.runningSandbox(t, ctx, "backend-a")
	b := f.runningSandbox(t, ctx, "backend-b")
	idsInIDOrder := make([]ids.CommandID, 5)
	for i := range idsInIDOrder {
		idsInIDOrder[i] = ids.New[ids.CommandID]()
	}
	slices.Sort(idsInIDOrder)
	queued := f.insertID(t, ctx, idsInIDOrder[4], a.ID, exec.CommandQueued)
	starting := f.insertID(t, ctx, idsInIDOrder[3], b.ID, exec.CommandStarting)
	running := f.insertID(t, ctx, idsInIDOrder[2], a.ID, exec.CommandStarting)
	f.move(t, ctx, running.ID, exec.CommandStarting, exec.CommandRunning, command.Update{BackendCommandID: ptr("backend-command")})
	finished := f.insertID(t, ctx, idsInIDOrder[1], b.ID, exec.CommandStarting)
	f.move(t, ctx, finished.ID, exec.CommandStarting, exec.CommandFinished, command.Update{})
	last := f.insertID(t, ctx, idsInIDOrder[0], a.ID, exec.CommandQueued)

	got, err := f.startup.Unfinished(ctx)
	want := []startup.Command{
		{ID: queued.ID, State: exec.CommandQueued},
		{ID: starting.ID, State: exec.CommandStarting},
		{ID: running.ID, State: exec.CommandRunning, BackendCommandID: "backend-command"},
		{ID: last.ID, State: exec.CommandQueued},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Unfinished = %+v, %v; want %+v", got, err, want)
	}

	at := t0.Add(time.Hour)
	if err = f.startup.EndQueued(ctx, queued.ID, at); err != nil {
		t.Fatalf("EndQueued: %v", err)
	}
	if r := f.command(t, ctx, queued.ID); r.State != exec.CommandFinished || r.Reason != exec.EndLost || r.ConfirmedStarted ||
		r.FinishedAt == nil || !r.FinishedAt.Equal(at) {
		t.Errorf("queued record after EndQueued = %+v; want finished, lost, never confirmed started, at %v", r, at)
	}
	err = f.startup.EndQueued(ctx, starting.ID, at)
	wantIs(t, "EndQueued of a starting record", err, startup.ErrNotQueued)
	if r := f.command(t, ctx, starting.ID); !reflect.DeepEqual(r, starting) {
		t.Errorf("starting record after EndQueued = %+v, want unchanged %+v", r, starting)
	}
	wantIs(t, "EndQueued of an unknown record", f.startup.EndQueued(ctx, ids.New[ids.CommandID](), at), exec.ErrNoSuchCommand)
}
