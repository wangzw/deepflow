package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

var commandEpoch = time.Date(2027, 1, 1, 9, 0, 0, 0, time.FixedZone("UTC+8", 8*3600))

func newTestCommand(key ids.IdempotencyKey, sandbox ids.SandboxID, state exec.CommandState) Command {
	return Command{
		ID:          ids.New[ids.CommandID](),
		Key:         key,
		Sandbox:     sandbox,
		Origin:      "origin-1",
		Argv:        []string{"make", "test"},
		Dir:         "/work",
		Env:         map[string]string{"K": "V"},
		Credentials: []string{"token"},
		KeepStdin:   true,
		Timeout:     time.Minute,
		MainClone:   "/main",
		State:       state,
		CreatedAt:   commandEpoch,
	}
}

// runningSandbox creates a sandbox of the project and moves it to running.
func runningSandbox(t *testing.T, ctx context.Context, tx *gorm.DB, key ids.IdempotencyKey, project ids.ProjectID) Sandbox {
	t.Helper()
	s := mustCreateSandbox(t, ctx, tx, newTestSandbox(key, project, exec.KindSession))
	if err := TransitionSandbox(ctx, tx, s.ID, []SandboxState{SandboxCreating}, SandboxRunning, sandboxEpoch); err != nil {
		t.Fatal(err)
	}
	return s
}

func mustInsertCommand(t *testing.T, ctx context.Context, tx *gorm.DB, c Command) Command {
	t.Helper()
	got, created, err := InsertCommand(ctx, tx, c)
	if err != nil || !created {
		t.Fatalf("InsertCommand(%q) = created %v, error %v", c.Key, created, err)
	}
	return got
}

func wantCommandStateError(t *testing.T, err error, record, state string) {
	t.Helper()
	var se *StateError
	if !errors.As(err, &se) || !errors.Is(err, ErrStateConflict) {
		t.Fatalf("error %v, want a *StateError", err)
	}
	if se.Record != record || se.State != state {
		t.Fatalf("StateError{%s, %s}, want {%s, %s}", se.Record, se.State, record, state)
	}
}

func TestCommandInsertOrGetByKey(t *testing.T) {
	tn := openTenants(t)
	project := ids.New[ids.ProjectID]()
	sb := runningSandbox(t, tn.first, tn.db, "sb", project)

	c := newTestCommand("cmd-1", sb.ID, exec.CommandQueued)
	first := mustInsertCommand(t, tn.first, tn.db, c)
	if first.Seq != 1 || first.Project != project || !first.Queued || first.State != exec.CommandQueued {
		t.Fatalf("new record %+v, want seq 1, the sandbox's project and queued", first)
	}
	second := mustInsertCommand(t, tn.first, tn.db, newTestCommand("cmd-2", sb.ID, exec.CommandStarting))
	if second.Seq != 2 || second.Queued {
		t.Fatalf("second record seq %d queued %v, want 2 and not queued", second.Seq, second.Queued)
	}

	retry := c
	retry.ID = ids.New[ids.CommandID]()
	retry.State = exec.CommandStarting
	for _, state := range []exec.CommandState{exec.CommandQueued, exec.CommandStarting, exec.CommandRunning, exec.CommandFinished} {
		if state != exec.CommandQueued {
			reason := exec.EndExited
			from := []exec.CommandState{exec.CommandQueued, exec.CommandStarting, exec.CommandRunning}
			if _, err := UpdateCommand(tn.first, tn.db, first.ID, from, CommandUpdate{State: &state, Reason: &reason}); err != nil {
				t.Fatalf("move to %s: %v", state, err)
			}
		}
		got, created, err := InsertCommand(tn.first, tn.db, retry)
		if err != nil || created || got.ID != first.ID || got.State != state {
			t.Fatalf("retry in %s: %+v, created %v, error %v; want the first record", state, got, created, err)
		}
	}

	empty := newTestCommand("cmd-empty", sb.ID, exec.CommandStarting)
	empty.Argv, empty.Env, empty.Credentials = nil, nil, nil
	stored := mustInsertCommand(t, tn.first, tn.db, empty)
	empty.Argv, empty.Env, empty.Credentials = []string{}, map[string]string{}, []string{}
	if got, created, err := InsertCommand(tn.first, tn.db, empty); err != nil || created || got.ID != stored.ID {
		t.Fatalf("empty against nil: %+v, created %v, error %v", got, created, err)
	}

	raced := newTestCommand("raced", sb.ID, exec.CommandStarting)
	results := make([]Command, 2)
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			attempt := raced
			attempt.ID = ids.New[ids.CommandID]()
			errs[i] = db.Transact(tn.first, tn.db, func(ctx context.Context, tx *gorm.DB) error {
				var err error
				results[i], _, err = InsertCommand(ctx, tx, attempt)
				return err
			})
		}()
	}
	wg.Wait()
	for i := range errs {
		if errs[i] != nil {
			t.Fatalf("racing insert %d: %v", i, errs[i])
		}
	}
	if results[0].ID != results[1].ID {
		t.Errorf("racing inserts gave two commands %s and %s", results[0].ID, results[1].ID)
	}
	var count int64
	if err := tn.db.WithContext(tn.first).Model(&commandRow{}).Where("idempotency_key = ?", "raced").Count(&count).Error; err != nil || count != 1 {
		t.Errorf("rows for the raced key: %d, %v; want 1", count, err)
	}
}

func TestCommandKeyConflict(t *testing.T) {
	tn := openTenants(t)
	sb := runningSandbox(t, tn.first, tn.db, "sb", ids.New[ids.ProjectID]())
	other := runningSandbox(t, tn.first, tn.db, "sb-other", ids.New[ids.ProjectID]())
	base := newTestCommand("cmd", sb.ID, exec.CommandStarting)
	mustInsertCommand(t, tn.first, tn.db, base)

	changes := map[string]func(*Command){
		"Sandbox":     func(c *Command) { c.Sandbox = other.ID },
		"Origin":      func(c *Command) { c.Origin = "origin-2" },
		"Argv":        func(c *Command) { c.Argv = []string{"make"} },
		"Dir":         func(c *Command) { c.Dir = "/other" },
		"Env":         func(c *Command) { c.Env = map[string]string{"K": "W"} },
		"EnvExtra":    func(c *Command) { c.Env = map[string]string{"K": "V", "L": "1"} },
		"Credentials": func(c *Command) { c.Credentials = []string{"other"} },
		"KeepStdin":   func(c *Command) { c.KeepStdin = false },
		"Timeout":     func(c *Command) { c.Timeout = time.Hour },
		"MainClone":   func(c *Command) { c.MainClone = "/elsewhere" },
	}
	for name, change := range changes {
		c := base
		c.ID = ids.New[ids.CommandID]()
		change(&c)
		if _, _, err := InsertCommand(tn.first, tn.db, c); !errors.Is(err, exec.ErrIdempotencyConflict) {
			t.Errorf("%s differs: error %v, want exec.ErrIdempotencyConflict", name, err)
		}
	}
}

func TestCommandNeedsRunningSandbox(t *testing.T) {
	tn := openTenants(t)
	ctx := tn.first
	for _, state := range []SandboxState{SandboxCreating, SandboxSuspending, SandboxSuspended, SandboxDestroyed} {
		s := mustCreateSandbox(t, ctx, tn.db, newTestSandbox(ids.IdempotencyKey("sb-"+state), "", exec.KindSession))
		switch state {
		case SandboxSuspending:
			mustTransition(t, ctx, tn.db, s.ID, SandboxCreating, SandboxRunning)
			mustTransition(t, ctx, tn.db, s.ID, SandboxRunning, SandboxSuspending)
		case SandboxSuspended:
			mustTransition(t, ctx, tn.db, s.ID, SandboxCreating, SandboxRunning)
			mustTransition(t, ctx, tn.db, s.ID, SandboxRunning, SandboxSuspended)
		case SandboxDestroyed:
			mustTransition(t, ctx, tn.db, s.ID, SandboxCreating, SandboxDestroyed)
		}
		key := ids.IdempotencyKey("cmd-" + state)
		_, _, err := InsertCommand(ctx, tn.db, newTestCommand(key, s.ID, exec.CommandStarting))
		wantCommandStateError(t, err, "sandbox", string(state))
		var count int64
		if err := tn.db.WithContext(ctx).Model(&commandRow{}).Where("idempotency_key = ?", key).Count(&count).Error; err != nil || count != 0 {
			t.Errorf("%s: %d rows written, %v", state, count, err)
		}
	}

	if _, _, err := InsertCommand(ctx, tn.db, newTestCommand("cmd-unknown", ids.New[ids.SandboxID](), exec.CommandStarting)); !errors.Is(err, exec.ErrNoSuchSandbox) {
		t.Errorf("unknown sandbox: error %v, want exec.ErrNoSuchSandbox", err)
	}
	sb := runningSandbox(t, ctx, tn.db, "sb-running", ids.New[ids.ProjectID]())
	for _, state := range []exec.CommandState{exec.CommandRunning, exec.CommandFinished, ""} {
		if _, _, err := InsertCommand(ctx, tn.db, newTestCommand("cmd-invalid", sb.ID, state)); !errors.Is(err, exec.ErrInvalidRequest) {
			t.Errorf("new command in state %q: error %v, want exec.ErrInvalidRequest", state, err)
		}
	}
}

func mustTransition(t *testing.T, ctx context.Context, tx *gorm.DB, id ids.SandboxID, from, to SandboxState) {
	t.Helper()
	if err := TransitionSandbox(ctx, tx, id, []SandboxState{from}, to, sandboxEpoch); err != nil {
		t.Fatalf("transition %s to %s: %v", from, to, err)
	}
}

func TestCommandListOrder(t *testing.T) {
	tn := openTenants(t)
	ctx := tn.first
	sb := runningSandbox(t, ctx, tn.db, "sb", ids.New[ids.ProjectID]())
	otherSandbox := runningSandbox(t, ctx, tn.db, "sb-other", ids.New[ids.ProjectID]())

	const n = 5
	var all []Command
	for i := range n {
		c := newTestCommand(ids.IdempotencyKey(fmt.Sprintf("cmd-%d", i)), sb.ID, exec.CommandStarting)
		c.ID = ids.CommandID(fmt.Sprintf("id-%d", n-i))
		all = append(all, mustInsertCommand(t, ctx, tn.db, c))
	}
	foreign := newTestCommand("foreign", otherSandbox.ID, exec.CommandStarting)
	foreignRecord := mustInsertCommand(t, ctx, tn.db, foreign)

	ordered := func(got []Command, want []Command) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("got %d commands, want %d", len(got), len(want))
		}
		for i := range want {
			if got[i].ID != want[i].ID {
				t.Fatalf("position %d is %s, want %s", i, got[i].ID, want[i].ID)
			}
		}
	}
	got, err := ListCommands(ctx, tn.db, sb.ID, exec.CommandQuery{})
	if err != nil {
		t.Fatal(err)
	}
	ordered(got, all)
	if got, err = ListCommands(ctx, tn.db, sb.ID, exec.CommandQuery{After: all[1].ID, Limit: 2}); err != nil {
		t.Fatal(err)
	}
	ordered(got, all[2:4])
	if _, err = ListCommands(ctx, tn.db, sb.ID, exec.CommandQuery{After: foreignRecord.ID}); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Errorf("After in another sandbox: error %v, want exec.ErrNoSuchCommand", err)
	}
	if _, err = ListCommands(ctx, tn.db, sb.ID, exec.CommandQuery{After: "missing"}); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Errorf("unknown After: error %v, want exec.ErrNoSuchCommand", err)
	}

	finished, reason := exec.CommandFinished, exec.EndExited
	if _, err = UpdateCommand(ctx, tn.db, all[0].ID, []exec.CommandState{exec.CommandStarting}, CommandUpdate{State: &finished, Reason: &reason}); err != nil {
		t.Fatal(err)
	}
	running := exec.CommandRunning
	if _, err = UpdateCommand(ctx, tn.db, all[3].ID, []exec.CommandState{exec.CommandStarting}, CommandUpdate{State: &running}); err != nil {
		t.Fatal(err)
	}
	if got, err = ListCommands(ctx, tn.db, sb.ID, exec.CommandQuery{State: exec.CommandFinished}); err != nil || len(got) != 1 || got[0].ID != all[0].ID {
		t.Errorf("finished filter: %+v, %v", got, err)
	}
	if got, err = ListCommands(ctx, tn.db, sb.ID, exec.CommandQuery{State: exec.CommandStarting, After: all[0].ID}); err != nil {
		t.Fatal(err)
	}
	ordered(got, []Command{all[1], all[2], all[4]})

	if got, err = UnfinishedCommands(ctx, tn.db, sb.ID); err != nil {
		t.Fatal(err)
	}
	ordered(got, all[1:])
	if got, err = UnfinishedCommands(ctx, tn.db, ""); err != nil {
		t.Fatal(err)
	}
	ordered(got, append(append([]Command{}, all[1:]...), foreignRecord))
}

func TestCommandConditionalTransition(t *testing.T) {
	tn := openTenants(t)
	ctx := tn.first
	sb := runningSandbox(t, ctx, tn.db, "sb", ids.New[ids.ProjectID]())
	c := mustInsertCommand(t, ctx, tn.db, newTestCommand("cmd", sb.ID, exec.CommandStarting))

	running := exec.CommandRunning
	started := commandEpoch.Add(time.Second)
	backendSandbox, backendCommand := "bs-1", "bc-1"
	confirmed := true
	got, err := UpdateCommand(ctx, tn.db, c.ID, []exec.CommandState{exec.CommandStarting}, CommandUpdate{
		State:            &running,
		StartedAt:        &started,
		ConfirmedStarted: &confirmed,
		BackendSandboxID: &backendSandbox,
		BackendCommandID: &backendCommand,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.State != exec.CommandRunning || got.StartedAt == nil || !got.StartedAt.Equal(started) || !got.ConfirmedStarted ||
		got.BackendSandboxID != "bs-1" || got.BackendCommandID != "bc-1" || got.FinishedAt != nil || got.Reason != "" {
		t.Fatalf("after the update: %+v", got)
	}

	// A state outside from changes nothing.
	finished, reason := exec.CommandFinished, exec.EndCancelled
	_, err = UpdateCommand(ctx, tn.db, c.ID, []exec.CommandState{exec.CommandStarting}, CommandUpdate{State: &finished, Reason: &reason})
	wantCommandStateError(t, err, "command", "running")
	if now, getErr := GetCommand(ctx, tn.db, c.ID); getErr != nil || now.State != exec.CommandRunning || now.Reason != "" {
		t.Fatalf("after the refused update: %+v, %v", now, getErr)
	}

	// Nil fields stay, and an empty update only checks the state.
	if got, err = UpdateCommand(ctx, tn.db, c.ID, []exec.CommandState{exec.CommandRunning}, CommandUpdate{}); err != nil || got.BackendCommandID != "bc-1" {
		t.Fatalf("empty update: %+v, %v", got, err)
	}

	// finished needs a reason.
	for _, u := range []CommandUpdate{{State: &finished}, {State: ptr(exec.CommandState("bogus"))}} {
		if _, updErr := UpdateCommand(ctx, tn.db, c.ID, []exec.CommandState{exec.CommandRunning}, u); !errors.Is(updErr, exec.ErrInvalidRequest) {
			t.Errorf("update %+v: error %v, want exec.ErrInvalidRequest", u, updErr)
		}
	}
	code := 3
	finishedAt := commandEpoch.Add(time.Minute)
	if got, err = UpdateCommand(ctx, tn.db, c.ID, []exec.CommandState{exec.CommandRunning}, CommandUpdate{
		State: &finished, Reason: ptr(exec.EndExited), ExitCode: &code, FinishedAt: &finishedAt,
	}); err != nil {
		t.Fatal(err)
	}
	if got.State != exec.CommandFinished || got.Reason != exec.EndExited || got.ExitCode == nil || *got.ExitCode != 3 || got.FinishedAt == nil {
		t.Fatalf("finished record %+v", got)
	}

	// A finished command never changes, even when from lists finished.
	all := []exec.CommandState{exec.CommandQueued, exec.CommandStarting, exec.CommandRunning, exec.CommandFinished}
	_, err = UpdateCommand(ctx, tn.db, c.ID, all, CommandUpdate{State: &running})
	wantCommandStateError(t, err, "command", "finished")
	if now, _ := GetCommand(ctx, tn.db, c.ID); now.State != exec.CommandFinished {
		t.Errorf("finished command moved to %s", now.State)
	}
	if _, err := UpdateCommand(ctx, tn.db, "missing", all, CommandUpdate{}); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Errorf("unknown command: error %v, want exec.ErrNoSuchCommand", err)
	}
}

func ptr[T any](v T) *T { return &v }

func TestCommandDeleteReleasesKey(t *testing.T) {
	tn := openTenants(t)
	ctx := tn.first
	sb := runningSandbox(t, ctx, tn.db, "sb", ids.New[ids.ProjectID]())

	c := newTestCommand("cmd", sb.ID, exec.CommandStarting)
	first := mustInsertCommand(t, ctx, tn.db, c)
	if err := DeleteCommand(ctx, tn.db, first.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := GetCommand(ctx, tn.db, first.ID); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Fatalf("after delete: error %v, want exec.ErrNoSuchCommand", err)
	}
	c.ID = ids.New[ids.CommandID]()
	again := mustInsertCommand(t, ctx, tn.db, c)
	if again.ID == first.ID || again.ID != c.ID {
		t.Errorf("reinserted id %s, want the new %s", again.ID, c.ID)
	}
	if err := DeleteCommand(ctx, tn.db, first.ID); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Errorf("delete twice: error %v, want exec.ErrNoSuchCommand", err)
	}

	queued := mustInsertCommand(t, ctx, tn.db, newTestCommand("queued", sb.ID, exec.CommandQueued))
	if _, err := UpdateCommand(ctx, tn.db, queued.ID, []exec.CommandState{exec.CommandQueued}, CommandUpdate{State: ptr(exec.CommandStarting)}); err != nil {
		t.Fatal(err)
	}
	wantCommandStateError(t, DeleteCommand(ctx, tn.db, queued.ID), "command", "starting")

	withBackend := mustInsertCommand(t, ctx, tn.db, newTestCommand("backend", sb.ID, exec.CommandStarting))
	if _, err := UpdateCommand(ctx, tn.db, withBackend.ID, []exec.CommandState{exec.CommandStarting}, CommandUpdate{BackendCommandID: ptr("bc")}); err != nil {
		t.Fatal(err)
	}
	wantCommandStateError(t, DeleteCommand(ctx, tn.db, withBackend.ID), "command", "starting")

	running := mustInsertCommand(t, ctx, tn.db, newTestCommand("running", sb.ID, exec.CommandStarting))
	if _, err := UpdateCommand(ctx, tn.db, running.ID, []exec.CommandState{exec.CommandStarting}, CommandUpdate{State: ptr(exec.CommandRunning)}); err != nil {
		t.Fatal(err)
	}
	wantCommandStateError(t, DeleteCommand(ctx, tn.db, running.ID), "command", "running")
	for _, id := range []ids.CommandID{queued.ID, withBackend.ID, running.ID} {
		if _, err := GetCommand(ctx, tn.db, id); err != nil {
			t.Errorf("refused delete removed %s: %v", id, err)
		}
	}
}

func TestLastOutputMovesForward(t *testing.T) {
	tn := openTenants(t)
	ctx := tn.first
	sb := runningSandbox(t, ctx, tn.db, "sb", ids.New[ids.ProjectID]())
	c := mustInsertCommand(t, ctx, tn.db, newTestCommand("cmd", sb.ID, exec.CommandStarting))
	if c.LastOutputAt != nil {
		t.Fatalf("new command has LastOutputAt %v", c.LastOutputAt)
	}

	// The times are in different zones: the later instant is the one that wins.
	t1 := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	t2 := time.Date(2027, 1, 1, 13, 0, 0, 0, time.FixedZone("UTC+8", 8*3600))
	t3 := time.Date(2027, 1, 1, 8, 0, 0, 0, time.FixedZone("UTC-5", -5*3600))
	steps := []struct {
		at   time.Time
		want time.Time
	}{
		{t1, t1},
		{t2, t1},
		{t3, t3},
		{t3.Add(-time.Nanosecond), t3},
		{t3.Add(time.Nanosecond), t3.Add(time.Nanosecond)},
	}
	for i, step := range steps {
		if err := TouchOutput(ctx, tn.db, c.ID, step.at); err != nil {
			t.Fatal(err)
		}
		got, err := GetCommand(ctx, tn.db, c.ID)
		if err != nil || got.LastOutputAt == nil || !got.LastOutputAt.Equal(step.want) {
			t.Fatalf("step %d: LastOutputAt %v, %v; want %v", i, got.LastOutputAt, err, step.want)
		}
	}
	if err := TouchOutput(ctx, tn.db, "missing", t1); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Errorf("unknown command: error %v, want exec.ErrNoSuchCommand", err)
	}
}

func TestCommandTenantScoped(t *testing.T) {
	tn := openTenants(t)
	project := ids.New[ids.ProjectID]()
	sb := runningSandbox(t, tn.first, tn.db, "sb", project)
	c := newTestCommand("cmd", sb.ID, exec.CommandStarting)
	first := mustInsertCommand(t, tn.first, tn.db, c)

	ctx := tn.second
	if _, _, err := InsertCommand(ctx, tn.db, c); !errors.Is(err, exec.ErrNoSuchSandbox) {
		t.Errorf("insert into the other tenant's sandbox: error %v, want exec.ErrNoSuchSandbox", err)
	}
	// The same key and sequence in the second tenant make their own record.
	otherSandbox := newTestSandbox("sb", project, exec.KindSession)
	otherSandbox.ID = ids.New[ids.SandboxID]()
	mustCreateSandbox(t, ctx, tn.db, otherSandbox)
	mustTransition(t, ctx, tn.db, otherSandbox.ID, SandboxCreating, SandboxRunning)
	c.ID, c.Sandbox = ids.New[ids.CommandID](), otherSandbox.ID
	other := mustInsertCommand(t, ctx, tn.db, c)
	if other.ID == first.ID || other.Seq != 1 {
		t.Errorf("second tenant's command %+v, want its own record with seq 1", other)
	}

	if _, err := GetCommand(ctx, tn.db, first.ID); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Errorf("GetCommand: error %v, want exec.ErrNoSuchCommand", err)
	}
	if got, err := ListCommands(ctx, tn.db, sb.ID, exec.CommandQuery{}); err != nil || len(got) != 0 {
		t.Errorf("ListCommands = %+v, %v; want none", got, err)
	}
	if got, err := UnfinishedCommands(ctx, tn.db, ""); err != nil || len(got) != 1 || got[0].ID != other.ID {
		t.Errorf("UnfinishedCommands = %+v, %v; want the tenant's own command", got, err)
	}
	if _, err := UpdateCommand(ctx, tn.db, first.ID, []exec.CommandState{exec.CommandStarting}, CommandUpdate{State: ptr(exec.CommandRunning)}); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Errorf("UpdateCommand: error %v, want exec.ErrNoSuchCommand", err)
	}
	if err := DeleteCommand(ctx, tn.db, first.ID); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Errorf("DeleteCommand: error %v, want exec.ErrNoSuchCommand", err)
	}
	if err := TouchOutput(ctx, tn.db, first.ID, commandEpoch); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Errorf("TouchOutput: error %v, want exec.ErrNoSuchCommand", err)
	}
	if got, err := GetCommand(tn.first, tn.db, first.ID); err != nil || got.State != exec.CommandStarting {
		t.Errorf("first tenant's command changed: %+v, %v", got, err)
	}
}
