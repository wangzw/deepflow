package runner

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/claudecode"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

var errBoom = errors.New("boom")

// TestNewRejectsMissingDependencies checks that New names every missing
// dependency in one error.
func TestNewRejectsMissingDependencies(t *testing.T) {
	r, err := New(Config{Settings: testSettings()})
	if err == nil || r != nil {
		t.Fatalf("New = %v, %v; want an error", r, err)
	}
	if !errors.Is(err, agent.ErrInvalidRequest) {
		t.Errorf("error %v does not wrap agent.ErrInvalidRequest", err)
	}
	for _, name := range []string{"Store", "Exec", "External", "Briefs", "Results", "Credentials", "Tokens", "Clock"} {
		if !strings.Contains(err.Error(), name+" is nil") {
			t.Errorf("error %q does not name %s", err, name)
		}
	}

	g := newRig(t)
	c := g.config()
	c.Settings.MCPURL, c.Exec = "", nil
	if _, err := New(c); err == nil || !strings.Contains(err.Error(), "Exec is nil") || !strings.Contains(err.Error(), "MCPURL") {
		t.Errorf("New = %v; want the missing Exec and the MCPURL problem named", err)
	}
}

// TestNewDefaults checks that a nil Logger discards and a zero retry interval
// becomes 5 s.
func TestNewDefaults(t *testing.T) {
	g := newRig(t)
	c := g.config()
	c.Logger = nil
	r, err := New(c)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if r.log == nil {
		t.Error("a nil Logger left the runner without a logger")
	}
	if got := r.cfg.Settings.RetryInterval; got != 5*time.Second {
		t.Errorf("RetryInterval = %v; want 5s", got)
	}
	c.Settings.RetryInterval = time.Second
	if r, err = New(c); err != nil || r.cfg.Settings.RetryInterval != time.Second {
		t.Errorf("New with 1s = %v; want the interval kept", err)
	}
}

// TestSettingsValidate checks that each invalid setting is named and that
// valid settings, a zero retry interval included, pass.
func TestSettingsValidate(t *testing.T) {
	tests := []struct {
		name  string
		edit  func(*Settings)
		field string
	}{
		{"empty MCP URL", func(s *Settings) { s.MCPURL = "" }, "MCPURL"},
		{"MCP URL not http", func(s *Settings) { s.MCPURL = "ftp://deepflow.test/mcp" }, "MCPURL"},
		{"MCP URL without host", func(s *Settings) { s.MCPURL = "http:///mcp" }, "MCPURL"},
		{"MCP URL unparsable", func(s *Settings) { s.MCPURL = "http://[::1" }, "MCPURL"},
		{"telemetry URL relative", func(s *Settings) { s.TelemetryURL = "/telemetry" }, "TelemetryURL"},
		{"config dir relative", func(s *Settings) { s.ClaudeConfigDir = "srv/claude" }, "ClaudeConfigDir"},
		{"config dir unclean", func(s *Settings) { s.ClaudeConfigDir = "/srv/../claude" }, "ClaudeConfigDir"},
		{"service dir empty", func(s *Settings) { s.ServiceDir = "" }, "ServiceDir"},
		{"service memory dir trailing slash", func(s *Settings) { s.ServiceMemoryDir = "/srv/memory/" }, "ServiceMemoryDir"},
		{"image empty", func(s *Settings) { s.DefaultImage = "" }, "DefaultImage"},
		{"image blank", func(s *Settings) { s.DefaultImage = "  " }, "DefaultImage"},
		{"days zero", func(s *Settings) { s.CleanupPeriodDays = 0 }, "CleanupPeriodDays"},
		{"days negative", func(s *Settings) { s.CleanupPeriodDays = -1 }, "CleanupPeriodDays"},
		{"interval negative", func(s *Settings) { s.RetryInterval = -time.Second }, "RetryInterval"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := testSettings()
			tt.edit(&s)
			err := s.Validate()
			if err == nil || !errors.Is(err, agent.ErrInvalidRequest) || !strings.Contains(err.Error(), tt.field) {
				t.Fatalf("Validate = %v; want an invalid request naming %s", err, tt.field)
			}
			if strings.Count(err.Error(), "\n") != 0 {
				t.Errorf("Validate = %q; want one problem", err)
			}
		})
	}

	s := Settings{}
	err := s.Validate()
	for _, field := range []string{"MCPURL", "TelemetryURL", "ClaudeConfigDir", "ServiceDir", "ServiceMemoryDir", "DefaultImage", "CleanupPeriodDays"} {
		if err == nil || !strings.Contains(err.Error(), field) {
			t.Errorf("Validate of zero settings = %v; want %s named", err, field)
		}
	}

	valid := testSettings()
	valid.MCPURL, valid.RetryInterval = "https://deepflow.test/mcp", 0
	if err := valid.Validate(); err != nil {
		t.Errorf("Validate of valid settings = %v", err)
	}
}

// TestDeclareVariables checks the names and prefix declared to exec, without
// a tenant, and that exec's error is returned.
func TestDeclareVariables(t *testing.T) {
	g := newRig(t)
	if err := g.r.Declare(context.Background()); err != nil {
		t.Fatalf("Declare: %v", err)
	}
	want := append(claudecode.Variables(), "DEEPFLOW_RUN_ID", "DEEPFLOW_RUN_DIR", "XDG_CACHE_HOME", "GOMODCACHE", "npm_config_cache")
	slices.Sort(want)
	names, prefixes := g.exec.declared()
	if !slices.Equal(names, want) {
		t.Errorf("declared names = %v; want %v", names, want)
	}
	if !slices.Equal(prefixes, []string{agent.RunTokenVariablePrefix}) {
		t.Errorf("declared prefixes = %v; want [%s]", prefixes, agent.RunTokenVariablePrefix)
	}
	if c := g.exec.callsOf("DeclareEnv"); len(c) != 1 || c[0].Tenant != "" {
		t.Errorf("DeclareEnv calls = %+v; want one without a tenant", c)
	}

	g.exec.fail("DeclareEnv", errBoom)
	if err := g.r.Declare(context.Background()); !errors.Is(err, errBoom) {
		t.Errorf("Declare = %v; want exec's error", err)
	}
}

// TestCloseIdempotent checks that Close can be called twice.
func TestCloseIdempotent(t *testing.T) {
	g := newRig(t)
	if err := g.r.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := g.r.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// blockingLine is a processing line that runs until its context ends.
type blockingLine struct {
	started chan context.Context
	done    chan struct{}
}

func newBlockingLine() *blockingLine {
	return &blockingLine{started: make(chan context.Context, 1), done: make(chan struct{})}
}

func (l *blockingLine) work(ctx context.Context) {
	l.started <- ctx
	<-ctx.Done()
	close(l.done)
}

func receive[T any](t *testing.T, what string, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(testWait):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

// TestLinesRunUntilClose checks that a processing line keeps the caller's
// tenant, outlives the caller's cancellation, is found while it runs, is one
// per run, and is stopped and awaited by Close.
func TestLinesRunUntilClose(t *testing.T) {
	g := newRig(t)
	run := ids.New[ids.RunID]()
	caller, cancel := context.WithCancel(g.ctx)
	line := newBlockingLine()
	if !g.r.startLine(caller, run, line) {
		t.Fatal("startLine refused the first line of the run")
	}
	lctx := receive(t, "the line to start", line.started)
	cancel()
	if tid, _ := tenant.FromContext(lctx); tid != testTenant || lctx.Err() != nil {
		t.Fatalf("line context: tenant %q, err %v; want %q and no cancellation", tid, lctx.Err(), testTenant)
	}
	if w, ok := g.r.lineOf(g.ctx, run); !ok || w != lineWorker(line) {
		t.Errorf("lineOf = %v, %v; want the live line", w, ok)
	}
	if _, ok := g.r.lineOf(context.Background(), run); ok {
		t.Error("lineOf found the line outside its tenant")
	}
	if g.r.startLine(g.ctx, run, newBlockingLine()) {
		t.Error("startLine accepted a second line of the run")
	}

	if err := g.r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-line.done:
	default:
		t.Fatal("Close returned before the line ended")
	}
	if _, ok := g.r.lineOf(g.ctx, run); ok {
		t.Error("lineOf found a line after it ended")
	}
	if g.r.startLine(g.ctx, ids.New[ids.RunID](), newBlockingLine()) {
		t.Error("startLine accepted a line after Close")
	}
}

// waitingContext reports when a caller first waits on it.
type waitingContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (c *waitingContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

// TestLaunchOnceSharesAnswer checks that a duplicate launch of a run waits
// for the first and gets its answer, while another run launches at once.
func TestLaunchOnceSharesAnswer(t *testing.T) {
	g := newRig(t)
	run := ids.New[ids.RunID]()
	first := agent.Started{Session: ids.New[ids.SessionID](), Run: run}
	entered, release := make(chan struct{}), make(chan struct{})
	type answer struct {
		started agent.Started
		err     error
	}
	firstDone := make(chan answer, 1)
	go func() {
		s, err := g.r.launchOnce(g.ctx, run, func() (agent.Started, error) {
			close(entered)
			<-release
			return first, nil
		})
		firstDone <- answer{s, err}
	}()
	receive(t, "the first launch", entered)

	other := ids.New[ids.RunID]()
	if s, err := g.r.launchOnce(g.ctx, other, func() (agent.Started, error) { return agent.Started{Run: other}, nil }); err != nil || s.Run != other {
		t.Errorf("launch of another run = %+v, %v; want its own answer at once", s, err)
	}

	cancelled, cancel := context.WithCancel(g.ctx)
	cancel()
	if _, err := g.r.launchOnce(cancelled, run, func() (agent.Started, error) {
		t.Error("a duplicate launch ran while the first was in progress")
		return agent.Started{}, nil
	}); !errors.Is(err, context.Canceled) {
		t.Errorf("duplicate with a cancelled context = %v; want context.Canceled", err)
	}

	wctx := &waitingContext{Context: g.ctx, waiting: make(chan struct{})}
	dupDone := make(chan answer, 1)
	go func() {
		s, err := g.r.launchOnce(wctx, run, func() (agent.Started, error) {
			return agent.Started{}, errors.New("the duplicate launched on its own")
		})
		dupDone <- answer{s, err}
	}()
	receive(t, "the duplicate to wait", wctx.waiting)
	close(release)
	for _, a := range []answer{receive(t, "the first answer", firstDone), receive(t, "the duplicate answer", dupDone)} {
		if a.err != nil || a.started != first {
			t.Errorf("answer = %+v, %v; want %+v", a.started, a.err, first)
		}
	}
}

// TestFakesFollowContract checks the behaviour of the shared fakes that later
// tests rely on.
func TestFakesFollowContract(t *testing.T) {
	t.Run("exec follow reader", func(t *testing.T) {
		g := newRig(t)
		cmd := ids.New[ids.CommandID]()
		g.exec.addCommand(cmd, port.CommandSpec{})
		rd, err := g.exec.OpenOutput(g.ctx, cmd, agent.OutputStdout, 0, true)
		if err != nil {
			t.Fatalf("OpenOutput: %v", err)
		}
		cancelled, cancel := context.WithCancel(g.ctx)
		cancel()
		if _, err := rd.Next(cancelled); !errors.Is(err, context.Canceled) {
			t.Fatalf("Next without output = %v; want it to wait until ctx ends", err)
		}
		got := make(chan agent.OutputItem, 1)
		go func() {
			it, _ := rd.Next(g.ctx)
			got <- it
		}()
		g.exec.appendOutput(t, cmd, agent.OutputStdout, "ab")
		if it := receive(t, "appended output", got); string(it.Data) != "ab" || it.Offset != 0 {
			t.Errorf("Next = %+v; want ab at 0", it)
		}
		g.exec.appendGap(t, cmd, agent.OutputStdout, 3)
		g.exec.appendOutput(t, cmd, agent.OutputStdout, "cd")
		g.exec.failRead(t, cmd, agent.OutputStdout, errBoom)
		if _, err := rd.Next(g.ctx); !errors.Is(err, errBoom) {
			t.Errorf("Next = %v; want the scripted read error", err)
		}
		if it, err := rd.Next(g.ctx); err != nil || it.Gap == nil || *it.Gap != (agent.Gap{From: 2, To: 5}) {
			t.Errorf("Next = %+v, %v; want the gap [2,5)", it, err)
		}
		g.exec.endCommand(t, cmd, port.EndExited, nil)
		if it, err := rd.Next(g.ctx); err != nil || string(it.Data) != "cd" || it.Offset != 5 {
			t.Errorf("Next = %+v, %v; want cd at 5 before the end", it, err)
		}
		if _, err := rd.Next(g.ctx); !errors.Is(err, io.EOF) {
			t.Errorf("Next after the end = %v; want io.EOF", err)
		}
		saved, _ := g.exec.OpenOutput(g.ctx, cmd, agent.OutputStdout, 1, false)
		if it, err := saved.Next(g.ctx); err != nil || string(it.Data) != "b" {
			t.Errorf("Next from offset 1 = %+v, %v; want b", it, err)
		}
		if n := g.exec.readersOpen(); n != 2 {
			t.Errorf("open readers = %d; want 2", n)
		}
		go func() {
			_ = rd.Close()
			_ = saved.Close()
		}()
		g.exec.await(t, "both readers to close", func() bool { return g.exec.openReaders == 0 })
	})

	t.Run("exec stdin", func(t *testing.T) {
		g := newRig(t)
		cmd := ids.New[ids.CommandID]()
		g.exec.addCommand(cmd, port.CommandSpec{})
		g.exec.scriptWrites(t, cmd, inputResult{result: port.InputUnknown})
		g.exec.scriptCloses(t, cmd, inputResult{result: port.InputNotWritten})
		var results []port.InputResult
		for _, op := range []func() (port.InputResult, error){
			func() (port.InputResult, error) { return g.exec.WriteInput(g.ctx, cmd, []byte("one")) },
			func() (port.InputResult, error) { return g.exec.WriteInput(g.ctx, cmd, []byte("two")) },
			func() (port.InputResult, error) { return g.exec.CloseInput(g.ctx, cmd) },
			func() (port.InputResult, error) { return g.exec.CloseInput(g.ctx, cmd) },
			func() (port.InputResult, error) { return g.exec.WriteInput(g.ctx, cmd, []byte("three")) },
		} {
			res, err := op()
			if err != nil {
				t.Fatalf("stdin call: %v", err)
			}
			results = append(results, res)
		}
		want := []port.InputResult{port.InputUnknown, port.InputWritten, port.InputNotWritten, port.InputWritten, port.InputNotWritten}
		if !slices.Equal(results, want) {
			t.Errorf("results = %v; want %v", results, want)
		}
		if in := g.exec.stdinOf(t, cmd); len(in) != 5 || string(in[0].Data) != "one" || in[2].Data != nil || string(in[4].Data) != "three" {
			t.Errorf("stdin = %+v; want every call in order", in)
		}
	})

	t.Run("exec sandboxes, commands and files", func(t *testing.T) {
		g := newRig(t)
		sb := ids.New[ids.SandboxID]()
		g.exec.scriptCreate(sandboxResult{id: sb, err: port.ErrBackendUnreachable})
		spec := port.SandboxSpec{Key: "run/sandbox"}
		if id, err := g.exec.CreateSandbox(g.ctx, spec); id != sb || !errors.Is(err, port.ErrBackendUnreachable) {
			t.Errorf("scripted CreateSandbox = %s, %v; want the id with the error", id, err)
		}
		if id, err := g.exec.CreateSandbox(g.ctx, spec); id != sb || err != nil {
			t.Errorf("repeated CreateSandbox = %s, %v; want the same id", id, err)
		}
		_ = g.exec.SuspendSandbox(g.ctx, sb)
		if st := g.exec.sandboxStateOf(sb); st != sandboxSuspended {
			t.Errorf("sandbox state = %q; want suspended", st)
		}
		g.exec.scriptStart(startResult{start: port.CommandStart{ID: "cmd-unknown", Unknown: true, Reason: "backend timeout"}})
		if st, err := g.exec.StartCommand(g.ctx, port.CommandSpec{Key: "k1"}); err != nil || !st.Unknown {
			t.Errorf("scripted StartCommand = %+v, %v; want unknown", st, err)
		}
		a, _ := g.exec.StartCommand(g.ctx, port.CommandSpec{Key: "k2"})
		b, _ := g.exec.StartCommand(g.ctx, port.CommandSpec{Key: "k2"})
		if a.ID == "" || a.ID != b.ID {
			t.Errorf("StartCommand twice with one key = %s, %s; want one command", a.ID, b.ID)
		}
		g.exec.setMissing("TOKEN_A")
		if m, _ := g.exec.CheckCredentials(g.ctx, []string{"TOKEN_A", "TOKEN_B"}); !slices.Equal(m, []string{"TOKEN_A"}) {
			t.Errorf("missing = %v; want [TOKEN_A]", m)
		}
		ref := port.FileRef{Path: "runs/r1/result.json"}
		g.exec.putFile(ref, []byte("{}"))
		_ = g.exec.WriteFile(g.ctx, port.FileRef{Path: "runs/r1/message.md"}, []byte("hi"))
		if data, ok := g.exec.file(port.FileRef{Path: "runs/r1/message.md"}); !ok || string(data) != "hi" {
			t.Errorf("written file = %q, %v", data, ok)
		}
		if entries, err := g.exec.ListDir(g.ctx, port.FileRef{Path: "runs"}); err != nil || len(entries) != 1 || !entries[0].Dir {
			t.Errorf("ListDir = %+v, %v; want the directory r1", entries, err)
		}
		if _, err := g.exec.ReadFile(g.ctx, port.FileRef{Path: "absent"}); !errors.Is(err, port.ErrFileNotFound) {
			t.Errorf("ReadFile of an absent file = %v", err)
		}
	})

	t.Run("store", func(t *testing.T) {
		g := newRig(t)
		b := g.beginRun(t)
		again, err := g.store.BeginRun(g.ctx, port.BeginRun{Key: "second", Session: b.Session, Run: ids.New[ids.RunID]()})
		if !errors.Is(err, agent.ErrSessionRunning) {
			t.Fatalf("second run of a running session = %+v, %v; want agent.ErrSessionRunning", again, err)
		}
		if _, err = g.store.Run(context.Background(), nil, b.Run); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("Run without a tenant = %v; want tenant.ErrNoTenantInContext", err)
		}
		row, _ := g.store.runOf(b.Run)
		if err = g.store.RecordNotStarted(g.ctx, b.Run, agent.NotStartedNoCapacity, nil, ""); err != nil {
			t.Fatalf("RecordNotStarted: %v", err)
		}
		s, _ := g.store.Session(g.ctx, nil, b.Session)
		if s.State != agent.SessionIdle {
			t.Errorf("session after not_started = %s; want idle", s.State)
		}
		retry, err := g.store.BeginRun(g.ctx, port.BeginRun{
			Key: row.key, Session: ids.New[ids.SessionID](), New: &port.NewSession{Kind: agent.KindEngineer}, Run: ids.New[ids.RunID](),
		})
		if err != nil || retry.Existing || retry.Session != b.Session {
			t.Errorf("start after not_started = %+v, %v; want a new run of the same session", retry, err)
		}
		q := agent.QuestionID("q1")
		g.store.addQuestion(agent.QuestionRecord{ID: q, Run: b.Run})
		kept := agent.Answer{Text: "first", Source: agent.AnswerFromUser}
		_, _, _ = g.store.AnswerQuestion(g.ctx, q, kept)
		if a, had, _ := g.store.AnswerQuestion(g.ctx, q, agent.Answer{Text: "second", Source: agent.AnswerFromUser}); !had || a != kept {
			t.Errorf("second answer = %+v, %v; want the first kept", a, had)
		}
	})

	t.Run("results and tokens", func(t *testing.T) {
		g := newRig(t)
		g.results.scriptValidations(validation{result: agent.Result{Kind: "work-item-report"}})
		if r, p, err := g.results.Validate([]string{"work-item-report"}, []byte("{}")); err != nil || len(p) != 0 || r.Kind != "work-item-report" {
			t.Errorf("Validate = %+v, %v, %v", r, p, err)
		}
		v, d, err := g.tokens.Issue()
		if err != nil || v == "" || d == "" || !slices.Equal(g.tokens.values(), []string{v}) {
			t.Errorf("Issue = %q, %q, %v", v, d, err)
		}
		if m := g.results.methods(); !slices.Equal(m, []string{"Validate"}) {
			t.Errorf("results calls = %v", m)
		}
	})
}
