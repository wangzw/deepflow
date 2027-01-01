package runner

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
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
	for _, name := range []string{"Store", "Exec", "External", "Briefs", "Results", "Records", "Credentials", "Tokens", "Clock"} {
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

	t.Run("external, briefs, results, tokens and records", func(t *testing.T) {
		g := newRig(t)
		p := ids.New[ids.ProjectID]()
		g.external.addProject(p, port.ProjectDirs{Root: "/work/p", Memory: "/mem/p"}, "platform text")
		if d, err := g.external.ProjectDirs(g.ctx, p); err != nil || d.Root != "/work/p" || d.Memory != "/mem/p" {
			t.Errorf("ProjectDirs = %+v, %v", d, err)
		}
		if _, err := g.external.ProjectDirs(g.ctx, ids.New[ids.ProjectID]()); !errors.Is(err, port.ErrUnknownProject) {
			t.Errorf("ProjectDirs of an unknown project = %v; want port.ErrUnknownProject", err)
		}
		g.external.fail("PlatformSection", errBoom)
		if _, err := g.external.PlatformSection(g.ctx, p); !errors.Is(err, errBoom) {
			t.Errorf("scripted PlatformSection error = %v", err)
		}
		if s, err := g.external.PlatformSection(g.ctx, p); err != nil || s != "platform text" {
			t.Errorf("PlatformSection = %q, %v", s, err)
		}

		first, _ := g.briefs.RoleBrief(agent.KindEngineer, "platform text")
		g.briefs.setVersion("brief-v2")
		second, _ := g.briefs.RoleBrief(agent.KindEngineer, "platform text")
		if first.Version != "brief-v1" || second.Version != "brief-v2" || first.Text == second.Text {
			t.Errorf("role briefs %+v and %+v; want the version to change between calls", first, second)
		}
		in := port.MessageFileInput{Kind: agent.KindEngineer, Message: "do it", RunDir: "/work/p/run", AllowedKinds: []string{"work-item-report"}}
		if data, err := g.briefs.MessageFile(in); err != nil || !strings.Contains(string(data), "do it") {
			t.Errorf("MessageFile = %q, %v", data, err)
		}
		if c := g.briefs.callsOf("MessageFile"); len(c) != 1 || c[0].Args[0].(port.MessageFileInput).RunDir != "/work/p/run" {
			t.Errorf("MessageFile calls = %+v; want the input recorded", c)
		}

		g.results.refuse("nonsense")
		if _, err := g.results.Expect([]string{"work-item-report", "nonsense"}); !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("Expect with a refused kind = %v; want agent.ErrInvalidRequest", err)
		}
		if data, err := g.results.Expect([]string{"work-item-report"}); err != nil || !strings.Contains(string(data), "work-item-report") {
			t.Errorf("Expect = %q, %v", data, err)
		}
		g.results.scriptValidations(validation{result: agent.Result{Kind: "work-item-report"}}, validation{problems: []string{"bad"}})
		if r, pr, err := g.results.Validate([]string{"work-item-report"}, []byte("{}")); err != nil || len(pr) != 0 || r.Kind != "work-item-report" {
			t.Errorf("Validate = %+v, %v, %v", r, pr, err)
		}
		if _, pr, _ := g.results.Validate(nil, nil); !slices.Equal(pr, []string{"bad"}) {
			t.Errorf("second Validate problems = %v", pr)
		}

		v1, d1, err := g.tokens.Issue()
		v2, d2, _ := g.tokens.Issue()
		if err != nil || v1 == "" || d1 == "" || v1 == v2 || d1 == d2 || !slices.Equal(g.tokens.values(), []string{v1, v2}) {
			t.Errorf("Issue = %q, %q, %v; then %q, %q", v1, d1, err, v2, d2)
		}
		g.tokens.fail("Issue", errBoom)
		if _, _, err = g.tokens.Issue(); !errors.Is(err, errBoom) {
			t.Errorf("scripted Issue error = %v", err)
		}

		g.files["sessions/s1/a.jsonl"] = &fstest.MapFile{Data: []byte("{}\n")}
		rc, err := g.records.ReadSessionRecord(g.ctx, "sessions/s1/a.jsonl")
		if err != nil {
			t.Fatalf("ReadSessionRecord: %v", err)
		}
		if data, _ := io.ReadAll(rc); string(data) != "{}\n" {
			t.Errorf("record = %q", data)
		}
		_ = rc.Close()
		if _, err := g.records.ReadSessionRecord(g.ctx, "sessions/absent"); !errors.Is(err, port.ErrFileNotFound) {
			t.Errorf("record of an absent file = %v; want port.ErrFileNotFound", err)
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
}

// TestStoreFakeFollowsStore checks the storeFake against the contract of
// port.Store the launch and the outcome rely on: the token digest written at
// BeginRun and kept on a repeat, the unknown reason on a repeat, the
// ended-architect mode in RunState, and conflicts that name their holder.
func TestStoreFakeFollowsStore(t *testing.T) {
	newSession := func(g *rig, key ids.IdempotencyKey, digest string) port.BegunRun {
		t.Helper()
		b, err := g.store.BeginRun(g.ctx, port.BeginRun{
			Key: key, Session: ids.New[ids.SessionID](), New: &port.NewSession{Kind: agent.KindArchitect},
			Run: ids.New[ids.RunID](), TokenDigest: digest,
		})
		if err != nil {
			t.Fatalf("BeginRun %s: %v", key, err)
		}
		return b
	}

	t.Run("digest and unknown reason", func(t *testing.T) {
		g := newRig(t)
		b := newSession(g, "k1", "digest-1")
		if got := g.store.digestOf(b.Run); got != "digest-1" {
			t.Errorf("digest after BeginRun = %q; want digest-1", got)
		}
		if err := g.store.RecordCommand(g.ctx, b.Run, "cmd-1", "no_reply"); err != nil {
			t.Fatalf("RecordCommand: %v", err)
		}
		again, err := g.store.BeginRun(g.ctx, port.BeginRun{
			Key: "k1", Session: ids.New[ids.SessionID](), New: &port.NewSession{Kind: agent.KindArchitect},
			Run: ids.New[ids.RunID](), TokenDigest: "digest-2",
		})
		if err != nil || !again.Existing || again.Run != b.Run {
			t.Fatalf("repeat = %+v, %v; want the same run", again, err)
		}
		if again.CommandID != "cmd-1" || again.UnknownReason != "no_reply" {
			t.Errorf("repeat carries command %q, reason %q; want cmd-1 and no_reply", again.CommandID, again.UnknownReason)
		}
		if got := g.store.digestOf(b.Run); got != "digest-1" {
			t.Errorf("digest after a repeat = %q; want digest-1 kept", got)
		}
	})

	t.Run("ended architect", func(t *testing.T) {
		g := newRig(t)
		b := newSession(g, "k1", "")
		st, err := g.store.RunState(g.ctx, b.Run)
		if err != nil || st.EndedArchitect != "" {
			t.Errorf("RunState of a first run = %q, %v; want no mode", st.EndedArchitect, err)
		}
		out := port.OutcomeInput{Run: b.Run, Outcome: agent.Outcome{Kind: agent.OutcomeNoResult}, SessionAfter: agent.SessionIdle}
		if err = g.store.RecordOutcome(g.ctx, out); err != nil {
			t.Fatalf("RecordOutcome: %v", err)
		}
		if _, err = g.store.EndSession(g.ctx, b.Session, g.clock.Now()); err != nil {
			t.Fatalf("EndSession: %v", err)
		}
		resume := func(key ids.IdempotencyKey, mode agent.EndedArchitectMode) (port.BegunRun, error) {
			return g.store.BeginRun(g.ctx, port.BeginRun{
				Key: key, Session: b.Session, Run: ids.New[ids.RunID](), EndedArchitect: mode,
			})
		}
		if _, err = resume("k2", ""); !errors.Is(err, agent.ErrSessionEnded) || !errors.Is(err, agent.ErrInvalidRequest) {
			t.Fatalf("resume of an ended architect without a mode = %v; want ErrSessionEnded and ErrInvalidRequest", err)
		}
		r, err := resume("k2", agent.EndedReplyOnly)
		if err != nil {
			t.Fatalf("resume reply only: %v", err)
		}
		if st, err = g.store.RunState(g.ctx, r.Run); err != nil || st.EndedArchitect != agent.EndedReplyOnly {
			t.Errorf("RunState of the reply-only run = %q, %v; want reply_only", st.EndedArchitect, err)
		}
		if s, _ := g.store.Session(g.ctx, nil, b.Session); s.State != agent.SessionRunning || !s.EndedAt.IsZero() {
			t.Errorf("session of the resumed run = %s ended at %v; want running and not ended", s.State, s.EndedAt)
		}
	})

	t.Run("conflicts name their holder", func(t *testing.T) {
		g := newRig(t)
		a, b := newSession(g, "k-a", ""), newSession(g, "k-b", "")
		var ke *agent.KeyConflictError

		_, err := g.store.BeginRun(g.ctx, port.BeginRun{Key: "k-a", Session: b.Session, Run: ids.New[ids.RunID]()})
		if !errors.Is(err, agent.ErrKeyConflict) || !errors.As(err, &ke) || ke.Session != a.Session || ke.Run != a.Run || ke.Key != "k-a" {
			t.Errorf("resume of another session with a held key = %v; want the conflict naming session %s and run %s", err, a.Session, a.Run)
		}

		_, err = g.store.BeginRun(g.ctx, port.BeginRun{
			Key: "k-b", Session: ids.New[ids.SessionID](), New: &port.NewSession{Kind: agent.KindArchitect}, Run: ids.New[ids.RunID](),
		})
		if err != nil {
			t.Fatalf("repeat of a start: %v", err)
		}
		if err = g.store.RecordNotStarted(g.ctx, b.Run, agent.NotStartedNoCapacity, nil, ""); err != nil {
			t.Fatalf("RecordNotStarted: %v", err)
		}
		ke = nil
		_, err = g.store.BeginRun(g.ctx, port.BeginRun{Key: "k-b", Session: b.Session, Run: ids.New[ids.RunID]()})
		if !errors.Is(err, agent.ErrKeyConflict) || !errors.As(err, &ke) || ke.Session != b.Session || ke.Run != "" {
			t.Errorf("resume with a released start key = %v; want the conflict naming session %s and no run", err, b.Session)
		}
	})
}
