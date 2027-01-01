package host

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
)

const (
	serveChildEnv       = "DEEPFLOW_HOST_SERVETEST_DIR"
	serveChildPlanFile  = "child.json"
	serveChildListening = "listening"
	serveChildStopping  = "stopping"
	serveChildBlocked   = "blocked"
	serveChildHeld      = "held"
)

// serveChildPlan is what a child process runs: the service of Config with
// the stub backend, the test verifier, the test tool, a serveWatch and the
// browser routes, holding GET /servetest/hold open with Hold, and with a wired
// module whose Start blocks until its context ends with BlockStart.
type serveChildPlan struct {
	Config     Config
	Hold       bool
	BlockStart bool
}

// serveChildMain makes the test binary a service child when the parent
// started it as one; each test that starts children calls it first.
func serveChildMain(t *testing.T) {
	if dir := os.Getenv(serveChildEnv); dir != "" {
		os.Exit(serveChild(t, dir))
	}
}

// serveChild runs the plan in dir and returns the exit code Main would: it
// writes a returned error to stderr as Main does, and on stdout one line as
// the listeners open, as its serveWatch sees the stop after that, as the
// blocking Start begins and as a request is held.
func serveChild(t *testing.T, dir string) int {
	raw, err := os.ReadFile(filepath.Join(dir, serveChildPlanFile))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return exitFailure
	}
	var plan serveChildPlan
	if err = json.Unmarshal(raw, &plan); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return exitFailure
	}
	say := func(line string) { fmt.Println(line) }
	watch := newServeWatch()
	entries := []wiringEntry{watch.entry(), serveBrowserEntry(plan.Hold, func() { say(serveChildHeld) })}
	if plan.BlockStart {
		entries = append(entries, asmEntry("servetest-block", core.Module{
			Name: "servetest.block",
			Start: func(ctx context.Context, _ *core.Registry, _ any) error {
				say(serveChildBlocked)
				<-ctx.Done()
				return ctx.Err()
			},
		}))
	}
	go func() {
		o := <-watch.opened
		say(fmt.Sprintf("%s %s %s %v", serveChildListening, o.sessions, o.browser, o.err))
		<-watch.stopping
		say(serveChildStopping)
	}()
	if err = serve(context.Background(), plan.Config, asmBackend(t), serveEntries(newAsmVerifier(), entries...), os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "deepflow: "+err.Error())
		return exitFailure
	}
	return exitOK
}

// serveChildProc is a running service child.
type serveChildProc struct {
	cmd        *exec.Cmd
	lines      chan string
	exited     chan struct{}
	stderrPath string
	seen       []string
	state      *os.ProcessState
}

// serveChildStart starts the test binary as a service child running plan.
func serveChildStart(t *testing.T, plan serveChildPlan) *serveChildProc {
	t.Helper()
	dir := t.TempDir()
	raw, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, serveChildPlanFile), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	top, _, _ := strings.Cut(t.Name(), "/")
	c := &serveChildProc{
		cmd:        exec.Command(binary, "-test.run=^"+top+"$"),
		lines:      make(chan string, 64),
		exited:     make(chan struct{}),
		stderrPath: filepath.Join(dir, "stderr.txt"),
	}
	stderr, err := os.Create(c.stderrPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stderr.Close() })
	c.cmd.Env = append(os.Environ(), serveChildEnv+"="+dir)
	c.cmd.Stderr = stderr
	c.cmd.WaitDelay = 5 * time.Second
	stdout, err := c.cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = c.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			c.lines <- scanner.Text()
		}
		close(c.lines)
		_ = c.cmd.Wait()
		close(c.exited)
	}()
	t.Cleanup(func() {
		_ = c.cmd.Process.Kill()
		<-c.exited
	})
	return c
}

// expect returns the next line the child writes that starts with prefix.
func (c *serveChildProc) expect(t *testing.T, prefix string) string {
	t.Helper()
	timeout := time.After(serveWait)
	for {
		select {
		case line, ok := <-c.lines:
			if !ok {
				t.Fatalf("the child ended before writing %q; stderr:\n%s", prefix, c.stderr(t))
			}
			c.seen = append(c.seen, line)
			if strings.HasPrefix(line, prefix) {
				return line
			}
		case <-timeout:
			t.Fatalf("the child did not write %q", prefix)
		}
	}
}

// listening waits for the listeners to open and returns their addresses.
func (c *serveChildProc) listening(t *testing.T) (sessions, browser string) {
	t.Helper()
	fields := strings.Fields(c.expect(t, serveChildListening))
	if len(fields) != 4 || fields[3] != "<nil>" {
		t.Fatalf("the child's listeners: %v", fields)
	}
	return fields[1], fields[2]
}

func (c *serveChildProc) signal(t *testing.T) {
	t.Helper()
	if err := c.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
}

// wait returns how the child ended, with every line it wrote in seen.
func (c *serveChildProc) wait(t *testing.T) *os.ProcessState {
	t.Helper()
	if c.state == nil {
		select {
		case <-c.exited:
		case <-time.After(serveWait):
			t.Fatal("the child did not end")
		}
		for line := range c.lines {
			c.seen = append(c.seen, line)
		}
		c.state = c.cmd.ProcessState
	}
	return c.state
}

// exitCode waits for the child and fails the test unless it exited with code.
func (c *serveChildProc) exitCode(t *testing.T, code int) {
	t.Helper()
	if state := c.wait(t); state.ExitCode() != code {
		t.Fatalf("the child ended with %v, want exit code %d; stderr:\n%s", state, code, c.stderr(t))
	}
}

func (c *serveChildProc) stderr(t *testing.T) string {
	t.Helper()
	return string(dbReadFile(t, c.stderrPath))
}

// serveHold sends a request to the held route of the browser listener at
// address and returns once the child holds it; the answer is not read.
func serveHold(t *testing.T, c *serveChildProc, address string) {
	t.Helper()
	go func() {
		resp, err := (&http.Client{Timeout: 5 * time.Minute}).Get("http://" + address + serveHoldPath)
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
	c.expect(t, serveChildHeld)
}

// TestNormalStopRecordedOnlyOnSignal checks, in child processes, the exit
// code and the lifecycle rows of each way a service run ends.
func TestNormalStopRecordedOnlyOnSignal(t *testing.T) {
	serveChildMain(t)
	started := []string{string(LifecycleStart)}
	stopped := []string{string(LifecycleStart), string(LifecycleStop)}

	t.Run("signal after serving", func(t *testing.T) {
		cfg := asmConfig(t)
		child := serveChildStart(t, serveChildPlan{Config: cfg})
		child.listening(t)
		child.signal(t)
		child.exitCode(t, exitOK)
		if got := asmKinds(t, cfg); !slices.Equal(got, stopped) {
			t.Errorf("lifecycle rows %v, want %v", got, stopped)
		}
		if text := child.stderr(t); len(asmRecords(t, text, msgPhaseEnded)) != strings.Count(text, "\n") {
			t.Errorf("stderr of a normal run holds more than phase records:\n%s", text)
		}
		asmHealthy(t, cfg)
	})

	t.Run("port in use", func(t *testing.T) {
		cfg := asmConfig(t)
		cfg.Network.ListenAddress = serveHoldPort(t)
		child := serveChildStart(t, serveChildPlan{Config: cfg})
		child.exitCode(t, exitFailure)
		if got := asmKinds(t, cfg); !slices.Equal(got, started) {
			t.Errorf("lifecycle rows %v, want %v", got, started)
		}
		if text := child.stderr(t); !strings.Contains(text, `"`+listenerSessions+`"`) || !strings.Contains(text, cfg.Network.ListenAddress.String()) {
			t.Errorf("stderr does not name the listener %s on %s:\n%s", listenerSessions, cfg.Network.ListenAddress, text)
		}
	})

	t.Run("second signal while a request is held", func(t *testing.T) {
		cfg := asmConfig(t)
		cfg.Network.DrainTimeout = 5 * time.Minute
		child := serveChildStart(t, serveChildPlan{Config: cfg, Hold: true})
		_, browser := child.listening(t)
		serveHold(t, child, browser)
		child.signal(t)
		child.expect(t, serveChildStopping)
		child.signal(t)
		state := child.wait(t)
		if status, ok := state.Sys().(syscall.WaitStatus); !ok || !status.Signaled() || status.Signal() != syscall.SIGTERM {
			t.Fatalf("the child ended with %v, want the end by SIGTERM; stderr:\n%s", state, child.stderr(t))
		}
		if got := asmKinds(t, cfg); !slices.Equal(got, started) {
			t.Errorf("lifecycle rows %v, want %v", got, started)
		}
	})

	t.Run("signal during startup", func(t *testing.T) {
		cfg := asmConfig(t)
		child := serveChildStart(t, serveChildPlan{Config: cfg, BlockStart: true})
		child.expect(t, serveChildBlocked)
		child.signal(t)
		child.exitCode(t, exitOK)
		if got := asmKinds(t, cfg); !slices.Equal(got, started) {
			t.Errorf("lifecycle rows %v, want %v", got, started)
		}
		if slices.ContainsFunc(child.seen, func(line string) bool { return strings.HasPrefix(line, serveChildListening) }) {
			t.Errorf("the listeners opened: %v", child.seen)
		}
		if log := string(dbReadFile(t, ServiceLogFile(cfg.Paths.DataDir))); strings.Contains(log, "an HTTP listener is listening") {
			t.Errorf("a listener opened:\n%s", log)
		}
		if text := child.stderr(t); len(asmRecords(t, text, msgPhaseEnded)) != strings.Count(text, "\n") {
			t.Errorf("stderr of a stop during startup holds more than phase records:\n%s", text)
		}
		if stopping := serveRecord(t, cfg, msgStopping); stopping["reason"] != stopReasonStartup {
			t.Errorf("stop logged as %v, want the reason %q", stopping, stopReasonStartup)
		}
		asmHealthy(t, cfg)
	})

	t.Run("request held past the drain timeout", func(t *testing.T) {
		cfg := asmConfig(t)
		cfg.Network.DrainTimeout = time.Second
		child := serveChildStart(t, serveChildPlan{Config: cfg, Hold: true})
		_, browser := child.listening(t)
		serveHold(t, child, browser)
		child.signal(t)
		child.exitCode(t, exitOK)
		if got := asmKinds(t, cfg); !slices.Equal(got, stopped) {
			t.Errorf("lifecycle rows %v, want %v", got, stopped)
		}
		problems := asmLogProblems(t, cfg)
		if len(problems) != 1 || !strings.Contains(problems[0], `"WARN"`) || !strings.Contains(problems[0], `"listener":"`+listenerBrowser+`"`) {
			t.Errorf("service log problems %q, want one warning naming the listener %s", problems, listenerBrowser)
		}
	})
}

// serveRecord returns the first record host wrote to cfg's service log with
// message msg.
func serveRecord(t *testing.T, cfg Config, msg string) map[string]any {
	t.Helper()
	records := asmHostRecords(t, cfg, msg)
	if len(records) == 0 {
		t.Fatalf("the service log has no record %q of %s", msg, ModuleName)
	}
	return records[0]
}

// serveWantSettings returns the value host logs for each setting of cfg, in
// the text form of fmt.Sprint over the decoded JSON.
func serveWantSettings(cfg Config) map[string]string {
	p, n, s, se, te := cfg.Paths, cfg.Network, cfg.Sandbox, cfg.Sessions, cfg.Telemetry
	want := map[string]string{
		keyDataDir:                     p.DataDir,
		keyProgramDir:                  p.ProgramDir,
		keyServiceDir:                  p.ServiceDir,
		keyMemoryRoot:                  p.MemoryRoot,
		keyClaudeConfigDir:             p.ClaudeConfigDir,
		keyCredentialsDir:              p.CredentialsDir,
		keyKnownHosts:                  p.KnownHosts,
		keySSHAgentName:                p.SSHAgent.Name,
		keySSHAgentSocket:              p.SSHAgent.Socket,
		keyEncryptionKeyFile:           p.EncryptionKeyFile,
		keyListenAddress:               n.ListenAddress.String(),
		keyBrowserListenAddress:        n.BrowserListenAddress.String(),
		keySandboxAddress:              n.SandboxAddress.String(),
		keySandboxNetwork:              n.SandboxNetwork,
		keyDrainTimeout:                n.DrainTimeout.String(),
		keyWriteTimeout:                n.WriteTimeout.String(),
		keyDefaultImage:                s.DefaultImage,
		keyAllowedImages:               fmt.Sprint(s.AllowedImages),
		keyDeployment:                  s.Deployment,
		keyHelperRetry:                 s.HelperRetry.String(),
		keyDockerHost:                  s.DockerHost,
		keyReconcileInterval:           s.ReconcileInterval.String(),
		keyMaxSandboxes:                fmt.Sprint(s.MaxSandboxes),
		keyCheckInterval:               se.CheckInterval.String(),
		keyLeftoverSandboxGrace:        se.LeftoverSandboxGrace.String(),
		keyAssistantSilentFor:          se.AssistantSilentFor.String(),
		keyAssistantStopGrace:          se.AssistantStopGrace.String(),
		keyAssistantInvalidResultLimit: fmt.Sprint(se.AssistantInvalidResultLimit),
		keyTranscriptRetentionDays:     fmt.Sprint(se.TranscriptRetentionDays),
		keyRawEventRetention:           te.RawEventRetention.String(),
		keyCommandTextLimit:            fmt.Sprint(te.CommandTextLimit),
		keyQueueLimit:                  fmt.Sprint(te.QueueLimit),
		keyRequestSizeLimit:            fmt.Sprint(te.RequestSizeLimit),
		keySlowStatementThreshold:      cfg.Database.SlowStatementThreshold.String(),
		keyLogLevel:                    cfg.Log.Level,
		keyLogMaxSizeMB:                fmt.Sprint(cfg.Log.MaxSizeMB),
		keyLogMaxFiles:                 fmt.Sprint(cfg.Log.MaxFiles),
	}
	for key, values := range map[string]map[string]string{keyProjectRoots: p.ProjectRoots, keySupervisors: s.Supervisors, keyHelpers: s.Helpers} {
		for name, value := range values {
			want[key+"."+name] = value
		}
	}
	return want
}

// TestServeLogsSettingsWithoutKey checks host's own records of a run, and
// that the database encryption key appears in no record, error or stderr.
func TestServeLogsSettingsWithoutKey(t *testing.T) {
	serveChildMain(t)
	cfg := asmConfig(t)
	cfg.Paths.SSHAgent = &SSHAgent{Name: "servetest-agent", Socket: filepath.Join(cfg.Paths.DataDir, "agent.sock")}
	child := serveChildStart(t, serveChildPlan{Config: cfg})
	sessions, browser := child.listening(t)
	child.signal(t)
	child.exitCode(t, exitOK)
	asmHealthy(t, cfg)
	failing := cfg
	failing.Network.ListenAddress = serveHoldPort(t)
	failed := serveChildStart(t, serveChildPlan{Config: failing})
	failed.exitCode(t, exitFailure)

	key := strings.TrimSpace(string(dbReadFile(t, cfg.Paths.EncryptionKeyFile)))
	if len(key) < 14 {
		t.Fatalf("the key file holds %d bytes", len(key))
	}
	texts := map[string]string{
		"service log":               string(dbReadFile(t, ServiceLogFile(cfg.Paths.DataDir))),
		"stderr of the normal run":  child.stderr(t),
		"error of the failed start": failed.stderr(t),
	}
	for name, text := range texts {
		if strings.Contains(text, key) {
			t.Errorf("the %s holds the encryption key", name)
		}
	}
	if !strings.Contains(texts["error of the failed start"], listenerSessions) {
		t.Errorf("the failed start wrote no error:\n%s", texts["error of the failed start"])
	}

	starting := serveRecord(t, cfg, msgStarting)
	want := serveWantSettings(cfg)
	want["version"] = Version()
	for key := range configItems() {
		if _, ok := want[key]; !ok && !slices.ContainsFunc(slices.Collect(maps.Keys(want)), func(k string) bool { return strings.HasPrefix(k, key+".") }) {
			t.Errorf("the test expects no value for the setting %s", key)
		}
	}
	for key, value := range want {
		if got, ok := starting[key]; !ok || fmt.Sprint(got) != value {
			t.Errorf("setting %s logged as %v (present %v), want %q", key, got, ok, value)
		}
	}
	listening := serveRecord(t, cfg, msgListenersOpen)
	if listening[listenerSessions] != sessions || listening[listenerBrowser] != browser {
		t.Errorf("listeners logged as %v, want sessions %s and browser %s", listening, sessions, browser)
	}
	if stopping := serveRecord(t, cfg, msgStopping); stopping["reason"] != stopReasonNormal {
		t.Errorf("stop logged as %v, want the reason %q", stopping, stopReasonNormal)
	}
}
