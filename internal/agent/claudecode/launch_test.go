package claudecode

import (
	"encoding/json"
	"errors"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/brief"
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

const (
	testSession  = "0190f3c4-5a6b-7c8d-9e0f-a1b2c3d4e5f6"
	testBrief    = "You are an engineer session."
	testTokenVar = "DEEPFLOW_RUN_TOKEN_0190f3c45a6b7c8d9e0fa1b2c3d4e5f7"

	wantMCP = `{"mcpServers":{"deepflow":{"type":"http","url":"http://10.0.0.1:8443/mcp?x=1&y=2",` +
		`"headers":{"Authorization":"DeepflowRun ${` + testTokenVar + `}"}}}}`
	wantSettings = `{"autoMemoryDirectory":"/srv/deepflow/memory/p1","cleanupPeriodDays":365,"env":{` +
		`"CLAUDE_CODE_DISABLE_BACKGROUND_TASKS":"1",` +
		`"CLAUDE_CODE_ENABLE_TELEMETRY":"1",` +
		`"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT":"http://10.0.0.1:8443/v1/logs",` +
		`"OTEL_EXPORTER_OTLP_PROTOCOL":"http/protobuf",` +
		`"OTEL_LOGS_EXPORTER":"otlp",` +
		`"OTEL_LOG_ASSISTANT_RESPONSES":"0",` +
		`"OTEL_LOG_RAW_API_BODIES":"0",` +
		`"OTEL_LOG_TOOL_CONTENT":"0",` +
		`"OTEL_LOG_TOOL_DETAILS":"1",` +
		`"OTEL_LOG_USER_PROMPTS":"0",` +
		`"OTEL_METRICS_EXPORTER":"none",` +
		`"OTEL_TRACES_EXPORTER":"none"` +
		`},"otelHeadersHelper":"/opt/deepflow/bin/deepflow-otel-headers"}`
)

// wantSessionEnv is the design's telemetry list plus the background-task switch.
var wantSessionEnv = map[string]string{
	"CLAUDE_CODE_ENABLE_TELEMETRY":         "1",
	"OTEL_LOGS_EXPORTER":                   "otlp",
	"OTEL_EXPORTER_OTLP_PROTOCOL":          "http/protobuf",
	"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT":     "http://10.0.0.1:8443/v1/logs",
	"OTEL_METRICS_EXPORTER":                "none",
	"OTEL_TRACES_EXPORTER":                 "none",
	"OTEL_LOG_TOOL_DETAILS":                "1",
	"OTEL_LOG_USER_PROMPTS":                "0",
	"OTEL_LOG_ASSISTANT_RESPONSES":         "0",
	"OTEL_LOG_TOOL_CONTENT":                "0",
	"OTEL_LOG_RAW_API_BODIES":              "0",
	"CLAUDE_CODE_DISABLE_BACKGROUND_TASKS": "1",
}

func validLaunch() Launch {
	return Launch{
		Kind:              agent.KindEngineer,
		Session:           testSession,
		Brief:             testBrief,
		MCPURL:            "http://10.0.0.1:8443/mcp?x=1&y=2",
		TokenVariable:     testTokenVar,
		TelemetryURL:      "http://10.0.0.1:8443/v1/logs",
		MemoryDir:         "/srv/deepflow/memory/p1",
		ConfigDir:         "/home/deepflow/.claude",
		CleanupPeriodDays: 365,
		Env: map[string]string{
			"DEEPFLOW_RUN_DIR": "/work/project/.workflow/runs/r1",
			"DEEPFLOW_RUN_ID":  "0190f3c4-5a6b-7c8d-9e0f-a1b2c3d4e5f7",
		},
	}
}

func mustCommand(t *testing.T, l Launch) Command {
	t.Helper()
	c, err := l.Command()
	if err != nil {
		t.Fatalf("Command: %v", err)
	}
	return c
}

func argAfter(t *testing.T, args []string, flag string) string {
	t.Helper()
	i := slices.Index(args, flag)
	if i < 0 || i+1 >= len(args) {
		t.Fatalf("no value after %s in %q", flag, args)
	}
	return args[i+1]
}

func decodeSettings(t *testing.T, c Command) map[string]json.RawMessage {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(argAfter(t, c.Args, "--settings")), &m); err != nil {
		t.Fatalf("decode --settings: %v", err)
	}
	return m
}

func decodeSettingsEnv(t *testing.T, c Command) map[string]string {
	t.Helper()
	var env map[string]string
	if err := json.Unmarshal(decodeSettings(t, c)["env"], &env); err != nil {
		t.Fatalf("decode --settings env: %v", err)
	}
	return env
}

// TestCommandFirstLaunch checks the full argument vector of a first launch.
func TestCommandFirstLaunch(t *testing.T) {
	c := mustCommand(t, validLaunch())
	want := []string{
		"claude",
		"--print", "--input-format", "stream-json", "--output-format", "stream-json",
		"--verbose", "--replay-user-messages",
		"--session-id", testSession,
		"--model", "default",
		"--permission-mode", "bypassPermissions",
		"--append-system-prompt", testBrief,
		"--mcp-config", wantMCP,
		"--settings", wantSettings,
	}
	if !slices.Equal(c.Args, want) {
		t.Errorf("Args =\n%q\nwant\n%q", c.Args, want)
	}
}

// TestCommandResume checks the full argument vector of a resume.
func TestCommandResume(t *testing.T) {
	l := validLaunch()
	l.Resume = true
	c := mustCommand(t, l)
	want := []string{
		"claude",
		"--print", "--input-format", "stream-json", "--output-format", "stream-json",
		"--verbose", "--replay-user-messages",
		"--resume", testSession,
		"--model", "default",
		"--permission-mode", "bypassPermissions",
		"--append-system-prompt", testBrief,
		"--mcp-config", wantMCP,
		"--settings", wantSettings,
	}
	if !slices.Equal(c.Args, want) {
		t.Errorf("Args =\n%q\nwant\n%q", c.Args, want)
	}
}

// TestCommandAssistantPartialMessages checks that only assistant sessions get
// --include-partial-messages, right after the streaming flags.
func TestCommandAssistantPartialMessages(t *testing.T) {
	for _, k := range []agent.SessionKind{agent.KindArchitect, agent.KindEngineer, agent.KindReviewer, agent.KindTriager, agent.KindDispatcher, agent.KindAssistant} {
		t.Run(string(k), func(t *testing.T) {
			l := validLaunch()
			l.Kind = k
			c := mustCommand(t, l)
			n := 0
			for _, a := range c.Args {
				if a == "--include-partial-messages" {
					n++
				}
			}
			want := 0
			if k == agent.KindAssistant {
				want = 1
				if c.Args[8] != "--include-partial-messages" {
					t.Errorf("Args[8] = %q, want --include-partial-messages", c.Args[8])
				}
			}
			if n != want {
				t.Errorf("--include-partial-messages appears %d times, want %d", n, want)
			}
		})
	}
}

// TestCommandSnapshotOff checks that --system-prompt-snapshot off follows the
// brief exactly when SnapshotOff is set.
func TestCommandSnapshotOff(t *testing.T) {
	for _, off := range []bool{false, true} {
		l := validLaunch()
		l.Resume = true
		l.SnapshotOff = off
		c := mustCommand(t, l)
		i := slices.Index(c.Args, "--system-prompt-snapshot")
		if !off {
			if i >= 0 {
				t.Errorf("SnapshotOff false: flag present in %q", c.Args)
			}
			continue
		}
		if i < 0 || c.Args[i+1] != "off" || c.Args[i-2] != "--append-system-prompt" {
			t.Fatalf("SnapshotOff true: want --system-prompt-snapshot off after the brief, got %q", c.Args)
		}
		if slices.Index(c.Args[i+1:], "--system-prompt-snapshot") >= 0 {
			t.Errorf("flag repeated in %q", c.Args)
		}
	}
}

// TestSettingsJSON checks that --settings holds exactly its four members with
// the launch's values.
func TestSettingsJSON(t *testing.T) {
	l := validLaunch()
	l.MemoryDir = "/srv/deepflow/memory/other"
	l.CleanupPeriodDays = 90
	c := mustCommand(t, l)
	m := decodeSettings(t, c)
	if got := slices.Sorted(maps.Keys(m)); !slices.Equal(got, []string{"autoMemoryDirectory", "cleanupPeriodDays", "env", "otelHeadersHelper"}) {
		t.Fatalf("members = %q", got)
	}
	var s struct {
		AutoMemoryDirectory string
		CleanupPeriodDays   int
		Env                 map[string]string
		OtelHeadersHelper   string
	}
	if err := json.Unmarshal([]byte(argAfter(t, c.Args, "--settings")), &s); err != nil {
		t.Fatal(err)
	}
	if s.AutoMemoryDirectory != l.MemoryDir || s.CleanupPeriodDays != 90 || s.OtelHeadersHelper != OtelHeadersHelper {
		t.Errorf("settings = %+v", s)
	}
	if !maps.Equal(s.Env, wantSessionEnv) {
		t.Errorf("env = %v, want %v", s.Env, wantSessionEnv)
	}
}

// TestTelemetryEnvInBothPlaces checks that every telemetry variable and the
// background-task switch have the same value in the environment and in
// --settings env, and that the retired header and resource variables are absent.
func TestTelemetryEnvInBothPlaces(t *testing.T) {
	c := mustCommand(t, validLaunch())
	settingsEnv := decodeSettingsEnv(t, c)
	for k, v := range wantSessionEnv {
		if c.Env[k] != v {
			t.Errorf("Env[%s] = %q, want %q", k, c.Env[k], v)
		}
		if settingsEnv[k] != v {
			t.Errorf("--settings env[%s] = %q, want %q", k, settingsEnv[k], v)
		}
	}
	for _, retired := range []string{"OTEL_RESOURCE_ATTRIBUTES", "OTEL_EXPORTER_OTLP_HEADERS"} {
		if _, ok := c.Env[retired]; ok {
			t.Errorf("Env has %s", retired)
		}
		for _, a := range c.Args {
			if strings.Contains(a, retired) {
				t.Errorf("an argument mentions %s: %q", retired, a)
			}
		}
	}
}

// TestMCPConfigReferencesTokenVariable checks the single MCP server and its
// header, and that the token variable's name appears nowhere else.
func TestMCPConfigReferencesTokenVariable(t *testing.T) {
	c := mustCommand(t, validLaunch())
	var cfg struct {
		MCPServers map[string]struct {
			Type    string
			URL     string
			Headers map[string]string
		}
	}
	mcp := argAfter(t, c.Args, "--mcp-config")
	if err := json.Unmarshal([]byte(mcp), &cfg); err != nil {
		t.Fatal(err)
	}
	if len(cfg.MCPServers) != 1 {
		t.Fatalf("servers = %v", cfg.MCPServers)
	}
	s, ok := cfg.MCPServers["deepflow"]
	if !ok || s.Type != "http" || s.URL != "http://10.0.0.1:8443/mcp?x=1&y=2" {
		t.Fatalf("server = %+v", cfg.MCPServers)
	}
	if want := map[string]string{"Authorization": "DeepflowRun ${" + testTokenVar + "}"}; !maps.Equal(s.Headers, want) {
		t.Errorf("headers = %v, want %v", s.Headers, want)
	}
	for _, a := range c.Args {
		if a != mcp && strings.Contains(a, testTokenVar) {
			t.Errorf("argument %q mentions the token variable", a)
		}
	}
	if strings.Count(mcp, testTokenVar) != 1 {
		t.Errorf("--mcp-config mentions the token variable %d times", strings.Count(mcp, testTokenVar))
	}
	for k, v := range c.Env {
		if strings.Contains(k, testTokenVar) || strings.Contains(v, testTokenVar) {
			t.Errorf("Env %s=%s mentions the token variable", k, v)
		}
	}
}

// TestCommandDeterministic checks that the same Launch gives byte-identical
// arguments and the same environment.
func TestCommandDeterministic(t *testing.T) {
	l := validLaunch()
	for i := range 20 {
		l.Env["CALLER_VAR_"+string(rune('A'+i))] = "v"
	}
	a, b := mustCommand(t, l), mustCommand(t, l)
	if strings.Join(a.Args, "\x00") != strings.Join(b.Args, "\x00") {
		t.Errorf("Args differ:\n%q\n%q", a.Args, b.Args)
	}
	if !maps.Equal(a.Env, b.Env) {
		t.Errorf("Env differ:\n%v\n%v", a.Env, b.Env)
	}
}

// TestLaunchValidate checks that each invalid field is refused with an error
// matching agent.ErrInvalidRequest that names the field, and that every
// problem is named when there are several.
func TestLaunchValidate(t *testing.T) {
	cases := []struct {
		name  string
		field string
		edit  func(*Launch)
	}{
		{"kind empty", "Kind", func(l *Launch) { l.Kind = "" }},
		{"kind unknown", "Kind", func(l *Launch) { l.Kind = "boss" }},
		{"session empty", "Session", func(l *Launch) { l.Session = "" }},
		{"session uppercase", "Session", func(l *Launch) { l.Session = ids.SessionID(strings.ToUpper(testSession)) }},
		{"brief blank", "Brief", func(l *Launch) { l.Brief = " \n\t" }},
		{"snapshot off on first launch", "SnapshotOff", func(l *Launch) { l.SnapshotOff = true }},
		{"mcp url empty", "MCPURL", func(l *Launch) { l.MCPURL = "" }},
		{"mcp url scheme", "MCPURL", func(l *Launch) { l.MCPURL = "ftp://10.0.0.1/mcp" }},
		{"mcp url no host", "MCPURL", func(l *Launch) { l.MCPURL = "http:///mcp" }},
		{"telemetry url relative", "TelemetryURL", func(l *Launch) { l.TelemetryURL = "/v1/logs" }},
		{"telemetry url unparsable", "TelemetryURL", func(l *Launch) { l.TelemetryURL = "http://[::1" }},
		{"memory dir empty", "MemoryDir", func(l *Launch) { l.MemoryDir = "" }},
		{"memory dir relative", "MemoryDir", func(l *Launch) { l.MemoryDir = "memory/p1" }},
		{"memory dir unclean", "MemoryDir", func(l *Launch) { l.MemoryDir = "/srv/deepflow/../memory" }},
		{"config dir trailing slash", "ConfigDir", func(l *Launch) { l.ConfigDir = "/home/deepflow/.claude/" }},
		{"cleanup zero", "CleanupPeriodDays", func(l *Launch) { l.CleanupPeriodDays = 0 }},
		{"cleanup negative", "CleanupPeriodDays", func(l *Launch) { l.CleanupPeriodDays = -1 }},
		{"token variable empty", "TokenVariable", func(l *Launch) { l.TokenVariable = "" }},
		{"token variable other prefix", "TokenVariable", func(l *Launch) { l.TokenVariable = "RUN_TOKEN_0190" }},
		{"token variable prefix only", "TokenVariable", func(l *Launch) { l.TokenVariable = "DEEPFLOW_RUN_TOKEN_" }},
		{"token variable hyphen", "TokenVariable", func(l *Launch) { l.TokenVariable = "DEEPFLOW_RUN_TOKEN_0190-f3c4" }},
		{"env key leading digit", "Env", func(l *Launch) { l.Env["1RUN"] = "x" }},
		{"env key with equals", "Env", func(l *Launch) { l.Env["A=B"] = "x" }},
		{"env key empty", "Env", func(l *Launch) { l.Env[""] = "x" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := validLaunch()
			tc.edit(&l)
			_, err := l.Command()
			if !errors.Is(err, agent.ErrInvalidRequest) {
				t.Fatalf("err = %v, want ErrInvalidRequest", err)
			}
			if !strings.Contains(err.Error(), tc.field) {
				t.Errorf("err = %v, want it to name %s", err, tc.field)
			}
		})
	}
	t.Run("every problem named", func(t *testing.T) {
		l := validLaunch()
		l.Brief = ""
		l.CleanupPeriodDays = 0
		l.ConfigDir = "relative"
		_, err := l.Command()
		if !errors.Is(err, agent.ErrInvalidRequest) {
			t.Fatalf("err = %v", err)
		}
		for _, f := range []string{"Brief", "CleanupPeriodDays", "ConfigDir"} {
			if !strings.Contains(err.Error(), f) {
				t.Errorf("err = %v, want it to name %s", err, f)
			}
		}
	})
}

// TestLaunchEnvCollision checks that a caller variable named like one this
// package sets, or carrying the run token prefix, is refused.
func TestLaunchEnvCollision(t *testing.T) {
	for _, name := range append(Variables(), testTokenVar) {
		t.Run(name, func(t *testing.T) {
			l := validLaunch()
			l.Env[name] = "x"
			_, err := l.Command()
			if !errors.Is(err, agent.ErrInvalidRequest) {
				t.Fatalf("err = %v, want ErrInvalidRequest", err)
			}
			if !strings.Contains(err.Error(), name) {
				t.Errorf("err = %v, want it to name %s", err, name)
			}
		})
	}
}

// TestArgumentLimit checks that an argument just under Linux's per-argument
// limit passes and one reaching it is refused.
func TestArgumentLimit(t *testing.T) {
	l := validLaunch()
	l.Brief = strings.Repeat("a", 131071)
	if _, err := l.Command(); err != nil {
		t.Fatalf("131071-byte brief: %v", err)
	}
	l.Brief += "a"
	_, err := l.Command()
	if !errors.Is(err, agent.ErrInvalidRequest) {
		t.Fatalf("131072-byte brief: err = %v, want ErrInvalidRequest", err)
	}
	if !strings.Contains(err.Error(), "--append-system-prompt") {
		t.Errorf("err = %v, want it to name --append-system-prompt", err)
	}
}

// TestVariablesCoverEnv checks that Variables lists exactly the environment
// names Command sets beyond the caller's own.
func TestVariablesCoverEnv(t *testing.T) {
	l := validLaunch()
	c := mustCommand(t, l)
	vars := Variables()
	if !slices.IsSorted(vars) || len(slices.Compact(slices.Clone(vars))) != len(vars) {
		t.Errorf("Variables not sorted and unique: %q", vars)
	}
	for k := range c.Env {
		if _, own := l.Env[k]; !own && !slices.Contains(vars, k) {
			t.Errorf("Env key %s is not in Variables", k)
		}
	}
	for _, v := range vars {
		if _, ok := c.Env[v]; !ok {
			t.Errorf("Variables lists %s, which Env does not set", v)
		}
	}
	for k, v := range l.Env {
		if c.Env[k] != v {
			t.Errorf("caller Env[%s] = %q, want %q", k, c.Env[k], v)
		}
	}
	if c.Env["CLAUDE_CONFIG_DIR"] != l.ConfigDir {
		t.Errorf("CLAUDE_CONFIG_DIR = %q", c.Env["CLAUDE_CONFIG_DIR"])
	}
}

// TestOtelHeadersHelperInProgramBin checks that the helper lies in exec's
// program directory.
func TestOtelHeadersHelperInProgramBin(t *testing.T) {
	if want := exec.ProgramBinDir + "/deepflow-otel-headers"; OtelHeadersHelper != want {
		t.Errorf("OtelHeadersHelper = %q, want %q", OtelHeadersHelper, want)
	}
}

// TestStreamFlagsMatchSamples checks that the streaming flags are those, in
// the same order, of the measured command line of launch-haiku.jsonl.
func TestStreamFlagsMatchSamples(t *testing.T) {
	raw, err := os.ReadFile("testdata/manifest.json")
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Files []struct {
			File        string   `json:"file"`
			CommandLine []string `json:"command_line"`
		} `json:"files"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	var sample []string
	for _, f := range m.Files {
		if f.File == "launch-haiku.jsonl" {
			sample = f.CommandLine
		}
	}
	if len(sample) == 0 {
		t.Fatal("no command line for launch-haiku.jsonl in the manifest")
	}

	c := mustCommand(t, validLaunch())
	stream := c.Args[1:8]
	if stream[0] != "--print" || stream[len(stream)-1] != "--replay-user-messages" {
		t.Fatalf("streaming flags = %q", stream)
	}
	found := false
	for j := 0; j+len(stream) <= len(sample); j++ {
		if slices.Equal(sample[j:j+len(stream)], stream) {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("sample command line %q does not hold %q in order", sample, stream)
	}
}

// TestRoleBriefsFitOneArgument checks that the real brief of every session
// kind, with a 4 KiB platform section, fits in one argument.
func TestRoleBriefsFitOneArgument(t *testing.T) {
	var rks []brief.ResultKind
	for _, s := range kinds.All() {
		rks = append(rks, brief.ResultKind{Name: string(s.Name), Schema: s.Schema})
	}
	b, err := brief.New(brief.Options{ResultKinds: rks})
	if err != nil {
		t.Fatal(err)
	}
	line := "Read pull requests and issues with the platform's command line tool.\n"
	platform := strings.Repeat(line, 4096/len(line)+1)[:4096]
	for _, k := range []agent.SessionKind{agent.KindArchitect, agent.KindEngineer, agent.KindReviewer, agent.KindTriager, agent.KindDispatcher, agent.KindAssistant} {
		rb, err := b.RoleBrief(k, platform)
		if err != nil {
			t.Fatalf("%s: %v", k, err)
		}
		l := validLaunch()
		l.Kind = k
		l.Brief = rb.Text
		if _, err := l.Command(); err != nil {
			t.Errorf("%s brief of %d bytes: %v", k, len(rb.Text), err)
		}
		t.Logf("%s brief: %d bytes of %d", k, len(rb.Text), maxArgLen-1)
	}
}
