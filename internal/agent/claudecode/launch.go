package claudecode

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"path"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// OtelHeadersHelper is the sandbox path of the program that gives telemetry
// exports their Authorization header; Command names it in --settings.
const OtelHeadersHelper = "/opt/deepflow/bin/deepflow-otel-headers"

const (
	mcpServerName       = "deepflow"
	runScheme           = "DeepflowRun"
	tokenVariablePrefix = "DEEPFLOW_RUN_TOKEN_" //nolint:gosec // G101: a variable-name prefix; the token value is never in this package

	// maxArgLen is Linux's per-argument limit, the terminating NUL included.
	maxArgLen = 131072

	envConfigDir              = "CLAUDE_CONFIG_DIR"
	envDisableBackgroundTasks = "CLAUDE_CODE_DISABLE_BACKGROUND_TASKS"
	envLogsEndpoint           = "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"
)

var fixedTelemetry = map[string]string{
	"CLAUDE_CODE_ENABLE_TELEMETRY": "1",
	"OTEL_LOGS_EXPORTER":           "otlp",
	"OTEL_EXPORTER_OTLP_PROTOCOL":  "http/protobuf",
	"OTEL_METRICS_EXPORTER":        "none",
	"OTEL_TRACES_EXPORTER":         "none",
	"OTEL_LOG_TOOL_DETAILS":        "1",
	"OTEL_LOG_USER_PROMPTS":        "0",
	"OTEL_LOG_ASSISTANT_RESPONSES": "0",
	"OTEL_LOG_TOOL_CONTENT":        "0",
	"OTEL_LOG_RAW_API_BODIES":      "0",
}

// Launch is what one run of a session is started with.
//
// Resume means the host has the session's transcript (--resume), otherwise
// the session id is given with --session-id. Brief is the role brief, passed
// with --append-system-prompt; SnapshotOff adds --system-prompt-snapshot off
// and requires Resume. MCPURL is the MCP endpoint and TelemetryURL the full
// OTLP logs endpoint, both http or https with a host. TokenVariable is the
// name, never the value, of the run token's variable; it starts with
// DEEPFLOW_RUN_TOKEN_. MemoryDir (autoMemoryDirectory) and ConfigDir
// (CLAUDE_CONFIG_DIR) are absolute clean host paths; CleanupPeriodDays is
// positive. Env holds the caller's own variables for the run; its keys are
// valid variable names outside Variables() and the token prefix.
type Launch struct {
	Kind              agent.SessionKind
	Session           ids.SessionID
	Resume            bool
	Brief             string
	SnapshotOff       bool
	MCPURL            string
	TokenVariable     string
	TelemetryURL      string
	MemoryDir         string
	ConfigDir         string
	CleanupPeriodDays int
	Env               map[string]string
}

// Command is the argument vector and environment of one run. Args[0] is
// claude; Env is the environment exec records and holds no credential value.
type Command struct {
	Args []string
	Env  map[string]string
}

// Command builds the run's command. The same Launch always gives
// byte-identical Args. An invalid field, or any argument of 131,072 bytes or
// more, gives an error that wraps agent.ErrInvalidRequest and names every
// problem.
func (l Launch) Command() (Command, error) {
	problems := l.problems()
	session := sessionEnv(l.TelemetryURL)
	mcpArg, err := encodeJSON(mcpConfig{MCPServers: map[string]mcpServer{mcpServerName: {
		Type:    "http",
		URL:     l.MCPURL,
		Headers: map[string]string{"Authorization": runScheme + " ${" + l.TokenVariable + "}"},
	}}})
	if err != nil {
		return Command{}, err
	}
	settingsArg, err := encodeJSON(settings{
		AutoMemoryDirectory: l.MemoryDir,
		CleanupPeriodDays:   l.CleanupPeriodDays,
		Env:                 session,
		OtelHeadersHelper:   OtelHeadersHelper,
	})
	if err != nil {
		return Command{}, err
	}

	args := []string{
		"claude",
		"--print", "--input-format", "stream-json", "--output-format", "stream-json",
		"--verbose", "--replay-user-messages",
	}
	if l.Kind == agent.KindAssistant {
		args = append(args, "--include-partial-messages")
	}
	if l.Resume {
		args = append(args, "--resume", string(l.Session))
	} else {
		args = append(args, "--session-id", string(l.Session))
	}
	args = append(args,
		"--model", "default",
		"--permission-mode", "bypassPermissions",
		"--append-system-prompt", l.Brief)
	if l.SnapshotOff {
		args = append(args, "--system-prompt-snapshot", "off")
	}
	args = append(args, "--mcp-config", mcpArg, "--settings", settingsArg)

	for i := 1; i < len(args); i++ {
		if len(args[i]) >= maxArgLen {
			problems = append(problems, fmt.Sprintf("argument after %s is %d bytes, not under %d", args[i-1], len(args[i]), maxArgLen))
		}
	}
	if len(problems) > 0 {
		return Command{}, fmt.Errorf("%w: %s", agent.ErrInvalidRequest, strings.Join(problems, "; "))
	}

	env := make(map[string]string, len(session)+len(l.Env)+1)
	maps.Copy(env, session)
	env[envConfigDir] = l.ConfigDir
	maps.Copy(env, l.Env)
	return Command{Args: args, Env: env}, nil
}

// Variables returns, sorted, every variable name Command sets itself. The
// caller's Env names and the token prefix are not included.
func Variables() []string {
	names := slices.Collect(maps.Keys(sessionEnv("")))
	names = append(names, envConfigDir)
	slices.Sort(names)
	return names
}

func sessionEnv(telemetryURL string) map[string]string {
	env := maps.Clone(fixedTelemetry)
	env[envLogsEndpoint] = telemetryURL
	env[envDisableBackgroundTasks] = "1"
	return env
}

func (l Launch) problems() []string {
	var p []string
	if !l.Kind.Valid() {
		p = append(p, fmt.Sprintf("Kind %q is not a session kind", string(l.Kind)))
	}
	if _, err := ids.Parse[ids.SessionID](string(l.Session)); err != nil {
		p = append(p, fmt.Sprintf("Session: %v", err))
	}
	if strings.TrimSpace(l.Brief) == "" {
		p = append(p, "Brief is blank")
	}
	if l.SnapshotOff && !l.Resume {
		p = append(p, "SnapshotOff requires Resume")
	}
	p = appendURLProblem(p, "MCPURL", l.MCPURL)
	p = appendURLProblem(p, "TelemetryURL", l.TelemetryURL)
	p = appendDirProblem(p, "MemoryDir", l.MemoryDir)
	p = appendDirProblem(p, "ConfigDir", l.ConfigDir)
	if l.CleanupPeriodDays <= 0 {
		p = append(p, fmt.Sprintf("CleanupPeriodDays %d is not positive", l.CleanupPeriodDays))
	}
	if !validVariableName(l.TokenVariable) || !strings.HasPrefix(l.TokenVariable, tokenVariablePrefix) || len(l.TokenVariable) == len(tokenVariablePrefix) {
		p = append(p, fmt.Sprintf("TokenVariable %q is not a variable name of the form %s<run>", l.TokenVariable, tokenVariablePrefix))
	}
	own := Variables()
	for _, k := range slices.Sorted(maps.Keys(l.Env)) {
		switch {
		case !validVariableName(k):
			p = append(p, fmt.Sprintf("Env key %q is not a variable name", k))
		case slices.Contains(own, k):
			p = append(p, fmt.Sprintf("Env key %s is set by this package", k))
		case strings.HasPrefix(k, tokenVariablePrefix):
			p = append(p, fmt.Sprintf("Env key %s has the run token prefix", k))
		}
	}
	return p
}

func appendURLProblem(p []string, field, raw string) []string {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return append(p, fmt.Sprintf("%s %q is not an http or https URL with a host", field, raw))
	}
	return p
}

func appendDirProblem(p []string, field, dir string) []string {
	if !path.IsAbs(dir) || path.Clean(dir) != dir {
		return append(p, fmt.Sprintf("%s %q is not an absolute clean path", field, dir))
	}
	return p
}

func validVariableName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '_', 'A' <= c && c <= 'Z', 'a' <= c && c <= 'z':
		case '0' <= c && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

type mcpConfig struct {
	MCPServers map[string]mcpServer `json:"mcpServers"`
}

type mcpServer struct {
	Type    string            `json:"type"`
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers"`
}

type settings struct {
	AutoMemoryDirectory string            `json:"autoMemoryDirectory"`
	CleanupPeriodDays   int               `json:"cleanupPeriodDays"`
	Env                 map[string]string `json:"env"`
	OtelHeadersHelper   string            `json:"otelHeadersHelper"`
}

// encodeJSON gives compact JSON with fixed key order (struct fields in
// declaration order, map keys sorted) and without HTML escaping.
func encodeJSON(v any) (string, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return "", fmt.Errorf("claudecode: encode %T: %w", v, err)
	}
	return strings.TrimSuffix(b.String(), "\n"), nil
}
