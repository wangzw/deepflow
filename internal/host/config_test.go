package host

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// removed marks a key that a test deletes from the settings tree.
type removed struct{}

func requiredSettings() map[string]any {
	return map[string]any{
		"paths": map[string]any{
			"data-dir":        "/srv/deepflow/data",
			"program-dir":     "/opt/deepflow/bin",
			"project-roots":   map[string]any{"work": "/srv/projects"},
			"service-dir":     "/srv/deepflow/service",
			"memory-root":     "/srv/deepflow/memory",
			"credentials-dir": "/srv/deepflow/credentials",
		},
		"network": map[string]any{
			"listen-address":  "172.30.0.1:7400",
			"sandbox-address": "172.30.0.1:7400",
		},
		"sandbox": map[string]any{
			"default-image": "ghcr.io/example/dev:1",
			"deployment":    "deepflow",
		},
	}
}

// setting writes value at the dotted key of tree, creating sections on the
// way; removed{} deletes the key.
func setting(tree map[string]any, key string, value any) {
	segments := strings.Split(key, ".")
	section := tree
	for _, segment := range segments[:len(segments)-1] {
		next, ok := section[segment].(map[string]any)
		if !ok {
			next = map[string]any{}
			section[segment] = next
		}
		section = next
	}
	last := segments[len(segments)-1]
	if _, remove := value.(removed); remove {
		delete(section, last)
		return
	}
	section[last] = value
}

// document renders tree as JSON, which the YAML format reads as YAML.
func document(t *testing.T, tree map[string]any) []byte {
	t.Helper()
	data, err := json.Marshal(tree)
	if err != nil {
		t.Fatalf("marshal settings: %v", err)
	}
	return data
}

func writeConfig(t *testing.T, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write configuration: %v", err)
	}
	return path
}

func configError(t *testing.T, err error) *ConfigError {
	t.Helper()
	var ce *ConfigError
	if !errors.As(err, &ce) {
		t.Fatalf("error = %v (%T), want a *ConfigError", err, err)
	}
	return ce
}

// sameProblems compares the key, value and requirement of each problem.
func sameProblems(got, want []ConfigProblem) bool {
	return slices.EqualFunc(got, want, func(a, b ConfigProblem) bool {
		return a.Key == b.Key && a.Value == b.Value && a.Requirement == b.Requirement
	})
}

func requiredDefaults(home string) Config {
	return Config{
		Paths: PathsConfig{
			DataDir:           "/srv/deepflow/data",
			ProgramDir:        "/opt/deepflow/bin",
			ProjectRoots:      map[string]string{"work": "/srv/projects"},
			ServiceDir:        "/srv/deepflow/service",
			MemoryRoot:        "/srv/deepflow/memory",
			ClaudeConfigDir:   filepath.Join(home, ".claude"),
			CredentialsDir:    "/srv/deepflow/credentials",
			KnownHosts:        filepath.Join(home, ".ssh", "known_hosts"),
			EncryptionKeyFile: "/srv/deepflow/data/encryption.key",
		},
		MountSources: []MountSource{
			{Name: "_claude-config", Root: filepath.Join(home, ".claude"), Setting: keyClaudeConfigDir, Auto: true},
			{Name: "_memory", Root: "/srv/deepflow/memory", Setting: keyMemoryRoot, Auto: true},
			{Name: "_programs", Root: "/opt/deepflow/bin", Setting: keyProgramDir, Auto: true},
			{Name: "_service", Root: "/srv/deepflow/service", Setting: keyServiceDir, Auto: true},
			{Name: "work", Root: "/srv/projects", Setting: keyProjectRoots + ".work"},
		},
		Network: NetworkConfig{
			ListenAddress:        netip.MustParseAddrPort("172.30.0.1:7400"),
			BrowserListenAddress: netip.MustParseAddrPort("127.0.0.1:7401"),
			SandboxAddress:       netip.MustParseAddrPort("172.30.0.1:7400"),
			SandboxNetwork:       "speed-sandbox",
			DrainTimeout:         30 * time.Second,
			WriteTimeout:         30 * time.Second,
		},
		Sandbox: SandboxConfig{
			DefaultImage:      "ghcr.io/example/dev:1",
			AllowedImages:     []string{"*"},
			Deployment:        "deepflow",
			Supervisors:       map[string]string{runtime.GOARCH: "/opt/deepflow/bin/supervisor"},
			Helpers:           map[string]string{runtime.GOARCH: "/opt/deepflow/bin/credential-helper"},
			HelperRetry:       5 * time.Minute,
			ReconcileInterval: time.Minute,
		},
		Sessions: SessionsConfig{
			CheckInterval:               time.Minute,
			LeftoverSandboxGrace:        10 * time.Minute,
			AssistantSilentFor:          30 * time.Minute,
			AssistantStopGrace:          5 * time.Minute,
			AssistantInvalidResultLimit: 3,
			TranscriptRetentionDays:     365,
		},
		Telemetry: TelemetryConfig{
			RawEventRetention: 2160 * time.Hour,
			CommandTextLimit:  16384,
			QueueLimit:        10000,
			RequestSizeLimit:  4194304,
		},
		Database: DatabaseConfig{SlowStatementThreshold: 200 * time.Millisecond},
		Log:      LogConfig{Level: "info", MaxSizeMB: 100, MaxFiles: 10},
	}
}

func assertConfig(t *testing.T, got, want Config) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("configuration differs\n got: %+v\nwant: %+v", got, want)
	}
}

// TestConfigDecodesDefaults checks that a document with only the required keys
// decodes to the defaults, with the home-derived and value-derived defaults
// filled and every path cleaned, and that a missing home directory is a
// problem only for the keys whose default needs it.
func TestConfigDecodesDefaults(t *testing.T) {
	ctx := context.Background()
	withoutHostChecks(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	tree := requiredSettings()
	setting(tree, "paths.program-dir", "/opt/deepflow/bin/")
	setting(tree, "paths.service-dir", "/srv/deepflow/x/../service")
	want := requiredDefaults(home)

	got, err := DecodeConfig(ctx, document(t, tree))
	if err != nil {
		t.Fatalf("DecodeConfig: %v", err)
	}
	assertConfig(t, got, want)

	path := writeConfig(t, document(t, tree))
	loaded, err := LoadConfig(ctx, path)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	want.File = path
	assertConfig(t, loaded, want)

	t.Run("slow-statement threshold", func(t *testing.T) {
		for value, want := range map[string]time.Duration{"5s": 5 * time.Second, "0s": 0, "1ns": time.Nanosecond} {
			tree := requiredSettings()
			setting(tree, keySlowStatementThreshold, value)
			cfg, err := DecodeConfig(ctx, document(t, tree))
			if err != nil {
				t.Fatalf("DecodeConfig with %s = %s: %v", keySlowStatementThreshold, value, err)
			}
			if got := cfg.Database.SlowStatementThreshold; got != want {
				t.Errorf("SlowStatementThreshold = %v for %s, want %v", got, value, want)
			}
		}
	})

	t.Run("browser listener on a loopback address", func(t *testing.T) {
		for _, address := range []string{"127.1.2.3:8001", "[::1]:8001"} {
			tree := requiredSettings()
			setting(tree, keyBrowserListenAddress, address)
			cfg, err := DecodeConfig(ctx, document(t, tree))
			if err != nil {
				t.Fatalf("DecodeConfig with %s = %s: %v", keyBrowserListenAddress, address, err)
			}
			if got := cfg.Network.BrowserListenAddress; got != netip.MustParseAddrPort(address) {
				t.Fatalf("BrowserListenAddress = %v, want %s", got, address)
			}
		}
	})

	t.Run("home unknown", func(t *testing.T) {
		t.Setenv("HOME", "")
		_, err := DecodeConfig(ctx, document(t, requiredSettings()))
		ce := configError(t, err)
		want := []ConfigProblem{
			{Key: "paths.claude-config-dir", Value: "(not set)", Requirement: requireHomeDirectory},
			{Key: "paths.known-hosts", Value: "(not set)", Requirement: requireHomeDirectory},
		}
		if !sameProblems(ce.Problems, want) {
			t.Fatalf("problems = %+v, want %+v", ce.Problems, want)
		}

		tree := requiredSettings()
		setting(tree, "paths.claude-config-dir", "/home/deepflow/.claude")
		setting(tree, "paths.known-hosts", "/home/deepflow/.ssh/known_hosts")
		cfg, err := DecodeConfig(ctx, document(t, tree))
		if err != nil {
			t.Fatalf("DecodeConfig with both keys given: %v", err)
		}
		if cfg.Paths.ClaudeConfigDir != "/home/deepflow/.claude" || cfg.Paths.KnownHosts != "/home/deepflow/.ssh/known_hosts" {
			t.Fatalf("paths = %+v, want the given directories", cfg.Paths)
		}
	})
}

type invalidSetting struct {
	name    string
	covers  string // the schema key the case belongs to
	set     string // the key written
	value   any
	key     string // the key the problem names
	written string
	require string // a part of the requirement
}

func invalidSettings() []invalidSetting {
	long := strings.Repeat("a", 33)
	return []invalidSetting{
		{"data-dir relative", keyDataDir, keyDataDir, "data", keyDataDir, "data", requireAbsolutePath},
		{"data-dir question mark", keyDataDir, keyDataDir, "/srv/deepflow?x", keyDataDir, "/srv/deepflow?x", requireNoQuestionMark},
		{"data-dir question mark in a directory", keyDataDir, keyDataDir, "/srv/a?b/data", keyDataDir, "/srv/a?b/data", requireNoQuestionMark},
		{"data-dir mapping", keyDataDir, keyDataDir, map[string]any{"a": "b"}, keyDataDir, "mapping", "a string"},
		{"data-dir null", keyDataDir, keyDataDir, nil, keyDataDir, "(not set)", "required"},
		{"program-dir relative", keyProgramDir, keyProgramDir, "bin", keyProgramDir, "bin", requireAbsolutePath},
		{"project root relative", keyProjectRoots, keyProjectRoots, map[string]any{"work": "projects"}, "paths.project-roots.work", "projects", requireAbsolutePath},
		{"project root upper-case name", keyProjectRoots, keyProjectRoots, map[string]any{"Work": "/srv/p"}, "paths.project-roots.Work", "/srv/p", requireProjectRootName},
		{"project root reserved name", keyProjectRoots, keyProjectRoots, map[string]any{"_programs": "/srv/p"}, "paths.project-roots._programs", "/srv/p", requireProjectRootName},
		{"project root long name", keyProjectRoots, keyProjectRoots, map[string]any{long: "/srv/p"}, "paths.project-roots." + long, "/srv/p", requireProjectRootName},
		{"project roots empty", keyProjectRoots, keyProjectRoots, map[string]any{}, keyProjectRoots, "mapping", "not empty"},
		{"project roots scalar", keyProjectRoots, keyProjectRoots, "/srv/projects", keyProjectRoots, "/srv/projects", "a mapping of names to strings"},
		{"service-dir relative", keyServiceDir, keyServiceDir, "service", keyServiceDir, "service", requireAbsolutePath},
		{"memory-root relative", keyMemoryRoot, keyMemoryRoot, "memory", keyMemoryRoot, "memory", requireAbsolutePath},
		{"claude-config-dir relative", keyClaudeConfigDir, keyClaudeConfigDir, ".claude", keyClaudeConfigDir, ".claude", requireAbsolutePath},
		{"claude-config-dir empty", keyClaudeConfigDir, keyClaudeConfigDir, "", keyClaudeConfigDir, `""`, requireAbsolutePath},
		{"credentials-dir relative", keyCredentialsDir, keyCredentialsDir, "credentials", keyCredentialsDir, "credentials", requireAbsolutePath},
		{"known-hosts relative", keyKnownHosts, keyKnownHosts, "known_hosts", keyKnownHosts, "known_hosts", requireAbsolutePath},
		{"ssh agent malformed name", keySSHAgentName, "paths.ssh-agent", map[string]any{"name": "Agent_1", "socket": "/run/agent.sock"}, keySSHAgentName, "Agent_1", requireSSHAgentName},
		{"ssh agent socket without name", keySSHAgentName, "paths.ssh-agent", map[string]any{"socket": "/run/agent.sock"}, keySSHAgentName, "(not set)", requireSSHAgentWithName},
		{"ssh agent relative socket", keySSHAgentSocket, "paths.ssh-agent", map[string]any{"name": "agent", "socket": "agent.sock"}, keySSHAgentSocket, "agent.sock", requireAbsolutePath},
		{"ssh agent name without socket", keySSHAgentSocket, "paths.ssh-agent", map[string]any{"name": "agent"}, keySSHAgentSocket, "(not set)", requireSSHAgentSocket},
		{"encryption-key-file relative", keyEncryptionKeyFile, keyEncryptionKeyFile, "encryption.key", keyEncryptionKeyFile, "encryption.key", requireAbsolutePath},
		{"listen-address loopback", keyListenAddress, keyListenAddress, "127.0.0.1:7400", keyListenAddress, "127.0.0.1:7400", requireNotLoopback},
		{"listen-address IPv6 loopback", keyListenAddress, keyListenAddress, "[::1]:7400", keyListenAddress, "[::1]:7400", requireNotLoopback},
		{"listen-address unspecified", keyListenAddress, keyListenAddress, "0.0.0.0:7400", keyListenAddress, "0.0.0.0:7400", requireSpecified},
		{"listen-address IPv6 unspecified", keyListenAddress, keyListenAddress, "[::]:7400", keyListenAddress, "[::]:7400", requireSpecified},
		{"listen-address port 0", keyListenAddress, keyListenAddress, "172.30.0.1:0", keyListenAddress, "172.30.0.1:0", requirePort},
		{"listen-address without port", keyListenAddress, keyListenAddress, "172.30.0.1", keyListenAddress, "172.30.0.1", requireAddress},
		{"listen-address host name", keyListenAddress, keyListenAddress, "gateway:7400", keyListenAddress, "gateway:7400", requireAddress},
		{"listen-address number", keyListenAddress, keyListenAddress, 7400, keyListenAddress, "7400", "a string"},
		{"browser-listen-address IPv4 not loopback", keyBrowserListenAddress, keyBrowserListenAddress, "192.168.1.10:7401", keyBrowserListenAddress, "192.168.1.10:7401", requireBrowserAddress},
		{"browser-listen-address IPv6 not loopback", keyBrowserListenAddress, keyBrowserListenAddress, "[fd00::1]:7401", keyBrowserListenAddress, "[fd00::1]:7401", requireBrowserAddress},
		{"browser-listen-address all addresses", keyBrowserListenAddress, keyBrowserListenAddress, "0.0.0.0:7401", keyBrowserListenAddress, "0.0.0.0:7401", requireBrowserAddress},
		{"browser-listen-address IPv6 all addresses", keyBrowserListenAddress, keyBrowserListenAddress, "[::]:7401", keyBrowserListenAddress, "[::]:7401", requireBrowserAddress},
		{"browser-listen-address port 0", keyBrowserListenAddress, keyBrowserListenAddress, "127.0.0.1:0", keyBrowserListenAddress, "127.0.0.1:0", requireBrowserAddress},
		{"browser-listen-address host name", keyBrowserListenAddress, keyBrowserListenAddress, "localhost:7401", keyBrowserListenAddress, "localhost:7401", requireBrowserAddress},
		{"browser-listen-address same as listen-address", keyBrowserListenAddress, keyBrowserListenAddress, "172.30.0.1:7400", keyBrowserListenAddress, "172.30.0.1:7400", requireBrowserAddress},
		{"sandbox-address loopback", keySandboxAddress, keySandboxAddress, "127.0.0.1:7400", keySandboxAddress, "127.0.0.1:7400", requireNotLoopback},
		{"sandbox-address port 0", keySandboxAddress, keySandboxAddress, "172.30.0.1:0", keySandboxAddress, "172.30.0.1:0", requirePort},
		{"sandbox-network leading hyphen", keySandboxNetwork, keySandboxNetwork, "-net", keySandboxNetwork, "-net", requireSandboxNetwork},
		{"sandbox-network empty", keySandboxNetwork, keySandboxNetwork, "", keySandboxNetwork, `""`, requireSandboxNetwork},
		{"drain-timeout 5s", keyDrainTimeout, keyDrainTimeout, "5s", keyDrainTimeout, "5s", requireDrainTimeout},
		{"drain-timeout number", keyDrainTimeout, keyDrainTimeout, 30, keyDrainTimeout, "30", "a duration"},
		{"write-timeout zero", keyWriteTimeout, keyWriteTimeout, "0s", keyWriteTimeout, "0s", "greater than zero"},
		{"write-timeout negative", keyWriteTimeout, keyWriteTimeout, "-1s", keyWriteTimeout, "-1s", "greater than zero"},
		{"default-image empty", keyDefaultImage, keyDefaultImage, "", keyDefaultImage, `""`, "not empty"},
		{"allowed-images empty", keyAllowedImages, keyAllowedImages, []any{}, keyAllowedImages, "list", "not empty"},
		{"allowed-images empty entry", keyAllowedImages, keyAllowedImages, []any{"*", ""}, keyAllowedImages, "list", "entry 1"},
		{"allowed-images mapping", keyAllowedImages, keyAllowedImages, map[string]any{"a": "b"}, keyAllowedImages, "mapping", "a list of strings"},
		{"deployment upper case", keyDeployment, keyDeployment, "Prod", keyDeployment, "Prod", requireDeployment},
		{"deployment too long", keyDeployment, keyDeployment, long, keyDeployment, long, requireDeployment},
		{"supervisors empty", keySupervisors, keySupervisors, map[string]any{}, keySupervisors, "mapping", "not empty"},
		{"supervisors unknown architecture", keySupervisors, keySupervisors, map[string]any{"386": "/opt/s"}, "sandbox.supervisors.386", "/opt/s", requireArchitecture},
		{"supervisors relative path", keySupervisors, keySupervisors, map[string]any{"amd64": "supervisor"}, "sandbox.supervisors.amd64", "supervisor", requireAbsolutePath},
		{"helpers unknown architecture", keyHelpers, keyHelpers, map[string]any{"riscv64": "/opt/h"}, "sandbox.helpers.riscv64", "/opt/h", requireArchitecture},
		{"helpers relative path", keyHelpers, keyHelpers, map[string]any{"arm64": "helper"}, "sandbox.helpers.arm64", "helper", requireAbsolutePath},
		{"helper-retry above 30m", keyHelperRetry, keyHelperRetry, "31m", keyHelperRetry, "31m", "between 0s and 30m0s"},
		{"helper-retry negative", keyHelperRetry, keyHelperRetry, "-1s", keyHelperRetry, "-1s", "between 0s and 30m0s"},
		{"docker-host without scheme", keyDockerHost, keyDockerHost, "/var/run/docker.sock", keyDockerHost, "/var/run/docker.sock", requireDockerHost},
		{"docker-host without address", keyDockerHost, keyDockerHost, "tcp://", keyDockerHost, "tcp://", requireDockerHost},
		{"reconcile-interval below 1s", keyReconcileInterval, keyReconcileInterval, "500ms", keyReconcileInterval, "500ms", "at least 1s"},
		{"max-sandboxes negative", keyMaxSandboxes, keyMaxSandboxes, -1, keyMaxSandboxes, "-1", "at least 0"},
		{"max-sandboxes text", keyMaxSandboxes, keyMaxSandboxes, "many", keyMaxSandboxes, "many", "a whole number"},
		{"check-interval zero", keyCheckInterval, keyCheckInterval, "0s", keyCheckInterval, "0s", "greater than zero"},
		{"leftover-sandbox-grace zero", keyLeftoverSandboxGrace, keyLeftoverSandboxGrace, "0s", keyLeftoverSandboxGrace, "0s", "greater than zero"},
		{"assistant-silent-for negative", keyAssistantSilentFor, keyAssistantSilentFor, "-1m", keyAssistantSilentFor, "-1m", "greater than zero"},
		{"assistant-stop-grace zero", keyAssistantStopGrace, keyAssistantStopGrace, "0s", keyAssistantStopGrace, "0s", "greater than zero"},
		{"assistant-invalid-result-limit zero", keyAssistantInvalidResultLimit, keyAssistantInvalidResultLimit, 0, keyAssistantInvalidResultLimit, "0", "at least 1"},
		{"assistant-invalid-result-limit fraction", keyAssistantInvalidResultLimit, keyAssistantInvalidResultLimit, 1.5, keyAssistantInvalidResultLimit, "1.5", "a whole number"},
		{"transcript-retention-days zero", keyTranscriptRetentionDays, keyTranscriptRetentionDays, 0, keyTranscriptRetentionDays, "0", "at least 1"},
		{"raw-event-retention zero", keyRawEventRetention, keyRawEventRetention, "0s", keyRawEventRetention, "0s", "greater than zero"},
		{"command-text-limit zero", keyCommandTextLimit, keyCommandTextLimit, 0, keyCommandTextLimit, "0", "at least 1"},
		{"queue-limit zero", keyQueueLimit, keyQueueLimit, 0, keyQueueLimit, "0", "at least 1"},
		{"request-size-limit zero", keyRequestSizeLimit, keyRequestSizeLimit, 0, keyRequestSizeLimit, "0", "at least 1"},
		{"slow-statement-threshold negative", keySlowStatementThreshold, keySlowStatementThreshold, "-1s", keySlowStatementThreshold, "-1s", "at least 0"},
		{"slow-statement-threshold number", keySlowStatementThreshold, keySlowStatementThreshold, 200, keySlowStatementThreshold, "200", "a duration"},
		{"log level unknown", keyLogLevel, keyLogLevel, "verbose", keyLogLevel, "verbose", `one of "debug", "info", "warn", "error"`},
		{"log max-size-mb zero", keyLogMaxSizeMB, keyLogMaxSizeMB, 0, keyLogMaxSizeMB, "0", "at least 1"},
		{"log max-files zero", keyLogMaxFiles, keyLogMaxFiles, 0, keyLogMaxFiles, "0", "at least 1"},
	}
}

// carrierLeaves lists the key paths of the leaves of a carrier struct type.
func carrierLeaves(t reflect.Type, prefix string, leaves map[string]bool) {
	for i := range t.NumField() {
		f := t.Field(i)
		name, _, _ := strings.Cut(f.Tag.Get("config"), ",")
		key := name
		if prefix != "" {
			key = prefix + "." + name
		}
		if f.Type.Kind() == reflect.Struct && f.Type != reflect.TypeFor[time.Duration]() {
			carrierLeaves(f.Type, key, leaves)
			continue
		}
		leaves[key] = true
	}
}

// TestConfigRejectsEachInvalidSetting checks that each key of the schema given
// an invalid value yields exactly one problem naming the key, the value as
// written and the requirement, and that every key has such a case.
func TestConfigRejectsEachInvalidSetting(t *testing.T) {
	ctx := context.Background()
	t.Setenv("HOME", t.TempDir())
	schemaKeys := slices.Sorted(maps.Keys(configSchema().Items))
	leaves := map[string]bool{}
	carrierLeaves(reflect.TypeFor[configCarrier](), "", leaves)
	if got := slices.Sorted(maps.Keys(leaves)); !slices.Equal(got, schemaKeys) {
		t.Fatalf("schema items = %v, carrier leaves = %v", schemaKeys, got)
	}

	cases := invalidSettings()
	covered := map[string]bool{}
	for _, c := range cases {
		if _, ok := configSchema().Items[c.covers]; !ok {
			t.Fatalf("case %q covers %q, which is not a schema key", c.name, c.covers)
		}
		covered[c.covers] = true
	}
	for _, key := range schemaKeys {
		if !covered[key] {
			t.Errorf("schema key %s has no invalid-value case", key)
		}
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tree := requiredSettings()
			setting(tree, c.set, c.value)
			_, err := DecodeConfig(ctx, document(t, tree))
			if err == nil {
				t.Fatalf("DecodeConfig accepted %s = %#v", c.set, c.value)
			}
			ce := configError(t, err)
			if len(ce.Problems) != 1 {
				t.Fatalf("problems = %+v, want exactly one", ce.Problems)
			}
			p := ce.Problems[0]
			if p.Key != c.key || p.Value != c.written || !strings.Contains(p.Requirement, c.require) {
				t.Fatalf("problem = %+v, want key %q, value %q and a requirement containing %q", p, c.key, c.written, c.require)
			}
		})
	}
}

// TestConfigListsAllProblems checks that value errors and host-side problems
// of one document are listed together in key order, and that an unknown key,
// a section given a scalar and a key given twice are refused by their path.
func TestConfigListsAllProblems(t *testing.T) {
	ctx := context.Background()
	t.Setenv("HOME", t.TempDir())

	t.Run("value errors and host checks", func(t *testing.T) {
		withoutHostChecks(t)
		tree := requiredSettings()
		setting(tree, keyMemoryRoot, removed{})
		setting(tree, keyLogMaxFiles, "many")
		setting(tree, keyLogLevel, "verbose")
		setting(tree, keyHelperRetry, "1h")
		setting(tree, keyListenAddress, "127.0.0.1:7400")
		setting(tree, keyBrowserListenAddress, "192.168.1.10:7401")
		setting(tree, keyDataDir, "data")
		setting(tree, keyServiceDir, "/opt/deepflow/bin/service")
		path := writeConfig(t, document(t, tree))

		_, err := LoadConfig(ctx, path)
		ce := configError(t, err)
		if ce.File != path {
			t.Fatalf("File = %q, want %q", ce.File, path)
		}
		want := []struct{ key, value string }{
			{keyLogLevel, "verbose"},
			{keyLogMaxFiles, "many"},
			{keyBrowserListenAddress, "192.168.1.10:7401"},
			{keyListenAddress, "127.0.0.1:7400"},
			{keyDataDir, "data"},
			{keyMemoryRoot, "(not set)"},
			{keyProgramDir, "/opt/deepflow/bin"},
			{keyHelperRetry, "1h"},
		}
		if len(ce.Problems) != len(want) {
			t.Fatalf("problems = %+v, want %d", ce.Problems, len(want))
		}
		lines := strings.Split(err.Error(), "\n")
		if lines[0] != "invalid configuration "+path+":" || len(lines) != len(want)+1 {
			t.Fatalf("error text = %q", err.Error())
		}
		for i, w := range want {
			p := ce.Problems[i]
			if p.Key != w.key || p.Value != w.value || p.Requirement == "" {
				t.Errorf("problem %d = %+v, want key %q and value %q", i, p, w.key, w.value)
			}
			if wantLine := w.key + ": " + w.value + ": " + p.Requirement; lines[i+1] != wantLine {
				t.Errorf("line %d = %q, want %q", i+1, lines[i+1], wantLine)
			}
		}
	})

	t.Run("invalid sessions address is not compared with the browser address", func(t *testing.T) {
		tree := requiredSettings()
		setting(tree, keyListenAddress, "127.0.0.1:7401")
		_, err := DecodeConfig(ctx, document(t, tree))
		ce := configError(t, err)
		if len(ce.Problems) != 1 || ce.Problems[0].Key != keyListenAddress || ce.Problems[0].Value != "127.0.0.1:7401" {
			t.Fatalf("problems = %+v, want exactly one, for %s", ce.Problems, keyListenAddress)
		}
	})

	twice := requiredSettings()
	twice["paths.data-dir"] = "/srv/other"
	refused := []struct {
		name string
		tree map[string]any
		want ConfigProblem
	}{
		{
			name: "unknown key at the top level",
			tree: func() map[string]any { tree := requiredSettings(); tree["extra"] = 1; return tree }(),
			want: ConfigProblem{Key: "extra", Value: "1", Requirement: requireUnknownKey},
		},
		{
			name: "unknown key in a section",
			tree: func() map[string]any { tree := requiredSettings(); setting(tree, "paths.extra", "/x"); return tree }(),
			want: ConfigProblem{Key: "paths.extra", Value: "/x", Requirement: requireUnknownKey},
		},
		{
			name: "section given a scalar",
			tree: func() map[string]any { tree := requiredSettings(); tree["network"] = 5; return tree }(),
			want: ConfigProblem{Key: "network", Value: "5", Requirement: requireSection},
		},
		{
			name: "key given twice",
			tree: twice,
			want: ConfigProblem{Key: keyDataDir, Value: "/srv/other", Requirement: `given once, but the document gives it as ["paths" "data-dir"] and as ["paths.data-dir"]`},
		},
	}
	for _, c := range refused {
		t.Run(c.name, func(t *testing.T) {
			_, err := DecodeConfig(ctx, document(t, c.tree))
			ce := configError(t, err)
			if ce.File != "" || !sameProblems(ce.Problems, []ConfigProblem{c.want}) {
				t.Fatalf("error = %+v, want only %+v", ce, c.want)
			}
		})
	}
}

// TestConfigListsAllKeyProblems checks that every key-level problem of one
// document is listed at once, each by its path, in key order.
func TestConfigListsAllKeyProblems(t *testing.T) {
	ctx := context.Background()
	t.Setenv("HOME", t.TempDir())

	t.Run("two unknown keys", func(t *testing.T) {
		tree := requiredSettings()
		tree["extra"] = 1
		setting(tree, "paths.extra", "/x")
		_, err := DecodeConfig(ctx, document(t, tree))
		ce := configError(t, err)
		want := []ConfigProblem{
			{Key: "extra", Value: "1", Requirement: requireUnknownKey},
			{Key: "paths.extra", Value: "/x", Requirement: requireUnknownKey},
		}
		if !sameProblems(ce.Problems, want) {
			t.Fatalf("problems = %+v, want %+v", ce.Problems, want)
		}
		wantText := "invalid configuration:\nextra: 1: " + requireUnknownKey + "\npaths.extra: /x: " + requireUnknownKey
		if err.Error() != wantText {
			t.Fatalf("error text = %q, want %q", err.Error(), wantText)
		}
	})

	t.Run("every kind of key problem", func(t *testing.T) {
		tree := requiredSettings()
		tree["extra"] = 1
		tree["network"] = 5
		tree["paths.data-dir"] = "/srv/other"
		setting(tree, "paths.extra", "/x")
		_, err := DecodeConfig(ctx, document(t, tree))
		ce := configError(t, err)
		want := []ConfigProblem{
			{Key: "extra", Value: "1", Requirement: requireUnknownKey},
			{Key: "network", Value: "5", Requirement: requireSection},
			{Key: keyDataDir, Value: "/srv/other", Requirement: `given once, but the document gives it as ["paths" "data-dir"] and as ["paths.data-dir"]`},
			{Key: "paths.extra", Value: "/x", Requirement: requireUnknownKey},
		}
		if !sameProblems(ce.Problems, want) {
			t.Fatalf("problems = %+v, want %+v", ce.Problems, want)
		}
	})
}

// TestConfigIgnoresEnvironment checks that no environment variable named after
// a key, under an empty or any prefix, nor a locator variable changes the
// configuration, and that HOME changes only the two home-derived defaults.
func TestConfigIgnoresEnvironment(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	t.Setenv("HOME", home)
	data := document(t, requiredSettings())
	want := requiredDefaults(home)

	for key := range configSchema().Items {
		segments := strings.Split(key, ".")
		for i, segment := range segments {
			segments[i] = strings.ToUpper(strings.ReplaceAll(segment, "-", "_"))
		}
		derived := strings.Join(segments, "__")
		for _, name := range []string{derived, "_" + derived, "DEEPFLOW_" + derived, segments[len(segments)-1]} {
			t.Setenv(name, "from-the-environment")
		}
	}
	for _, name := range []string{"CONFIG", "_CONFIG", "DEEPFLOW_CONFIG"} {
		t.Setenv(name, "file:///nonexistent/config.yaml")
	}
	got, err := DecodeConfig(ctx, data)
	if err != nil {
		t.Fatalf("DecodeConfig with the environment set: %v", err)
	}
	assertConfig(t, got, want)

	other := t.TempDir()
	t.Setenv("HOME", other)
	want.Paths.ClaudeConfigDir = filepath.Join(other, ".claude")
	want.Paths.KnownHosts = filepath.Join(other, ".ssh", "known_hosts")
	want.MountSources[0].Root = filepath.Join(other, ".claude")
	got, err = DecodeConfig(ctx, data)
	if err != nil {
		t.Fatalf("DecodeConfig with another HOME: %v", err)
	}
	assertConfig(t, got, want)
}

// TestConfigFileErrors checks that a missing file, an unreadable file and a
// document that does not parse each give one problem without a key, and that
// the cause stays reachable.
func TestConfigFileErrors(t *testing.T) {
	ctx := context.Background()
	t.Setenv("HOME", t.TempDir())

	single := func(t *testing.T, err error, file, requirement string) {
		t.Helper()
		ce := configError(t, err)
		if ce.File != file || len(ce.Problems) != 1 || ce.Problems[0].Key != "" ||
			!strings.HasPrefix(ce.Problems[0].Requirement, requirement) {
			t.Fatalf("error = %+v, want one problem for %s starting with %q", ce, file, requirement)
		}
	}

	t.Run("missing", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "missing.yaml")
		_, err := LoadConfig(ctx, path)
		single(t, err, path, "a readable file: ")
		if !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("errors.Is(err, fs.ErrNotExist) = false for %v", err)
		}
	})

	t.Run("unreadable", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root reads a file without read permission")
		}
		path := writeConfig(t, document(t, requiredSettings()))
		if err := os.Chmod(path, 0); err != nil {
			t.Fatalf("chmod: %v", err)
		}
		_, err := LoadConfig(ctx, path)
		single(t, err, path, "a readable file: ")
		if !errors.Is(err, fs.ErrPermission) {
			t.Fatalf("errors.Is(err, fs.ErrPermission) = false for %v", err)
		}
	})

	t.Run("missing directory", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "absent", "config.yaml")
		_, err := LoadConfig(ctx, path)
		single(t, err, path, "a readable file: ")
		if !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("errors.Is(err, fs.ErrNotExist) = false for %v", err)
		}
	})

	t.Run("symbolic link to a file in the same directory", func(t *testing.T) {
		withoutHostChecks(t)
		target := writeConfig(t, document(t, requiredSettings()))
		link := filepath.Join(filepath.Dir(target), "link.yaml")
		if err := os.Symlink(filepath.Base(target), link); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		if _, err := LoadConfig(ctx, link); err != nil {
			t.Fatalf("LoadConfig through a link inside the directory: %v", err)
		}
	})

	t.Run("symbolic link leaving the directory", func(t *testing.T) {
		withoutHostChecks(t)
		target := writeConfig(t, document(t, requiredSettings()))
		link := filepath.Join(t.TempDir(), "link.yaml")
		if err := os.Symlink(target, link); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		if _, err := LoadConfig(ctx, link); err != nil {
			t.Fatalf("LoadConfig through a link that leaves its directory: %v", err)
		}
	})

	t.Run("not YAML", func(t *testing.T) {
		withoutHostChecks(t)
		path := writeConfig(t, []byte("paths: [unclosed\n"))
		_, err := LoadConfig(ctx, path)
		single(t, err, path, "valid YAML: ")
	})
}

func imageSettings(defaultImage string, allowed ...any) map[string]any {
	tree := requiredSettings()
	setting(tree, keyDefaultImage, defaultImage)
	setting(tree, keyAllowedImages, allowed)
	return tree
}

// TestConfigDefaultImageAllowed checks that the default image must be allowed
// by the allow-list, by both LoadConfig and DecodeConfig.
func TestConfigDefaultImageAllowed(t *testing.T) {
	ctx := context.Background()
	t.Setenv("HOME", t.TempDir())
	withoutHostChecks(t)

	allowedCases := []struct {
		name    string
		image   string
		allowed []any
	}{
		{"exact entry", "ghcr.io/example/dev:1", []any{"ghcr.io/example/dev:1"}},
		{"prefix entry", "ghcr.io/example/dev:1", []any{"ghcr.io/example/*"}},
		{"lone star", "ghcr.io/example/dev:1", []any{"*"}},
		{"short reference completed by the exact entry", "ubuntu", []any{"docker.io/library/ubuntu:latest"}},
		{"short reference completed by the prefix entry", "ubuntu", []any{"docker.io/library/*"}},
	}
	for _, c := range allowedCases {
		t.Run("allowed "+c.name, func(t *testing.T) {
			if _, err := DecodeConfig(ctx, document(t, imageSettings(c.image, c.allowed...))); err != nil {
				t.Fatalf("DecodeConfig refused default %q with allowed %v: %v", c.image, c.allowed, err)
			}
		})
	}

	refusedCases := []struct {
		name    string
		image   string
		allowed []any
		require string
	}{
		{"outside the list", "ghcr.io/example/dev:1", []any{"registry.example.com/team/*"}, keyAllowedImages},
		{"other tag of an exact entry", "ghcr.io/example/dev:2", []any{"ghcr.io/example/dev:1"}, keyAllowedImages},
		{"malformed reference", "Ubuntu:", []any{"*"}, "Ubuntu:"},
	}
	for _, c := range refusedCases {
		t.Run("refused "+c.name, func(t *testing.T) {
			_, err := DecodeConfig(ctx, document(t, imageSettings(c.image, c.allowed...)))
			if err == nil {
				t.Fatalf("DecodeConfig accepted default %q with allowed %v", c.image, c.allowed)
			}
			ce := configError(t, err)
			if len(ce.Problems) != 1 {
				t.Fatalf("problems = %+v, want exactly one", ce.Problems)
			}
			p := ce.Problems[0]
			if p.Key != keyDefaultImage || p.Value != c.image || !strings.Contains(p.Requirement, c.require) {
				t.Fatalf("problem = %+v, want key %q, value %q and a requirement containing %q", p, keyDefaultImage, c.image, c.require)
			}
		})
	}

	t.Run("listed with another problem", func(t *testing.T) {
		tree := imageSettings("ghcr.io/example/dev:1", "registry.example.com/team/*")
		setting(tree, keyLogLevel, "verbose")
		data := document(t, tree)
		_, decodeErr := DecodeConfig(ctx, data)
		_, loadErr := LoadConfig(ctx, writeConfig(t, data))
		decoded := configError(t, decodeErr).Problems
		loaded := configError(t, loadErr).Problems
		if len(decoded) != 2 || decoded[0].Key != keyLogLevel || decoded[1].Key != keyDefaultImage {
			t.Fatalf("DecodeConfig problems = %+v, want %s then %s", decoded, keyLogLevel, keyDefaultImage)
		}
		if !sameProblems(loaded, decoded) {
			t.Fatalf("LoadConfig problems = %+v, DecodeConfig problems = %+v", loaded, decoded)
		}
	})

	t.Run("a refused default image is not cross-checked", func(t *testing.T) {
		tree := imageSettings("", "registry.example.com/team/*")
		_, err := DecodeConfig(ctx, document(t, tree))
		ce := configError(t, err)
		if len(ce.Problems) != 1 || ce.Problems[0].Key != keyDefaultImage || !strings.Contains(ce.Problems[0].Requirement, "not empty") {
			t.Fatalf("problems = %+v, want the empty default image only", ce.Problems)
		}
	})

	t.Run("the default allow-list admits any image", func(t *testing.T) {
		tree := requiredSettings()
		setting(tree, keyAllowedImages, removed{})
		if _, err := DecodeConfig(ctx, document(t, tree)); err != nil {
			t.Fatalf("DecodeConfig refused a document without allowed-images: %v", err)
		}
	})
}

// TestConfigAllowedImagesMalformed checks that all malformed allow-list
// entries are one problem on the list key and that no membership problem
// follows it.
func TestConfigAllowedImagesMalformed(t *testing.T) {
	ctx := context.Background()
	t.Setenv("HOME", t.TempDir())
	tree := imageSettings("ghcr.io/example/dev:1", "ghcr.io/example/*", "", "ubuntu", "registry.example.com/*x")
	_, err := DecodeConfig(ctx, document(t, tree))
	if err == nil {
		t.Fatal("DecodeConfig accepted malformed allowed-images entries")
	}
	ce := configError(t, err)
	if len(ce.Problems) != 1 {
		t.Fatalf("problems = %+v, want exactly one", ce.Problems)
	}
	p := ce.Problems[0]
	if p.Key != keyAllowedImages || p.Value != "list" {
		t.Fatalf("problem = %+v, want key %q and value %q", p, keyAllowedImages, "list")
	}
	if strings.Contains(p.Requirement, "\n") {
		t.Fatalf("requirement %q has more than one line", p.Requirement)
	}
	for _, index := range []string{"entry 1", "entry 2", "entry 3"} {
		if !strings.Contains(p.Requirement, index) {
			t.Errorf("requirement %q does not name %s", p.Requirement, index)
		}
	}
	if strings.Contains(p.Requirement, "entry 0") {
		t.Errorf("requirement %q names the valid entry 0", p.Requirement)
	}
}
