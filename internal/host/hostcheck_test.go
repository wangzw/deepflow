package host

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// preparedHost is a host on which the required settings pass every check.
type preparedHost struct {
	root string
	tree map[string]any
}

func (p preparedHost) path(elem ...string) string {
	return filepath.Join(append([]string{p.root}, elem...)...)
}

// withUser makes hostChecks see uid as the effective user for the test.
func withUser(t *testing.T, uid int) {
	t.Helper()
	old := effectiveUID
	effectiveUID = func() int { return uid }
	t.Cleanup(func() { effectiveUID = old })
}

// withoutHostChecks makes LoadConfig skip the checks against the host, for
// tests of the decoding whose paths do not exist.
func withoutHostChecks(t *testing.T) {
	t.Helper()
	old := runHostChecks
	runHostChecks = func(*Config, map[string]bool) []ConfigProblem { return nil }
	t.Cleanup(func() { runHostChecks = old })
}

func mkdir(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
}

func touch(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

// chmod changes a mode and restores full access before the temporary
// directory is removed.
func chmod(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0o755) })
}

func prepareHost(t *testing.T) preparedHost {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	withUser(t, 1000)
	p := preparedHost{root: t.TempDir()}
	for _, dir := range []string{"projects", "claude", "credentials", "data", "release/bin", "release/etc"} {
		mkdir(t, p.path(filepath.FromSlash(dir)))
	}
	for _, name := range requiredProgramPaths() {
		touch(t, p.path("release", filepath.FromSlash(name)), 0o755)
	}
	touch(t, p.path("release", "etc", "ca-certificates.crt"), 0o644)
	touch(t, p.path("release", "supervisor"), 0o644)
	touch(t, p.path("release", "credential-helper"), 0o644)
	p.tree = map[string]any{
		"paths": map[string]any{
			"data-dir":          p.path("data"),
			"program-dir":       p.path("release"),
			"project-roots":     map[string]any{"work": p.path("projects")},
			"service-dir":       p.path("service"),
			"memory-root":       p.path("memory"),
			"claude-config-dir": p.path("claude"),
			"credentials-dir":   p.path("credentials"),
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
	return p
}

func (p preparedHost) load(t *testing.T) []ConfigProblem {
	t.Helper()
	_, err := LoadConfig(context.Background(), writeConfig(t, document(t, p.tree)))
	if err == nil {
		return nil
	}
	return configError(t, err).Problems
}

func skipAsRoot(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("root passes every permission check, so the case cannot fail as intended")
	}
}

// TestHostChecks checks each check against the host through LoadConfig.
func TestHostChecks(t *testing.T) {
	arch := runtime.GOARCH
	type want struct{ key, value, requirement string }
	cases := []struct {
		name       string
		permission bool
		root       bool
		arrange    func(t *testing.T, p preparedHost)
		want       func(p preparedHost) []want
	}{
		{
			name: "everything is in place",
		},
		{
			name: "running as root",
			root: true,
			want: func(preparedHost) []want { return []want{{"", "", requireNotRoot}} },
		},
		{
			name:    "project root missing",
			arrange: func(t *testing.T, p preparedHost) { mustRemove(t, p.path("projects")) },
			want: func(p preparedHost) []want {
				return []want{{"paths.project-roots.work", p.path("projects"), "it does not exist"}}
			},
		},
		{
			name: "project root is a file",
			arrange: func(t *testing.T, p preparedHost) {
				mustRemove(t, p.path("projects"))
				touch(t, p.path("projects"), 0o644)
			},
			want: func(p preparedHost) []want {
				return []want{{"paths.project-roots.work", p.path("projects"), "it is not a directory"}}
			},
		},
		{
			name:       "project root not writable",
			permission: true,
			arrange:    func(t *testing.T, p preparedHost) { chmod(t, p.path("projects"), 0o555) },
			want: func(p preparedHost) []want {
				return []want{{"paths.project-roots.work", p.path("projects"), "permission denied"}}
			},
		},
		{
			name:    "Claude configuration directory missing",
			arrange: func(t *testing.T, p preparedHost) { mustRemove(t, p.path("claude")) },
			want: func(p preparedHost) []want {
				return []want{{keyClaudeConfigDir, p.path("claude"), "it does not exist"}}
			},
		},
		{
			name:       "Claude configuration directory cannot be searched",
			permission: true,
			arrange:    func(t *testing.T, p preparedHost) { chmod(t, p.path("claude"), 0o600) },
			want: func(p preparedHost) []want {
				return []want{{keyClaudeConfigDir, p.path("claude"), "permission denied"}}
			},
		},
		{
			name:    "credential directory missing",
			arrange: func(t *testing.T, p preparedHost) { mustRemove(t, p.path("credentials")) },
			want: func(p preparedHost) []want {
				return []want{{keyCredentialsDir, p.path("credentials"), "it does not exist"}}
			},
		},
		{
			name:       "credential directory cannot be read",
			permission: true,
			arrange:    func(t *testing.T, p preparedHost) { chmod(t, p.path("credentials"), 0o300) },
			want: func(p preparedHost) []want {
				return []want{{keyCredentialsDir, p.path("credentials"), "permission denied"}}
			},
		},
		{
			name:    "credential directory needs no write permission",
			arrange: func(t *testing.T, p preparedHost) { chmod(t, p.path("credentials"), 0o555) },
		},
		{
			name: "data directory is a file",
			arrange: func(t *testing.T, p preparedHost) {
				mustRemove(t, p.path("data"))
				touch(t, p.path("data"), 0o644)
			},
			want: func(p preparedHost) []want {
				return []want{
					{keyDataDir, p.path("data"), "it is not a directory"},
					{keyEncryptionKeyFile, p.path("data", "encryption.key"), p.path("data") + " is not a directory"},
				}
			},
		},
		{
			name:       "data directory not writable",
			permission: true,
			arrange:    func(t *testing.T, p preparedHost) { chmod(t, p.path("data"), 0o555) },
			want: func(p preparedHost) []want {
				return []want{
					{keyDataDir, p.path("data"), "permission denied"},
					{keyEncryptionKeyFile, p.path("data", "encryption.key"), p.path("data") + ": permission denied"},
				}
			},
		},
		{
			name: "directories that do not exist under a writable parent",
			arrange: func(t *testing.T, p preparedHost) {
				mustRemove(t, p.path("data"))
				p.tree["paths"].(map[string]any)["data-dir"] = p.path("deep", "er", "data")
				p.tree["paths"].(map[string]any)["memory-root"] = p.path("deep", "memory")
			},
		},
		{
			name:       "service directory under an unwritable parent",
			permission: true,
			arrange: func(t *testing.T, p preparedHost) {
				mkdir(t, p.path("readonly"))
				chmod(t, p.path("readonly"), 0o555)
				p.tree["paths"].(map[string]any)["service-dir"] = p.path("readonly", "a", "service")
			},
			want: func(p preparedHost) []want {
				return []want{{keyServiceDir, p.path("readonly", "a", "service"), p.path("readonly") + ": permission denied"}}
			},
		},
		{
			name: "memory root below a file",
			arrange: func(t *testing.T, p preparedHost) {
				touch(t, p.path("plain"), 0o644)
				p.tree["paths"].(map[string]any)["memory-root"] = p.path("plain", "memory")
			},
			want: func(p preparedHost) []want {
				return []want{{keyMemoryRoot, p.path("plain", "memory"), p.path("plain") + " is not a directory"}}
			},
		},
		{
			name: "key file is a directory",
			arrange: func(t *testing.T, p preparedHost) {
				mkdir(t, p.path("data", "encryption.key"))
			},
			want: func(p preparedHost) []want {
				return []want{{keyEncryptionKeyFile, p.path("data", "encryption.key"), "it is not a regular file"}}
			},
		},
		{
			name:       "key file cannot be read",
			permission: true,
			arrange:    func(t *testing.T, p preparedHost) { touch(t, p.path("data", "encryption.key"), 0o200) },
			want: func(p preparedHost) []want {
				return []want{{keyEncryptionKeyFile, p.path("data", "encryption.key"), "permission denied"}}
			},
		},
		{
			name:    "key file that exists and can be read",
			arrange: func(t *testing.T, p preparedHost) { touch(t, p.path("data", "encryption.key"), 0o600) },
		},
		{
			name:       "key file under an unwritable directory",
			permission: true,
			arrange: func(t *testing.T, p preparedHost) {
				mkdir(t, p.path("keys"))
				chmod(t, p.path("keys"), 0o555)
				p.tree["paths"].(map[string]any)["encryption-key-file"] = p.path("keys", "encryption.key")
			},
			want: func(p preparedHost) []want {
				return []want{{keyEncryptionKeyFile, p.path("keys", "encryption.key"), p.path("keys") + ": permission denied"}}
			},
		},
		{
			name:    "program directory missing",
			arrange: func(t *testing.T, p preparedHost) { mustRemove(t, p.path("release")) },
			want: func(p preparedHost) []want {
				return []want{
					{keyProgramDir, p.path("release"), "it does not exist"},
					{"sandbox.helpers." + arch, p.path("release", "credential-helper"), "it does not exist"},
					{"sandbox.supervisors." + arch, p.path("release", "supervisor"), "it does not exist"},
				}
			},
		},
		{
			name:    "bin directory missing",
			arrange: func(t *testing.T, p preparedHost) { mustRemove(t, p.path("release", "bin")) },
			want: func(p preparedHost) []want {
				var w []want
				for _, name := range requiredProgramPaths() {
					w = append(w, want{keyProgramDir, p.path("release"), name + " (it does not exist)"})
				}
				return w
			},
		},
		{
			name:    "platform CLI wrapper missing",
			arrange: func(t *testing.T, p preparedHost) { mustRemove(t, p.path("release", "bin", "gh")) },
			want: func(p preparedHost) []want {
				return []want{{keyProgramDir, p.path("release"), requireProgramsIn + "bin/gh (it does not exist)"}}
			},
		},
		{
			name:    "CA file missing",
			arrange: func(t *testing.T, p preparedHost) { mustRemove(t, p.path("release", "etc", "ca-certificates.crt")) },
			want: func(p preparedHost) []want {
				return []want{{keyProgramDir, p.path("release"), requireDataFileIn + "etc/ca-certificates.crt (it does not exist)"}}
			},
		},
		{
			name: "CA file empty",
			arrange: func(t *testing.T, p preparedHost) {
				if err := os.WriteFile(p.path("release", "etc", "ca-certificates.crt"), nil, 0o644); err != nil {
					t.Fatal(err)
				}
			},
			want: func(p preparedHost) []want {
				return []want{{keyProgramDir, p.path("release"), "etc/ca-certificates.crt (it is empty)"}}
			},
		},
		{
			name: "CA file is a directory",
			arrange: func(t *testing.T, p preparedHost) {
				mustRemove(t, p.path("release", "etc", "ca-certificates.crt"))
				mkdir(t, p.path("release", "etc", "ca-certificates.crt"))
			},
			want: func(p preparedHost) []want {
				return []want{{keyProgramDir, p.path("release"), "etc/ca-certificates.crt (it is not a regular file)"}}
			},
		},
		{
			name:       "CA file cannot be read",
			permission: true,
			arrange: func(t *testing.T, p preparedHost) {
				touch(t, p.path("release", "etc", "ca-certificates.crt"), 0o200)
			},
			want: func(p preparedHost) []want {
				return []want{{keyProgramDir, p.path("release"), "etc/ca-certificates.crt (permission denied)"}}
			},
		},
		{
			name: "everything missing at once",
			arrange: func(t *testing.T, p preparedHost) {
				mustRemove(t, p.path("release", "bin"))
				mustRemove(t, p.path("release", "etc"))
			},
			want: func(p preparedHost) []want {
				var w []want
				for _, name := range requiredProgramPaths() {
					w = append(w, want{keyProgramDir, p.path("release"), name + " (it does not exist)"})
				}
				return append(w, want{keyProgramDir, p.path("release"), "etc/ca-certificates.crt (it does not exist)"})
			},
		},
		{
			name:    "supervisor missing",
			arrange: func(t *testing.T, p preparedHost) { mustRemove(t, p.path("release", "supervisor")) },
			want: func(p preparedHost) []want {
				return []want{{"sandbox.supervisors." + arch, p.path("release", "supervisor"), "it does not exist"}}
			},
		},
		{
			name:       "helper cannot be read",
			permission: true,
			arrange:    func(t *testing.T, p preparedHost) { touch(t, p.path("release", "credential-helper"), 0o200) },
			want: func(p preparedHost) []want {
				return []want{{"sandbox.helpers." + arch, p.path("release", "credential-helper"), "permission denied"}}
			},
		},
		{
			name: "configured supervisor is a directory",
			arrange: func(t *testing.T, p preparedHost) {
				mkdir(t, p.path("supervisors"))
				p.tree["sandbox"].(map[string]any)["supervisors"] = map[string]any{arch: p.path("supervisors")}
			},
			want: func(p preparedHost) []want {
				return []want{{"sandbox.supervisors." + arch, p.path("supervisors"), "it is not a regular file"}}
			},
		},
		{
			name: "settings that are not checked at startup",
			arrange: func(t *testing.T, p preparedHost) {
				paths := p.tree["paths"].(map[string]any)
				paths["known-hosts"] = p.path("no", "known_hosts")
				paths["ssh-agent"] = map[string]any{"name": "agent", "socket": p.path("no", "agent.sock")}
				p.tree["sandbox"].(map[string]any)["docker-host"] = "unix:///nonexistent/docker.sock"
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.permission {
				skipAsRoot(t)
			}
			p := prepareHost(t)
			if c.root {
				withUser(t, 0)
			}
			if c.arrange != nil {
				c.arrange(t, p)
			}
			got := p.load(t)
			var wants []want
			if c.want != nil {
				wants = c.want(p)
			}
			if len(got) != len(wants) {
				t.Fatalf("problems = %+v, want %+v", got, wants)
			}
			for i, w := range wants {
				g := got[i]
				if g.Key != w.key || g.Value != w.value || !strings.Contains(g.Requirement, w.requirement) {
					t.Errorf("problem %d = %+v, want key %q, value %q and requirement containing %q",
						i, g, w.key, w.value, w.requirement)
				}
			}
		})
	}

	for _, name := range requiredProgramPaths() {
		base := filepath.Base(name)
		t.Run("program "+base+" missing", func(t *testing.T) {
			p := prepareHost(t)
			mustRemove(t, p.path("release", "bin", base))
			got := p.load(t)
			if len(got) != 1 || got[0].Key != keyProgramDir || got[0].Value != p.path("release") ||
				!strings.Contains(got[0].Requirement, requireProgramsIn+name+" (it does not exist)") {
				t.Fatalf("problems = %+v, want one naming %s", got, name)
			}
		})
		t.Run("program "+base+" is a directory", func(t *testing.T) {
			p := prepareHost(t)
			mustRemove(t, p.path("release", "bin", base))
			mkdir(t, p.path("release", "bin", base))
			got := p.load(t)
			if len(got) != 1 || !strings.Contains(got[0].Requirement, name+" (it is not a regular file)") {
				t.Fatalf("problems = %+v, want one naming %s", got, name)
			}
		})
		t.Run("program "+base+" not executable", func(t *testing.T) {
			skipAsRoot(t)
			p := prepareHost(t)
			touch(t, p.path("release", "bin", base), 0o644)
			got := p.load(t)
			if len(got) != 1 || !strings.Contains(got[0].Requirement, name+" (permission denied)") {
				t.Fatalf("problems = %+v, want one naming %s", got, name)
			}
		})
	}

	t.Run("nothing is created", func(t *testing.T) {
		p := prepareHost(t)
		if problems := p.load(t); len(problems) != 0 {
			t.Fatalf("problems = %+v", problems)
		}
		for _, name := range []string{"service", "memory"} {
			if _, err := os.Stat(p.path(name)); !os.IsNotExist(err) {
				t.Errorf("stat %s = %v, want it not to exist", name, err)
			}
		}
	})
}

func mustRemove(t *testing.T, path string) {
	t.Helper()
	if err := os.RemoveAll(path); err != nil {
		t.Fatalf("remove %s: %v", path, err)
	}
}

// TestLoadConfigReportsAllProblems checks that a problem of a value, a mount
// source conflict and several problems of the host come out of LoadConfig in
// one error, and that a setting with a problem of its value is not checked
// against the host.
func TestLoadConfigReportsAllProblems(t *testing.T) {
	p := prepareHost(t)
	withUser(t, 0)
	paths := p.tree["paths"].(map[string]any)
	paths["claude-config-dir"] = p.path("no-claude")
	paths["data-dir"] = "relative/data"
	paths["service-dir"] = p.path("release", "service")
	setting(p.tree, keyLogLevel, "verbose")
	mustRemove(t, p.path("projects"))

	got := p.load(t)
	want := []struct{ key, value string }{
		{"", ""},
		{keyLogLevel, "verbose"},
		{keyClaudeConfigDir, p.path("no-claude")},
		{keyDataDir, "relative/data"},
		{keyProgramDir, p.path("release")},
		{"paths.project-roots.work", p.path("projects")},
	}
	if len(got) != len(want) {
		t.Fatalf("problems = %+v, want %d", got, len(want))
	}
	for i, w := range want {
		if got[i].Key != w.key || got[i].Value != w.value {
			t.Errorf("problem %d = %+v, want key %q and value %q", i, got[i], w.key, w.value)
		}
	}
	if got[3].Requirement != requireAbsolutePath {
		t.Errorf("paths.data-dir requirement = %q, want the decoding's", got[3].Requirement)
	}
}
