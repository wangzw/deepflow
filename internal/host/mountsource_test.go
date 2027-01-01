package host

import (
	"context"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// mountTree returns required settings with the given project roots and every
// host directory outside them.
func mountTree(home string, roots map[string]any) map[string]any {
	tree := requiredSettings()
	setting(tree, keyProjectRoots, roots)
	setting(tree, keyClaudeConfigDir, filepath.Join(home, ".claude"))
	return tree
}

func TestMountSources(t *testing.T) {
	ctx := context.Background()
	home := t.TempDir()
	t.Setenv("HOME", home)
	claude := filepath.Join(home, ".claude")

	type source = MountSource
	hostSources := func(skip ...string) []source {
		all := []source{
			{Name: "_claude-config", Root: claude, Setting: keyClaudeConfigDir, Auto: true},
			{Name: "_memory", Root: "/srv/deepflow/memory", Setting: keyMemoryRoot, Auto: true},
			{Name: "_programs", Root: "/opt/deepflow/bin", Setting: keyProgramDir, Auto: true},
			{Name: "_service", Root: "/srv/deepflow/service", Setting: keyServiceDir, Auto: true},
		}
		var out []source
		for _, s := range all {
			skipped := false
			for _, name := range skip {
				skipped = skipped || name == s.Name
			}
			if !skipped {
				out = append(out, s)
			}
		}
		return out
	}

	sourcesCases := []struct {
		name  string
		edit  func(tree map[string]any)
		roots map[string]any
		want  []source
	}{
		{
			name:  "host directories outside the deployer roots",
			roots: map[string]any{"work": "/srv/projects"},
			want:  append(hostSources(), source{Name: "work", Root: "/srv/projects", Setting: "paths.project-roots.work"}),
		},
		{
			name:  "claude configuration and memory root inside a deployer root",
			roots: map[string]any{"work": "/srv/projects"},
			edit: func(tree map[string]any) {
				setting(tree, keyClaudeConfigDir, "/srv/projects/claude")
				setting(tree, keyMemoryRoot, "/srv/projects/memory")
			},
			want: append(hostSources("_claude-config", "_memory"), source{Name: "work", Root: "/srv/projects", Setting: "paths.project-roots.work"}),
		},
		{
			name:  "several deployer roots",
			roots: map[string]any{"work": "/srv/projects", "docs": "/srv/docs/", "a1": "/srv/a/../a1"},
			want: []source{
				{Name: "_claude-config", Root: claude, Setting: keyClaudeConfigDir, Auto: true},
				{Name: "_memory", Root: "/srv/deepflow/memory", Setting: keyMemoryRoot, Auto: true},
				{Name: "_programs", Root: "/opt/deepflow/bin", Setting: keyProgramDir, Auto: true},
				{Name: "_service", Root: "/srv/deepflow/service", Setting: keyServiceDir, Auto: true},
				{Name: "a1", Root: "/srv/a1", Setting: "paths.project-roots.a1"},
				{Name: "docs", Root: "/srv/docs", Setting: "paths.project-roots.docs"},
				{Name: "work", Root: "/srv/projects", Setting: "paths.project-roots.work"},
			},
		},
	}
	for _, c := range sourcesCases {
		t.Run(c.name, func(t *testing.T) {
			tree := mountTree(home, c.roots)
			if c.edit != nil {
				c.edit(tree)
			}
			cfg, err := DecodeConfig(ctx, document(t, tree))
			if err != nil {
				t.Fatalf("DecodeConfig: %v", err)
			}
			if !reflect.DeepEqual(cfg.MountSources, c.want) {
				t.Fatalf("MountSources = %+v\nwant %+v", cfg.MountSources, c.want)
			}
		})
	}

	// A problem is identified by its key and the text it must contain: both
	// settings and both directories for a conflict, the source for a path
	// that cannot be mounted.
	problemCases := []struct {
		name     string
		roots    map[string]any
		edit     func(tree map[string]any)
		key      string
		value    string
		contains []string
	}{
		{
			name:     "equal deployer roots",
			roots:    map[string]any{"one": "/srv/p", "two": "/srv/p/"},
			key:      "paths.project-roots.one",
			value:    "/srv/p",
			contains: []string{"two", "paths.project-roots.two", "/srv/p"},
		},
		{
			name:     "nested deployer roots",
			roots:    map[string]any{"outer": "/srv/p", "inner": "/srv/p/x/../y"},
			key:      "paths.project-roots.inner",
			value:    "/srv/p/y",
			contains: []string{"outer", "paths.project-roots.outer", "/srv/p"},
		},
		{
			name:     "deployer root inside a host directory",
			roots:    map[string]any{"work": "/srv/deepflow/memory/work"},
			key:      keyMemoryRoot,
			value:    "/srv/deepflow/memory",
			contains: []string{"work", "paths.project-roots.work", "/srv/deepflow/memory/work"},
		},
		{
			name:  "host directory nested in another",
			roots: map[string]any{"work": "/srv/projects"},
			edit: func(tree map[string]any) {
				setting(tree, keyServiceDir, "/opt/deepflow/bin/service/")
			},
			key:      keyProgramDir,
			value:    "/opt/deepflow/bin",
			contains: []string{"_service", keyServiceDir, "/opt/deepflow/bin/service"},
		},
		{
			name:     "deployer root of slash",
			roots:    map[string]any{"all": "/", "work": "/srv/projects"},
			key:      "paths.project-roots.all",
			value:    "/",
			contains: []string{"work", "paths.project-roots.work", "/srv/projects"},
		},
		{
			name:     "data directory inside a deployer root",
			roots:    map[string]any{"work": "/srv/projects"},
			edit:     func(tree map[string]any) { setting(tree, keyDataDir, "/srv/projects/data") },
			key:      keyDataDir,
			value:    "/srv/projects/data",
			contains: []string{"work", "/srv/projects"},
		},
		{
			name:     "data directory equal to a deployer root",
			roots:    map[string]any{"work": "/srv/projects"},
			edit:     func(tree map[string]any) { setting(tree, keyDataDir, "/srv/projects/x/..") },
			key:      keyDataDir,
			value:    "/srv/projects",
			contains: []string{"work"},
		},
		{
			name:     "data directory inside a host source",
			roots:    map[string]any{"work": "/srv/projects"},
			edit:     func(tree map[string]any) { setting(tree, keyDataDir, "/srv/deepflow/service/data") },
			key:      keyDataDir,
			value:    "/srv/deepflow/service/data",
			contains: []string{"_service", "/srv/deepflow/service"},
		},
		{
			name:     "credential directory inside a deployer root",
			roots:    map[string]any{"work": "/srv/projects"},
			edit:     func(tree map[string]any) { setting(tree, keyCredentialsDir, "/srv/projects/credentials") },
			key:      keyCredentialsDir,
			value:    "/srv/projects/credentials",
			contains: []string{"work", "/srv/projects"},
		},
		{
			name:     "credential directory inside a host source",
			roots:    map[string]any{"work": "/srv/projects"},
			edit:     func(tree map[string]any) { setting(tree, keyCredentialsDir, "/opt/deepflow/bin/credentials") },
			key:      keyCredentialsDir,
			value:    "/opt/deepflow/bin/credentials",
			contains: []string{"_programs", "/opt/deepflow/bin"},
		},
		{
			name:     "key file inside a deployer root",
			roots:    map[string]any{"work": "/srv/projects"},
			edit:     func(tree map[string]any) { setting(tree, keyEncryptionKeyFile, "/srv/projects/encryption.key") },
			key:      keyEncryptionKeyFile,
			value:    "/srv/projects/encryption.key",
			contains: []string{"work", "/srv/projects"},
		},
		{
			name:  "default key file inside a host source",
			roots: map[string]any{"work": "/srv/projects"},
			edit: func(tree map[string]any) {
				setting(tree, keyDataDir, "/srv/deepflow/memory")
				setting(tree, keyMemoryRoot, "/srv/deepflow/memory")
			},
			key:      keyDataDir,
			value:    "/srv/deepflow/memory",
			contains: []string{"_memory"},
		},
		{
			name:  "ssh agent socket inside a deployer root",
			roots: map[string]any{"work": "/srv/projects"},
			edit: func(tree map[string]any) {
				setting(tree, keySSHAgentName, "agent")
				setting(tree, keySSHAgentSocket, "/srv/projects/agent.sock")
			},
			key:      keySSHAgentSocket,
			value:    "/srv/projects/agent.sock",
			contains: []string{"work", "/srv/projects"},
		},
		{
			name:  "ssh agent socket inside a host source",
			roots: map[string]any{"work": "/srv/projects"},
			edit: func(tree map[string]any) {
				setting(tree, keySSHAgentName, "agent")
				setting(tree, keySSHAgentSocket, "/srv/deepflow/memory/agent.sock")
			},
			key:      keySSHAgentSocket,
			value:    "/srv/deepflow/memory/agent.sock",
			contains: []string{"_memory", "/srv/deepflow/memory"},
		},
	}
	for _, c := range problemCases {
		t.Run(c.name, func(t *testing.T) {
			tree := mountTree(home, c.roots)
			if c.edit != nil {
				c.edit(tree)
			}
			_, err := DecodeConfig(ctx, document(t, tree))
			ce := configError(t, err)
			var found *ConfigProblem
			for i, p := range ce.Problems {
				if p.Key == c.key {
					found = &ce.Problems[i]
					break
				}
			}
			if found == nil {
				t.Fatalf("no problem for %s in %+v", c.key, ce.Problems)
			}
			if found.Value != c.value {
				t.Errorf("Value = %q, want %q", found.Value, c.value)
			}
			for _, part := range c.contains {
				if !strings.Contains(found.Requirement, part) {
					t.Errorf("Requirement %q lacks %q", found.Requirement, part)
				}
			}
		})
	}

	quiet := []struct {
		name  string
		roots map[string]any
		edit  func(tree map[string]any)
	}{
		{
			name:  "data directory containing a source",
			roots: map[string]any{"work": "/srv/projects"},
			edit:  func(tree map[string]any) { setting(tree, keyDataDir, "/srv") },
		},
		{
			name:  "host directory inside a deployer root is no conflict",
			roots: map[string]any{"work": "/srv/projects"},
			edit:  func(tree map[string]any) { setting(tree, keyServiceDir, "/srv/projects/service") },
		},
		{
			name:  "a link is not followed",
			roots: map[string]any{"work": "/srv/projects", "linked": "/srv/link-to-projects"},
		},
		{
			name:  "a sibling with a common name prefix",
			roots: map[string]any{"work": "/srv/projects", "more": "/srv/projects-more"},
		},
	}
	for _, c := range quiet {
		t.Run(c.name, func(t *testing.T) {
			tree := mountTree(home, c.roots)
			if c.edit != nil {
				c.edit(tree)
			}
			if _, err := DecodeConfig(ctx, document(t, tree)); err != nil {
				t.Fatalf("DecodeConfig: %v", err)
			}
		})
	}

	t.Run("a setting that failed takes no part", func(t *testing.T) {
		tree := mountTree(home, map[string]any{"one": "/srv/p", "Bad": "/srv/p", "rel": "srv/p"})
		_, err := DecodeConfig(ctx, document(t, tree))
		ce := configError(t, err)
		for _, p := range ce.Problems {
			if strings.Contains(p.Requirement, "mount source") {
				t.Errorf("unexpected mount problem %+v", p)
			}
		}
		if len(ce.Problems) != 2 {
			t.Errorf("problems = %+v, want the two name and path problems", ce.Problems)
		}
	})
}
