package host

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Names of the mount sources host declares itself. The leading underscore
// keeps them apart from the names of project roots, which may not start with
// one.
const (
	mountSourcePrograms     = "_programs"
	mountSourceClaudeConfig = "_claude-config"
	mountSourceMemory       = "_memory"
	mountSourceService      = "_service"
)

// MountSource is a directory that sandboxes may mount.
type MountSource struct {
	// Name is the key of the project root, or one of _programs,
	// _claude-config, _memory and _service.
	Name string
	// Root is the absolute, cleaned directory.
	Root string
	// Setting is the configuration key the root came from.
	Setting string
	// Auto is true for the sources host declares itself.
	Auto bool
}

// pathWithin reports whether path is root or lies below it. Both are cleaned
// absolute paths, compared literally without resolving links.
func pathWithin(path, root string) bool {
	if path == root || root == "/" {
		return true
	}
	return strings.HasPrefix(path, root+"/")
}

// mountSources derives the sources from the paths that passed W1's rules and
// records the conflicts between them and the paths that must stay out of every
// source. A setting that already has a problem takes no part.
func (d *configDecoder) mountSources(p *PathsConfig) []MountSource {
	var sources []MountSource
	var deployer []MountSource
	for _, name := range slices.Sorted(maps.Keys(p.ProjectRoots)) {
		setting := keyProjectRoots + "." + name
		if d.bad[setting] {
			continue
		}
		deployer = append(deployer, MountSource{Name: name, Root: p.ProjectRoots[name], Setting: setting})
	}
	sources = append(sources, deployer...)
	for _, own := range []MountSource{
		{Name: mountSourcePrograms, Root: p.ProgramDir, Setting: keyProgramDir, Auto: true},
		{Name: mountSourceClaudeConfig, Root: p.ClaudeConfigDir, Setting: keyClaudeConfigDir, Auto: true},
		{Name: mountSourceMemory, Root: p.MemoryRoot, Setting: keyMemoryRoot, Auto: true},
		{Name: mountSourceService, Root: p.ServiceDir, Setting: keyServiceDir, Auto: true},
	} {
		if own.Root == "" || d.bad[own.Setting] {
			continue
		}
		if slices.ContainsFunc(deployer, func(s MountSource) bool { return pathWithin(own.Root, s.Root) }) {
			continue
		}
		sources = append(sources, own)
	}
	slices.SortFunc(sources, func(a, b MountSource) int { return cmp.Compare(a.Name, b.Name) })

	for i, a := range sources {
		for _, b := range sources[i+1:] {
			if pathWithin(a.Root, b.Root) || pathWithin(b.Root, a.Root) {
				d.problems = append(d.problems, ConfigProblem{
					Key:   a.Setting,
					Value: a.Root,
					Requirement: fmt.Sprintf("a directory that is neither equal to, inside nor around the mount source %s (%s = %s)",
						b.Name, b.Setting, b.Root),
				})
			}
		}
	}

	d.keepOutOfSources(sources, keyDataDir, p.DataDir)
	d.keepOutOfSources(sources, keyCredentialsDir, p.CredentialsDir)
	d.keepOutOfSources(sources, keyEncryptionKeyFile, p.EncryptionKeyFile)
	if p.SSHAgent != nil {
		d.keepOutOfSources(sources, keySSHAgentSocket, p.SSHAgent.Socket)
	}
	return sources
}

// keepOutOfSources records a problem when path, the value of key, is equal to
// or inside a mount source. A path that contains a source is allowed.
func (d *configDecoder) keepOutOfSources(sources []MountSource, key, path string) {
	if path == "" || d.bad[key] {
		return
	}
	for _, s := range sources {
		if pathWithin(path, s.Root) {
			d.problems = append(d.problems, ConfigProblem{
				Key:         key,
				Value:       path,
				Requirement: fmt.Sprintf("a path that sandboxes cannot mount, not inside the mount source %s (%s = %s)", s.Name, s.Setting, s.Root),
			})
			return
		}
	}
}
