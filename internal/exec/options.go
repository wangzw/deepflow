package exec

import (
	"errors"
	"fmt"
	"path/filepath"
)

// ModuleName is the name under which the exec module is registered.
const ModuleName = "exec"

// MountSource is one mount source as host declares it to the sandbox module.
// Projects marks a directory the deployer declared for projects; the other
// sources are those host adds for the service.
type MountSource struct {
	Name     string
	Root     string
	Projects bool
}

// Options holds the service-level settings exec takes from host. There are no
// defaults: host supplies every value. MemoryDir is the parent of the memory
// directories. SessionRecordDir is the directory holding session records, the
// only one ReadSessionRecord and ListSessionRecords read below. SSHAgent is
// the name under which host declares the SSH agent to the credential module,
// empty when none is declared. KnownHosts may name a file that does not
// exist. RunTokenPrefix is the variable-name prefix of the credentials
// another module registers, agent's run tokens: names under it are looked up
// in the credential module by name and never synced from the credential
// directory; empty skips nothing.
type Options struct {
	DataDir          string
	ProgramDir       string
	ServiceDir       string
	ClaudeConfigDir  string
	MemoryDir        string
	SessionRecordDir string
	CredentialDir    string
	KnownHosts       string
	SSHAgent         string
	RunTokenPrefix   string
	MountSources     []MountSource
}

// Validate reports every problem of o in one error, or returns nil.
func (o Options) Validate() error {
	var errs []error
	add := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(format, args...))
	}

	required := []struct{ name, value string }{
		{"DataDir", o.DataDir},
		{"ProgramDir", o.ProgramDir},
		{"ServiceDir", o.ServiceDir},
		{"ClaudeConfigDir", o.ClaudeConfigDir},
		{"MemoryDir", o.MemoryDir},
		{"SessionRecordDir", o.SessionRecordDir},
		{"CredentialDir", o.CredentialDir},
	}
	for _, r := range required {
		if r.value == "" {
			add("exec options: %s is required", r.name)
			continue
		}
		checkPath(add, r.name, r.value)
	}
	if o.KnownHosts != "" {
		checkPath(add, "KnownHosts", o.KnownHosts)
	}
	if o.RunTokenPrefix != "" && CheckVariableName(o.RunTokenPrefix) != nil {
		add("exec options: RunTokenPrefix %q is not a variable name", o.RunTokenPrefix)
	}

	names := make(map[string]bool, len(o.MountSources))
	projects := false
	programRoot := false
	for i, s := range o.MountSources {
		switch {
		case s.Name == "":
			add("exec options: MountSources[%d].Name is empty", i)
		case names[s.Name]:
			add("exec options: MountSources[%d].Name %q is not unique", i, s.Name)
		default:
			names[s.Name] = true
		}
		if s.Root == "" {
			add("exec options: MountSources[%d].Root is empty", i)
		} else {
			checkPath(add, fmt.Sprintf("MountSources[%d].Root", i), s.Root)
		}
		if s.Projects {
			projects = true
		} else if o.ProgramDir != "" && s.Root == o.ProgramDir {
			programRoot = true
		}
	}
	if !projects {
		add("exec options: MountSources has no source with Projects set")
	}
	if o.ProgramDir != "" && !programRoot {
		add("exec options: ProgramDir %q is not the root of a non-project mount source", o.ProgramDir)
	}

	return errors.Join(errs...)
}

func checkPath(add func(string, ...any), field, p string) {
	switch {
	case !filepath.IsAbs(p):
		add("exec options: %s %q is not an absolute path", field, p)
	case filepath.Clean(p) != p:
		add("exec options: %s %q is not clean", field, p)
	}
}
