package stepkit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// ErrUnsafeConfig is matched by every *UnsafeConfigError.
var ErrUnsafeConfig = errors.New("stepkit: repository configuration makes git run external programs, rewrite addresses or change HTTPS connections")

// UnsafeConfigError is returned instead of starting git when repository-scope
// configuration sets keys of refusedConfig.
type UnsafeConfigError struct {
	// Keys are the offending keys, sorted, as git names them, with URL userinfo removed.
	// Values are never included.
	Keys []string
}

// Error lists the offending keys.
func (e *UnsafeConfigError) Error() string {
	quoted := make([]string, len(e.Keys))
	for i, k := range e.Keys {
		quoted[i] = fmt.Sprintf("%q", k)
	}
	return ErrUnsafeConfig.Error() + ": " + strings.Join(quoted, ", ")
}

// Unwrap returns ErrUnsafeConfig.
func (e *UnsafeConfigError) Unwrap() error { return ErrUnsafeConfig }

type configEntry struct {
	key, value string
}

// neutralisedConfig is appended to the command-scope configuration of every git process.
// Each entry cancels a key that makes git run a program, whatever scope set it: the
// signature programs also run when a pretty format shows a signature check, recursion
// would run git in submodules whose configuration is not checked, and automatic
// maintenance starts git gc. Besides these, core.sshCommand=ssh is appended when the base
// environment has no GIT_SSH_COMMAND, hook.<name>.enabled=false for every hook name
// configured in any scope, and an empty credential.helper goes before the inherited
// entries so that only the helpers the base environment names remain.
var neutralisedConfig = []configEntry{
	{"core.hooksPath", "/dev/null"},
	{"core.fsmonitor", "false"},
	{"core.pager", "cat"},
	{"core.editor", ":"},
	{"sequence.editor", ":"},
	{"core.askPass", ""},
	{"commit.gpgSign", "false"},
	{"tag.gpgSign", "false"},
	{"tag.forceSignAnnotated", "false"},
	{"push.gpgSign", "false"},
	{"log.showSignature", "false"},
	{"merge.verifySignatures", "false"},
	{"gpg.program", "false"},
	{"gpg.x509.program", "false"},
	{"gpg.ssh.program", "false"},
	{"core.alternateRefsCommand", ""},
	{"fetch.bundleURI", ""},
	{"submodule.recurse", "false"},
	{"gc.auto", "0"},
	{"maintenance.auto", "false"},
}

type subsectionRule int

const (
	noSubsection subsectionRule = iota
	anySubsection
	// optionalSubsection matches the key with or without a subsection.
	optionalSubsection
	registeredURLSubsection
)

type configPattern struct {
	section    string
	subsection subsectionRule
	// variable is lower case; empty matches every variable.
	variable string
}

// refusedConfig lists the keys that make a Git refuse to start git when they are set in
// repository scope: the local or worktree configuration or a file either includes. No
// later value cancels them: drivers, filters and diff programs, the commands of trailers
// and of diff and merge tools, conditional includes, address rewriting, and the HTTPS
// settings that change where connections go, how certificates are checked, how strong
// the encryption is or which headers and cookies a request carries, in the general form
// http.<key> and the per-URL form http.<URL>.<key>, which takes precedence over the
// general one. A conditional include is refused whatever its condition, because a child
// process git starts, such as the checkout of worktree add, evaluates it in another git
// directory than the check does. registeredURLSubsection is a remote section named
// exactly like the registered URL, which git uses instead of the URL. For a registered
// URL without "/" the files remotes/<URL> and branches/<URL> under the common git
// directory are refused as well, for the same reason.
var refusedConfig = []configPattern{
	{"filter", anySubsection, "clean"},
	{"filter", anySubsection, "smudge"},
	{"filter", anySubsection, "process"},
	{"merge", anySubsection, "driver"},
	{"diff", anySubsection, "command"},
	{"diff", anySubsection, "textconv"},
	{"diff", noSubsection, "external"},
	{"trailer", anySubsection, "cmd"},
	{"trailer", anySubsection, "command"},
	{"difftool", anySubsection, "cmd"},
	{"difftool", anySubsection, "path"},
	{"mergetool", anySubsection, "cmd"},
	{"mergetool", anySubsection, "path"},
	{"includeif", anySubsection, "path"},
	{"url", anySubsection, "insteadof"},
	{"url", anySubsection, "pushinsteadof"},
	{"remote", registeredURLSubsection, ""},
	{"http", optionalSubsection, "sslverify"},
	{"http", optionalSubsection, "sslcainfo"},
	{"http", optionalSubsection, "sslcapath"},
	{"http", optionalSubsection, "proxy"},
	{"http", optionalSubsection, "curloptresolve"},
	{"http", optionalSubsection, "extraheader"},
	{"http", optionalSubsection, "cookiefile"},
	{"http", optionalSubsection, "sslcipherlist"},
	{"http", optionalSubsection, "sslversion"},
	{"http", optionalSubsection, "followredirects"},
}

// repositoryScopes are the scopes git config --show-scope reports for the local and
// worktree configuration and the files they include.
var repositoryScopes = map[string]bool{"local": true, "worktree": true}

type configName struct {
	scope, section, subsection, variable string
	hasSubsection                        bool
}

// check reads the configuration seen in dir without running any program, refuses the keys
// of refusedConfig set in repository scope, and returns the entries that disable every
// configured hook.
func (g *Git) check(ctx context.Context, dir string) ([]configEntry, error) {
	out, err := g.start(ctx, dir, []string{"config", "--list", "--name-only", "--show-scope", "-z"}, g.environment(nil, nil, ""), nil)
	if err != nil {
		return nil, err
	}
	names, err := parseConfigNames(out)
	if err != nil {
		return nil, err
	}
	var unsafe []string
	hooks := make(map[string]bool)
	for _, n := range names {
		if n.section == "hook" && n.hasSubsection {
			hooks[n.subsection] = true
		}
		if repositoryScopes[n.scope] && g.refused(n) {
			unsafe = append(unsafe, n.display())
		}
	}
	if g.remote != nil && g.remote.nick {
		files, err := g.legacyRemoteFiles(ctx, dir)
		if err != nil {
			return nil, err
		}
		unsafe = append(unsafe, files...)
	}
	if len(unsafe) > 0 {
		slices.Sort(unsafe)
		return nil, &UnsafeConfigError{Keys: slices.Compact(unsafe)}
	}
	entries := make([]configEntry, 0, len(hooks))
	for _, name := range slices.Sorted(maps.Keys(hooks)) {
		entries = append(entries, configEntry{"hook." + name + ".enabled", "false"})
	}
	return entries, nil
}

func (g *Git) refused(n configName) bool {
	for _, p := range refusedConfig {
		if p.section != n.section || (p.variable != "" && p.variable != n.variable) {
			continue
		}
		switch p.subsection {
		case noSubsection:
			if !n.hasSubsection {
				return true
			}
		case anySubsection:
			if n.hasSubsection {
				return true
			}
		case optionalSubsection:
			return true
		case registeredURLSubsection:
			if g.remote != nil && n.hasSubsection && n.subsection == g.remote.raw {
				return true
			}
		}
	}
	return false
}

// legacyRemoteFiles returns the legacy remote files git would read for the registered URL
// in dir, named relative to the common git directory with userinfo removed. A dir outside
// a repository has none.
func (g *Git) legacyRemoteFiles(ctx context.Context, dir string) ([]string, error) {
	out, err := g.start(ctx, dir, []string{"rev-parse", "--git-common-dir"}, g.environment(nil, nil, ""), nil)
	if err != nil {
		if errors.As(err, new(*GitError)) {
			return nil, nil
		}
		return nil, err
	}
	common := strings.TrimSuffix(string(out), "\n")
	if !filepath.IsAbs(common) {
		common = filepath.Join(dir, common)
	}
	var files []string
	for _, sub := range []string{"remotes", "branches"} {
		if _, err := os.Lstat(filepath.Join(common, sub, g.remote.raw)); err == nil {
			files = append(files, sub+"/"+stripUserinfo(g.remote.raw))
		}
	}
	return files, nil
}

// parseConfigNames parses the output of git config --list --name-only --show-scope -z:
// a scope and a key per entry, each terminated by NUL. Section and variable are
// compared in lower case; the subsection keeps its case.
func parseConfigNames(out []byte) ([]configName, error) {
	fields := bytes.Split(out, []byte{0})
	if len(fields) == 0 || len(fields[len(fields)-1]) != 0 || len(fields)%2 != 1 {
		return nil, errors.New("stepkit: git config: unexpected output")
	}
	names := make([]configName, 0, len(fields)/2)
	for i := 0; i+1 < len(fields); i += 2 {
		key := string(fields[i+1])
		first := strings.IndexByte(key, '.')
		last := strings.LastIndexByte(key, '.')
		if first < 0 {
			continue
		}
		n := configName{
			scope:    string(fields[i]),
			section:  strings.ToLower(key[:first]),
			variable: strings.ToLower(key[last+1:]),
		}
		if last > first {
			n.subsection = key[first+1 : last]
			n.hasSubsection = true
		}
		names = append(names, n)
	}
	return names, nil
}

func (n configName) display() string {
	if !n.hasSubsection {
		return n.section + "." + n.variable
	}
	return n.section + "." + stripUserinfo(n.subsection) + "." + n.variable
}
