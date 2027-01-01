// Package identity says what GitHub is to the forge interface: its URL, its
// command-line tool, how a remote is recognised and how the token is taken.
package identity

import (
	"net/url"
	"strings"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const host = "github.com"

// GitHub is the identity of github.com. The zero value is ready to use.
type GitHub struct{}

// URL returns the canonical URL of GitHub.
func (GitHub) URL() string { return "https://" + host }

// CLI returns the gh command and the variable that hands it the token.
func (GitHub) CLI() external.ForgeCLI {
	return external.ForgeCLI{
		Name:     "gh",
		TokenEnv: "GH_TOKEN",
	}
}

// TokenUsername returns the user name for HTTPS access with a token.
func (GitHub) TokenUsername() string {
	return "x-access-token"
}

// TokenCommand returns the host command that prints the token of the logged-in
// gh user. Variables that would make gh print their own value are unset and
// prompts are disabled.
func (GitHub) TokenCommand() forge.Command {
	return forge.Command{
		Args:  []string{"gh", "auth", "token", "--hostname", host},
		Unset: []string{"GH_TOKEN", "GITHUB_TOKEN"},
		Set:   map[string]string{"GH_PROMPT_DISABLED": "1"},
	}
}

// Guide returns the paragraph on reading GitHub with gh. A nil info asks for
// the paragraph for sessions outside a project.
func (GitHub) Guide(info *forge.RepoInfo) string {
	const common = "Read GitHub with the gh command. Use `gh issue view <number> --comments` " +
		"for an issue with its comments, `gh pr view <number>` and `gh pr checks <number>` " +
		"for a pull request and its checks, and `gh run view <run-id> --log-failed` for the " +
		"log of failed jobs. This is for reading only."
	if info == nil {
		return common
	}
	return common + " The repository is " + info.Path + "; pass `--repo " + info.Path + "` when the working directory is not a clone of it."
}

// Recognize reports whether remote is a github.com remote in the HTTPS,
// ssh:// or scp-like form and returns its owner/name path. User information
// and a .git suffix are dropped; port 22 is accepted on the ssh:// form only.
// Other hosts, other ports and paths that are not exactly owner/name are not
// recognised.
func (GitHub) Recognize(remote string) (forge.Repo, bool) {
	var hostPart, path string
	if strings.Contains(remote, "://") {
		u, err := url.Parse(remote)
		if err != nil || (u.Scheme != "https" && u.Scheme != "ssh") ||
			(u.Port() != "" && (u.Scheme != "ssh" || u.Port() != "22")) ||
			u.RawQuery != "" || u.Fragment != "" {
			return forge.Repo{}, false
		}
		hostPart, path = u.Hostname(), u.Path
	} else {
		before, after, ok := strings.Cut(remote, ":")
		if !ok {
			return forge.Repo{}, false
		}
		if i := strings.LastIndex(before, "@"); i >= 0 {
			before = before[i+1:]
		}
		hostPart, path = before, after
	}
	if !strings.EqualFold(hostPart, host) {
		return forge.Repo{}, false
	}
	path = strings.TrimSuffix(strings.Trim(path, "/"), ".git")
	owner, name, ok := strings.Cut(path, "/")
	if !ok || !validSegment(owner) || !validSegment(name) {
		return forge.Repo{}, false
	}
	return forge.Repo{Path: owner + "/" + name}, true
}

// BranchURL returns https://github.com/<owner>/<name>/tree/<branch>, each
// segment escaped as a URL path segment.
func (g GitHub) BranchURL(repo forge.Repo, branch string) string {
	segs := append(strings.Split(repo.Path, "/"), "tree")
	segs = append(segs, strings.Split(branch, "/")...)
	for i, s := range segs {
		segs[i] = url.PathEscape(s)
	}
	return g.URL() + "/" + strings.Join(segs, "/")
}

func validSegment(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
		default:
			return false
		}
	}
	return true
}
