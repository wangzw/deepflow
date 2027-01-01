package identity

import (
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

func TestRecognizeRemote(t *testing.T) {
	accepted := map[string]string{
		"https://github.com/owner/name":              "owner/name",
		"https://github.com/owner/name.git":          "owner/name",
		"https://github.com/owner/name/":             "owner/name",
		"https://user@github.com/owner/name.git":     "owner/name",
		"https://user:secret@github.com/owner/name":  "owner/name",
		"ssh://git@github.com/owner/name.git":        "owner/name",
		"ssh://github.com/owner/name":                "owner/name",
		"ssh://git@github.com:22/owner/name.git":     "owner/name",
		"ssh://github.com:22/owner/name":             "owner/name",
		"git@github.com:owner/name.git":              "owner/name",
		"git@github.com:owner/name":                  "owner/name",
		"github.com:owner/name":                      "owner/name",
		"https://GitHub.COM/Owner/Na-me_1.x":         "Owner/Na-me_1.x",
		"git@GITHUB.com:owner/name.git":              "owner/name",
		"https://github.com/owner/name.github.io":    "owner/name.github.io",
		"https://github.com/owner/name.git.git":      "owner/name.git",
		"https://token@github.com/owner/name.git/":   "owner/name",
		"ssh://git@github.com/owner/name.git/":       "owner/name",
		"https://github.com/owner-with-dash/n_a.m.e": "owner-with-dash/n_a.m.e",
	}
	for in, want := range accepted {
		got, ok := GitHub{}.Recognize(in)
		if !ok || got.Path != want {
			t.Errorf("Recognize(%q) = %q, %v; want %q", in, got.Path, ok, want)
		}
	}
	refused := []string{
		"https://gitlab.com/owner/name",
		"https://github.com.evil.example/owner/name",
		"https://evil.example/github.com/owner/name",
		"git@gitlab.com:owner/name.git",
		"ssh://git@ssh.github.com:443/owner/name.git",
		"ssh://git@github.com:443/owner/name.git",
		"ssh://git@github.com:2222/owner/name.git",
		"ssh://git@github.com:0/owner/name.git",
		"https://github.com:22/owner/name",
		"https://github.com:443/owner/name",
		"http://github.com/owner/name",
		"git://github.com/owner/name",
		"https://github.com/owner",
		"https://github.com/owner/",
		"https://github.com/",
		"https://github.com",
		"git@github.com:owner",
		"https://github.com/owner/name/extra",
		"https://github.com/owner/name/pull/1",
		"git@github.com:owner/name/extra.git",
		"https://github.com/owner/name?x=1",
		"https://github.com/owner/name#frag",
		"https://github.com/ow ner/name",
		"https://github.com/../name",
		"/srv/git/owner/name.git",
		"./owner/name",
		"owner/name",
		"",
	}
	for _, in := range refused {
		if got, ok := (GitHub{}).Recognize(in); ok {
			t.Errorf("Recognize(%q) = %q, true; want not recognised", in, got.Path)
		}
	}
}

func TestBranchURL(t *testing.T) {
	repo := forge.Repo{Path: "owner/name"}
	for branch, want := range map[string]string{
		"main":          "https://github.com/owner/name/tree/main",
		"task/270-link": "https://github.com/owner/name/tree/task/270-link",
		"fix/50%#1 a?b": "https://github.com/owner/name/tree/fix/50%25%231%20a%3Fb",
	} {
		if got := (GitHub{}).BranchURL(repo, branch); got != want {
			t.Errorf("BranchURL(%q) = %q, want %q", branch, got, want)
		}
	}
}

func TestIdentityValues(t *testing.T) {
	var g GitHub
	if got := g.URL(); got != "https://github.com" {
		t.Errorf("URL = %q", got)
	}
	if got, want := g.CLI(), (external.ForgeCLI{Name: "gh", TokenEnv: "GH_TOKEN"}); got != want {
		t.Errorf("CLI = %+v, want %+v", got, want)
	}
	if got := g.TokenUsername(); got != "x-access-token" {
		t.Errorf("TokenUsername = %q", got)
	}
	cmd := g.TokenCommand()
	if want := []string{"gh", "auth", "token", "--hostname", "github.com"}; !reflect.DeepEqual(cmd.Args, want) {
		t.Errorf("Args = %v, want %v", cmd.Args, want)
	}
	if want := []string{"GH_TOKEN", "GITHUB_TOKEN"}; !reflect.DeepEqual(cmd.Unset, want) {
		t.Errorf("Unset = %v, want %v", cmd.Unset, want)
	}
	if want := map[string]string{"GH_PROMPT_DISABLED": "1"}; !reflect.DeepEqual(cmd.Set, want) {
		t.Errorf("Set = %v, want %v", cmd.Set, want)
	}
}

func TestGuide(t *testing.T) {
	var g GitHub
	general := g.Guide(nil)
	if !strings.Contains(general, "gh") || strings.Contains(general, "owner/name") {
		t.Errorf("general guide = %q", general)
	}
	specific := g.Guide(&forge.RepoInfo{ID: "1", Path: "owner/name", DefaultBranch: "main"})
	if !strings.Contains(specific, "gh") || !strings.Contains(specific, "owner/name") {
		t.Errorf("repository guide = %q", specific)
	}
	tokenLike := regexp.MustCompile(`(gh[pousr]_|github_pat_)[A-Za-z0-9_]|[A-Fa-f0-9]{40}`)
	for _, text := range []string{general, specific} {
		if tokenLike.MatchString(text) {
			t.Errorf("guide looks like it holds a token: %q", text)
		}
	}
}

var _ interface {
	URL() string
	CLI() external.ForgeCLI
	Guide(*forge.RepoInfo) string
	Recognize(string) (forge.Repo, bool)
	BranchURL(forge.Repo, string) string
	TokenCommand() forge.Command
	TokenUsername() string
} = GitHub{}
