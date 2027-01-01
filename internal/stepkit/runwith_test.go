package stepkit

import (
	"errors"
	"strings"
	"testing"
)

func TestGitRunWith(t *testing.T) {
	t.Parallel()

	t.Run("stdin reaches git", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		repo := fx.repo("repo")
		g := fx.runner("")
		want := fx.gitInput(repo, "hello\n", "hash-object", "--stdin")
		out, err := g.RunWith(t.Context(), repo, RunOptions{Stdin: []byte("hello\n")}, "hash-object", "--stdin")
		if err != nil || strings.TrimSpace(string(out)) != want {
			t.Errorf("hash-object --stdin = %q, %v; want %s", out, err, want)
		}
		out, err = g.RunWith(t.Context(), repo, RunOptions{}, "hash-object", "--stdin")
		if err != nil || strings.TrimSpace(string(out)) != emptyBlob {
			t.Errorf("nil Stdin gave %q, %v; want the empty blob", out, err)
		}
	})

	t.Run("author variables", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		repo := fx.repo("repo")
		out, err := fx.runner("").RunWith(t.Context(), repo, RunOptions{Env: []string{
			"GIT_AUTHOR_NAME=Ada Author", "GIT_AUTHOR_EMAIL=ada@example.invalid", "GIT_AUTHOR_DATE=1700000000 +0000",
		}}, "var", "GIT_AUTHOR_IDENT")
		if err != nil || strings.TrimSpace(string(out)) != "Ada Author <ada@example.invalid> 1700000000 +0000" {
			t.Errorf("GIT_AUTHOR_IDENT = %q, %v", out, err)
		}
	})

	t.Run("config value", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		repo := fx.repo("repo")
		out, err := fx.runner("").RunWith(t.Context(), repo, RunOptions{Config: []string{"merge.directoryRenames=conflict"}},
			"config", "--get", "merge.directoryRenames")
		if err != nil || strings.TrimSpace(string(out)) != "conflict" {
			t.Errorf("merge.directoryRenames = %q, %v", out, err)
		}
	})

	t.Run("command scope order", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		repo := fx.repo("repo")
		g := fx.runner("", "GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=merge.directoryRenames", "GIT_CONFIG_VALUE_0=inherited")
		out, err := g.RunWith(t.Context(), repo, RunOptions{Config: []string{"merge.directoryRenames=caller", "i18n.commitEncoding=latin1"}},
			"config", "--list", "--show-scope")
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(string(out), "\n")
		pos := func(want string) int {
			for i, l := range lines {
				if strings.HasPrefix(l, "command") && strings.HasSuffix(l, strings.ToLower(want)) {
					return i
				}
			}
			return -1
		}
		inherited, caller, own := pos("merge.directoryRenames=inherited"), pos("merge.directoryRenames=caller"), pos("core.sshcommand=ssh")
		if inherited < 0 || caller < 0 || own < 0 || inherited >= caller || caller >= own {
			t.Errorf("positions inherited=%d caller=%d stepkit=%d in\n%s", inherited, caller, own, out)
		}
		if pos("i18n.commitEncoding=latin1") < 0 {
			t.Errorf("i18n.commitEncoding missing in\n%s", out)
		}
	})

	t.Run("refused names start no process", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		repo := fx.repo("repo")
		wrapper := fx.program("git", `exec git "$@"`)
		g, err := NewGit(GitOptions{Executable: wrapper, Env: fx.env})
		if err != nil {
			t.Fatal(err)
		}
		const secret = "s3cret-value"
		for _, o := range []RunOptions{
			{Env: []string{"GIT_DIR=" + secret}},
			{Env: []string{"GIT_AUTHOR_NAME"}},
			{Config: []string{"core.hooksPath=" + secret}},
			{Config: []string{"merge.directoryRenames"}},
		} {
			_, err := g.RunWith(t.Context(), repo, o, "status")
			if err == nil || strings.Contains(err.Error(), secret) {
				t.Errorf("RunWith(%+v) error = %v; want a refusal without the value", o, err)
			}
		}
		if fx.ran("git") {
			t.Error("a refused call started a process")
		}
		if _, err := g.RunWith(t.Context(), repo, RunOptions{}, "status"); err != nil || !fx.ran("git") {
			t.Errorf("control: plain call = %v, ran = %v", err, fx.ran("git"))
		}
	})

	t.Run("refusals of Run", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		repo := fx.repo("repo")
		g := fx.runner(fileURL(fx.bare("remote")))
		for _, args := range [][]string{{"fetch"}, {"push"}, {"-c", "core.pager=x", "status"}, {}} {
			if _, err := g.RunWith(t.Context(), repo, RunOptions{}, args...); err == nil {
				t.Errorf("RunWith(%q) succeeded", args)
			}
		}
	})

	t.Run("unsafe repository configuration", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		repo := fx.repo("repo")
		fx.git(repo, "config", "filter.x.clean", "cat")
		_, err := fx.runner("").RunWith(t.Context(), repo, RunOptions{Config: []string{"merge.directoryRenames=conflict"}}, "status")
		if !errors.Is(err, ErrUnsafeConfig) {
			t.Errorf("error = %v; want ErrUnsafeConfig", err)
		}
	})
}
