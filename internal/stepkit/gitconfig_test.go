package stepkit

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"unsafe"
)

// plant sets key in the given scope of repo: local, worktree, include (a file the local
// configuration includes) or global.
func (fx *fixture) plant(repo, scope, key, value string) {
	fx.t.Helper()
	switch scope {
	case "local":
		fx.git(repo, "config", key, value)
	case "worktree":
		fx.git(repo, "config", "extensions.worktreeConfig", "true")
		fx.git(repo, "config", "--worktree", key, value)
	case "include":
		included := fx.path("included.gitconfig")
		fx.git(fx.dir, "config", "-f", included, key, value)
		fx.git(repo, "config", "include.path", included)
	case "global":
		fx.git(fx.dir, "config", "-f", fx.path("global.gitconfig"), key, value)
	default:
		fx.t.Fatalf("unknown scope %q", scope)
	}
}

// runOnTerminal runs plain git in dir with its standard streams on a new pseudo-terminal
// and ignores how it ends.
func (fx *fixture) runOnTerminal(dir string, args ...string) {
	fx.t.Helper()
	if runtime.GOOS != "linux" || (runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64") {
		fx.t.Skipf("opening a pseudo-terminal is implemented for linux/amd64 and linux/arm64, not %s/%s", runtime.GOOS, runtime.GOARCH)
	}
	const tiocsptlck, tiocgptn = 0x40045431, 0x80045430
	ptmx, err := os.OpenFile("/dev/ptmx", os.O_RDWR|syscall.O_NOCTTY, 0)
	if err != nil {
		fx.t.Fatal(err)
	}
	defer ptmx.Close()
	var unlock int32
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, ptmx.Fd(), tiocsptlck, uintptr(unsafe.Pointer(&unlock))); errno != 0 {
		fx.t.Fatal(errno)
	}
	var n uint32
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, ptmx.Fd(), tiocgptn, uintptr(unsafe.Pointer(&n))); errno != 0 {
		fx.t.Fatal(errno)
	}
	pts, err := os.OpenFile("/dev/pts/"+strconv.FormatUint(uint64(n), 10), os.O_RDWR|syscall.O_NOCTTY, 0)
	if err != nil {
		fx.t.Fatal(err)
	}
	defer pts.Close()
	go func() { _, _ = io.Copy(io.Discard, ptmx) }()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(slices.Clone(fx.env), "TERM=xterm")
	cmd.Stdin, cmd.Stdout, cmd.Stderr = pts, pts, pts
	_ = cmd.Run()
}

// TestGitNoHooks checks that hooks in .git/hooks, in a local core.hooksPath and defined in
// configuration do not run through Git, and that a repository with hooks is not refused.
func TestGitNoHooks(t *testing.T) {
	t.Parallel()
	hooks := []string{"pre-commit", "commit-msg", "post-commit", "reference-transaction", "post-checkout", "pre-push"}
	plantDir := func(fx *fixture, dir string) {
		for _, h := range hooks {
			fx.programAt(filepath.Join(dir, h), "hook", "")
		}
	}
	cases := []struct {
		name  string
		plant func(fx *fixture, repo string)
	}{
		{"hooks directory", func(fx *fixture, repo string) { plantDir(fx, filepath.Join(repo, ".git", "hooks")) }},
		{"local core.hooksPath", func(fx *fixture, repo string) {
			dir := fx.path("hooks")
			plantDir(fx, dir)
			fx.git(repo, "config", "core.hooksPath", dir)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			control := newFixture(t)
			repo := control.repo("repo")
			bare := control.bare("bare")
			c.plant(control, repo)
			control.git(repo, "commit", "-q", "--allow-empty", "-m", "c")
			control.git(repo, "worktree", "add", "-q", "-b", "wt", control.path("wt"))
			control.git(repo, "update-ref", "refs/heads/u", "HEAD")
			control.git(repo, "push", "-q", "--", fileURL(bare), "HEAD:refs/heads/pushed")
			got := control.marks("hook")
			for _, h := range hooks {
				if !got[h] {
					t.Fatalf("control: hook %s did not run with plain git; the fixture is broken", h)
				}
			}

			fx := newFixture(t)
			repo = fx.repo("repo")
			bare = fx.bare("bare")
			c.plant(fx, repo)
			g := fx.runner(fileURL(bare))
			ctx := t.Context()
			for _, args := range [][]string{
				{"commit", "-q", "--allow-empty", "-m", "c"},
				{"worktree", "add", "-q", "-b", "wt", fx.path("wt")},
				{"update-ref", "refs/heads/u", "HEAD"},
			} {
				if _, err := g.Run(ctx, repo, args...); err != nil {
					t.Fatalf("git %q: %v", args, err)
				}
			}
			if _, err := g.Push(ctx, repo, []string{"--quiet"}, "HEAD:refs/heads/pushed"); err != nil {
				t.Fatal(err)
			}
			if fx.ran("hook") {
				t.Errorf("hooks ran through Git: %v", fx.marks("hook"))
			}
		})
	}

	t.Run("config-defined hooks", func(t *testing.T) {
		t.Parallel()
		names := []string{"a=b", "c d", "e.f"}
		plant := func(fx *fixture, repo string) {
			for _, n := range names {
				fx.git(repo, "config", "hook."+n+".command", fx.program("config-hook", ""))
				fx.git(repo, "config", "hook."+n+".event", "pre-commit")
			}
		}
		control := newFixture(t)
		repo := control.repo("repo")
		plant(control, repo)
		control.git(repo, "commit", "-q", "--allow-empty", "-m", "c")
		supported := control.ran("config-hook")
		if !supported {
			t.Log("control: the installed git does not run config-defined hooks; only the effective configuration is checked")
		}

		fx := newFixture(t)
		repo = fx.repo("repo")
		plant(fx, repo)
		g := fx.runner("")
		if _, err := g.Run(t.Context(), repo, "commit", "-q", "--allow-empty", "-m", "c"); err != nil {
			t.Fatal(err)
		}
		if supported && fx.ran("config-hook") {
			t.Error("a config-defined hook ran through Git")
		}
		for _, n := range names {
			out, err := g.Run(t.Context(), repo, "config", "--get", "hook."+n+".enabled")
			if err != nil || strings.TrimSpace(string(out)) != "false" {
				t.Errorf("hook.%s.enabled = %q, %v; want false", n, out, err)
			}
		}
	})
}

// refusal is one key of the refusal table planted in a test repository.
type refusal struct {
	key, value string
	// want is the key as UnsafeConfigError names it.
	want string
	url  string
	// plain starts the key's program with plain git.
	plain func() error
	// step starts the same through a Git.
	step func(ctx context.Context, g *Git) error
	// ran reports whether the program ran or the decoy was reached.
	ran func() bool
	// wrote reports whether the command changed the repository; nil means it is not
	// checked.
	wrote func() bool
}

func refusalCases() []struct {
	name    string
	prepare func(fx *fixture, repo string) refusal
} {
	// driven commits .gitattributes naming driver x for f, commits f and then changes it.
	driven := func(fx *fixture, repo string) {
		fx.commitFile(repo, ".gitattributes", "f filter=x diff=x merge=x\n")
		fx.commitFile(repo, "f", "base\n")
		fx.write(filepath.Join(repo, "f"), "changed\n")
	}
	// diverged gives f different contents on main and on a new branch side, after driven.
	diverged := func(fx *fixture, repo string) {
		fx.git(repo, "switch", "-q", "-c", "side")
		fx.git(repo, "commit", "-q", "-am", "side")
		fx.git(repo, "switch", "-q", "main")
		fx.write(filepath.Join(repo, "f"), "main\n")
		fx.git(repo, "commit", "-q", "-am", "main")
	}
	// conflicted leaves a merge of side into main stopped on a conflict in f.
	conflicted := func(fx *fixture, repo string) {
		diverged(fx, repo)
		if _, err := fx.run(repo, "", nil, "merge", "-q", "--no-edit", "side"); err == nil {
			fx.t.Fatal("merging side did not conflict; the fixture is broken")
		}
	}
	program := func(fx *fixture) func() bool { return func() bool { return fx.ran("program") } }
	local := func(key, want string, args ...string) func(fx *fixture, repo string) refusal {
		return func(fx *fixture, repo string) refusal {
			driven(fx, repo)
			return refusal{
				key: key, value: fx.program("program", ""), want: want,
				plain: func() error { _, err := fx.run(repo, "", nil, args...); return err },
				step:  func(ctx context.Context, g *Git) error { _, err := g.Run(ctx, repo, args...); return err },
				ran:   program(fx),
			}
		}
	}
	// decoys returns a registered repository and a decoy holding refs/heads/decoy-only.
	decoys := func(fx *fixture) (registered, decoy string) {
		registered, decoy = fx.bare("registered"), fx.bare("decoy")
		seed := fx.repo("seed")
		fx.git(seed, "push", "-q", fileURL(registered), "HEAD:refs/heads/main")
		fx.git(seed, "push", "-q", fileURL(decoy), "HEAD:refs/heads/decoy-only")
		return registered, decoy
	}
	fetchDecoy := func(fx *fixture, repo, url string, r refusal) refusal {
		r.url = url
		r.plain = func() error {
			_, err := fx.run(repo, "", nil, "fetch", "-q", "--", url, "+refs/heads/*:refs/remotes/fetched/*")
			return err
		}
		r.step = func(ctx context.Context, g *Git) error {
			_, err := g.Fetch(ctx, repo, nil, "+refs/heads/*:refs/remotes/fetched/*")
			return err
		}
		r.ran = func() bool { return fx.hasRef(repo, "refs/remotes/fetched/decoy-only") }
		return r
	}
	return []struct {
		name    string
		prepare func(fx *fixture, repo string) refusal
	}{
		{"filter.x.clean", local("filter.x.clean", "filter.x.clean", "add", "f")},
		{"filter.x.process", local("filter.x.process", "filter.x.process", "add", "f")},
		{"filter.x.smudge", func(fx *fixture, repo string) refusal {
			r := local("filter.x.smudge", "filter.x.smudge", "checkout", "--", "f")(fx, repo)
			if err := os.Remove(filepath.Join(repo, "f")); err != nil {
				fx.t.Fatal(err)
			}
			return r
		}},
		{"merge.x.driver", func(fx *fixture, repo string) refusal {
			r := local("merge.x.driver", "merge.x.driver", "merge", "-q", "--no-edit", "side")(fx, repo)
			diverged(fx, repo)
			return r
		}},
		{"diff.x.command", local("diff.x.command", "diff.x.command", "diff")},
		{"diff.x.textconv", local("diff.x.textconv", "diff.x.textconv", "diff")},
		{"diff.external", local("diff.external", "diff.external", "diff")},
		{"trailer.x.cmd", local("trailer.x.cmd", "trailer.x.cmd", "interpret-trailers", "--trailer", "x=v")},
		{"trailer.x.command", local("trailer.x.command", "trailer.x.command", "interpret-trailers", "--trailer", "x=v")},
		{"difftool.x.cmd", local("difftool.x.cmd", "difftool.x.cmd", "difftool", "-y", "--tool=x")},
		{"difftool.<tool>.path", local("difftool.vimdiff.path", "difftool.vimdiff.path", "difftool", "-y", "--tool=vimdiff")},
		{"mergetool.x.cmd", func(fx *fixture, repo string) refusal {
			r := local("mergetool.x.cmd", "mergetool.x.cmd", "mergetool", "-y", "--tool=x")(fx, repo)
			conflicted(fx, repo)
			return r
		}},
		{"mergetool.<tool>.path", func(fx *fixture, repo string) refusal {
			r := local("mergetool.vimdiff.path", "mergetool.vimdiff.path", "mergetool", "-y", "--tool=vimdiff")(fx, repo)
			conflicted(fx, repo)
			return r
		}},
		{"includeIf.<condition>.path", func(fx *fixture, repo string) refusal {
			included := fx.path("conditional.gitconfig")
			fx.git(fx.dir, "config", "-f", included, "filter.x.smudge", fx.program("program", ""))
			fx.commitFile(repo, "f", "content\n")
			fx.write(filepath.Join(repo, ".git", "info", "attributes"), "* filter=x\n")
			wt := fx.path("wt")
			args := []string{"worktree", "add", "-q", "--detach", wt}
			return refusal{
				key: "includeIf.gitdir:**/.git/worktrees/**.path", value: included,
				want:  "includeif.gitdir:**/.git/worktrees/**.path",
				plain: func() error { _, err := fx.run(repo, "", nil, args...); return err },
				step:  func(ctx context.Context, g *Git) error { _, err := g.Run(ctx, repo, args...); return err },
				ran:   program(fx),
				wrote: func() bool {
					_, wtErr := os.Stat(wt)
					_, adminErr := os.Stat(filepath.Join(repo, ".git", "worktrees"))
					return wtErr == nil || adminErr == nil
				},
			}
		}},
		{"url.<base>.insteadOf", func(fx *fixture, repo string) refusal {
			registered, decoy := decoys(fx)
			return fetchDecoy(fx, repo, fileURL(registered), refusal{
				key: "url." + fileURL(decoy) + ".insteadOf", value: fileURL(registered),
				want: "url." + fileURL(decoy) + ".insteadof",
			})
		}},
		{"url.<base>.pushInsteadOf", func(fx *fixture, repo string) refusal {
			registered, decoy := decoys(fx)
			url := fileURL(registered)
			return refusal{
				key: "url." + fileURL(decoy) + ".pushInsteadOf", value: url,
				want: "url." + fileURL(decoy) + ".pushinsteadof", url: url,
				plain: func() error {
					_, err := fx.run(repo, "", nil, "push", "-q", "--", url, "HEAD:refs/heads/pushed")
					return err
				},
				step: func(ctx context.Context, g *Git) error {
					_, err := g.Push(ctx, repo, nil, "HEAD:refs/heads/pushed")
					return err
				},
				ran: func() bool { return fx.hasRef(decoy, "refs/heads/pushed") },
			}
		}},
		{"remote.<registered URL>.url", func(fx *fixture, repo string) refusal {
			registered, decoy := decoys(fx)
			return fetchDecoy(fx, repo, fileURL(registered), refusal{
				key: "remote." + fileURL(registered) + ".url", value: fileURL(decoy),
				want: "remote." + fileURL(registered) + ".url",
			})
		}},
	}
}

// TestGitRejectsExternalProgramConfig checks that every key of the refusal table set in
// repository scope makes Git refuse without running the program, that keys are named
// without URL userinfo, and that the same keys in global or command scope are accepted.
// The HTTPS settings run no program; for them it checks the refusal in repository scope
// and that git sees them unrefused in global, system and command scope.
func TestGitRejectsExternalProgramConfig(t *testing.T) {
	t.Parallel()
	for _, c := range refusalCases() {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			t.Run("control", func(t *testing.T) {
				t.Parallel()
				fx := newFixture(t)
				repo := fx.repo("repo")
				r := c.prepare(fx, repo)
				fx.plant(repo, "local", r.key, r.value)
				_ = r.plain()
				if !r.ran() {
					t.Fatal("plain git did not run the program; the fixture is broken")
				}
				if r.wrote != nil && !r.wrote() {
					t.Fatal("plain git did not change the repository; the fixture is broken")
				}
			})
			for _, scope := range []string{"local", "worktree", "include"} {
				t.Run(scope, func(t *testing.T) {
					t.Parallel()
					fx := newFixture(t)
					repo := fx.repo("repo")
					r := c.prepare(fx, repo)
					fx.plant(repo, scope, r.key, r.value)
					err := r.step(t.Context(), fx.runner(r.url))
					var unsafeErr *UnsafeConfigError
					if !errors.Is(err, ErrUnsafeConfig) || !errors.As(err, &unsafeErr) || !slices.Contains(unsafeErr.Keys, r.want) {
						t.Fatalf("got %v, want an UnsafeConfigError naming %s", err, r.want)
					}
					if r.ran() {
						t.Error("the program ran")
					}
					if r.wrote != nil && r.wrote() {
						t.Error("the refused command changed the repository")
					}
				})
			}
			t.Run("global and command scope", func(t *testing.T) {
				t.Parallel()
				fx := newFixture(t)
				repo := fx.repo("repo")
				r := c.prepare(fx, repo)
				fx.plant(repo, "global", r.key, r.value)
				if _, err := fx.runner(r.url).Run(t.Context(), repo, "rev-parse", "HEAD"); err != nil {
					t.Errorf("global scope: %v", err)
				}
				fx = newFixture(t)
				repo = fx.repo("repo")
				r = c.prepare(fx, repo)
				g := fx.runner(r.url, "GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0="+r.key, "GIT_CONFIG_VALUE_0="+r.value)
				if _, err := g.Run(t.Context(), repo, "rev-parse", "HEAD"); err != nil {
					t.Errorf("command scope: %v", err)
				}
			})
		})
	}

	t.Run("userinfo removed from keys", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		repo := fx.repo("repo")
		registered := fx.bare("registered")
		fx.git(repo, "config", "url.https://user:s3cret@decoy.invalid/.insteadOf", fileURL(registered))
		_, err := fx.runner(fileURL(registered)).Fetch(t.Context(), repo, nil)
		var unsafeErr *UnsafeConfigError
		if !errors.As(err, &unsafeErr) || !slices.Equal(unsafeErr.Keys, []string{"url.https://decoy.invalid/.insteadof"}) {
			t.Fatalf("got %v, want the key without userinfo", err)
		}
		if strings.Contains(err.Error(), "s3cret") {
			t.Errorf("error %q contains the userinfo", err)
		}
	})

	// A branches file makes git take the address from it and then fail, because the
	// refspec git builds from the file names the address, whose ":" no ref name allows.
	const legacyURL = "git@stepkit-host:repo"
	for _, legacy := range []struct {
		dir, prefix string
		used        func(fx *fixture, control string, plainErr error) bool
	}{
		{"remotes", "URL: ", func(fx *fixture, control string, _ error) bool {
			return fx.hasRef(control, "refs/remotes/fetched/decoy-only")
		}},
		{"branches", "", func(_ *fixture, _ string, plainErr error) bool {
			return plainErr != nil && strings.Contains(plainErr.Error(), "invalid refspec 'refs/heads/main:refs/heads/"+legacyURL+"'")
		}},
	} {
		t.Run("legacy "+legacy.dir+" file", func(t *testing.T) {
			t.Parallel()
			const url = legacyURL
			fx := newFixture(t)
			decoy := fx.bare("decoy")
			seed := fx.repo("seed")
			fx.git(seed, "push", "-q", fileURL(decoy), "HEAD:refs/heads/decoy-only")
			control, repo := fx.repo("control"), fx.repo("repo")
			for _, r := range []string{control, repo} {
				fx.write(filepath.Join(r, ".git", legacy.dir, url), legacy.prefix+fileURL(decoy)+"\n")
			}
			_, plainErr := fx.run(control, "", nil, "fetch", "-q", "--", url, "+refs/heads/*:refs/remotes/fetched/*")
			if !legacy.used(fx, control, plainErr) {
				t.Fatalf("control: plain git did not use the legacy %s file (%v); the fixture is broken", legacy.dir, plainErr)
			}
			_, err := fx.runner(url).Fetch(t.Context(), repo, nil, "+refs/heads/*:refs/remotes/fetched/*")
			want := legacy.dir + "/stepkit-host:repo"
			var unsafeErr *UnsafeConfigError
			if !errors.As(err, &unsafeErr) || !slices.Equal(unsafeErr.Keys, []string{want}) {
				t.Fatalf("got %v, want an UnsafeConfigError naming %s", err, want)
			}
			if fx.hasRef(repo, "refs/remotes/fetched/decoy-only") {
				t.Error("the decoy was fetched")
			}
		})
	}

	t.Run("https settings", func(t *testing.T) {
		t.Parallel()
		for _, s := range httpsSettings() {
			t.Run(s.key, func(t *testing.T) {
				t.Parallel()
				for _, scope := range []string{"local", "worktree", "include"} {
					t.Run(scope, func(t *testing.T) {
						t.Parallel()
						fx := newFixture(t)
						repo := fx.repo("repo")
						fx.plant(repo, scope, s.key, s.value)
						_, err := fx.runner("").Run(t.Context(), repo, "rev-parse", "HEAD")
						var unsafeErr *UnsafeConfigError
						if !errors.Is(err, ErrUnsafeConfig) || !errors.As(err, &unsafeErr) || !slices.Equal(unsafeErr.Keys, []string{s.want}) {
							t.Fatalf("got %v, want an UnsafeConfigError naming %s", err, s.want)
						}
						if strings.Contains(err.Error(), "s3cret") {
							t.Errorf("error %q contains the userinfo", err)
						}
					})
				}
				for _, scope := range []string{"global", "system", "command"} {
					t.Run(scope, func(t *testing.T) {
						t.Parallel()
						fx := newFixture(t)
						repo := fx.repo("repo")
						var extraEnv []string
						switch scope {
						case "global":
							fx.plant(repo, "global", s.key, s.value)
						case "system":
							system := fx.path("system.gitconfig")
							fx.git(fx.dir, "config", "-f", system, s.key, s.value)
							extraEnv = []string{"GIT_CONFIG_NOSYSTEM=0", "GIT_CONFIG_SYSTEM=" + system}
						case "command":
							extraEnv = []string{"GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=" + s.key, "GIT_CONFIG_VALUE_0=" + s.value}
						}
						out, err := fx.runner("", extraEnv...).Run(t.Context(), repo, "config", "--show-scope", "--get", s.key)
						if err != nil {
							t.Fatalf("%s scope: %v", scope, err)
						}
						if got, want := strings.TrimSpace(string(out)), scope+"\t"+s.value; got != want {
							t.Errorf("git saw %q, want %q", got, want)
						}
					})
				}
			})
		}
	})
}

// httpsSetting is a key that changes where HTTPS connections go, how certificates are
// checked or what a request carries, with a value for it and the name the refusal gives it.
type httpsSetting struct {
	key, value, want string
}

// httpsSettings returns every key of the HTTPS category in the general form and in the
// per-URL form; the per-URL base carries userinfo, which the refusal must not name.
func httpsSettings() []httpsSetting {
	const base, named = "https://user:s3cret@example.invalid/", "https://example.invalid/"
	var settings []httpsSetting
	for _, v := range []struct{ variable, value string }{
		{"sslVerify", "false"},
		{"sslCAInfo", "/nonexistent/ca.pem"},
		{"sslCAPath", "/nonexistent/certs"},
		{"proxy", "http://proxy.invalid:3128"},
		{"curloptResolve", "example.invalid:443:127.0.0.1"},
		{"extraHeader", "Authorization: Bearer decoy"},
		{"cookieFile", "/nonexistent/cookies.txt"},
		{"sslCipherList", "NULL"},
		{"sslVersion", "tlsv1.0"},
		{"followRedirects", "true"},
	} {
		lower := strings.ToLower(v.variable)
		settings = append(settings,
			httpsSetting{"http." + v.variable, v.value, "http." + lower},
			httpsSetting{"http." + base + "." + v.variable, v.value, "http." + named + "." + lower})
	}
	return settings
}

// neutralised is one key of the cancellation table planted in a test repository.
type neutralised struct {
	config [][2]string
	url    string
	env    []string
	// plain starts the program with plain git.
	plain func()
	// step starts the same through a Git; an error is allowed unless it is a refusal.
	step func(ctx context.Context, g *Git) error
	// ran reports whether the program ran; nil means the marker "program" exists.
	ran func() bool
	// check makes further assertions after step.
	check func(t *testing.T)
}

func neutralisedCases(t *testing.T) []struct {
	name    string
	prepare func(fx *fixture, repo string) neutralised
} {
	// local plants config and starts args in repo.
	local := func(fx *fixture, repo string, config [][2]string, args ...string) neutralised {
		return neutralised{
			config: config,
			plain:  func() { _, _ = fx.run(repo, "", nil, args...) },
			step:   func(ctx context.Context, g *Git) error { _, err := g.Run(ctx, repo, args...); return err },
		}
	}
	signing := func(fx *fixture, key string) [][2]string {
		return [][2]string{{key, "true"}, {"gpg.program", fx.program("program", "")}}
	}
	// verifying makes git log show whether a signature is good, which runs the program
	// named by key, plus any extra entries.
	verifying := func(fx *fixture, key string, extra ...[2]string) [][2]string {
		return append([][2]string{{"format.pretty", "%G?"}, {key, fx.program("program", "")}}, extra...)
	}
	// signed writes a commit on top of HEAD whose signature header has the given armor
	// label, which selects the signature format git checks it with.
	signed := func(fx *fixture, repo, armor string) string {
		body := "tree " + fx.git(repo, "rev-parse", "HEAD^{tree}") + "\nparent " + fx.git(repo, "rev-parse", "HEAD") +
			"\nauthor t <t@e> 1700000000 +0000\ncommitter t <t@e> 1700000000 +0000\n" +
			"gpgsig -----BEGIN " + armor + "-----\n \n iQEzBAABCAAdFiEE\n -----END " + armor + "-----\n\nsigned\n"
		return fx.gitInput(repo, body, "hash-object", "-t", "commit", "-w", "--stdin")
	}
	// remote returns a registered repository holding HEAD of repo as main.
	remote := func(fx *fixture, repo string) string {
		registered := fx.bare("registered")
		fx.git(repo, "push", "-q", fileURL(registered), "HEAD:refs/heads/main")
		fx.git(repo, "commit", "-q", "--allow-empty", "-m", "ahead")
		return fileURL(registered)
	}
	remoteStep := func(fx *fixture, dir string, n neutralised, method string, args ...string) neutralised {
		n.plain = func() { _, _ = fx.run(dir, "", n.env, append([]string{method, "-q", "--", n.url}, args...)...) }
		n.step = func(ctx context.Context, g *Git) error {
			var err error
			switch method {
			case "fetch":
				_, err = g.Fetch(ctx, dir, nil, args...)
			case "push":
				_, err = g.Push(ctx, dir, nil, args...)
			default:
				_, err = g.LsRemote(ctx, dir, nil, args...)
			}
			return err
		}
		return n
	}
	return []struct {
		name    string
		prepare func(fx *fixture, repo string) neutralised
	}{
		{"core.fsmonitor", func(fx *fixture, repo string) neutralised {
			return local(fx, repo, [][2]string{{"core.fsmonitor", fx.program("program", "")}}, "status")
		}},
		{"core.pager", func(fx *fixture, repo string) neutralised {
			program := fx.program("program", "")
			var pager string
			n := local(fx, repo, [][2]string{{"core.pager", program}}, "log")
			n.plain = func() {
				fx.runOnTerminal(repo, "log")
				if out, err := fx.run(repo, "", nil, "var", "GIT_PAGER"); err != nil || strings.TrimSpace(out) != program {
					fx.t.Fatalf("control: plain git var GIT_PAGER = %q, %v; want the configured pager", out, err)
				}
			}
			// Git gives git no terminal, so git never pages through it; git var GIT_PAGER
			// names the pager git would start on a terminal.
			n.step = func(ctx context.Context, g *Git) error {
				out, err := g.Run(ctx, repo, "var", "GIT_PAGER")
				pager = strings.TrimSpace(string(out))
				return err
			}
			n.ran = func() bool { return fx.ran("program") || pager == program }
			return n
		}},
		{"core.editor", func(fx *fixture, repo string) neutralised {
			return local(fx, repo, [][2]string{{"core.editor", fx.program("program", "")}}, "commit", "-q", "--allow-empty", "-m", "e", "-e")
		}},
		{"sequence.editor", func(fx *fixture, repo string) neutralised {
			fx.git(repo, "commit", "-q", "--allow-empty", "-m", "second")
			return local(fx, repo, [][2]string{{"sequence.editor", fx.program("program", "")}}, "rebase", "-q", "-i", "HEAD~1")
		}},
		{"core.askPass", func(fx *fixture, repo string) neutralised {
			n := neutralised{config: [][2]string{{"core.askPass", fx.program("program", "")}}, url: authServer(t)}
			n.env = []string{"GIT_SSL_NO_VERIFY=1", "GIT_TERMINAL_PROMPT=0"}
			return remoteStep(fx, repo, n, "ls-remote")
		}},
		{"commit.gpgSign", func(fx *fixture, repo string) neutralised {
			return local(fx, repo, signing(fx, "commit.gpgSign"), "commit", "-q", "--allow-empty", "-m", "s")
		}},
		{"tag.gpgSign", func(fx *fixture, repo string) neutralised {
			return local(fx, repo, signing(fx, "tag.gpgSign"), "tag", "-m", "t", "signed")
		}},
		{"tag.forceSignAnnotated", func(fx *fixture, repo string) neutralised {
			return local(fx, repo, signing(fx, "tag.forceSignAnnotated"), "tag", "-m", "t", "annotated")
		}},
		{"push.gpgSign", func(fx *fixture, repo string) neutralised {
			url := remote(fx, repo)
			fx.git(strings.TrimPrefix(url, "file://"), "config", "receive.certNonceSeed", "stepkit")
			return remoteStep(fx, repo, neutralised{config: signing(fx, "push.gpgSign"), url: url}, "push", "HEAD:refs/heads/signed")
		}},
		{"log.showSignature", func(fx *fixture, repo string) neutralised {
			return local(fx, repo, signing(fx, "log.showSignature"), "log", "-1", signed(fx, repo, "PGP SIGNATURE"))
		}},
		{"merge.verifySignatures", func(fx *fixture, repo string) neutralised {
			return local(fx, repo, signing(fx, "merge.verifySignatures"), "merge", "-q", "--ff-only", signed(fx, repo, "PGP SIGNATURE"))
		}},
		{"gpg.program through format.pretty", func(fx *fixture, repo string) neutralised {
			return local(fx, repo, verifying(fx, "gpg.program"), "log", "-1", signed(fx, repo, "PGP SIGNATURE"))
		}},
		{"gpg.program through pretty.<name>", func(fx *fixture, repo string) neutralised {
			config := [][2]string{{"format.pretty", "checked"}, {"pretty.checked", "%G?"}, {"gpg.program", fx.program("program", "")}}
			return local(fx, repo, config, "log", "-1", signed(fx, repo, "PGP SIGNATURE"))
		}},
		{"gpg.x509.program", func(fx *fixture, repo string) neutralised {
			return local(fx, repo, verifying(fx, "gpg.x509.program"), "log", "-1", signed(fx, repo, "SIGNED MESSAGE"))
		}},
		{"gpg.ssh.program", func(fx *fixture, repo string) neutralised {
			signers := fx.path("allowed_signers")
			fx.write(signers, "")
			config := verifying(fx, "gpg.ssh.program", [2]string{"gpg.ssh.allowedSignersFile", signers})
			return local(fx, repo, config, "log", "-1", signed(fx, repo, "SSH SIGNATURE"))
		}},
		{"submodule.recurse", func(fx *fixture, repo string) neutralised {
			sub := fx.repo("sub")
			fx.commitFile(sub, "f", "content\n")
			fx.git(repo, "submodule", "add", "-q", sub, "s")
			fx.git(repo, "commit", "-q", "-m", "add submodule")
			fx.git(repo, "submodule", "deinit", "-q", "-f", "s")
			fx.git(repo, "checkout", "-q", "--detach", "HEAD~1")
			modules := filepath.Join(repo, ".git", "modules", "s")
			fx.git(fx.dir, "config", "-f", filepath.Join(modules, "config"), "filter.x.smudge", fx.program("program", ""))
			fx.write(filepath.Join(modules, "info", "attributes"), "* filter=x\n")
			config := [][2]string{{"submodule.recurse", "true"}, {"submodule.s.url", sub}}
			return local(fx, repo, config, "checkout", "-q", "main")
		}},
		{"core.alternateRefsCommand", func(fx *fixture, repo string) neutralised {
			url := remote(fx, repo)
			shared := fx.path("shared")
			fx.git(fx.dir, "clone", "-q", "--shared", repo, shared)
			n := neutralised{config: [][2]string{{"core.alternateRefsCommand", fx.program("program", "")}}, url: url}
			n = remoteStep(fx, shared, n, "fetch", "main")
			config := n.config
			n.config = nil
			for _, kv := range config {
				fx.git(shared, "config", kv[0], kv[1])
			}
			return n
		}},
		{"fetch.bundleURI", func(fx *fixture, repo string) neutralised {
			url := remote(fx, repo)
			bundled := fx.repo("bundled")
			fx.commitFile(bundled, "only-in-bundle", "bundle\n")
			bundleOnly := fx.git(bundled, "rev-parse", "HEAD")
			bundle := fx.path("stepkit.bundle")
			fx.git(bundled, "bundle", "create", "-q", bundle, "main")
			n := remoteStep(fx, repo, neutralised{config: [][2]string{{"fetch.bundleURI", fileURL(bundle)}}, url: url}, "fetch", "main")
			n.ran = func() bool {
				_, err := fx.run(repo, "", nil, "cat-file", "-e", bundleOnly)
				return err == nil
			}
			return n
		}},
		{"core.sshCommand", func(fx *fixture, repo string) neutralised {
			bin := fx.path("bin")
			fx.programAt(filepath.Join(bin, "ssh"), "path-ssh", "exit 255")
			n := neutralised{
				config: [][2]string{{"core.sshCommand", fx.program("program", "exit 255")}},
				url:    "ssh://stepkit.invalid/repo.git",
				env:    []string{"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH")},
			}
			n = remoteStep(fx, repo, n, "ls-remote")
			n.check = func(t *testing.T) {
				if !fx.ran("path-ssh") {
					t.Error("Git did not use ssh from PATH")
				}
			}
			return n
		}},
	}
}

// TestGitNeutralisesExternalProgramConfig checks that every key of the cancellation table
// set in local configuration runs no program through Git and does not cause a refusal.
func TestGitNeutralisesExternalProgramConfig(t *testing.T) {
	t.Parallel()
	for _, c := range neutralisedCases(t) {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			prepare := func(fx *fixture) neutralised {
				repo := fx.repo("repo")
				n := c.prepare(fx, repo)
				for _, kv := range n.config {
					fx.git(repo, "config", kv[0], kv[1])
				}
				if n.ran == nil {
					n.ran = func() bool { return fx.ran("program") }
				}
				return n
			}
			control := prepare(newFixture(t))
			control.plain()
			if !control.ran() {
				t.Fatal("control: plain git did not run the program; the fixture is broken")
			}
			fx := newFixture(t)
			n := prepare(fx)
			err := n.step(t.Context(), fx.runner(n.url, n.env...))
			if errors.Is(err, ErrUnsafeConfig) {
				t.Fatalf("refused: %v", err)
			}
			if n.ran() {
				t.Errorf("the program ran through Git (error %v)", err)
			}
			if n.check != nil {
				n.check(t)
			}
		})
	}

	t.Run("automatic maintenance", func(t *testing.T) {
		t.Parallel()
		fx := newFixture(t)
		repo := fx.repo("repo")
		fx.git(repo, "config", "gc.auto", "1")
		fx.git(repo, "config", "maintenance.auto", "true")
		plainTrace, stepTrace := fx.path("plain.trace"), fx.path("step.trace")
		if _, err := fx.run(repo, "", []string{"GIT_TRACE=" + plainTrace}, "commit", "-q", "--allow-empty", "-m", "plain"); err != nil {
			t.Fatal(err)
		}
		if data, _ := os.ReadFile(plainTrace); !strings.Contains(string(data), "maintenance run --auto") {
			t.Fatalf("control: plain git did not start automatic maintenance; the fixture is broken (trace %q)", data)
		}
		g := fx.runner("", "GIT_TRACE="+stepTrace)
		if _, err := g.Run(t.Context(), repo, "commit", "-q", "--allow-empty", "-m", "step"); err != nil {
			t.Fatal(err)
		}
		if data, _ := os.ReadFile(stepTrace); strings.Contains(string(data), "maintenance run") {
			t.Errorf("Git started automatic maintenance (trace %q)", data)
		}
		for key, want := range map[string]string{"gc.auto": "0", "maintenance.auto": "false"} {
			out, err := g.Run(t.Context(), repo, "config", "--get", key)
			if got := strings.TrimSpace(string(out)); err != nil || got != want {
				t.Errorf("%s = %q, %v; want %q", key, got, err, want)
			}
		}
	})
}
