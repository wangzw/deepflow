//go:build integration

package tools_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/cliwrap"
	"github.com/wangzw/deepflow/internal/exec/internal/tools"
)

// TestBundledToolsInSandbox runs the bundled programs of DEEPFLOW_BUNDLE_DIR in real sandboxes on
// the host's Docker daemon, with the preparation Tools declares.
func TestBundledToolsInSandbox(t *testing.T) {
	bundle := os.Getenv("DEEPFLOW_BUNDLE_DIR")
	if bundle == "" {
		t.Skip("DEEPFLOW_BUNDLE_DIR is not set; the scheduled jobs scheduled-bundle-build and scheduled-bundle-test build the bundle and run this test")
	}
	start := time.Now()
	t.Cleanup(func() { t.Logf("wall time: %s", time.Since(start).Round(time.Second)) })
	h := newHarness(t, bundle)
	tl := must(tools.New([]string{"gh"}))(t)

	t.Run("link-name-taken", func(t *testing.T) {
		t.Parallel()
		_, createErr := h.create(t, tl, h.images["usrlocalgit"])
		if !errors.Is(createErr, sandbox.ErrImageUnusable) || !strings.Contains(createErr.Error(), sandbox.LinkDir+"/git") {
			t.Fatalf("creating a sandbox from an image with a regular file at %s/git returned %v, want sandbox.ErrImageUnusable naming that path", sandbox.LinkDir, createErr)
		}
	})
	for _, c := range []struct {
		image  string
		shells []string
	}{
		{"debian", []string{"bash", "sh"}},
		{"alpine", []string{"sh"}},
		{"empty", nil},
	} {
		t.Run(c.image, func(t *testing.T) {
			t.Parallel()
			id, createErr := h.create(t, tl, h.images[c.image])
			if createErr != nil {
				t.Fatalf("creating a sandbox from %s: %v", h.images[c.image], createErr)
			}
			if len(c.shells) > 0 {
				t.Run("login-shells", func(t *testing.T) { checkLoginShells(t, h, tl, id, c.shells) })
			}
			t.Run("home", func(t *testing.T) { checkHome(t, h, tl, id) })
			t.Run("ssh", func(t *testing.T) { checkSSH(t, h, tl, id) })
			t.Run("https", func(t *testing.T) { checkHTTPS(t, h, tl, id) })
			if slices.Contains(c.shells, "bash") {
				t.Run("wrapper", func(t *testing.T) { checkWrapper(t, h, tl, id) })
			}
			t.Run("after-resume", func(t *testing.T) { checkAfterResume(t, h, tl, id) })
		})
	}
}

// commandEnv is the environment of a command: PATH with exec.ProgramBinDir first, tl.Env(), then
// extra.
func commandEnv(tl *tools.Tools, extra map[string]string) map[string]string {
	env := tl.Env()
	env["PATH"] = exec.ProgramBinDir + ":/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
	maps.Copy(env, extra)
	return env
}

// checkPasswd checks that ssh finds the passwd entry of the run identity.
func checkPasswd(t *testing.T, h *harness, tl *tools.Tools, id string) {
	r := h.run(t, id, commandEnv(tl, nil), "ssh", "-G", "example.invalid")
	if r.exit != 0 || !slices.Contains(strings.Split(r.stdout, "\n"), "user deepflow") {
		t.Errorf("ssh -G ended with exit %d and standard error %q, and its output holds no line \"user deepflow\"", r.exit, r.stderr)
	}
}

func gitConfig(key, value string) map[string]string {
	return map[string]string{"GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": key, "GIT_CONFIG_VALUE_0": value}
}

func checkLoginShells(t *testing.T, h *harness, tl *tools.Tools, id string, shells []string) {
	want := sandbox.LinkDir + "/git\n" + sandbox.LinkDir + "/ssh\n" + sandbox.LinkDir + "/gh\ngit version "
	for _, shell := range shells {
		r := h.run(t, id, commandEnv(tl, nil), shell, "-lc", "command -v git && command -v ssh && command -v gh && git --version")
		if r.exit != 0 || !strings.HasPrefix(r.stdout, want) {
			t.Errorf("%s -lc printed %q (exit %d, standard error %q), want the links in %s and git's version", shell, r.stdout, r.exit, r.stderr, sandbox.LinkDir)
		}
	}
}

func checkHome(t *testing.T, h *harness, tl *tools.Tools, id string) {
	r := h.run(t, id, commandEnv(tl, nil), exec.ProgramDir+"/libexec/sh", "-c", `printf %s "$HOME"`)
	if r.exit != 0 || r.stdout != sandbox.ScratchDir {
		t.Errorf("HOME of a command without HOME is %q (exit %d, standard error %q), want %s", r.stdout, r.exit, r.stderr, sandbox.ScratchDir)
	}
}

func checkSSH(t *testing.T, h *harness, tl *tools.Tools, id string) {
	checkPasswd(t, h, tl, id)
	h.write(t, id, sandbox.ScratchDir+"/.ssh/known_hosts", h.knownHosts, 0o600)
	r := h.run(t, id, commandEnv(tl, nil), "git", "ls-remote", h.sshURL)
	if r.exit == 0 || !strings.Contains(r.stderr, "Permission denied (publickey)") {
		t.Errorf("git ls-remote over SSH ended with exit %d and standard error %q, want the server's publickey refusal", r.exit, r.stderr)
	}
}

func checkHTTPS(t *testing.T, h *harness, tl *tools.Tools, id string) {
	public, private := h.httpsURL+"/public.git", h.httpsURL+"/private.git"
	ref := e2eCommit + "\trefs/heads/main\n"
	r := h.run(t, id, commandEnv(tl, nil), "git", "ls-remote", public)
	if r.exit != 0 || !strings.Contains(r.stdout, ref) {
		t.Errorf("git ls-remote with the CA variables printed %q (exit %d, standard error %q), want refs/heads/main", r.stdout, r.exit, r.stderr)
	}
	noCA := commandEnv(tl, nil)
	delete(noCA, "GIT_SSL_CAINFO")
	r = h.run(t, id, noCA, "git", "ls-remote", public)
	if r.exit == 0 || !strings.Contains(r.stderr, "certificate") {
		t.Errorf("git ls-remote without GIT_SSL_CAINFO ended with exit %d and standard error %q, want a certificate failure", r.exit, r.stderr)
	}
	helper := sandbox.ScratchDir + "/deepflow/git-credential"
	h.write(t, id, helper, "#!"+exec.ProgramDir+"/libexec/sh\ncase \"$1\" in get) echo username="+gitUser+"; echo password="+h.gitPassword+";; esac\n", 0o700)
	r = h.run(t, id, commandEnv(tl, gitConfig("credential.helper", helper)), "git", "ls-remote", private)
	if r.exit != 0 || !strings.Contains(r.stdout, ref) {
		t.Errorf("git ls-remote with the credential helper printed %q (exit %d, standard error %q), want refs/heads/main", r.stdout, r.exit, r.stderr)
	}
	r = h.run(t, id, commandEnv(tl, gitConfig("alias.e2e", "!echo alias ran")), "git", "e2e")
	if r.exit != 0 || r.stdout != "alias ran\n" {
		t.Errorf("the ! alias printed %q (exit %d, standard error %q), want \"alias ran\"", r.stdout, r.exit, r.stderr)
	}
}

func checkWrapper(t *testing.T, h *harness, tl *tools.Tools, id string) {
	token := randomHex(t, 32)
	sum := sha256.Sum256([]byte(token))
	helpers := sandbox.ScratchDir + "/deepflow/"
	h.write(t, id, helpers+"token-helper", "#!/bin/sh\necho "+token+"\n", 0o700)
	h.write(t, id, helpers+"no-token-helper", "#!/bin/sh\nexit 0\n", 0o700)
	configure := func(helper string) {
		raw := must(json.Marshal(cliwrap.Config{Tools: map[string][]cliwrap.Token{"gh": {{Variable: "GH_TOKEN", Helper: helpers + helper}}}}))(t)
		h.write(t, id, cliwrap.ConfigPath, string(raw), 0o600)
	}
	redact := strings.NewReplacer(token, "<token>").Replace

	configure("token-helper")
	r := h.run(t, id, commandEnv(tl, nil), "bash", "-lc", "gh api user")
	if want := "args=api user\n" + hex.EncodeToString(sum[:]) + "  -\n"; r.exit != 0 || r.stdout != want {
		t.Errorf("gh through the wrapper printed %q (exit %d, standard error %q), want %q", redact(r.stdout), r.exit, redact(r.stderr), want)
	}
	configure("no-token-helper")
	r = h.run(t, id, commandEnv(tl, nil), "bash", "-lc", "gh api user")
	if r.exit != 1 || r.stdout != "" || !strings.Contains(r.stderr, "gh: no token available") {
		t.Errorf("gh without a token printed %q (exit %d, standard error %q), want exit 1, nothing from the inspector and \"gh: no token available\"", redact(r.stdout), r.exit, redact(r.stderr))
	}
}

func checkAfterResume(t *testing.T, h *harness, tl *tools.Tools, id string) {
	ctx, cancel := context.WithTimeout(h.ctx, 5*time.Minute)
	defer cancel()
	if err := h.sandboxes.Suspend(ctx, id, sandbox.SuspendOptions{}); err != nil {
		t.Fatalf("suspending the sandbox: %v", err)
	}
	if err := h.sandboxes.Resume(ctx, id); err != nil {
		t.Fatalf("resuming the sandbox: %v", err)
	}
	checkPasswd(t, h, tl, id)
	r := h.run(t, id, commandEnv(tl, nil), sandbox.LinkDir+"/git", "--version")
	if r.exit != 0 || !strings.HasPrefix(r.stdout, "git version ") {
		t.Errorf("%s/git --version after resuming printed %q (exit %d, standard error %q)", sandbox.LinkDir, r.stdout, r.exit, r.stderr)
	}
}
