package registry

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/external"
)

const (
	cloneDir     = "team/app"
	testOrigin   = "https://example.com/team/app.git"
	originConfig = "[remote \"origin\"]\n\turl = " + testOrigin + "\n"
)

// newProjectRoot opens a root on a new directory and returns it with the
// directory's path.
func newProjectRoot(t *testing.T) (*os.Root, string) {
	t.Helper()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return root, dir
}

// writeFiles writes each file, named by a slash-separated path under dir,
// with its parent directories.
func writeFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, content := range files {
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// cloneFiles returns the files of a main clone at cloneDir with config as its
// .git/config.
func cloneFiles(config string) map[string]string {
	return map[string]string{
		cloneDir + "/.git/HEAD":   "ref: refs/heads/main\n",
		cloneDir + "/.git/config": config,
	}
}

// in returns the path of a slash-separated name under dir.
func in(dir, name string) string { return filepath.Join(dir, filepath.FromSlash(name)) }

func mkdir(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o755); err != nil {
		t.Fatal(err)
	}
}

func symlink(t *testing.T, target, link string) {
	t.Helper()
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
}

// wantRefusal fails unless err is a *external.RegistrationError with reason
// whose text contains each of texts.
func wantRefusal(t *testing.T, err error, reason external.RefusalReason, texts ...string) *external.RegistrationError {
	t.Helper()
	re, ok := errors.AsType[*external.RegistrationError](err)
	if !ok {
		t.Fatalf("error = %v, want a *external.RegistrationError", err)
	}
	if re.Reason != reason {
		t.Errorf("reason = %q, want %q (text %q)", re.Reason, reason, re.Text)
	}
	for _, s := range texts {
		if !strings.Contains(re.Text, s) {
			t.Errorf("text %q does not contain %q", re.Text, s)
		}
	}
	return re
}

// TestRepositoryLayout checks which directories are main clones, that a
// missing configuration means no origin, and that every other layout fault,
// an escape from the project root included, refuses the directory as not a
// repository root, with an I/O error other than a missing file as the cause.
func TestRepositoryLayout(t *testing.T) {
	outsideClone := map[string]string{
		"outside/.git/HEAD":   "ref: refs/heads/main\n",
		"outside/.git/config": originConfig,
	}
	sized := func(n int) string {
		s := originConfig + "#"
		return s + strings.Repeat("x", n-len(s)-1) + "\n"
	}
	cases := []struct {
		name   string
		setup  func(t *testing.T, dir string)
		rel    string
		reason external.RefusalReason
		texts  []string
		cause  bool
	}{
		{
			name:  "main clone",
			setup: func(t *testing.T, dir string) { writeFiles(t, dir, cloneFiles(originConfig)) },
		},
		{
			name:  "configuration of exactly 1 MiB",
			setup: func(t *testing.T, dir string) { writeFiles(t, dir, cloneFiles(sized(maxConfigSize))) },
		},
		{
			name:   "missing directory",
			setup:  func(t *testing.T, dir string) { writeFiles(t, dir, cloneFiles(originConfig)) },
			rel:    "team/none",
			reason: external.RefusedNotRepositoryRoot,
			texts:  []string{"team/none"},
		},
		{
			name:   "regular file instead of the directory",
			setup:  func(t *testing.T, dir string) { writeFiles(t, dir, map[string]string{cloneDir: ""}) },
			reason: external.RefusedNotRepositoryRoot,
			texts:  []string{cloneDir},
			cause:  true,
		},
		{
			name:   ".git missing",
			setup:  func(t *testing.T, dir string) { writeFiles(t, dir, map[string]string{cloneDir + "/README": ""}) },
			reason: external.RefusedNotRepositoryRoot,
			texts:  []string{".git"},
		},
		{
			name: ".git a file",
			setup: func(t *testing.T, dir string) {
				writeFiles(t, dir, map[string]string{cloneDir + "/.git": "gitdir: /srv/app/.git/worktrees/app\n"})
			},
			reason: external.RefusedNotRepositoryRoot,
			texts:  []string{cloneDir + "/.git", "not a directory"},
		},
		{
			name: ".git a link",
			setup: func(t *testing.T, dir string) {
				writeFiles(t, dir, map[string]string{
					"team/real/.git/HEAD":   "ref: refs/heads/main\n",
					"team/real/.git/config": originConfig,
				})
				mkdir(t, in(dir, cloneDir))
				symlink(t, "../real/.git", in(dir, cloneDir+"/.git"))
			},
			reason: external.RefusedNotRepositoryRoot,
			texts:  []string{cloneDir + "/.git", "symbolic link"},
		},
		{
			name: "HEAD missing",
			setup: func(t *testing.T, dir string) {
				writeFiles(t, dir, map[string]string{cloneDir + "/.git/config": originConfig})
			},
			reason: external.RefusedNotRepositoryRoot,
			texts:  []string{".git/HEAD", "missing"},
		},
		{
			name: "HEAD a directory",
			setup: func(t *testing.T, dir string) {
				writeFiles(t, dir, map[string]string{cloneDir + "/.git/config": originConfig})
				mkdir(t, in(dir, cloneDir+"/.git/HEAD"))
			},
			reason: external.RefusedNotRepositoryRoot,
			texts:  []string{".git/HEAD", "not a regular file"},
		},
		{
			name: "HEAD a link",
			setup: func(t *testing.T, dir string) {
				writeFiles(t, dir, map[string]string{
					cloneDir + "/.git/config":   originConfig,
					cloneDir + "/.git/HEAD.txt": "ref: refs/heads/main\n",
				})
				symlink(t, "HEAD.txt", in(dir, cloneDir+"/.git/HEAD"))
			},
			reason: external.RefusedNotRepositoryRoot,
			texts:  []string{".git/HEAD", "not a regular file"},
		},
		{
			name: "bare repository",
			setup: func(t *testing.T, dir string) {
				writeFiles(t, dir, map[string]string{
					cloneDir + "/HEAD":   "ref: refs/heads/main\n",
					cloneDir + "/config": "[core]\n\tbare = true\n" + originConfig,
				})
				mkdir(t, in(dir, cloneDir+"/objects"))
			},
			reason: external.RefusedNotRepositoryRoot,
			texts:  []string{".git"},
		},
		{
			name: "configuration missing",
			setup: func(t *testing.T, dir string) {
				writeFiles(t, dir, map[string]string{cloneDir + "/.git/HEAD": "ref: refs/heads/main\n"})
			},
			reason: external.RefusedNoOrigin,
			texts:  []string{".git/config", "missing"},
		},
		{
			name: "configuration missing and shallow a directory",
			setup: func(t *testing.T, dir string) {
				writeFiles(t, dir, map[string]string{cloneDir + "/.git/HEAD": "ref: refs/heads/main\n"})
				mkdir(t, in(dir, cloneDir+"/.git/shallow"))
			},
			reason: external.RefusedNotRepositoryRoot,
			texts:  []string{".git/shallow"},
		},
		{
			name: "configuration a directory",
			setup: func(t *testing.T, dir string) {
				writeFiles(t, dir, map[string]string{cloneDir + "/.git/HEAD": "ref: refs/heads/main\n"})
				mkdir(t, in(dir, cloneDir+"/.git/config"))
			},
			reason: external.RefusedNotRepositoryRoot,
			texts:  []string{".git/config", "not a regular file"},
		},
		{
			name: "configuration a link",
			setup: func(t *testing.T, dir string) {
				writeFiles(t, dir, map[string]string{
					cloneDir + "/.git/HEAD":       "ref: refs/heads/main\n",
					cloneDir + "/.git/config.txt": originConfig,
				})
				symlink(t, "config.txt", in(dir, cloneDir+"/.git/config"))
			},
			reason: external.RefusedNotRepositoryRoot,
			texts:  []string{".git/config", "not a regular file"},
		},
		{
			name:   "configuration over 1 MiB",
			setup:  func(t *testing.T, dir string) { writeFiles(t, dir, cloneFiles(sized(maxConfigSize+1))) },
			reason: external.RefusedNotRepositoryRoot,
			texts:  []string{".git/config", "exceeds 1 MiB"},
		},
		{
			name: "configuration syntax error",
			setup: func(t *testing.T, dir string) {
				writeFiles(t, dir, cloneFiles("[remote \"origin\"]\n\turl = \"https://user:s3cret@example.com/team/app.git\n"))
			},
			reason: external.RefusedNotRepositoryRoot,
			texts:  []string{".git/config line 2:"},
		},
		{
			name: "unreadable .git",
			setup: func(t *testing.T, dir string) {
				if os.Geteuid() == 0 {
					t.Skip("permissions do not apply to root")
				}
				writeFiles(t, dir, cloneFiles(originConfig))
				gitDir := in(dir, cloneDir+"/.git")
				if err := os.Chmod(gitDir, 0o600); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(gitDir, 0o755) })
			},
			reason: external.RefusedNotRepositoryRoot,
			texts:  []string{".git/HEAD", "cannot be read"},
			cause:  true,
		},
		{
			name:   "relative path escaping the project root",
			setup:  func(t *testing.T, dir string) { writeFiles(t, filepath.Dir(dir), outsideClone) },
			rel:    "../outside",
			reason: external.RefusedNotRepositoryRoot,
			cause:  true,
		},
		{
			name: "link escaping the project root",
			setup: func(t *testing.T, dir string) {
				writeFiles(t, filepath.Dir(dir), outsideClone)
				mkdir(t, in(dir, "team"))
				symlink(t, "../../outside", in(dir, cloneDir))
			},
			reason: external.RefusedNotRepositoryRoot,
			cause:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			dir := filepath.Join(base, "projects")
			mkdir(t, dir)
			tc.setup(t, dir)
			root, err := os.OpenRoot(dir)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = root.Close() })
			rel := tc.rel
			if rel == "" {
				rel = cloneDir
			}
			got, err := readMainClone(root, rel)
			if tc.reason == "" {
				if err != nil {
					t.Fatalf("readMainClone: %v", err)
				}
				if want := (mainClone{origin: testOrigin}); got != want {
					t.Errorf("readMainClone = %+v, want %+v", got, want)
				}
				return
			}
			re := wantRefusal(t, err, tc.reason, tc.texts...)
			if strings.Contains(err.Error(), "s3cret") {
				t.Errorf("error %q quotes the configuration", err)
			}
			if (re.Cause != nil) != tc.cause {
				t.Errorf("cause = %v, want one: %v", re.Cause, tc.cause)
			}
		})
	}
}

// TestShallow checks that a clone is shallow exactly when .git/shallow is a
// non-empty regular file, and that anything else in its place is not a
// repository root.
func TestShallow(t *testing.T) {
	cases := []struct {
		name    string
		setup   func(t *testing.T, gitDir string)
		shallow bool
		refused bool
	}{
		{name: "absent", setup: func(*testing.T, string) {}},
		{
			name:  "empty",
			setup: func(t *testing.T, gitDir string) { writeFiles(t, gitDir, map[string]string{"shallow": ""}) },
		},
		{
			name: "non-empty",
			setup: func(t *testing.T, gitDir string) {
				writeFiles(t, gitDir, map[string]string{"shallow": "0123456789abcdef0123456789abcdef01234567\n"})
			},
			shallow: true,
		},
		{
			name:    "directory",
			setup:   func(t *testing.T, gitDir string) { mkdir(t, filepath.Join(gitDir, "shallow")) },
			refused: true,
		},
		{
			name: "link",
			setup: func(t *testing.T, gitDir string) {
				writeFiles(t, gitDir, map[string]string{"shallow.txt": "0123456789abcdef0123456789abcdef01234567\n"})
				symlink(t, "shallow.txt", filepath.Join(gitDir, "shallow"))
			},
			refused: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root, dir := newProjectRoot(t)
			writeFiles(t, dir, cloneFiles(originConfig))
			tc.setup(t, in(dir, cloneDir+"/.git"))
			got, err := readMainClone(root, cloneDir)
			if tc.refused {
				wantRefusal(t, err, external.RefusedNotRepositoryRoot, ".git/shallow", "not a regular file")
				return
			}
			if err != nil {
				t.Fatalf("readMainClone: %v", err)
			}
			if got.shallow != tc.shallow {
				t.Errorf("shallow = %v, want %v", got.shallow, tc.shallow)
			}
		})
	}
}
