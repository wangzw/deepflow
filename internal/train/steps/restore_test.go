package steps

import (
	"path/filepath"
	"testing"

	"github.com/vislake/speed/pkg/config"
)

func (f *fixture) restoreRequest() RestoreRequest {
	return RestoreRequest{Location: f.loc, Build: "b1"}
}

func assertRestored(t *testing.T, run stepRun, restored bool) {
	t.Helper()
	d := run.document(t, Restore)
	if d.Outcome != OutcomeOK || d.Restore == nil || d.Restore.Restored != restored {
		t.Fatalf("document %+v with result %+v, want ok with restored %v (stderr %q)", d, d.Restore, restored, run.stderr)
	}
}

// TestRestore checks that train-restore puts back a location a check left at any phase,
// whatever build its marker names, does nothing without a marker, and keeps the marker
// when it cannot finish.
func TestRestore(t *testing.T) {
	t.Parallel()

	for _, phase := range checkPhases {
		t.Run("L3 "+phase, func(t *testing.T) {
			t.Parallel()
			f, m1 := checkFixture(t)
			before := f.project()
			f.interruptAt(t, phase, m1)
			q := f.restoreRequest()
			q.Build = "b9"
			run := runStep(t, f.env, restoreAction, q.Args()...)
			assertRestored(t, run, true)
			if d := run.document(t, Restore); d.Build != "b9" {
				t.Errorf("build %q, want the request's b9", d.Build)
			}
			assertProject(t, before, f.project())
		})
	}

	t.Run("L2d", func(t *testing.T) {
		t.Parallel()
		f, _ := checkFixture(t)
		q := f.restoreRequest()
		q.Location = filepath.Join(f.root, "missing")
		assertError(t, runStep(t, f.env, restoreAction, q.Args()...).document(t, Restore), ReasonLocationMissing)
	})

	untouched := map[string]func(f *fixture){
		"L2g": func(f *fixture) {
			f.write(f.loc, "a.txt", "changed\n")
			f.write(f.loc, "u.txt", "u\n")
		},
		"L4a": func(f *fixture) { f.lockLocation("index.lock") },
	}
	for name, setup := range untouched {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f, _ := checkFixture(t)
			setup(f)
			before := f.project()
			assertRestored(t, runStep(t, f.env, restoreAction, f.restoreRequest().Args()...), false)
			assertProject(t, before, f.project())
		})
	}

	t.Run("main clone", func(t *testing.T) {
		t.Parallel()
		f, _ := checkFixture(t)
		f.write(f.git(f.main, "rev-parse", "--absolute-git-dir"), markerName, "kind=branch\nhead=refs/heads/main\n")
		before := f.project()
		q := f.restoreRequest()
		q.Location = f.main
		assertError(t, runStep(t, f.env, restoreAction, q.Args()...).document(t, Restore), ReasonLocationInvalid)
		assertProject(t, before, f.project())
	})

	t.Run("refused repository key", func(t *testing.T) {
		t.Parallel()
		f, _ := checkFixture(t)
		f.refuseKey(f.main)
		before := f.project()
		assertUnsafe(t, runStep(t, f.env, restoreAction, f.restoreRequest().Args()...), Restore)
		assertProject(t, before, f.project())
	})

	// A marker naming a branch that no longer exists cannot be restored, even though a
	// remote-tracking branch of that name would let a plain switch create the branch.
	markers := map[string]string{
		"branch gone": "kind=branch\nhead=refs/heads/gone\n",
		"malformed":   "kind=other\nhead=refs/heads/unit\n",
	}
	for name, content := range markers {
		for _, step := range []Name{Restore, BasicCheck} {
			t.Run(name+" "+string(step), func(t *testing.T) {
				t.Parallel()
				f, m1 := checkFixture(t)
				f.git(f.main, "update-ref", "refs/remotes/origin/gone", f.base)
				f.write(f.privateDir(), markerName, content)
				before := f.project()
				args := f.restoreRequest().Args()
				if step == BasicCheck {
					args = f.checkRequest(m1, "true").Args()
				}
				assertError(t, runStep(t, f.env, map[Name]func(*runner) config.ClientAction{
					Restore: restoreAction, BasicCheck: basicCheckAction,
				}[step], args...).document(t, step), ReasonRestoreFailed)
				assertProject(t, before, f.project())
				if name == "branch gone" {
					f.git(f.loc, "switch", "-q", "-f", "gone")
					if got := f.git(f.main, "rev-parse", "--verify", "refs/heads/gone"); got != f.base {
						t.Errorf("control: a plain switch made gone at %s, want %s", got, f.base)
					}
				}
			})
		}
	}
}
