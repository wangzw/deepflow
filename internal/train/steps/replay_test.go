package steps

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

func replayAction(r *runner) config.ClientAction { return r.replay }

const replayDate = 1700000000

// lines returns n lines, prefix1 to prefixN.
func lines(prefix string, n int) string {
	var b strings.Builder
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&b, "%s%d\n", prefix, i)
	}
	return b.String()
}

// scene is a fixture for replays: the target side is committed in the second worktree and
// the unit's work in the location, both from t0, which adds a.txt, b.txt and c.txt of ten
// lines each.
type scene struct {
	*fixture
	t0 string
}

func newScene(t *testing.T) *scene {
	t.Helper()
	f := newFixture(t)
	t0 := f.commit(f.other, "T0", map[string]string{"a.txt": lines("a", 10), "b.txt": lines("b", 10), "c.txt": lines("c", 10)})
	f.git(f.loc, "merge", "-q", "--ff-only", t0)
	return &scene{f, t0}
}

// edit returns path's content in the checkout dir with line n replaced by text, or text
// alone when the file does not exist.
func (s *scene) edit(dir, path string, n int, text string) map[string]string {
	s.t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, path))
	if errors.Is(err, fs.ErrNotExist) {
		return map[string]string{path: text + "\n"}
	}
	if err != nil {
		s.t.Fatal(err)
	}
	return map[string]string{path: setLine(string(data), n, text)}
}

// setLine returns content with line n replaced by text.
func setLine(content string, n int, text string) string {
	ls := strings.SplitAfter(content, "\n")
	ls[n-1] = text + "\n"
	return strings.Join(ls, "")
}

// target commits an edit on the target side and returns the commit.
func (s *scene) target(subject, path string, n int, text string) string {
	s.t.Helper()
	return s.commit(s.other, subject, s.edit(s.other, path, n, text))
}

// work commits an edit in the location and returns the commit.
func (s *scene) work(subject, path string, n int, text string) string {
	s.t.Helper()
	return s.commit(s.loc, subject, s.edit(s.loc, path, n, text))
}

// workOn commits an edit in the location on top of parent, then returns the location to
// the unit branch.
func (s *scene) workOn(parent, subject, path string, n int, text string) string {
	s.t.Helper()
	s.git(s.loc, "switch", "-q", "--detach", parent)
	c := s.work(subject, path, n, text)
	s.git(s.loc, "switch", "-q", "unit")
	return c
}

// pick cherry-picks commit onto parent in the location and returns the new commit.
func (s *scene) pick(parent, commit string) string {
	s.t.Helper()
	s.git(s.loc, "switch", "-q", "--detach", parent)
	if _, err := s.run(s.loc, s.identity(), "cherry-pick", commit); err != nil {
		s.t.Fatal(err)
	}
	c := s.git(s.loc, "rev-parse", "HEAD")
	s.git(s.loc, "switch", "-q", "unit")
	return c
}

// request returns the replay of t0 up to the unit branch onto the target side's tip.
func (s *scene) request(build string) ReplayRequest {
	s.t.Helper()
	return ReplayRequest{
		Repo: s.main, Location: s.loc, Build: build,
		Base: s.git(s.other, "rev-parse", "HEAD"), Start: s.t0, End: s.git(s.loc, "rev-parse", "refs/heads/unit"),
		CommitterName: "Train", CommitterEmail: "train@example.invalid", CommitterTime: time.Unix(replayDate, 0).UTC(),
	}
}

// withFix returns q with a fixed segment and its listed fixes.
func withFix(q ReplayRequest, fixedBase, fixedTip string, fixes ...string) ReplayRequest {
	q.FixedBase, q.FixedTip, q.Fixes = fixedBase, fixedTip, fixes
	return q
}

// build runs q as an earlier build of the unit, with another build id and committer date,
// and returns its tip, failing the test unless the build succeeded.
func (s *scene) build(q ReplayRequest, build string) Document {
	s.t.Helper()
	q.Build = build
	q.CommitterTime = time.Unix(replayDate-1000, 0).UTC()
	d := runStep(s.t, s.env, replayAction, q.Args()...).document(s.t, Replay)
	if d.Outcome != OutcomeOK {
		s.t.Fatalf("earlier build %s: %+v", build, d)
	}
	return d
}

// replay runs q and checks what every run of train-replay keeps: one document; the
// location and the main clone unchanged except the build ref, which points to the tip
// after OutcomeOK and is otherwise untouched; a redo with the same outcome, tip and new
// commits.
func (s *scene) replay(q ReplayRequest) Document {
	s.t.Helper()
	ref := BuildRef(q.Build)
	loc, main := s.snapshot(s.loc, ref), s.snapshot(s.main, ref)
	oldRef, _ := s.run(s.main, nil, "rev-parse", "-q", "--verify", ref)
	run := runStep(s.t, s.env, replayAction, q.Args()...)
	d := run.document(s.t, Replay)
	assertUnchanged(s.t, "location", loc, s.snapshot(s.loc, ref))
	assertUnchanged(s.t, "main clone", main, s.snapshot(s.main, ref))
	wantRef := oldRef
	if d.Outcome == OutcomeOK {
		wantRef = d.Replay.Tip
	}
	if got, _ := s.run(s.main, nil, "rev-parse", "-q", "--verify", ref); got != wantRef {
		s.t.Errorf("build ref at %q, want %q", got, wantRef)
	}
	if strings.Contains(run.stdout, s.root) {
		s.t.Errorf("stdout %q holds a path of the fixture", run.stdout)
	}
	redo := runStep(s.t, s.env, replayAction, q.Args()...).document(s.t, Replay)
	if redo.Outcome != d.Outcome || redo.Reason != d.Reason || (d.Replay == nil) != (redo.Replay == nil) ||
		d.Replay != nil && (redo.Replay.Tip != d.Replay.Tip || !reflect.DeepEqual(redo.Replay.Replayed, d.Replay.Replayed)) {
		s.t.Errorf("redo gave %+v, first run %+v", redo, d)
	}
	return d
}

// summary describes d by the subjects of its commits, with q's base written <base>.
func (s *scene) summary(q ReplayRequest, d Document) string {
	s.t.Helper()
	if d.Outcome == OutcomeError {
		return "error " + string(d.Reason)
	}
	r := d.Replay
	subject := func(id string) string { return s.git(s.loc, "log", "-1", "--format=%s", id) }
	var attempts, replayed, dropped, droppedFixes []string
	for _, a := range r.Attempts {
		x := a.Order + "=" + a.Outcome
		switch {
		case a.Reason != "":
			x += "(" + a.Reason + ")"
		case a.Conflict != nil:
			x += "(" + subject(a.Conflict.Source) + ")"
		}
		attempts = append(attempts, x)
	}
	for _, c := range r.Replayed {
		x := c.Role + ":" + subject(c.Source)
		if c.Merge {
			x += "+merge"
		}
		if c.Empty {
			x += "+empty"
		}
		replayed = append(replayed, x)
	}
	for _, c := range r.Dropped {
		dropped = append(dropped, subject(c.Source))
	}
	for _, c := range r.DroppedFixes {
		droppedFixes = append(droppedFixes, subject(c.Source))
	}
	conflict := "-"
	if c := r.Conflict; c != nil {
		if c.Subject != subject(c.Source) {
			s.t.Errorf("conflict subject %q, want %q", c.Subject, subject(c.Source))
		}
		var paths []string
		for _, p := range c.Paths {
			paths = append(paths, p.Path+"["+p.Stages+"="+p.Kind+"]")
		}
		conflict = c.Order + "/" + subject(c.Source) + ":" + strings.Join(paths, "+")
	}
	out := fmt.Sprintf("%s order=%s attempts=%s replayed=%s dropped=%s dropped-fixes=%s files=%s conflict=%s",
		d.Outcome, orDash(r.Order), joinOrDash(attempts), joinOrDash(replayed), joinOrDash(dropped),
		joinOrDash(droppedFixes), strings.Join(r.Files, ","), conflict)
	return strings.ReplaceAll(out, q.Base, "<base>")
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func joinOrDash(list []string) string { return orDash(strings.Join(list, ",")) }

// lineAt returns line n of path in commit, or "-" when the file or line does not exist.
func (s *scene) lineAt(commit, path string, n int) string {
	s.t.Helper()
	content, err := s.run(s.loc, nil, "show", commit+":"+path)
	if ls := strings.Split(content, "\n"); err == nil && n <= len(ls) {
		return ls[n-1]
	}
	return "-"
}

// replayCell is one replay scenario: setup builds the fixture and returns the request.
type replayCell struct {
	name  string
	setup func(*scene) ReplayRequest
	want  string
	// lines maps path:line to the text expected at the tip.
	lines map[string]string
}

// runCells runs each cell in parallel and compares its summary and lines.
func runCells(t *testing.T, cells []replayCell) {
	t.Helper()
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s := newScene(t)
			q := c.setup(s)
			d := s.replay(q)
			if got := s.summary(q, d); got != c.want {
				t.Errorf("got  %s\nwant %s", got, c.want)
			}
			for at, want := range c.lines {
				path, n, _ := strings.Cut(at, ":")
				line, _ := strconv.Atoi(n)
				if got := s.lineAt(d.Replay.Tip, path, line); got != want {
					t.Errorf("%s at the tip is %q, want %q", at, got, want)
				}
			}
		})
	}
}

// std is #56's standard cell: T1 on the target, W1 to W3 on disjoint lines and files.
func std(s *scene) ReplayRequest {
	s.target("T1", "a.txt", 1, "T1")
	s.work("W1", "b.txt", 2, "W1")
	s.work("W2", "c.txt", 3, "W2")
	s.work("W3", "d.txt", 1, "new")
	return s.request("b-1")
}

// conflict2 conflicts at W2, which changes the line T1 changed.
func conflict2(s *scene) ReplayRequest {
	s.target("T1", "c.txt", 5, "T1")
	s.work("W1", "b.txt", 2, "W1")
	s.work("W2", "c.txt", 5, "W2")
	s.work("W3", "d.txt", 1, "new")
	return s.request("b-1")
}

// allOnBase has every approved commit already on the target.
func allOnBase(s *scene) ReplayRequest {
	s.target("T1", "b.txt", 2, "X")
	s.target("T2", "c.txt", 3, "Y")
	s.work("W1", "b.txt", 2, "X")
	s.work("W2", "c.txt", 3, "Y")
	return s.request("b-1")
}

// dependent is a unit V built on unit U, whose commits reached the target under other
// ids; with fix the target also fixes U's line 5 of c.txt, and V changes line vline.
func dependent(fix bool, vline int) func(*scene) ReplayRequest {
	return func(s *scene) ReplayRequest {
		u1 := s.work("U1", "b.txt", 2, "U1")
		u2 := s.work("U2", "c.txt", 5, "U2")
		s.work("V1", "c.txt", vline, "V1")
		s.work("V2", "b.txt", 9, "V2")
		s.target("T1", "a.txt", 1, "T1")
		if _, err := s.run(s.other, s.identity(), "cherry-pick", u1, u2); err != nil {
			s.t.Fatal(err)
		}
		if fix {
			s.target("F", "c.txt", 5, "U2-fixed")
		}
		q := s.request("b-1")
		q.Start = u2
		return q
	}
}

// mergeTarget merges the target into the unit's branch between W1 and W2: cleanly, with a
// conflict resolved in the merge, or with a file only the merge adds; the range starts at
// t0 or at T1.
func mergeTarget(kind string, fromT1 bool) func(*scene) ReplayRequest {
	return func(s *scene) ReplayRequest {
		var t1 string
		if kind == "resolved" {
			t1 = s.target("T1", "c.txt", 5, "T1")
			s.work("W1", "c.txt", 5, "W1")
		} else {
			t1 = s.target("T1", "a.txt", 1, "T1")
			s.work("W1", "b.txt", 2, "W1")
		}
		switch kind {
		case "evil":
			if _, err := s.run(s.loc, s.identity(), "merge", "-q", "--no-commit", "--no-ff", "other"); err != nil {
				s.t.Fatal(err)
			}
			s.commit(s.loc, "M1", map[string]string{"evil.txt": "extra\n"})
		case "resolved":
			if _, err := s.run(s.loc, s.identity(), "merge", "-q", "--no-edit", "-m", "M1", "other"); err == nil {
				s.t.Fatal("control: the merge did not conflict")
			}
			s.commit(s.loc, "M1", map[string]string{"c.txt": setLine(lines("c", 10), 5, "R")})
		default:
			if _, err := s.run(s.loc, s.identity(), "merge", "-q", "--no-edit", "-m", "M1", "other"); err != nil {
				s.t.Fatal(err)
			}
		}
		s.work("W2", "b.txt", 8, "W2")
		s.target("T2", "a.txt", 9, "T2")
		q := s.request("b-1")
		if fromT1 {
			q.Start = t1
		}
		return q
	}
}

// rawCommit returns commit's object as cat-file prints it, trailing newlines included.
func (s *scene) rawCommit(commit string) string {
	s.t.Helper()
	cmd := exec.Command("git", "cat-file", "commit", commit)
	cmd.Dir, cmd.Env = s.loc, s.env
	out, err := cmd.Output()
	if err != nil {
		s.t.Fatal(err)
	}
	return string(out)
}

// commitFile commits the staged changes of the location with the message in a file, as
// written, and extra environment entries and global options.
func (s *scene) commitFile(message string, env []string, options ...string) string {
	s.t.Helper()
	file := filepath.Join(s.root, "message-"+strconv.Itoa(s.clock))
	if err := os.WriteFile(file, []byte(message), 0o644); err != nil {
		s.t.Fatal(err)
	}
	args := append(options, "commit", "-q", "--allow-empty", "--cleanup=verbatim", "-F", file)
	if _, err := s.run(s.loc, append(s.identity(), env...), args...); err != nil {
		s.t.Fatal(err)
	}
	return s.git(s.loc, "rev-parse", "HEAD")
}

// hashCommit writes raw as a commit object and returns it.
func (s *scene) hashCommit(raw string, options ...string) string {
	s.t.Helper()
	s.clock++
	file := filepath.Join(s.root, "object-"+strconv.Itoa(s.clock))
	if err := os.WriteFile(file, []byte(raw), 0o644); err != nil {
		s.t.Fatal(err)
	}
	return s.git(s.loc, append([]string{"hash-object", "-w", "-t", "commit"}, append(options, file)...)...)
}

// commitHeader returns the value of the header key of a raw commit, or "" when it is absent.
func commitHeader(raw, key string) string {
	head, _, _ := strings.Cut(raw, "\n\n")
	for _, line := range strings.Split(head, "\n") {
		if k, v, _ := strings.Cut(line, " "); k == key {
			return v
		}
	}
	return ""
}

// TestReplayClean checks clean replays and that every new commit keeps its source's
// author, author date, message bytes and encoding, drops a signature, and has the build's
// committer.
func TestReplayClean(t *testing.T) {
	t.Parallel()
	runCells(t, []replayCell{
		{"01", std, "ok order=approved attempts=approved=ok replayed=approved:W1,approved:W2,approved:W3 dropped=- dropped-fixes=- files=b.txt,c.txt,d.txt conflict=-", nil},
		{"04", func(s *scene) ReplayRequest {
			s.git(s.other, "mv", "b.txt", "b2.txt")
			s.commit(s.other, "T1", nil)
			s.work("W1", "b.txt", 2, "W1")
			s.work("W2", "c.txt", 3, "W2")
			return s.request("b-1")
		}, "ok order=approved attempts=approved=ok replayed=approved:W1,approved:W2 dropped=- dropped-fixes=- files=b2.txt,c.txt conflict=-", map[string]string{"b2.txt:2": "W1"}},
		{"11", func(s *scene) ReplayRequest {
			s.target("T1", "b.txt", 2, "X")
			s.target("T2", "b.txt", 2, "b2")
			s.work("W1", "b.txt", 2, "X")
			s.work("W2", "c.txt", 3, "Y")
			return s.request("b-1")
		}, "ok order=approved attempts=approved=ok replayed=approved:W1,approved:W2 dropped=- dropped-fixes=- files=b.txt,c.txt conflict=-", nil},
		{"14a", dependent(false, 6), "ok order=approved attempts=approved=ok replayed=approved:V1,approved:V2 dropped=- dropped-fixes=- files=b.txt,c.txt conflict=-", nil},
	})

	t.Run("commit fields", func(t *testing.T) {
		t.Parallel()
		s := newScene(t)
		s.target("T1", "a.txt", 1, "T1")
		s.write(s.loc, "w1.txt", "w1\n")
		s.git(s.loc, "add", "w1.txt")
		s.commitFile("W1 subject  \n\n  body\n\n\n", []string{
			"GIT_AUTHOR_NAME=Ann O'Dev", "GIT_AUTHOR_EMAIL=ann@example.invalid", "GIT_AUTHOR_DATE=1600000000 +0530",
		})
		s.write(s.loc, "w2.txt", "w2\n")
		s.git(s.loc, "add", "w2.txt")
		w2 := s.commitFile("W2 caf\xe9\n", nil, "-c", "i18n.commitEncoding=ISO-8859-1")
		if commitHeader(s.rawCommit(w2), "encoding") != "ISO-8859-1" {
			t.Fatal("control: W2 has no encoding header")
		}
		w3 := s.hashCommit("tree " + s.git(s.loc, "rev-parse", w2+"^{tree}") + "\nparent " + w2 +
			"\nauthor Dev <dev@example.invalid> 1577836800 +0000\ncommitter Dev <dev@example.invalid> 1577836800 +0000" +
			"\ngpgsig -----BEGIN PGP SIGNATURE-----\n \n iQEzBAABCAAdFiEE\n -----END PGP SIGNATURE-----\n\nW3 signed\n")
		s.git(s.loc, "reset", "-q", "--hard", w3)
		q := s.request("b-1")
		s.git(s.main, "update-ref", BuildRef("b-1"), s.t0)

		d := s.replay(q)
		if d.Outcome != OutcomeOK || d.Replay.Ref == nil || *d.Replay.Ref != (RefUpdate{Name: BuildRef("b-1"), Old: s.t0, New: d.Replay.Tip}) {
			t.Fatalf("document %+v, ref %+v", d, d.Replay.Ref)
		}
		if len(d.Replay.Replayed) != 3 || !d.Replay.Replayed[2].Empty {
			t.Fatalf("replayed %+v, want three with W3 empty from the start", d.Replay.Replayed)
		}
		for _, c := range d.Replay.Replayed {
			source, replayed := s.rawCommit(c.Source), s.rawCommit(c.Commit)
			_, sourceMessage, _ := strings.Cut(source, "\n\n")
			_, message, _ := strings.Cut(replayed, "\n\n")
			switch {
			case c.Commit == c.Source:
				t.Errorf("%s was not re-committed", c.Source)
			case commitHeader(replayed, "author") != commitHeader(source, "author"):
				t.Errorf("author %q, want %q", commitHeader(replayed, "author"), commitHeader(source, "author"))
			case commitHeader(replayed, "committer") != "Train <train@example.invalid> 1700000000 +0000":
				t.Errorf("committer %q", commitHeader(replayed, "committer"))
			case message != sourceMessage:
				t.Errorf("message %q, want %q", message, sourceMessage)
			case commitHeader(replayed, "encoding") != commitHeader(source, "encoding"):
				t.Errorf("encoding %q, want %q", commitHeader(replayed, "encoding"), commitHeader(source, "encoding"))
			case commitHeader(replayed, "gpgsig") != "":
				t.Errorf("%s carries a signature", c.Commit)
			}
		}
		if got := commitHeader(s.rawCommit(d.Replay.Replayed[0].Commit), "author"); got != "Ann O'Dev <ann@example.invalid> 1600000000 +0530" {
			t.Errorf("W1's author %q", got)
		}
	})
}

// TestReplayConflictExitCode checks that a conflict gives exit 10 with the commit, its
// subject and each path's stages and kind, the commits replayed before it, no files, no
// tip and no ref.
func TestReplayConflictExitCode(t *testing.T) {
	t.Parallel()
	runCells(t, []replayCell{
		{"02", conflict2, "conflict order=- attempts=approved=conflict(W2) replayed=approved:W1 dropped=- dropped-fixes=- files= conflict=approved/W2:c.txt[123=content]", nil},
		{"03", func(s *scene) ReplayRequest {
			s.git(s.other, "rm", "-q", "b.txt")
			s.commit(s.other, "T1", nil)
			s.work("W1", "b.txt", 3, "W1")
			s.work("W2", "c.txt", 3, "W2")
			return s.request("b-1")
		}, "conflict order=- attempts=approved=conflict(W1) replayed=- dropped=- dropped-fixes=- files= conflict=approved/W1:b.txt[13=deleted-on-base]", nil},
		{"05", func(s *scene) ReplayRequest {
			s.target("T1", "e.txt", 1, "target")
			s.work("W1", "e.txt", 1, "work")
			s.work("W2", "c.txt", 3, "W2")
			return s.request("b-1")
		}, "conflict order=- attempts=approved=conflict(W1) replayed=- dropped=- dropped-fixes=- files= conflict=approved/W1:e.txt[23=add-add]", nil},
		{"06", func(s *scene) ReplayRequest {
			start := s.commit(s.other, "bin", map[string]string{"bin.dat": "a\x00b\x00c\n"})
			s.git(s.loc, "merge", "-q", "--ff-only", start)
			s.commit(s.other, "T1", map[string]string{"bin.dat": "a\x00T\x00c\n"})
			s.commit(s.loc, "W1", map[string]string{"bin.dat": "a\x00W\x00c\n"})
			s.work("W2", "c.txt", 3, "W2")
			q := s.request("b-1")
			q.Start = start
			return q
		}, "conflict order=- attempts=approved=conflict(W1) replayed=- dropped=- dropped-fixes=- files= conflict=approved/W1:bin.dat[123=content]", nil},
		{"07", func(s *scene) ReplayRequest {
			s.target("T1", "x", 1, "target-file")
			s.work("W1", "x/y.txt", 1, "work-file-in-dir")
			s.work("W2", "c.txt", 3, "W2")
			return s.request("b-1")
		}, "conflict order=- attempts=approved=conflict(W1) replayed=- dropped=- dropped-fixes=- files= conflict=approved/W1:x~<base>[2=other]", nil},
		{"12c", mergeTarget("resolved", false), "conflict order=- attempts=approved=conflict(W1) replayed=- dropped=- dropped-fixes=- files= conflict=approved/W1:c.txt[123=content]", nil},
		{"12d", mergeTarget("resolved", true), "conflict order=- attempts=approved=conflict(W1) replayed=- dropped=- dropped-fixes=- files= conflict=approved/W1:c.txt[123=content]", nil},
		{"14b", dependent(true, 6), "conflict order=- attempts=approved=conflict(V1) replayed=- dropped=- dropped-fixes=- files= conflict=approved/V1:c.txt[123=content]", nil},
		{"14c", dependent(true, 5), "conflict order=- attempts=approved=conflict(V1) replayed=- dropped=- dropped-fixes=- files= conflict=approved/V1:c.txt[123=content]", nil},
		{"18e", func(s *scene) ReplayRequest {
			s.git(s.other, "mv", "d", "e")
			s.commit(s.other, "T1", nil)
			w1 := s.work("W1", "d/n.txt", 1, "new")
			s.work("W2", "c.txt", 3, "W2")
			s.git(s.main, "config", "merge.directoryRenames", "true")
			q := s.request("b-1")
			if _, err := s.run(s.loc, nil, "merge-tree", "--write-tree", "--merge-base="+s.t0, q.Base, w1); err != nil {
				s.t.Fatalf("control: the repository's merge.directoryRenames=true does not merge cleanly: %v", err)
			}
			return q
		}, "conflict order=- attempts=approved=conflict(W1) replayed=- dropped=- dropped-fixes=- files= conflict=approved/W1:e/n.txt[3=other]", nil},
		{"18r", func(s *scene) ReplayRequest {
			q := conflict2(s)
			s.git(s.main, "config", "rerere.enabled", "true")
			w2 := s.git(s.loc, "rev-parse", "HEAD~1")
			if _, err := s.run(s.other, s.identity(), "cherry-pick", w2); err == nil {
				s.t.Fatal("control: W2 did not conflict on the target")
			}
			s.commit(s.other, "resolved", map[string]string{"c.txt": setLine(lines("c", 10), 5, "resolved")})
			s.git(s.other, "reset", "-q", "--hard", q.Base)
			if entries, _ := filepath.Glob(filepath.Join(s.main, ".git", "rr-cache", "*", "postimage")); len(entries) != 1 {
				s.t.Fatalf("control: rerere recorded %v", entries)
			}
			return q
		}, "conflict order=- attempts=approved=conflict(W2) replayed=approved:W1 dropped=- dropped-fixes=- files= conflict=approved/W2:c.txt[123=content]", nil},
	})
}

// TestReplayEmptyCommits checks that a commit empty from the start is kept and flagged
// and one that becomes empty is dropped.
func TestReplayEmptyCommits(t *testing.T) {
	t.Parallel()
	runCells(t, []replayCell{
		{"08", func(s *scene) ReplayRequest {
			s.target("T1", "a.txt", 1, "T1")
			s.work("W1", "b.txt", 2, "W1")
			s.commit(s.loc, "W2", nil)
			s.work("W3", "c.txt", 3, "W3")
			return s.request("b-1")
		}, "ok order=approved attempts=approved=ok replayed=approved:W1,approved:W2+empty,approved:W3 dropped=- dropped-fixes=- files=b.txt,c.txt conflict=-", nil},
		{"09", func(s *scene) ReplayRequest {
			s.target("T1", "c.txt", 3, "same")
			s.work("W1", "b.txt", 2, "W1")
			s.work("W2", "c.txt", 3, "same")
			s.work("W3", "b.txt", 9, "W3")
			return s.request("b-1")
		}, "ok order=approved attempts=approved=ok replayed=approved:W1,approved:W3 dropped=W2 dropped-fixes=- files=b.txt conflict=-", nil},
	})
}

// TestReplayNoChange checks that no_change means the tip's tree is the base's, with or
// without fixes, and that a fix alone still makes a build.
func TestReplayNoChange(t *testing.T) {
	t.Parallel()
	runCells(t, []replayCell{
		{"10", allOnBase, "no_change order=approved attempts=approved=ok replayed=- dropped=W1,W2 dropped-fixes=- files= conflict=-", nil},
		{
			"F10", fixF10(false), "ok order=order2 attempts=order1=skipped(fixed base differs from the base),order2=ok replayed=fix:X1 dropped=W1,W2 dropped-fixes=- files=d.txt conflict=-",
			map[string]string{"b.txt:2": "W1", "c.txt:3": "W2", "d.txt:1": "X1"},
		},
		{"F10b", fixF10(true), "no_change order=order2 attempts=order1=skipped(fixed base differs from the base),order2=ok replayed=- dropped=W1,W2 dropped-fixes=X1 files= conflict=-", nil},
	})

	t.Run("tip is the base", func(t *testing.T) {
		t.Parallel()
		s := newScene(t)
		q := allOnBase(s)
		if d := s.replay(q); d.Outcome != OutcomeNoChange || d.Replay.Tip != q.Base || d.Replay.Ref != nil {
			t.Fatalf("document %+v", d.Replay)
		}
	})
}

// TestReplayMergeFirstParent checks that the first-parent chain is replayed and a merge
// becomes one commit against its first parent.
func TestReplayMergeFirstParent(t *testing.T) {
	t.Parallel()
	runCells(t, []replayCell{
		{"12a", mergeTarget("clean", false), "ok order=approved attempts=approved=ok replayed=approved:W1,approved:W2 dropped=M1 dropped-fixes=- files=b.txt conflict=-", nil},
		{"12b", mergeTarget("clean", true), "ok order=approved attempts=approved=ok replayed=approved:W1,approved:W2 dropped=M1 dropped-fixes=- files=b.txt conflict=-", nil},
		{"12e", mergeTarget("evil", true), "ok order=approved attempts=approved=ok replayed=approved:W1,approved:M1+merge,approved:W2 dropped=- dropped-fixes=- files=b.txt,evil.txt conflict=-", nil},
		{"13", func(s *scene) ReplayRequest {
			s.target("T1", "a.txt", 1, "T1")
			s.work("W1", "b.txt", 2, "W1")
			s.git(s.loc, "switch", "-q", "-c", "topic")
			s.work("X1", "d.txt", 1, "topic")
			s.git(s.loc, "switch", "-q", "unit")
			s.work("W2", "c.txt", 3, "W2")
			if _, err := s.run(s.loc, s.identity(), "merge", "-q", "--no-ff", "-m", "M1", "topic"); err != nil {
				s.t.Fatal(err)
			}
			return s.request("b-1")
		}, "ok order=approved attempts=approved=ok replayed=approved:W1,approved:W2,approved:M1+merge dropped=- dropped-fixes=- files=b.txt,c.txt,d.txt conflict=-", nil},
	})
}

// moveObject makes commit's loose object unreadable.
func (s *scene) moveObject(commit string) {
	s.t.Helper()
	obj := filepath.Join(s.main, ".git", "objects", commit[:2], commit[2:])
	if err := os.Rename(obj, obj+".moved"); err != nil {
		s.t.Fatal(err)
	}
}

// TestReplayInvalidInput checks the error reasons of unusable input, each before any ref
// is written.
func TestReplayInvalidInput(t *testing.T) {
	t.Parallel()
	runCells(t, []replayCell{
		{"15a", func(s *scene) ReplayRequest {
			q := std(s)
			var err error
			q.Start, err = s.run(s.loc, s.identity(), "commit-tree", "-m", "R", s.git(s.loc, "hash-object", "-t", "tree", "/dev/null"))
			if err != nil {
				s.t.Fatal(err)
			}
			return q
		}, "error range-not-ancestor", nil},
		{"15b", func(s *scene) ReplayRequest {
			q := std(s)
			q.Start = strings.Repeat("1", 40)
			return q
		}, "error object-error", nil},
		{"15c", func(s *scene) ReplayRequest {
			q := std(s)
			s.moveObject(s.git(s.loc, "rev-parse", "HEAD~2"))
			return q
		}, "error object-error", nil},
		{"root commit", func(s *scene) ReplayRequest {
			q := std(s)
			tree := s.git(s.loc, "rev-parse", q.End+"^{tree}")
			root, err := s.run(s.loc, s.identity(), "commit-tree", "-m", "R", tree)
			if err != nil {
				s.t.Fatal(err)
			}
			if q.End, err = s.run(s.loc, s.identity(), "commit-tree", "-m", "M", "-p", root, "-p", q.End, tree); err != nil {
				s.t.Fatal(err)
			}
			return q
		}, "error root-commit", nil},
		{"commit-tree refuses the author", func(s *scene) ReplayRequest {
			q := std(s)
			q.End = s.hashCommit("tree "+s.git(s.loc, "rev-parse", "HEAD^{tree}")+"\nparent "+q.End+
				"\nauthor  <nameless@example.invalid> 1577836800 +0000\ncommitter Dev <dev@example.invalid> 1577836800 +0000\n\nW4\n", "--literally")
			return q
		}, "error commit-failed", nil},
		{"F9a", func(s *scene) ReplayRequest {
			q := fixF2(s)
			q.FixedBase = q.Base
			return q
		}, "error fixed-segment-invalid", nil},
		{"F9b", func(s *scene) ReplayRequest {
			q := fixF2(s)
			s.moveObject(s.git(s.loc, "rev-parse", q.FixedTip+"~2"))
			return q
		}, "error object-error", nil},
		{"F9c", func(s *scene) ReplayRequest {
			q := fixF2(s)
			q.Fixes = []string{q.End}
			return q
		}, "error fix-not-in-segment", nil},
	})

	t.Run("17a no committer", func(t *testing.T) {
		t.Parallel()
		s := newScene(t)
		q := std(s)
		q.CommitterName, q.CommitterEmail, q.CommitterTime = "", "", time.Time{}
		d := s.replay(q)
		assertError(t, d, ReasonUsage)
		for _, flag := range []string{"--committer-name", "--committer-email", "--committer-date"} {
			if !strings.Contains(d.Detail, flag) {
				t.Errorf("detail %q does not name %s", d.Detail, flag)
			}
		}
	})

	t.Run("refused key in the main clone", func(t *testing.T) {
		t.Parallel()
		s := newScene(t)
		q := std(s)
		s.refuseKey(s.main)
		before := s.snapshot(s.main)
		assertUnsafe(t, runStep(t, s.env, replayAction, q.Args()...), Replay)
		assertUnchanged(t, "main clone", before, s.snapshot(s.main))
	})

	t.Run("refused key in the location", func(t *testing.T) {
		t.Parallel()
		s := newScene(t)
		q := std(s)
		s.git(s.main, "config", "extensions.worktreeConfig", "true")
		s.git(s.loc, "config", "--worktree", "diff.external", refusedValue)
		if _, err := s.run(s.main, nil, "config", "diff.external"); err == nil {
			t.Fatal("control: the main clone sees the location's key")
		}
		before := s.snapshot(s.main)
		assertUnsafe(t, runStep(t, s.env, replayAction, q.Args()...), Replay)
		assertUnchanged(t, "main clone", before, s.snapshot(s.main))
	})
}

// TestReplayLeavesLocation checks that locks held in the location and on the shared
// branch refs change nothing, and that the location and the main clone stay unchanged in
// a cell of every outcome.
func TestReplayLeavesLocation(t *testing.T) {
	t.Parallel()
	private := func(s *scene) string { return s.git(s.loc, "rev-parse", "--absolute-git-dir") }
	clean := "ok order=approved attempts=approved=ok replayed=approved:W1,approved:W2,approved:W3 dropped=- dropped-fixes=- files=b.txt,c.txt,d.txt conflict=-"
	runCells(t, []replayCell{
		{"16a index lock", func(s *scene) ReplayRequest {
			q := std(s)
			s.write(s.loc, "a.txt", "changed\n")
			s.write(private(s), "index.lock", "")
			if _, err := s.run(s.loc, nil, "add", "a.txt"); err == nil {
				s.t.Fatal("control: git add succeeded while index.lock is held")
			}
			return q
		}, clean, nil},
		{"16b branch ref locks", func(s *scene) ReplayRequest {
			q := std(s)
			s.lockRef("refs/heads/unit")
			s.lockRef("refs/heads/main")
			return q
		}, clean, nil},
		{"16c HEAD lock", func(s *scene) ReplayRequest {
			q := std(s)
			s.write(private(s), "HEAD.lock", "")
			if _, err := s.run(s.loc, nil, "symbolic-ref", "HEAD", "refs/heads/unit"); err == nil {
				s.t.Fatal("control: HEAD was written while HEAD.lock is held")
			}
			return q
		}, clean, nil},
		{"conflict", conflict2, "conflict order=- attempts=approved=conflict(W2) replayed=approved:W1 dropped=- dropped-fixes=- files= conflict=approved/W2:c.txt[123=content]", nil},
		{"no change", allOnBase, "no_change order=approved attempts=approved=ok replayed=- dropped=W1,W2 dropped-fixes=- files= conflict=-", nil},
		{"error", func(s *scene) ReplayRequest {
			q := std(s)
			q.Start = strings.Repeat("1", 40)
			return q
		}, "error object-error", nil},
	})
}

// TestReplayRefUpdate checks that a concurrent change of the build ref fails the step
// after the objects are written, and that a redo after a failure or a success gives the
// same tip.
func TestReplayRefUpdate(t *testing.T) {
	t.Parallel()
	s := newScene(t)
	q := std(s)
	lock := s.lockRef(BuildRef(q.Build))
	objects := func() string { return s.git(s.main, "count-objects") }
	before := objects()
	loc := s.snapshot(s.loc)
	run := runStep(t, s.env, replayAction, q.Args()...)
	assertError(t, run.document(t, Replay), ReasonRefUpdateFailed)
	if !strings.Contains(run.stderr, "cannot lock ref") {
		t.Errorf("stderr %q lacks git's message", run.stderr)
	}
	if objects() == before {
		t.Error("the failed run wrote no object")
	}
	assertUnchanged(t, "location", loc, s.snapshot(s.loc))
	if err := os.Remove(lock); err != nil {
		t.Fatal(err)
	}
	first := s.replay(q)
	if first.Outcome != OutcomeOK || first.Replay.Ref.Old != "" {
		t.Fatalf("redo after the failure: %+v", first.Replay)
	}
	again := s.replay(q)
	if again.Replay.Tip != first.Replay.Tip || *again.Replay.Ref != (RefUpdate{Name: BuildRef(q.Build), Old: first.Replay.Tip, New: first.Replay.Tip}) {
		t.Fatalf("redo after the success: %+v, first %+v", again.Replay, first.Replay)
	}
}

// TestReplayAttributes checks that the base's attributes decide the merge, not the
// location's checkout.
func TestReplayAttributes(t *testing.T) {
	t.Parallel()
	s := newScene(t)
	s.commit(s.other, "T1", map[string]string{".gitattributes": "c.txt merge=union\n", "c.txt": s.edit(s.other, "c.txt", 5, "T1")["c.txt"]})
	w1 := s.work("W1", "c.txt", 5, "W1")
	s.work("W2", "b.txt", 3, "W2")
	q := s.request("b-1")
	if _, err := s.run(s.loc, nil, "merge-tree", "--write-tree", "--merge-base="+s.t0, q.Base, w1); err == nil {
		t.Fatal("control: W1 merges cleanly without the base's attributes")
	}
	d := s.replay(q)
	want := "ok order=approved attempts=approved=ok replayed=approved:W1,approved:W2 dropped=- dropped-fixes=- files=b.txt,c.txt conflict=-"
	if got := s.summary(q, d); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	if got := s.git(s.loc, "show", d.Replay.Tip+":c.txt"); !strings.Contains(got, "T1\nW1") {
		t.Errorf("c.txt at the tip %q lacks both sides of the union", got)
	}
}

// TestReplayDeterministic checks that the same arguments give the same commits, another
// committer date other commits with the same trees, and that paths appear as written,
// bytes that are not UTF-8 as U+FFFD.
func TestReplayDeterministic(t *testing.T) {
	t.Parallel()

	t.Run("ids", func(t *testing.T) {
		t.Parallel()
		s := newScene(t)
		q := std(s)
		first, second := s.replay(q), s.replay(q)
		second.Replay.Ref.Old = ""
		if !reflect.DeepEqual(first, second) {
			t.Fatalf("second run %+v, first %+v", second.Replay, first.Replay)
		}
		q.Build, q.CommitterTime = "b-2", q.CommitterTime.Add(time.Second)
		other := s.replay(q)
		for i, c := range other.Replay.Replayed {
			was := first.Replay.Replayed[i].Commit
			if c.Commit == was || s.git(s.loc, "rev-parse", c.Commit+"^{tree}") != s.git(s.loc, "rev-parse", was+"^{tree}") {
				t.Errorf("commit %d with another committer date: %s, first %s", i, c.Commit, was)
			}
		}
	})

	name := "sp ace \"q\" \u00fc.txt"
	t.Run("paths in files", func(t *testing.T) {
		t.Parallel()
		s := newScene(t)
		s.commit(s.loc, "W1", map[string]string{name: "w\n", "bad\xff.txt": "w\n"})
		d := s.replay(s.request("b-1"))
		if want := []string{"bad\ufffd.txt", name}; !reflect.DeepEqual(d.Replay.Files, want) {
			t.Fatalf("files %q, want %q", d.Replay.Files, want)
		}
	})

	t.Run("paths in a conflict", func(t *testing.T) {
		t.Parallel()
		s := newScene(t)
		s.commit(s.other, "T1", map[string]string{name: "t\n"})
		s.commit(s.loc, "W1", map[string]string{name: "w\n"})
		d := s.replay(s.request("b-1"))
		if c := d.Replay.Conflict; c == nil || !reflect.DeepEqual(c.Paths, []ConflictPath{{Path: name, Stages: "23", Kind: "add-add"}}) {
			t.Fatalf("conflict %+v", c)
		}
	})
}

// TestReplayBounds checks that the commit lists and conflict paths are cut at their
// bounds with correct totals, the subject at a character boundary, and files never.
func TestReplayBounds(t *testing.T) {
	saved := []int{maxReplayListed, maxConflictPaths, maxSubjectBytes}
	maxReplayListed, maxConflictPaths, maxSubjectBytes = 1, 1, 5
	defer func() { maxReplayListed, maxConflictPaths, maxSubjectBytes = saved[0], saved[1], saved[2] }()

	t.Run("approved", func(t *testing.T) {
		s := newScene(t)
		s.target("T1", "b.txt", 2, "X")
		s.target("T2", "c.txt", 3, "Y")
		s.work("W1", "w1.txt", 1, "w1")
		s.work("D1", "b.txt", 2, "X")
		s.work("W2", "w2.txt", 1, "w2")
		s.work("D2", "c.txt", 3, "Y")
		r := s.replay(s.request("b-1")).Replay
		if len(r.Replayed) != 1 || r.ReplayedTotal != 2 || len(r.Dropped) != 1 || r.DroppedTotal != 2 ||
			!reflect.DeepEqual(r.Files, []string{"w1.txt", "w2.txt"}) || r.Attempts[0].ReplayedTotal != 2 {
			t.Fatalf("result %+v", r)
		}
	})

	t.Run("dropped fixes", func(t *testing.T) {
		s := newScene(t)
		q := fixBase(s)
		pt := s.build(q, "prev").Replay.Tip
		x1 := s.workOn(pt, "X1", "d.txt", 1, "X1")
		x2 := s.workOn(x1, "X2", "e.txt", 1, "X2")
		s.target("T1", "d.txt", 1, "X1")
		s.target("T2", "e.txt", 1, "X2")
		r := s.replay(withFix(s.request("b-1"), s.t0, x2, x1, x2)).Replay
		if len(r.DroppedFixes) != 1 || r.DroppedFixesTotal != 2 || r.Order != "order2" {
			t.Fatalf("result %+v", r)
		}
	})

	t.Run("conflict", func(t *testing.T) {
		s := newScene(t)
		s.commit(s.other, "T1", map[string]string{"b.txt": s.edit(s.other, "b.txt", 2, "T")["b.txt"], "c.txt": s.edit(s.other, "c.txt", 2, "T")["c.txt"]})
		s.commit(s.loc, "\u00e9\u00e9\u00e9", map[string]string{"b.txt": s.edit(s.loc, "b.txt", 2, "W")["b.txt"], "c.txt": s.edit(s.loc, "c.txt", 2, "W")["c.txt"]})
		c := s.replay(s.request("b-1")).Replay.Conflict
		if c == nil || c.PathsTotal != 2 || len(c.Paths) != 1 || c.Subject != "\u00e9\u00e9" {
			t.Fatalf("conflict %+v", c)
		}
	})
}

// TestParseCommit checks the reading of commit objects that git's own commands do not
// make: no message, a header continuation and an unreadable author line.
func TestParseCommit(t *testing.T) {
	t.Parallel()
	c := parseCommit([]byte("tree t\nparent p\nparent q\nauthor A B <a@b> 1 +0100\nmergetag object x\n parent y\ncommitter C <c@d> 2 +0000\n\n"))
	if c.tree != "t" || !slices.Equal(c.parents, []string{"p", "q"}) || len(c.message) != 0 ||
		!slices.Equal(c.author, []string{"GIT_AUTHOR_NAME=A B", "GIT_AUTHOR_EMAIL=a@b", "GIT_AUTHOR_DATE=@1 +0100"}) {
		t.Errorf("parsed %+v", c)
	}
	if c := parseCommit([]byte("tree t\nauthor nobody\n\nm")); c.author != nil || !bytes.Equal(c.message, []byte("m")) {
		t.Errorf("parsed %+v", c)
	}
	if got := subject([]byte("\nfirst\n second \n\nbody")); got != "first second" {
		t.Errorf("subject %q", got)
	}
}

// replayerFor returns a replayer for q whose base tree is read, as run sets it.
func replayerFor(t *testing.T, s *scene, q ReplayRequest) *replayer {
	t.Helper()
	g, err := stepkit.NewGit(stepkit.GitOptions{Env: s.env})
	if err != nil {
		t.Fatal(err)
	}
	p := newReplayer(g, q)
	base, f := p.commit(context.Background(), q.Base)
	if f != nil {
		t.Fatal(f.detail)
	}
	p.baseTree = base.tree
	return p
}
