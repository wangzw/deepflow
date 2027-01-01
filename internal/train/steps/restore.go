package steps

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"

	"github.com/vislake/speed/pkg/config"
)

// markerName is the file in the build location's private git directory that exists while
// train-basic-check may have changed the location.
const markerName = "deepflow-train-basecheck"

// maxMarkerRead bounds what is read of a marker file.
const maxMarkerRead = 4 << 10

// perWorktreeLocks are the lock files of the private git directory that a killed check can
// leave.
var perWorktreeLocks = []string{"index.lock", "HEAD.lock"}

const (
	markerBranch   = "branch"
	markerDetached = "detached"
)

// marker records where the build location was before a basic check switched it: kind is
// markerBranch with head the full branch ref, or markerDetached with head the commit.
type marker struct {
	kind, head, target, build string
}

func (m marker) valid() bool {
	switch m.kind {
	case markerBranch:
		name, ok := strings.CutPrefix(m.head, "refs/heads/")
		return ok && validBranchName(name)
	case markerDetached:
		return validCommit(m.head)
	}
	return false
}

func (m marker) String() string {
	return "kind=" + m.kind + "\nhead=" + m.head + "\ntarget=" + m.target + "\nbuild=" + m.build + "\n"
}

// readMarker returns the marker in root and whether a marker file exists; a marker file
// that cannot be read or does not record a valid position is an error.
func readMarker(root *os.Root) (marker, bool, error) {
	f, err := root.Open(markerName)
	if errors.Is(err, os.ErrNotExist) {
		return marker{}, false, nil
	}
	if err != nil {
		return marker{}, true, err
	}
	data, err := io.ReadAll(io.LimitReader(f, maxMarkerRead))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return marker{}, true, err
	}
	var m marker
	fields := map[string]*string{"kind": &m.kind, "head": &m.head, "target": &m.target, "build": &m.build}
	for _, line := range strings.Split(string(data), "\n") {
		key, value, _ := strings.Cut(line, "=")
		if p := fields[key]; p != nil && *p == "" {
			*p = value
		}
	}
	if !m.valid() {
		return m, true, errors.New("the marker records no branch or commit")
	}
	return m, true, nil
}

// writeMarker writes m to root through a temporary file and a rename.
func writeMarker(root *os.Root, m marker) error {
	tmp := markerName + ".new"
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.WriteString(m.String())
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = root.Rename(tmp, markerName)
	}
	if err != nil {
		_ = root.Remove(tmp)
	}
	return err
}

func removeIfPresent(root *os.Root, names ...string) error {
	for _, name := range names {
		if err := root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// restoreLocation puts the location back where m records, removing the marker last; every
// stage can run again. A recorded branch that no longer exists is not created again. On
// failure it writes the restore-failed document, or none when the step's context ended,
// and returns the action's error; the marker stays.
func (r *runner) restoreLocation(ctx context.Context, l *location, m marker) error {
	back := []string{"switch", "-f", "-q", "--detach", m.head}
	if m.kind == markerBranch {
		back = []string{"switch", "-f", "-q", "--no-guess", "--", strings.TrimPrefix(m.head, "refs/heads/")}
	}
	git := func(args ...string) func() error {
		return func() error {
			_, err := l.git.Run(ctx, l.dir, args...)
			return err
		}
	}
	stages := []struct {
		name string
		run  func() error
	}{
		{"removing the lock files", func() error { return removeIfPresent(l.root, perWorktreeLocks...) }},
		{"cleaning", git("clean", "-ffdq")},
		{"switching back", git(back...)},
		{"cleaning again", git("clean", "-ffdq")},
		{"removing the marker", func() error { return removeIfPresent(l.root, markerName) }},
	}
	for _, s := range stages {
		if err := s.run(); err != nil {
			return r.failed(ctx, l, err, ReasonRestoreFailed, "the restore stopped at "+s.name+"; the marker stays")
		}
	}
	return nil
}

// restore is the action of train-restore: it puts the build location back when a basic
// check left a marker, whatever build the marker names, and does nothing otherwise.
func (r *runner) restore(ctx context.Context, in config.Invocation) error {
	var q RestoreRequest
	if err := r.input(in, &q); err != nil {
		return err
	}
	l, err := r.openLocation(ctx, Restore, q.Build, q.Location)
	if err != nil {
		return err
	}
	defer l.close()
	m, found, err := readMarker(l.root)
	if err != nil {
		return r.failed(ctx, l, err, ReasonRestoreFailed, "the marker cannot be read; it stays")
	}
	if found {
		if err = r.restoreLocation(ctx, l, m); err != nil {
			return err
		}
	}
	return r.emit(Document{Step: Restore, Outcome: OutcomeOK, Build: q.Build, Restore: &RestoreResult{Restored: found}})
}
