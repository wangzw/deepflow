package registry

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/wangzw/deepflow/internal/external"
)

const (
	gitDirName  = ".git"
	headFile    = ".git/HEAD"
	configFile  = ".git/config"
	shallowFile = ".git/shallow"
)

// maxConfigSize is the largest .git/config readMainClone reads.
const maxConfigSize = 1 << 20

// mainClone is what registration takes from a main clone's files.
type mainClone struct {
	// origin is the first url of the remote "origin" that is not empty,
	// without surrounding whitespace and otherwise as written.
	origin string
	// shallow reports a non-empty regular file .git/shallow.
	shallow bool
}

// readMainClone reads the main clone in the directory rel of root from its
// files; it runs no git, writes nothing and follows no link inside .git. A
// refusal is a *external.RegistrationError: RefusedNotRepositoryRoot, with an
// I/O error other than a missing file as its Cause, takes precedence over
// RefusedNoOrigin. Refusal texts name the file and, for a syntax error, the
// line, and quote nothing from it.
func readMainClone(root *os.Root, rel string) (mainClone, error) {
	dir := filepath.Join(root.Name(), rel)
	clone, err := root.OpenRoot(rel)
	if err != nil {
		return mainClone{}, notRoot(ioCause(err), "%s cannot be opened as a directory", dir)
	}
	defer func() { _ = clone.Close() }()

	git, err := lstat(clone, dir, gitDirName)
	switch {
	case err != nil:
		return mainClone{}, err
	case git == nil:
		return mainClone{}, notRoot(nil, "%s has no .git directory", dir)
	case git.Mode()&fs.ModeSymlink != 0:
		return mainClone{}, notRoot(nil, "%s is a symbolic link, not the main clone's git directory", filepath.Join(dir, gitDirName))
	case !git.IsDir():
		return mainClone{}, notRoot(nil, "%s is not a directory: a linked worktree, a submodule or a clone with a separate git directory is not a main clone", filepath.Join(dir, gitDirName))
	}

	head, err := lstat(clone, dir, headFile)
	switch {
	case err != nil:
		return mainClone{}, err
	case head == nil:
		return mainClone{}, notRoot(nil, "%s is missing", filepath.Join(dir, headFile))
	}
	if err = requireRegular(head, dir, headFile); err != nil {
		return mainClone{}, err
	}

	entries, hasConfig, err := readConfig(clone, dir)
	if err != nil {
		return mainClone{}, err
	}

	shallow, err := lstat(clone, dir, shallowFile)
	if err == nil {
		err = requireRegular(shallow, dir, shallowFile)
	}
	if err != nil {
		return mainClone{}, err
	}

	if !hasConfig {
		return mainClone{}, noOrigin("%s is missing", filepath.Join(dir, configFile))
	}
	origin, ok := originURL(entries)
	if !ok {
		return mainClone{}, noOrigin(`%s has no url for the remote "origin"`, filepath.Join(dir, configFile))
	}
	return mainClone{origin: origin, shallow: shallow != nil && shallow.Size() > 0}, nil
}

// readConfig reads and parses .git/config; the boolean is false when it does
// not exist.
func readConfig(clone *os.Root, dir string) ([]configEntry, bool, error) {
	path := filepath.Join(dir, configFile)
	info, err := lstat(clone, dir, configFile)
	if err == nil {
		err = requireRegular(info, dir, configFile)
	}
	if err != nil || info == nil {
		return nil, false, err
	}
	f, err := clone.Open(configFile)
	if err != nil {
		return nil, false, notRoot(err, "%s cannot be read", path)
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxConfigSize+1))
	if err != nil {
		return nil, false, notRoot(err, "%s cannot be read", path)
	}
	if len(data) > maxConfigSize {
		return nil, false, notRoot(nil, "%s exceeds 1 MiB", path)
	}
	entries, err := parseConfig(data)
	if err != nil {
		return nil, false, notRoot(nil, "%s %v", path, err)
	}
	return entries, true, nil
}

// lstat returns what name inside clone is without following a link, nil when
// it does not exist, and a refusal for any other error.
func lstat(clone *os.Root, dir, name string) (fs.FileInfo, error) {
	info, err := clone.Lstat(name)
	switch {
	case err == nil:
		return info, nil
	case errors.Is(err, fs.ErrNotExist):
		return nil, nil
	default:
		return nil, notRoot(err, "%s cannot be read", filepath.Join(dir, name))
	}
}

// requireRegular refuses info when it exists and is not a regular file.
func requireRegular(info fs.FileInfo, dir, name string) error {
	if info == nil || info.Mode().IsRegular() {
		return nil
	}
	return notRoot(nil, "%s is not a regular file", filepath.Join(dir, name))
}

func ioCause(err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

func notRoot(cause error, format string, args ...any) error {
	return &external.RegistrationError{
		Reason: external.RefusedNotRepositoryRoot,
		Text:   fmt.Sprintf(format, args...),
		Cause:  cause,
	}
}

func noOrigin(format string, args ...any) error {
	return &external.RegistrationError{Reason: external.RefusedNoOrigin, Text: fmt.Sprintf(format, args...)}
}
