package host

import (
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"syscall"

	"golang.org/x/sys/unix"

	externalassembly "github.com/wangzw/deepflow/internal/external/assembly"
)

// requiredPrograms are the paths, relative to the program directory, of the
// files it must hold as executable regular files.
var requiredPrograms = []string{
	"bin/deepflow-step",
	"bin/deepflow-check-result",
	"bin/deepflow-otel-headers",
	"bin/git",
	"bin/ssh",
}

// requiredProgramPaths returns requiredPrograms followed by the wrapper of each
// forge's command-line tool.
func requiredProgramPaths() []string {
	paths := slices.Clone(requiredPrograms)
	for _, cli := range externalassembly.ForgeCLINames() {
		paths = append(paths, "bin/"+cli)
	}
	return paths
}

// requiredDataFiles are the paths, relative to the program directory, of the
// files it must hold as readable, non-empty regular files.
var requiredDataFiles = []string{"etc/ca-certificates.crt"}

// Seams of the host checks: the user the service runs as, and the checks
// themselves, which tests of the decoding replace.
var (
	effectiveUID  = os.Geteuid
	runHostChecks = hostChecks
)

const (
	requireNotRoot = "run as a user other than root"

	requireUserDirRWX    = "an existing directory the service's user can read, write and search"
	requireUserDirRX     = "an existing directory the service's user can read and search"
	requireServiceDir    = "a directory the service's user can read, write and search, or a path below an existing directory the user can write and search"
	requireKeyFile       = "a readable regular file, or a path below an existing directory the service's user can write and search"
	requireProgramDir    = "an existing directory the service's user can search"
	requireProgramsIn    = "a directory that holds the executable regular file "
	requireDataFileIn    = "a directory that holds the readable, non-empty regular file "
	requireReadableFile  = "an existing regular file the service's user can read"
	accessRead           = unix.R_OK
	accessReadWrite      = unix.R_OK | unix.W_OK
	accessSearch         = unix.X_OK
	accessDirRWX         = accessReadWrite | accessSearch
	accessDirRX          = unix.R_OK | accessSearch
	accessDirWX          = unix.W_OK | accessSearch
	reasonMissing        = "it does not exist"
	reasonNotDirectory   = "it is not a directory"
	reasonNotRegularFile = "it is not a regular file"
	reasonEmpty          = "it is empty"
)

// hostChecks checks the decoded settings against the host: the user, the
// directories and files the service relies on, and the bundled programs. A
// setting with a problem already, or one that was not decoded, is skipped.
func hostChecks(cfg *Config, bad map[string]bool) []ConfigProblem {
	h := hostChecker{bad: bad}
	if effectiveUID() == 0 {
		h.problems = append(h.problems, ConfigProblem{Requirement: requireNotRoot})
	}
	p := &cfg.Paths
	for _, name := range slices.Sorted(maps.Keys(p.ProjectRoots)) {
		h.existingDir(keyProjectRoots+"."+name, p.ProjectRoots[name], accessDirRWX, requireUserDirRWX)
	}
	h.existingDir(keyClaudeConfigDir, p.ClaudeConfigDir, accessDirRWX, requireUserDirRWX)
	h.existingDir(keyCredentialsDir, p.CredentialsDir, accessDirRX, requireUserDirRX)
	h.ownDir(keyDataDir, p.DataDir)
	h.ownDir(keyServiceDir, p.ServiceDir)
	h.ownDir(keyMemoryRoot, p.MemoryRoot)
	h.keyFile(keyEncryptionKeyFile, p.EncryptionKeyFile)
	h.programDir(p.ProgramDir)
	h.programFiles(keySupervisors, cfg.Sandbox.Supervisors)
	h.programFiles(keyHelpers, cfg.Sandbox.Helpers)
	return h.problems
}

type hostChecker struct {
	bad      map[string]bool
	problems []ConfigProblem
}

// usable reports whether the value of key was decoded without a problem.
func (h *hostChecker) usable(key, value string) bool {
	return value != "" && !h.bad[key]
}

func (h *hostChecker) fail(key, value, requirement, reason string) {
	if reason != "" {
		requirement += " (" + reason + ")"
	}
	h.problems = append(h.problems, ConfigProblem{Key: key, Value: value, Requirement: requirement})
}

// statReason stats path and says why it is not the directory or regular file
// wanted; the reason is empty when it is.
func statReason(path string, wantDir bool) (fs.FileInfo, string) {
	info, err := os.Stat(path) //nolint:gosec // G703: paths the deployer configured are checked as written
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, reasonMissing
	case err != nil:
		return nil, err.Error()
	case wantDir && !info.IsDir():
		return info, reasonNotDirectory
	case !wantDir && !info.Mode().IsRegular():
		return info, reasonNotRegularFile
	}
	return info, ""
}

func accessReason(path string, mode uint32) string {
	if err := unix.Access(path, mode); err != nil {
		return err.Error()
	}
	return ""
}

func (h *hostChecker) existingDir(key, path string, mode uint32, requirement string) {
	if !h.usable(key, path) {
		return
	}
	if _, reason := statReason(path, true); reason != "" {
		h.fail(key, path, requirement, reason)
		return
	}
	if reason := accessReason(path, mode); reason != "" {
		h.fail(key, path, requirement, reason)
	}
}

// ownDir checks a directory the service creates itself: when it exists it
// must be a directory the user can use, otherwise the nearest existing
// ancestor must be one the user can write and search.
func (h *hostChecker) ownDir(key, path string) {
	if !h.usable(key, path) {
		return
	}
	if _, err := os.Stat(path); err == nil { //nolint:gosec // G703: paths the deployer configured are checked as written
		h.existingDir(key, path, accessDirRWX, requireServiceDir)
		return
	}
	h.creatable(key, path, requireServiceDir)
}

func (h *hostChecker) keyFile(key, path string) {
	if !h.usable(key, path) {
		return
	}
	info, err := os.Stat(path) //nolint:gosec // G703: paths the deployer configured are checked as written
	switch {
	case err == nil && !info.Mode().IsRegular():
		h.fail(key, path, requireKeyFile, reasonNotRegularFile)
	case err == nil:
		if reason := accessReason(path, accessRead); reason != "" {
			h.fail(key, path, requireKeyFile, reason)
		}
	default:
		h.creatable(key, path, requireKeyFile)
	}
}

// creatable checks that path, which does not exist, can be created: its
// nearest existing ancestor is a directory the user can write and search.
func (h *hostChecker) creatable(key, path, requirement string) {
	ancestor := path
	for {
		parent := filepath.Dir(ancestor)
		if parent == ancestor {
			h.fail(key, path, requirement, "no ancestor exists")
			return
		}
		ancestor = parent
		info, err := os.Stat(ancestor) //nolint:gosec // G703: ancestors of a path the deployer configured
		if err == nil {
			if !info.IsDir() {
				h.fail(key, path, requirement, ancestor+" is not a directory")
				return
			}
			if reason := accessReason(ancestor, accessDirWX); reason != "" {
				h.fail(key, path, requirement, ancestor+": "+reason)
			}
			return
		}
		if !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR) {
			h.fail(key, path, requirement, err.Error())
			return
		}
	}
}

func (h *hostChecker) programDir(dir string) {
	if !h.usable(keyProgramDir, dir) {
		return
	}
	if _, reason := statReason(dir, true); reason != "" {
		h.fail(keyProgramDir, dir, requireProgramDir, reason)
		return
	}
	if reason := accessReason(dir, accessSearch); reason != "" {
		h.fail(keyProgramDir, dir, requireProgramDir, reason)
		return
	}
	for _, name := range requiredProgramPaths() {
		requirement := requireProgramsIn + name
		path := filepath.Join(dir, filepath.FromSlash(name))
		if _, reason := statReason(path, false); reason != "" {
			h.fail(keyProgramDir, dir, requirement, reason)
		} else if reason := accessReason(path, accessSearch); reason != "" {
			h.fail(keyProgramDir, dir, requirement, reason)
		}
	}
	for _, name := range requiredDataFiles {
		requirement := requireDataFileIn + name
		path := filepath.Join(dir, filepath.FromSlash(name))
		if info, reason := statReason(path, false); reason != "" {
			h.fail(keyProgramDir, dir, requirement, reason)
		} else if reason := accessReason(path, accessRead); reason != "" {
			h.fail(keyProgramDir, dir, requirement, reason)
		} else if info.Size() == 0 {
			h.fail(keyProgramDir, dir, requirement, reasonEmpty)
		}
	}
}

// programFiles checks each file of a map from architecture to program path.
func (h *hostChecker) programFiles(key string, files map[string]string) {
	for _, arch := range slices.Sorted(maps.Keys(files)) {
		entry := key + "." + arch
		path := files[arch]
		if !h.usable(entry, path) {
			continue
		}
		if _, reason := statReason(path, false); reason != "" {
			h.fail(entry, path, requireReadableFile, reason)
		} else if reason := accessReason(path, accessRead); reason != "" {
			h.fail(entry, path, requireReadableFile, reason)
		}
	}
}
