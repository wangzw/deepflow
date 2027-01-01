package exec

import (
	"errors"
	"fmt"
	"strings"
)

// Sentinel errors, matched with errors.Is.
var (
	// ErrInvalidRequest marks a malformed request or argument.
	ErrInvalidRequest = errors.New("exec: invalid request")
	// ErrNoSuchSandbox means no sandbox with that id exists in this tenant, or the project has no undestroyed dedicated sandbox.
	ErrNoSuchSandbox = errors.New("exec: no such sandbox")
	// ErrSandboxDestroyed means the sandbox is destroyed; resume, suspend and Create with its key are refused.
	ErrSandboxDestroyed = errors.New("exec: sandbox destroyed")
	// ErrDedicatedExists means the project already has an undestroyed dedicated sandbox under another key.
	ErrDedicatedExists = errors.New("exec: dedicated sandbox exists")
	// ErrNoSuchCommand means no command with that id exists.
	ErrNoSuchCommand = errors.New("exec: no such command")
	// ErrNoSuchProject means the project is not registered.
	ErrNoSuchProject = errors.New("exec: no such project")
	// ErrIdempotencyConflict means the key is taken by a sandbox or command with different content.
	ErrIdempotencyConflict = errors.New("exec: idempotency key in use with different content")
	// ErrBackendUnavailable means the sandbox backend cannot be reached, or the sandbox is lost and not yet judged.
	ErrBackendUnavailable = errors.New("exec: sandbox backend unavailable")
	// ErrNoQuota means the running-sandbox limit of the sandbox module is reached.
	ErrNoQuota = errors.New("exec: no quota for another running sandbox")
	// ErrCommandsRunning means suspend was refused because a caller's command is not finished.
	ErrCommandsRunning = errors.New("exec: commands still running")
	// ErrImageUnusable means the image cannot be fetched, is not allowed, or has no /.speed-scratch directory.
	ErrImageUnusable = errors.New("exec: image unusable")
	// ErrFileNotFound means the file or directory does not exist.
	ErrFileNotFound = errors.New("exec: file not found")
	// ErrPathNotAllowed means the path is outside the allowed directories.
	ErrPathNotAllowed = errors.New("exec: path not allowed")
	// ErrSymlink means a component of the path is a symbolic link.
	ErrSymlink = errors.New("exec: symbolic link in path")
	// ErrNotRunning means standard input was asked of a command that is queued, starting or finished.
	ErrNotRunning = errors.New("exec: command not running")
	// ErrStdinClosed means standard input is already closed, or was not kept open.
	ErrStdinClosed = errors.New("exec: standard input closed")

	// ErrNotStarted is matched by *NotStartedError.
	ErrNotStarted = errors.New("exec: command not started")
	// ErrMountRejected is matched by *MountRejectedError.
	ErrMountRejected = errors.New("exec: mount rejected")
	// ErrPrepareFailed is matched by *PrepareError.
	ErrPrepareFailed = errors.New("exec: sandbox preparation failed")
	// ErrDirNotAllowed is matched by *DirNotAllowedError.
	ErrDirNotAllowed = errors.New("exec: directory not allowed")
	// ErrBadName is matched by *BadNameError.
	ErrBadName = errors.New("exec: bad name")
)

// NotStartedReason says why a command definitely did not start.
type NotStartedReason string

// Reasons a command did not start.
const (
	NotStartedSuspended   NotStartedReason = "sandbox-suspended"
	NotStartedDestroyed   NotStartedReason = "sandbox-destroyed"
	NotStartedCredentials NotStartedReason = "credentials-missing"
)

// NotStartedError reports that the command definitely did not start; the key is free and the request may be repeated.
type NotStartedError struct {
	Reason NotStartedReason
	// Missing is non-empty for NotStartedCredentials.
	Missing []MissingCredential
}

func (e *NotStartedError) Error() string {
	s := "exec: command not started: " + string(e.Reason)
	if len(e.Missing) > 0 {
		parts := make([]string, len(e.Missing))
		for i, m := range e.Missing {
			parts[i] = fmt.Sprintf("%s (%s)", m.Name, m.Reason)
		}
		s += ": " + strings.Join(parts, ", ")
	}
	return s
}

// Is matches ErrNotStarted.
func (e *NotStartedError) Is(target error) bool { return target == ErrNotStarted }

// MountRejectedError reports that the sandbox module does not accept a mount.
type MountRejectedError struct {
	// Dir is the host path of the refused mount as the caller declared it, or the host directory of
	// ProgramDir when the program mount was refused; empty when the refusal identifies no mount.
	Dir string
}

func (e *MountRejectedError) Error() string {
	if e.Dir == "" {
		return "exec: mount rejected"
	}
	return "exec: mount rejected: " + e.Dir
}

// Is matches ErrMountRejected.
func (e *MountRejectedError) Is(target error) bool { return target == ErrMountRejected }

// PrepareStep is the step of preparing a sandbox that did not finish.
type PrepareStep string

// Preparation steps.
const (
	StepTools    PrepareStep = "tools"
	StepDelivery PrepareStep = "delivery"
)

// PrepareError reports that the backend is reachable but creating or resuming did not finish;
// calling again with the same arguments continues.
type PrepareError struct {
	Step PrepareStep
	Err  error
}

func (e *PrepareError) Error() string {
	if e.Err == nil {
		return "exec: sandbox preparation failed at step " + string(e.Step)
	}
	return fmt.Sprintf("exec: sandbox preparation failed at step %s: %v", e.Step, e.Err)
}

// Unwrap returns the cause.
func (e *PrepareError) Unwrap() error { return e.Err }

// Is matches ErrPrepareFailed.
func (e *PrepareError) Is(target error) bool { return target == ErrPrepareFailed }

// DirReason says why a directory is not allowed.
type DirReason string

// Reasons a directory is not allowed.
const (
	DirInvalid DirReason = "invalid"
	DirMissing DirReason = "missing"
	DirSymlink DirReason = "symlink"
	DirOutside DirReason = "outside"
	DirService DirReason = "service"
)

// DirNotAllowedError reports that a directory cannot be used as a command's working directory.
type DirNotAllowedError struct {
	Dir    string
	Reason DirReason
}

func (e *DirNotAllowedError) Error() string {
	return fmt.Sprintf("exec: directory %q not allowed: %s", e.Dir, e.Reason)
}

// Is matches ErrDirNotAllowed.
func (e *DirNotAllowedError) Is(target error) bool { return target == ErrDirNotAllowed }

// BadNameReason says why a name cannot be used.
type BadNameReason string

// Reasons a name is bad.
const (
	NameSyntax   BadNameReason = "syntax"
	NameReserved BadNameReason = "reserved"
)

// BadNameError reports a credential or variable name that cannot be used.
type BadNameError struct {
	Name   string
	Reason BadNameReason
	// Module is the declaring module for NameReserved.
	Module string
}

func (e *BadNameError) Error() string {
	s := fmt.Sprintf("exec: bad name %q: %s", e.Name, e.Reason)
	if e.Module != "" {
		s += " by module " + e.Module
	}
	return s
}

// Is matches ErrBadName.
func (e *BadNameError) Is(target error) bool { return target == ErrBadName }
