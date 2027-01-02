package port

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// The texts are those of IF-0187-7, which repeats IF-0032-1 and IF-0032-2.
func TestExecEnumTexts(t *testing.T) {
	t.Parallel()
	checkEnum(t, enumOf("CommandState", ParseCommandState, "queued", "starting", "running", "finished"))
	checkEnum(t, enumOf("EndReason", ParseEndReason, "exited", "timeout", "cancelled", "sandbox-destroyed", "lost"))
	checkEnum(t, enumOf("Stream", ParseStream, "stdout", "stderr"))
	checkEnum(t, enumOf("MissingReason", ParseMissingReason, "absent", "unreadable", "unavailable"))
	checkEnum(t, enumOf("StepNotStartedReason", ParseStepNotStartedReason,
		"sandbox-suspended", "sandbox-destroyed", "credentials-missing"))
	checkEnum(t, enumOf("DirReason", ParseDirReason, "invalid", "missing", "symlink", "outside", "service"))
	checkEnum(t, enumOf("BadNameReason", ParseBadNameReason, "syntax", "reserved"))
	checkEnum(t, enumOf("PrepareStep", ParsePrepareStep, "tools", "delivery"))
}

type errorRow struct {
	name     string
	err      error
	sentinel error
	contains []string
}

func checkErrorRows(t *testing.T, rows []errorRow) {
	t.Helper()
	for _, r := range rows {
		wrapped := fmt.Errorf("call: %w", r.err)
		if !errors.Is(wrapped, r.sentinel) {
			t.Errorf("%s: wrapped error is not its sentinel", r.name)
		}
		for _, want := range r.contains {
			if !strings.Contains(r.err.Error(), want) {
				t.Errorf("%s: text %q lacks %q", r.name, r.err.Error(), want)
			}
		}
	}
}

func TestExecErrors(t *testing.T) {
	t.Parallel()
	cause := errors.New("disk full")
	checkErrorRows(t, []errorRow{
		{"StepNotStartedError", &StepNotStartedError{
			Reason:  StepNotStartedReasonCredentialsMissing,
			Missing: []MissingCredential{{Name: "GH", Reason: MissingReasonAbsent}},
		}, ErrStepNotStarted, []string{"credentials-missing", `"GH"`, "absent"}},
		{"MountRejectedError", &MountRejectedError{Dir: "/srv/p"}, ErrMountRejected, nil},
		{"PrepareError", &PrepareError{Step: PrepareStepTools, Err: cause}, ErrPrepareFailed, []string{"tools", "disk full"}},
		{"DirNotAllowedError", &DirNotAllowedError{Dir: "/etc", Reason: DirReasonOutside}, ErrDirNotAllowed, nil},
		{"BadNameError", &BadNameError{Name: "a b", Reason: BadNameReasonSyntax, Module: "exec"}, ErrBadName, []string{"a b", "syntax", "exec"}},
	})
	if !errors.Is(&PrepareError{Step: PrepareStepDelivery, Err: cause}, cause) {
		t.Error("PrepareError does not wrap its cause")
	}

	var sn *StepNotStartedError
	err := fmt.Errorf("step: %w", &StepNotStartedError{Reason: StepNotStartedReasonSandboxSuspended})
	if !errors.As(err, &sn) || sn.Reason != StepNotStartedReasonSandboxSuspended {
		t.Errorf("errors.As = %v", sn)
	}
	var de *DirNotAllowedError
	if !errors.As(fmt.Errorf("x: %w", &DirNotAllowedError{Dir: "d", Reason: DirReasonSymlink}), &de) || de.Reason != DirReasonSymlink {
		t.Errorf("errors.As DirNotAllowedError = %v", de)
	}

	for name, s := range map[string]error{
		"ErrInvalidRequest": ErrInvalidRequest, "ErrNoSuchSandbox": ErrNoSuchSandbox,
		"ErrSandboxDestroyed": ErrSandboxDestroyed, "ErrDedicatedExists": ErrDedicatedExists,
		"ErrNoSuchCommand": ErrNoSuchCommand, "ErrNoSuchProject": ErrNoSuchProject,
		"ErrIdempotencyConflict": ErrIdempotencyConflict, "ErrBackendUnavailable": ErrBackendUnavailable,
		"ErrNoQuota": ErrNoQuota, "ErrCommandsRunning": ErrCommandsRunning, "ErrImageUnusable": ErrImageUnusable,
		"ErrFileNotFound": ErrFileNotFound, "ErrPathNotAllowed": ErrPathNotAllowed, "ErrSymlink": ErrSymlink,
	} {
		if s == nil || !errors.Is(fmt.Errorf("w: %w", s), s) {
			t.Errorf("%s is not a usable sentinel", name)
		}
	}
}

// The text of the two errors that carry a host directory is the sentinel's
// text; the directory is reached only through errors.As.
func TestDirErrorsKeepDirOutOfText(t *testing.T) {
	t.Parallel()
	const dir = "/srv/secret-project"
	mount := &MountRejectedError{Dir: dir}
	denied := &DirNotAllowedError{Dir: dir, Reason: DirReasonOutside}
	rows := []struct {
		name     string
		err      error
		sentinel error
	}{
		{"MountRejectedError", mount, ErrMountRejected},
		{"DirNotAllowedError", denied, ErrDirNotAllowed},
	}
	for _, r := range rows {
		wrapped := fmt.Errorf("call: %w", r.err)
		if strings.Contains(r.err.Error(), dir) || strings.Contains(wrapped.Error(), dir) {
			t.Errorf("%s: text %q contains the directory", r.name, wrapped.Error())
		}
		if got, want := r.err.Error(), r.sentinel.Error(); got != want {
			t.Errorf("%s: text %q, want the sentinel's %q", r.name, got, want)
		}
		if !errors.Is(wrapped, r.sentinel) {
			t.Errorf("%s: wrapped error is not its sentinel", r.name)
		}
	}
	var m *MountRejectedError
	if !errors.As(fmt.Errorf("w: %w", mount), &m) || m.Dir != dir {
		t.Errorf("errors.As MountRejectedError = %v", m)
	}
	var d *DirNotAllowedError
	if !errors.As(fmt.Errorf("w: %w", denied), &d) || d.Dir != dir || d.Reason != DirReasonOutside {
		t.Errorf("errors.As DirNotAllowedError = %v", d)
	}
}

// The texts are those of IF-0187-8, which repeats IF-0021-1.
func TestExternalEnumTexts(t *testing.T) {
	t.Parallel()
	checkEnum(t, enumOf("ExternalChangeKind", ParseExternalChangeKind,
		"issue-commented", "issue-closed", "issue-reopened", "branch-moved", "token-invalid", "token-restored"))
	checkEnum(t, enumOf("CloseReason", ParseCloseReason, "completed", "not-planned"))
	checkEnum(t, enumOf("TokenFailure", ParseTokenFailure, "unobtainable", "rejected"))
	checkEnum(t, enumOf("RefusalReason", ParseRefusalReason,
		"not-repository-root", "no-origin", "credentials-in-remote", "unsupported-forge", "shallow-clone",
		"token-unobtainable", "repository-unreadable", "directory-mismatch", "credential-update",
		"directory-overlap", "outside-project-roots"))
}

func TestExternalErrors(t *testing.T) {
	t.Parallel()
	resume := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	registration := &RegistrationError{Reason: RefusalReasonDirectoryMismatch, Text: "registered as /srv/home/a"}
	token := &TokenError{Failure: TokenFailureUnobtainable, Text: "/srv/home/forge.yaml names no token"}
	rejected := &RejectedError{Text: "no permission on /srv/home/a"}
	checkErrorRows(t, []errorRow{
		{"RegistrationError", registration, ErrRegistrationRefused, []string{"directory-mismatch"}},
		{"TokenError", token, ErrTokenInvalid, []string{"unobtainable"}},
		{"RateLimitError", &RateLimitError{ResumeAt: resume}, ErrRateLimited, []string{"2027-01-02T03:04:05Z"}},
		{"RejectedError", rejected, ErrRejected, nil},
	})
	for _, e := range []error{registration, token, rejected} {
		if strings.Contains(e.Error(), "/srv/home") {
			t.Errorf("%T: text %q carries Text", e, e.Error())
		}
	}
	var reg *RegistrationError
	if !errors.As(fmt.Errorf("x: %w", registration), &reg) || reg.Text != registration.Text {
		t.Errorf("errors.As RegistrationError = %v", reg)
	}

	var re *RateLimitError
	err := fmt.Errorf("close: %w", &RateLimitError{ResumeAt: resume})
	if !errors.As(err, &re) || !re.ResumeAt.Equal(resume) {
		t.Errorf("errors.As RateLimitError = %v", re)
	}
	var te *TokenError
	if !errors.As(fmt.Errorf("x: %w", &TokenError{Failure: TokenFailureUnobtainable}), &te) || te.Failure != TokenFailureUnobtainable {
		t.Errorf("errors.As TokenError = %v", te)
	}
	if errors.Is(ErrIssueNotFound, ErrNotFound) {
		t.Error("the issue's ErrIssueNotFound is the ledger's ErrNotFound")
	}
	for name, s := range map[string]error{
		"ErrProjectNotFound": ErrProjectNotFound, "ErrUnreachable": ErrUnreachable,
		"ErrUnknownResult": ErrUnknownResult, "ErrIssueNotFound": ErrIssueNotFound, "ErrMismatch": ErrMismatch,
	} {
		if !errors.Is(fmt.Errorf("w: %w", s), s) {
			t.Errorf("%s is not a usable sentinel", name)
		}
	}
}
