package external_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/external"
)

type enum interface {
	~string
	Valid() bool
}

type enumValue[E enum] struct {
	value E
	text  string
}

func checkEnum[E enum](t *testing.T, name string, values []enumValue[E]) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		for _, v := range values {
			if string(v.value) != v.text {
				t.Errorf("constant has text %q, want %q", v.value, v.text)
			}
			if !v.value.Valid() {
				t.Errorf("%q is not Valid", v.value)
			}
		}
		for _, bad := range []E{"", "unknown-value"} {
			if bad.Valid() {
				t.Errorf("%q is Valid", bad)
			}
		}
	})
}

// TestEnumTextValues checks the text of every constant of every enum type and
// that Valid accepts exactly those texts.
func TestEnumTextValues(t *testing.T) {
	checkEnum(t, "ChangeKind", []enumValue[external.ChangeKind]{
		{external.ChangeIssueCommented, "issue-commented"},
		{external.ChangeIssueClosed, "issue-closed"},
		{external.ChangeIssueReopened, "issue-reopened"},
		{external.ChangeBranchMoved, "branch-moved"},
		{external.ChangeTokenInvalid, "token-invalid"},
		{external.ChangeTokenRestored, "token-restored"},
	})
	checkEnum(t, "CloseReason", []enumValue[external.CloseReason]{
		{external.CloseCompleted, "completed"},
		{external.CloseNotPlanned, "not-planned"},
	})
	checkEnum(t, "TokenFailure", []enumValue[external.TokenFailure]{
		{external.TokenUnobtainable, "unobtainable"},
		{external.TokenRejected, "rejected"},
	})
	checkEnum(t, "ConclusionState", []enumValue[external.ConclusionState]{
		{external.ConclusionPending, "pending"},
		{external.ConclusionPassed, "passed"},
		{external.ConclusionFailed, "failed"},
	})
	checkEnum(t, "FailureClass", []enumValue[external.FailureClass]{
		{external.FailureCode, "code"},
		{external.FailureCancelled, "cancelled"},
		{external.FailureTimedOut, "timed-out"},
		{external.FailureNotStarted, "not-started"},
	})
	checkEnum(t, "FastForwardOutcome", []enumValue[external.FastForwardOutcome]{
		{external.FastForwardSucceeded, "succeeded"},
		{external.FastForwardHeadMoved, "head-moved"},
		{external.FastForwardProtectionRejected, "protection-rejected"},
	})
	checkEnum(t, "RefusalReason", []enumValue[external.RefusalReason]{
		{external.RefusedNotRepositoryRoot, "not-repository-root"},
		{external.RefusedNoOrigin, "no-origin"},
		{external.RefusedCredentialsInRemote, "credentials-in-remote"},
		{external.RefusedUnsupportedForge, "unsupported-forge"},
		{external.RefusedShallowClone, "shallow-clone"},
		{external.RefusedTokenUnobtainable, "token-unobtainable"},
		{external.RefusedRepositoryUnreadable, "repository-unreadable"},
		{external.RefusedDirectoryMismatch, "directory-mismatch"},
		{external.RefusedCredentialUpdate, "credential-update"},
		{external.RefusedDirectoryOverlap, "directory-overlap"},
		{external.RefusedOutsideProjectRoots, "outside-project-roots"},
	})
	checkEnum(t, "Cause", []enumValue[external.Cause]{
		{external.CauseTokenInvalid, "token-invalid"},
		{external.CauseRateLimited, "rate-limited"},
		{external.CauseUnreachable, "unreachable"},
		{external.CauseUnknown, "unknown"},
		{external.CauseNotFound, "not-found"},
		{external.CauseRejected, "rejected"},
		{external.CauseMismatch, "mismatch"},
		{external.CauseNotApplied, "not-applied"},
		{external.CauseOther, "other"},
	})
}
