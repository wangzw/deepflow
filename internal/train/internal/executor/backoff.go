package executor

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/port"
)

const (
	firstRetryDelay = 5 * time.Second
	maxRetryDelay   = 5 * time.Minute
	maxLastError    = 500
)

// failure is how one try of an action failed.
type failure struct {
	class train.BlockedClass
	// directory is the mount the project sandbox refused, with train.BlockedProjectSandbox.
	directory string
	// credentials are the names of the unavailable build credentials, with train.BlockedCredential.
	credentials []string
	// lastError is a classified text: no host path, no text of a lower layer, no credential value.
	lastError string
	// retryAt is when the platform allows the next try; zero when it gave no time.
	retryAt time.Time
	// call is the kind of the call that failed, when it is one of several the action makes; empty otherwise.
	call train.ActionKind
	// commandEnded is set when the command the record holds ended without success: the next try starts a new one
	// instead of following it.
	commandEnded bool
}

// credentialsMissing fails a step whose build credentials, named by names, are unavailable.
type credentialsMissing struct {
	names []string
}

func (e *credentialsMissing) Error() string {
	return "build credentials unavailable: " + strings.Join(e.names, ", ")
}

// errorClasses classifies the errors of train's ports, in the order classify tries them.
var errorClasses = []struct {
	err   error
	class train.BlockedClass
	text  string
}{
	{port.ErrTokenInvalid, train.BlockedPlatformToken, "the platform token is invalid"},
	{port.ErrRateLimited, train.BlockedPlatformRateLimit, "the platform limits the request rate"},
	{port.ErrUnreachable, train.BlockedPlatformUnreadable, "the platform is unreachable"},
	{port.ErrUnknownResult, train.BlockedPlatformUnreadable, "the result of the platform call is unknown"},
	{port.ErrBackendUnreachable, train.BlockedSandboxBackend, "the sandbox backend is unreachable"},
	{port.ErrNoCapacity, train.BlockedSandboxCapacity, "the sandbox module has no capacity"},
	{port.ErrMountRejected, train.BlockedProjectSandbox, "the project sandbox refused a mount"},
	{port.ErrNotFound, train.BlockedOther, "the platform object was not found"},
	{port.ErrRejected, train.BlockedOther, "the platform rejected the request"},
	{port.ErrMismatch, train.BlockedOther, "the platform state does not match"},
	{port.ErrNotApplied, train.BlockedOther, "the retry of checks did not take effect"},
	{port.ErrSandboxSuspended, train.BlockedOther, "the project sandbox is suspended"},
	{port.ErrCommandNotFound, train.BlockedOther, "the sandbox does not know the command"},
	{context.DeadlineExceeded, train.BlockedOther, "the call timed out"},
	{context.Canceled, train.BlockedOther, "the call was cancelled"},
}

// classify returns the failure err stands for: its blocked class, the refused directory or the missing credential
// names it carries, the time a rate limit gives, and a classified last error that never holds err's own text.
func classify(err error) failure {
	var missing *credentialsMissing
	if errors.As(err, &missing) {
		return failure{
			class: train.BlockedCredential, credentials: slices.Clone(missing.names),
			lastError: "build credentials are unavailable",
		}
	}
	f := failure{class: train.BlockedOther, lastError: "unclassified failure"}
	for _, c := range errorClasses {
		if errors.Is(err, c.err) {
			f.class, f.lastError = c.class, c.text
			break
		}
	}
	var mount *port.MountRejectedError
	if errors.As(err, &mount) {
		f.directory = mount.Directory
	}
	var limit *port.RateLimitedError
	if errors.As(err, &limit) {
		f.retryAt = limit.RetryAt
	}
	return f
}

// retryDelay is the wait after attempts consecutive failed tries: 5 s after the first, doubling up to 5 minutes.
func retryDelay(attempts int) time.Duration {
	d := firstRetryDelay
	for i := 1; i < attempts && d < maxRetryDelay; i++ {
		d *= 2
	}
	return min(d, maxRetryDelay)
}

// outcome is how one try of an action ended: the result to keep and, when it failed, the failure.
type outcome struct {
	result  json.RawMessage
	failure *failure
}

// tried returns r after one more try that ended in o at now. A failure keeps the time of the first consecutive
// failure, sets the blocked fields and the next try, and drops the command of a failure whose command ended; a
// success clears them. Step names the failing call of a failure that names one and is empty otherwise.
func (o outcome) tried(r store.ActionRecord, now time.Time) store.ActionRecord {
	r.Attempts++
	r.Result = o.result
	r.Step = ""
	f := o.failure
	if f == nil {
		r.NextTryAt, r.FirstFailedAt, r.LastError = time.Time{}, time.Time{}, ""
		r.BlockedClass, r.BlockedDirectory, r.BlockedCredentials = "", "", nil
		return r
	}
	if r.FirstFailedAt.IsZero() {
		r.FirstFailedAt = now
	}
	r.BlockedClass, r.BlockedDirectory, r.BlockedCredentials = f.class, f.directory, slices.Clone(f.credentials)
	r.LastError = oneLine(f.lastError)
	r.Step = string(f.call)
	if f.commandEnded {
		r.CommandID = ""
	}
	r.NextTryAt = now.Add(retryDelay(r.Attempts))
	if f.retryAt.After(now) {
		r.NextTryAt = f.retryAt
	}
	return r
}

// oneLine returns s with every control character replaced by a space, cut to at most maxLastError bytes at a
// character boundary.
func oneLine(s string) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
	if len(s) <= maxLastError {
		return s
	}
	cut := maxLastError
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
