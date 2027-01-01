package stepkit

import "errors"

// ExitCode is the process exit status of a script step.
type ExitCode int

// Outcome codes shared by every subcommand. A caller treats a non-zero code outside this
// table as ExitStepError. Go's runtime exits with 2, the credential helper's retry
// exhaustion is 75, the shell uses 126 and 127, and 128 or above are signals, so none of
// them is an outcome. Codes a later step needs are added here, from 13 upward.
const (
	ExitOK          ExitCode = 0
	ExitStepError   ExitCode = 1
	ExitConflict    ExitCode = 10
	ExitNoChange    ExitCode = 11
	ExitCheckFailed ExitCode = 12
)

type codedError struct {
	code ExitCode
	err  error
}

func (e *codedError) Error() string { return e.err.Error() }
func (e *codedError) Unwrap() error { return e.err }

// Fail wraps err so that ExitCodeOf reports code. A nil err stays nil.
func Fail(code ExitCode, err error) error {
	if err == nil {
		return nil
	}
	return &codedError{code: code, err: err}
}

// ExitCodeOf maps an action's result to an exit code: nil is ExitOK, an error that carries
// a code gives that code, and any other error is ExitStepError.
func ExitCodeOf(err error) ExitCode {
	if err == nil {
		return ExitOK
	}
	var coded *codedError
	if errors.As(err, &coded) {
		return coded.code
	}
	return ExitStepError
}
