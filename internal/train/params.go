package train

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// ErrInvalidRequest marks a request or value that is malformed in itself.
// It is a caller defect: nothing is changed and retrying does not help.
var ErrInvalidRequest = errors.New("train: invalid request")

var credentialName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Params are a project's train parameters.
// An empty BasicCheckCommand means the project runs no basic check.
type Params struct {
	BasicCheckCommand string
	BuildCredentials  []string
	MaxSegments       int
	CheckPollInterval time.Duration
	MaxCheckRetries   int
	MaxLocalFailures  int
	StepTimeout       time.Duration
	FailureDeadline   time.Duration
}

// DefaultParams returns the parameters in effect before a project's first SetParams.
func DefaultParams() Params {
	return Params{
		MaxSegments:       8,
		CheckPollInterval: 20 * time.Second,
		MaxCheckRetries:   2,
		MaxLocalFailures:  3,
		StepTimeout:       30 * time.Minute,
		FailureDeadline:   30 * time.Minute,
	}
}

// Validate returns nil, or an error wrapping ErrInvalidRequest that names every offending field.
func (p Params) Validate() error {
	var bad []string
	if strings.ContainsRune(p.BasicCheckCommand, 0) {
		bad = append(bad, "BasicCheckCommand contains a NUL byte")
	}
	seen := make(map[string]bool, len(p.BuildCredentials))
	for _, name := range p.BuildCredentials {
		if !credentialName.MatchString(name) {
			bad = append(bad, fmt.Sprintf("BuildCredentials: %q is not a valid name", name))
			continue
		}
		if seen[name] {
			bad = append(bad, fmt.Sprintf("BuildCredentials: %q appears more than once", name))
		}
		seen[name] = true
	}
	if p.MaxSegments < 1 {
		bad = append(bad, "MaxSegments must be at least 1")
	}
	if p.CheckPollInterval <= 0 {
		bad = append(bad, "CheckPollInterval must be greater than 0")
	}
	if p.MaxCheckRetries < 0 {
		bad = append(bad, "MaxCheckRetries must be at least 0")
	}
	if p.MaxLocalFailures < 1 {
		bad = append(bad, "MaxLocalFailures must be at least 1")
	}
	if p.StepTimeout <= 0 {
		bad = append(bad, "StepTimeout must be greater than 0")
	}
	if p.FailureDeadline <= 0 {
		bad = append(bad, "FailureDeadline must be greater than 0")
	}
	if len(bad) == 0 {
		return nil
	}
	return fmt.Errorf("%w: params: %s", ErrInvalidRequest, strings.Join(bad, "; "))
}
