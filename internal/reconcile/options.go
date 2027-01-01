package reconcile

import (
	"errors"
	"fmt"
	"time"
)

// Options are the settings of the reconcile module, taken from the host's
// configuration.
type Options struct {
	// CheckInterval is the period of the checks and of the alive records.
	CheckInterval time.Duration
	// LeftoverSandboxGrace is how long a sandbox no session or run references
	// is left alone before it is destroyed.
	LeftoverSandboxGrace time.Duration
	// AssistantSilentFor is how long a global assistant's run may have no
	// output.
	AssistantSilentFor time.Duration
	// AssistantStopGrace is how long a global assistant's run may take to exit
	// after it was told to stop.
	AssistantStopGrace time.Duration
}

// Validate returns an error naming every field that is not positive.
func (o Options) Validate() error {
	var errs []error
	for _, f := range []struct {
		name string
		d    time.Duration
	}{
		{"CheckInterval", o.CheckInterval},
		{"LeftoverSandboxGrace", o.LeftoverSandboxGrace},
		{"AssistantSilentFor", o.AssistantSilentFor},
		{"AssistantStopGrace", o.AssistantStopGrace},
	} {
		if f.d <= 0 {
			errs = append(errs, fmt.Errorf("reconcile: option %s %v is not positive", f.name, f.d))
		}
	}
	return errors.Join(errs...)
}
