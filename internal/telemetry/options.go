package telemetry

import (
	"errors"
	"time"
)

// ModuleName is the name of the module in configuration and logs.
const ModuleName = "telemetry"

// Options are the settings of the module. There are no defaults; host supplies every value.
type Options struct {
	// RawEventRetention is how long raw events are kept.
	RawEventRetention time.Duration
	// CommandTextLimit is the most bytes of a command's text that are kept.
	CommandTextLimit int
	// QueueLimit is the capacity of the receive queue in events.
	QueueLimit int
	// RequestSizeLimit is the largest accepted request body in bytes.
	RequestSizeLimit int64
}

// Validate requires every setting to be positive and reports every problem.
func (o Options) Validate() error {
	var errs []error
	if o.RawEventRetention <= 0 {
		errs = append(errs, errors.New("telemetry: RawEventRetention must be positive"))
	}
	if o.CommandTextLimit <= 0 {
		errs = append(errs, errors.New("telemetry: CommandTextLimit must be positive"))
	}
	if o.QueueLimit <= 0 {
		errs = append(errs, errors.New("telemetry: QueueLimit must be positive"))
	}
	if o.RequestSizeLimit <= 0 {
		errs = append(errs, errors.New("telemetry: RequestSizeLimit must be positive"))
	}
	return errors.Join(errs...)
}
