package host

import (
	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/deepflow/internal/telemetry"
	telemetryassembly "github.com/wangzw/deepflow/internal/telemetry/assembly"
)

// wireTelemetry returns the telemetry module with the settings of
// in.cfg.Telemetry and its receive route on the telemetry endpoint, or an
// error naming every setting that is not positive.
func wireTelemetry(in wireInput) ([]core.Module, error) {
	o := telemetryOptions(in.cfg.Telemetry)
	if err := o.Settings.Validate(); err != nil {
		return nil, err
	}
	return []core.Module{telemetryassembly.Module(o)}, nil
}

// telemetryOptions returns the telemetry module's options for c.
func telemetryOptions(c TelemetryConfig) telemetryassembly.Options {
	return telemetryassembly.Options{
		Settings: telemetry.Options{
			RawEventRetention: c.RawEventRetention,
			CommandTextLimit:  c.CommandTextLimit,
			QueueLimit:        c.QueueLimit,
			RequestSizeLimit:  c.RequestSizeLimit,
		},
		Endpoint: endpointTelemetry,
	}
}
