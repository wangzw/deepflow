package telemetry

import (
	"context"
	"errors"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ReceivePath is the path of the receive address. The host mounts
// Receiver.Handler on it for POST; the OTLP logs endpoint given to sessions is
// the sandbox access address followed by this path.
const ReceivePath = "/otel/v1/logs"

// ErrNoCaller reports that the request carries no identified run.
var ErrNoCaller = errors.New("telemetry: request has no identified run")

// Caller is the run a request came from and the run's tenant.
type Caller struct {
	Tenant tenant.ID
	Run    ids.RunID
}

// Callers reads the caller that agent identified for the current request from
// the run token. The assembly implements it over agent's caller reader; it
// returns ErrNoCaller when the request carries no identified run.
type Callers interface {
	CallerOf(ctx context.Context) (Caller, error)
}
