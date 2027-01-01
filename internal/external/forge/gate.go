package forge

import (
	"context"
	"time"
)

// TokenSource holds the forge token in memory and obtains it from the host
// command. Failures wrap external.ErrTokenInvalid with a
// *external.TokenError whose Failure is external.TokenUnobtainable.
type TokenSource interface {
	// Token returns the token held in memory, running the host command when
	// none is held.
	Token(ctx context.Context, forgeURL string) (string, error)
	// Refresh always runs the host command, at the start of a round.
	// Concurrent calls share one run.
	Refresh(ctx context.Context, forgeURL string) (string, error)
}

// Gate admits requests to a forge. It keeps one state per forge, account-wide.
type Gate interface {
	// Admit is called before every request. It returns nil, or an error
	// wrapping external.ErrRateLimited or external.ErrTokenInvalid.
	Admit(ctx context.Context, forgeURL string) error
	// Report is called after every reply.
	Report(forgeURL string, r Reply)
	// State returns the gate's current state for the forge.
	State(forgeURL string) GateState
}

// Reply is what the gate learns from one reply of the forge.
type Reply struct {
	// Quota is the quota the reply states, nil when it states none.
	Quota *Quota
	// Limited is true when the forge refused the request for rate.
	Limited bool
	// ResumeAt is when requests may resume, when Limited and the forge says.
	ResumeAt time.Time
	// TokenRejected is true when the forge refused the token.
	TokenRejected bool
}

// Quota is the request quota of a reply.
type Quota struct {
	Remaining, Limit int
	Reset            time.Time
}

// GateMode is the mode of a Gate.
type GateMode string

// The gate modes.
const (
	GateAvailable    GateMode = "available"
	GateTight        GateMode = "tight"
	GatePaused       GateMode = "paused"
	GateTokenInvalid GateMode = "token-invalid"
)

// Valid reports whether m is one of the listed modes.
func (m GateMode) Valid() bool {
	switch m {
	case GateAvailable, GateTight, GatePaused, GateTokenInvalid:
		return true
	}
	return false
}

// GateState is the state of a Gate for one forge.
type GateState struct {
	Mode GateMode
	// ResumeAt is when a paused gate admits requests again.
	ResumeAt time.Time
}
