package runtoken

import (
	"context"
	"errors"

	"github.com/vislake/speed/pkg/authn"
	"github.com/vislake/speed/pkg/clock"

	"github.com/wangzw/deepflow/internal/agent"
)

// VerifierName is the name of the backend that verifies run tokens; the gateway
// stamps it on the identity as its backend.
const VerifierName = "agent-run"

const accountPrefix = "run."

const (
	attrSession      = "deepflow.session"
	attrKind         = "deepflow.kind"
	attrProject      = "deepflow.project"
	attrItem         = "deepflow.item"
	attrSubmission   = "deepflow.submission"
	attrReport       = "deepflow.report"
	attrConversation = "deepflow.conversation"
)

var (
	errMalformed = errors.New("the credential is not shaped as a run token")
	errUnknown   = errors.New("no run holds this credential")
	errEnded     = errors.New("the run of this credential has ended")
)

// lookupError is the cause of an Unavailable verdict. The gateway logs its
// text, so the text names only the class of the failure, never the lookup
// error's own text.
type lookupError struct{ err error }

func (e lookupError) Error() string {
	switch {
	case errors.Is(e.err, context.Canceled):
		return "looking up the run of a credential: the request was cancelled"
	case errors.Is(e.err, context.DeadlineExceeded):
		return "looking up the run of a credential: the deadline passed"
	default:
		return "looking up the run of a credential: the store failed"
	}
}

func (e lookupError) Unwrap() error { return e.err }

// Lookup finds the run whose token has the given digest, across tenants; ctx
// need not carry a tenant. It returns agent.ErrUnknownRun when no run has the
// digest. Its errors never include the digest or a token. agent's store
// satisfies it.
type Lookup interface {
	IdentifyToken(ctx context.Context, digest string) (agent.Caller, error)
}

// Verifier is the speed authentication backend for the agent.RunScheme scheme.
// It logs nothing and is safe for concurrent use.
type Verifier struct {
	lookup Lookup
	clock  clock.Clock
}

var (
	_ authn.Verifier   = (*Verifier)(nil)
	_ authn.Challenger = (*Verifier)(nil)
)

// NewVerifier returns a verifier that finds runs through l and takes the time
// of authentication from clk. Neither may be nil.
func NewVerifier(l Lookup, clk clock.Clock) *Verifier {
	return &Verifier{lookup: l, clock: clk}
}

// Name returns VerifierName.
func (*Verifier) Name() string { return VerifierName }

// Accepts claims the agent.RunScheme scheme and the account prefix "run.",
// with no cookie, impersonation or SSO.
func (*Verifier) Accepts() authn.Accepts {
	return authn.Accepts{Schemes: []string{agent.RunScheme}, Accounts: accountPrefix}
}

// Verify answers for one run token. A value not shaped as a token is Denied
// without a lookup; a digest no run holds and a run with an outcome are
// Denied; an ended ctx and any other lookup error are Unavailable. A live run
// is Authenticated with account "run." plus the run, method client secret,
// single-factor assurance, the clock's time, the run's tenant as the bound
// tenant, and the session, kind and non-empty owner fields as attributes.
func (v *Verifier) Verify(ctx context.Context, c authn.Credential) authn.Verdict {
	if !ValidShape(c.Value) {
		return authn.Denied(errMalformed)
	}
	if err := ctx.Err(); err != nil {
		return authn.Unavailable(lookupError{err: err})
	}
	caller, err := v.lookup.IdentifyToken(ctx, Digest(c.Value))
	switch {
	case errors.Is(err, agent.ErrUnknownRun):
		return authn.Denied(errUnknown)
	case err != nil:
		return authn.Unavailable(lookupError{err: err})
	case !caller.Live:
		return authn.Denied(errEnded)
	}
	return authn.Authenticated(authn.Principal{
		Account:     authn.AccountID(accountPrefix + string(caller.Run)),
		Methods:     []authn.Method{authn.MethodClientSecret},
		Assurance:   authn.AssuranceSingle,
		AuthTime:    v.clock.Now(),
		BoundTenant: string(caller.Tenant),
		Attributes:  attributes(caller),
	})
}

// Challenge returns the agent.RunScheme challenge for realm, which the
// gateway passes already escaped, whether or not a credential was refused.
func (*Verifier) Challenge(realm string, _ bool) []string {
	return []string{agent.RunScheme + ` realm="` + realm + `"`}
}

func attributes(c agent.Caller) map[string]string {
	m := map[string]string{
		attrSession: string(c.Session),
		attrKind:    string(c.Kind),
	}
	for key, value := range map[string]string{
		attrProject:      string(c.Owner.Project),
		attrItem:         string(c.Owner.Item),
		attrSubmission:   string(c.Owner.Submission),
		attrReport:       string(c.Owner.Report),
		attrConversation: string(c.Owner.Conversation),
	} {
		if value != "" {
			m[key] = value
		}
	}
	return m
}
