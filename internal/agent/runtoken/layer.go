package runtoken

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/authn"
	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// LayerName is the name of the layer Layer returns.
const LayerName = "agent.run-tenant"

// ProblemNoCaller is the problem type of the 401 answered to a request that
// carries no recognised run.
const ProblemNoCaller = "agent.no-caller"

// The other problem types the layer answers with.
const (
	problemTenantNotFound    = "agent.tenant-not-found"
	problemTenantUnavailable = "agent.tenant-unavailable"
)

// Enterer enters a tenant by its identifier, returning ErrInvalidTenant,
// ErrTenantDisabled or ErrTenantDeleted of speed's tenant package for a tenant
// it does not serve. speed's tenant.Catalog satisfies it.
type Enterer interface {
	Enter(ctx context.Context, id tenant.ID) (context.Context, error)
}

// Layer returns the identify-stage layer that runs inside the authentication
// gateway and enters the run's tenant through e. It answers 401 problem
// agent.no-caller when the request has no identity verified by VerifierName,
// the identity has no bound tenant or its account is not "run." followed by a
// run; 404 problem agent.tenant-not-found when e refuses the tenant as not
// served; and 503 problem agent.tenant-unavailable for any other error of e.
// Otherwise the next handler runs in the tenant, and CallerOf reads the
// caller from its context.
func Layer(e Enterer) speedhttp.Middleware {
	return speedhttp.Middleware{
		Name:    LayerName,
		Stage:   speedhttp.StageIdentify,
		After:   []core.Token{(*authn.Gate)(nil)},
		Handler: func(c *gin.Context) { enter(c, e) },
	}
}

func enter(c *gin.Context, e Enterer) {
	caller, ok := callerOfIdentity(c.Request.Context())
	if !ok {
		speedhttp.Fail(c, speedhttp.Problem{
			Status: http.StatusUnauthorized,
			Type:   ProblemNoCaller,
			Detail: "the request carries no verified run token",
		})
		return
	}
	ctx, err := e.Enter(c.Request.Context(), caller.Tenant)
	switch {
	case errors.Is(err, tenant.ErrInvalidTenant), errors.Is(err, tenant.ErrTenantDisabled), errors.Is(err, tenant.ErrTenantDeleted):
		speedhttp.Fail(c, speedhttp.Problem{
			Status: http.StatusNotFound,
			Type:   problemTenantNotFound,
			Detail: "the run's tenant is not served",
			Cause:  err,
		})
		return
	case err != nil:
		speedhttp.Fail(c, speedhttp.Problem{
			Status: http.StatusServiceUnavailable,
			Type:   problemTenantUnavailable,
			Detail: "the run's tenant cannot be entered now; try again later",
			Cause:  err,
		})
		return
	}
	c.Request = c.Request.WithContext(withCaller(ctx, caller))
	c.Next()
}

// callerOfIdentity builds the live caller from the gateway's identity. Only an
// identity verified by VerifierName is read: its attributes are the ones
// Verify wrote.
func callerOfIdentity(ctx context.Context) (agent.Caller, bool) {
	id, ok := authn.FromContext(ctx)
	if !ok || id.Backend() != VerifierName {
		return agent.Caller{}, false
	}
	bound, ok := id.BoundTenant()
	if !ok || bound == "" {
		return agent.Caller{}, false
	}
	run, ok := strings.CutPrefix(string(id.Account()), accountPrefix)
	if !ok || run == "" {
		return agent.Caller{}, false
	}
	attr := func(key string) string {
		v, _ := id.Attribute(key)
		return v
	}
	return agent.Caller{
		Tenant:  tenant.ID(bound),
		Run:     ids.RunID(run),
		Session: ids.SessionID(attr(attrSession)),
		Kind:    agent.SessionKind(attr(attrKind)),
		Owner: agent.Owner{
			Project:      ids.ProjectID(attr(attrProject)),
			Item:         ids.ItemID(attr(attrItem)),
			Submission:   ids.SubmissionID(attr(attrSubmission)),
			Report:       ids.ReportID(attr(attrReport)),
			Conversation: ids.ConversationID(attr(attrConversation)),
		},
		Live: true,
	}, true
}
