package dashboard

import (
	"context"
	"fmt"
	nethttp "net/http"

	"github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// stream serves the event stream of the dashboard: one shared reader per
// tenant and project and one connection per request.
type stream struct {
	hubs *hubRegistry
}

// newStream returns the stream of cfg. It fails with the error of
// streamConfig.validate, which names every problem. The stream needs no stop
// call: a shared reader ends with its last connection and a connection ends
// with its request or with draining.
func newStream(cfg streamConfig) (*stream, error) {
	cfg, err := cfg.validate()
	if err != nil {
		return nil, err
	}
	return &stream{hubs: newHubRegistry(cfg)}, nil
}

// streamParams are the optional query parameters of the stream.
type streamParams struct {
	Project      string `query:"project"`
	Conversation string `query:"conversation"`
}

var streamResponses = []http.Response{
	{
		Status:      nethttp.StatusOK,
		Description: "The event stream: snapshot, update and ping events, and the events of the open conversation.",
		Headers:     []http.Header{{Name: "Cache-Control", Description: "The stream is never cached.", Value: "no-store"}},
		Body:        &http.Body{MediaType: "text/event-stream"},
	},
	http.ProblemResponseOf(nethttp.StatusUnprocessableEntity, "The project or the conversation is not an identifier.", ProblemInvalidRequest),
}

// route returns the route of OpDashboardStream for Routes.Add. The request
// context must carry the tenant.
func (s *stream) route() Route {
	op := http.NewReplyOperation[streamParams](OpDashboardStream, nethttp.MethodGet, PathStream,
		"Stream the dashboard",
		"Sends a snapshot of every block, then an update whenever a block changes and a ping after a quiet period. "+
			"With project the blocks are narrowed to it; with conversation the snapshot carries that conversation "+
			"and the stream its new events.",
		nil, streamResponses, http.Public())
	return Route{Operation: op, Handler: op.Handle(s.handle)}
}

func (s *stream) handle(ctx context.Context, in streamParams, _ *http.Meta) (http.Reply, error) {
	if _, ok := tenant.FromContext(ctx); !ok {
		return nil, fmt.Errorf("dashboard: stream: %w", tenant.ErrNoTenantInContext)
	}
	var project ids.ProjectID
	var conv ids.ConversationID
	var err error
	if in.Project != "" {
		if project, err = ids.Parse[ids.ProjectID](in.Project); err != nil {
			return nil, invalidParameter("project", err)
		}
	}
	if in.Conversation != "" {
		if conv, err = ids.Parse[ids.ConversationID](in.Conversation); err != nil {
			return nil, invalidParameter("conversation", err)
		}
	}
	return http.SSEReply(nethttp.StatusOK, func(w *http.SSEWriter) error {
		drained, cancel := http.DrainContext(ctx)
		defer cancel()
		return serveConn(drained, s.hubs, w, project, conv)
	}), nil
}

func invalidParameter(name string, err error) error {
	return http.Fault{
		Status: nethttp.StatusUnprocessableEntity,
		Type:   ProblemInvalidRequest,
		Detail: fmt.Sprintf("the parameter %s is not an identifier: %v", name, err),
	}
}
