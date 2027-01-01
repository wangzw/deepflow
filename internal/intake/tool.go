package intake

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
	speedhttp "github.com/vislake/speed/pkg/http"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// MCPServerName is the name of the one MCP server every tool is exported to.
const MCPServerName = "deepflow"

const mcpServer = MCPServerName

// maxToolKeyLen is the longest key a tool accepts: the conversation's
// identifier, a colon and the key must fit the 255 bytes of an
// ids.IdempotencyKey.
const maxToolKeyLen = 218

var toolID = regexp.MustCompile(`^(query|session|control)_[a-z][a-z0-9_]*$`)

// tool is one MCP tool: its operation, the handler that serves it and who may
// call it. Its method and path come from the operation's descriptor; paths are
// /api/tools/intake/<group>/<name>, a convention that is not checked.
type tool struct {
	ID        string
	Operation speedhttp.Declared
	Handler   gin.HandlerFunc
	Audience  Audience
}

// newTool is the only way to build a tool. The handler it builds asks g to
// admit the call first and does not call handle when that fails; it calls
// finish after handle; every error leaves through toolFailure.
//
// It panics when op is not exported as a tool to mcpServer alone, or when its
// ID does not match ^(query|session|control)_[a-z][a-z0-9_]*$.
func newTool[In, Out any](
	g toolGuard,
	op speedhttp.Operation[In, Out],
	aud Audience,
	handle func(ctx context.Context, c Caller, in In) (Out, error),
) tool {
	if op.Tool == nil {
		panic(fmt.Sprintf("intake: operation %q is not exported as a tool", op.ID))
	}
	if !slices.Equal(op.Tool.Servers, []string{mcpServer}) {
		panic(fmt.Sprintf("intake: operation %q is exported to %v, want only %q", op.ID, op.Tool.Servers, mcpServer))
	}
	if !toolID.MatchString(op.ID) {
		panic(fmt.Sprintf("intake: tool id %q does not match %s", op.ID, toolID))
	}
	id := op.ID
	handler := op.Handle(func(ctx context.Context, in In) (Out, error) {
		var zero Out
		c, err := g.admit(ctx, id, aud)
		if err != nil {
			return zero, toolFailure(err)
		}
		out, err := handle(ctx, c, in)
		g.finish(ctx, c, id, err)
		if err != nil {
			return zero, toolFailure(err)
		}
		return out, nil
	})
	return tool{ID: id, Operation: op, Handler: handler, Audience: aud}
}

var errDuplicateTool = errors.New("intake: duplicate tool")

// toolRegistry collects the tools of every group. The assembly adds them all
// and routes each handler on the tools endpoint.
type toolRegistry struct {
	tools []tool
}

// add registers ts. It refuses a tool whose ID, or whose method and path, is
// already registered or repeats within ts; the error wraps errDuplicateTool
// and nothing is registered.
func (r *toolRegistry) add(ts ...tool) error {
	seenIDs := map[string]bool{}
	routes := map[string]bool{}
	for _, t := range r.tools {
		seenIDs[t.ID] = true
		routes[routeOf(t)] = true
	}
	for _, t := range ts {
		route := routeOf(t)
		if seenIDs[t.ID] {
			return fmt.Errorf("%w: id %q", errDuplicateTool, t.ID)
		}
		if routes[route] {
			return fmt.Errorf("%w: route %s", errDuplicateTool, route)
		}
		seenIDs[t.ID] = true
		routes[route] = true
	}
	r.tools = append(r.tools, ts...)
	return nil
}

// all returns the registered tools sorted by ID.
func (r *toolRegistry) all() []tool {
	out := slices.Clone(r.tools)
	slices.SortFunc(out, func(a, b tool) int { return strings.Compare(a.ID, b.ID) })
	return out
}

func routeOf(t tool) string {
	d := t.Operation.Descriptor()
	return d.Method + " " + d.Path
}

// toolFailures returns the failure responses every tool operation declares
// with http.Failures: 401 and 422 for both audiences, and 403 and 409 for
// AudienceAssistant.
func toolFailures(aud Audience) []speedhttp.Response {
	rs := []speedhttp.Response{
		speedhttp.ProblemResponseOf(http.StatusUnauthorized, "The request carries no recognised run.", problemNoCaller),
	}
	if aud == AudienceAssistant {
		rs = append(rs,
			speedhttp.ProblemResponseOf(http.StatusForbidden, "The caller is not an assistant session.", problemNotAssistant),
			speedhttp.ProblemResponseOf(http.StatusConflict, "The caller's conversation is being or has been discarded.", problemConversationDiscarded),
		)
	}
	return append(rs,
		speedhttp.ProblemResponseOf(http.StatusUnprocessableEntity, "The request is invalid.", problemInvalidRequest),
	)
}

const (
	problemNoCaller              = "intake.no-caller"
	problemNotAssistant          = "intake.not-assistant"
	problemConversationDiscarded = "intake.conversation-discarded"
	problemInvalidRequest        = "intake.invalid-request"
)

// toolFailure maps the errors of a tool call to the problems its operation
// declares: ErrNoCaller 401, ErrNotAssistant 403, ErrConversationDiscarded
// 409 and ErrInvalidRequest 422, each as an http.Fault. Any other error is
// returned unchanged and nil stays nil.
func toolFailure(err error) error {
	var status int
	var typ string
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrNoCaller):
		status, typ = http.StatusUnauthorized, problemNoCaller
	case errors.Is(err, ErrNotAssistant):
		status, typ = http.StatusForbidden, problemNotAssistant
	case errors.Is(err, ErrConversationDiscarded):
		status, typ = http.StatusConflict, problemConversationDiscarded
	case errors.Is(err, ErrInvalidRequest):
		status, typ = http.StatusUnprocessableEntity, problemInvalidRequest
	default:
		return err
	}
	return speedhttp.Fault{Status: status, Type: typ, Detail: err.Error()}
}

// toolKey returns the key a tool passes to a lower module, "<conv>:<key>", so
// that one caller's key never collides across conversations. key must pass
// ids.ParseKey and be at most 218 bytes; failures wrap ErrInvalidRequest. A
// provider that takes no key is made idempotent by the control entry's key in
// intake's table instead.
func toolKey(conv ids.ConversationID, key string) (ids.IdempotencyKey, error) {
	if _, err := ids.ParseKey(key); err != nil {
		return "", fmt.Errorf("%w: key: %w", ErrInvalidRequest, err)
	}
	if len(key) > maxToolKeyLen {
		return "", fmt.Errorf("%w: key: %d bytes, at most %d", ErrInvalidRequest, len(key), maxToolKeyLen)
	}
	return ids.IdempotencyKey(string(conv) + ":" + key), nil
}
