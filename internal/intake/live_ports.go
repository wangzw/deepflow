package intake

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// LiveOutputs gives intake the live output of an assistant run. The adapter
// that implements it lives outside this package, so that intake knows nothing
// of the session runtime behind it.
type LiveOutputs interface {
	// LiveOutput returns the items of run after item position from. Positions
	// count from 0 and are the same after a service restart. With wait set and
	// nothing new, it returns when items arrive, the run ends or ctx ends.
	// The tenant comes from ctx. It returns ErrLiveOutputGone when the run has
	// no live output and ctx's error when ctx is cancelled; any other error is
	// transient and the caller asks again from the same position.
	LiveOutput(ctx context.Context, run ids.RunID, from int64, wait bool) (LiveBatch, error)
}

// LiveBatch is one answer of LiveOutputs.
type LiveBatch struct {
	// Items are the items from the asked position on, in order.
	Items []LiveItem
	// Next is the item position to ask from next.
	Next int64
	// Ended is true when the run has ended and every item has been returned.
	Ended bool
}

// LiveItemKind tells what a LiveItem holds.
type LiveItemKind string

const (
	// LiveItemText is a fragment of the reply text, to be appended.
	LiveItemText LiveItemKind = "text"
	// LiveItemToolCall is a tool call whose input is complete.
	LiveItemToolCall LiveItemKind = "tool_call"
)

// LiveItem is one step of a running reply.
type LiveItem struct {
	Kind LiveItemKind
	// Text is the fragment of a LiveItemText item.
	Text string
	// Tool is the tool's own name, as its server registered it.
	Tool string
	// Server is the MCP server of the tool; empty for a built-in tool.
	Server string
	// Input is the complete input of the tool call.
	Input json.RawMessage
}

// ErrLiveOutputGone means the run has no live output, now or ever. Following
// the run stops.
var ErrLiveOutputGone = errors.New("intake: no live output for the run")
