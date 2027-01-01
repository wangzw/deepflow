// Package writes is the write side of the GitHub forge: it sends the write
// operations of forge.Writer to GitHub and verifies whether they took effect.
package writes

import (
	"context"
	"net/url"

	"github.com/vislake/speed/pkg/clock"

	"github.com/wangzw/deepflow/internal/external/forge"
)

// Transport sends requests to the GitHub REST API. A path is below the API
// root, starts with "/" and has its segments escaped already; the transport
// does not escape it again. Both methods return the HTTP status whenever a
// reply arrived (0 otherwise) and the body of a 2xx reply. Errors wrap the
// sentinels of package external: a write sent without a definite reply wraps
// external.ErrUnknown, and a refusal wraps external.ErrRejected with GitHub's
// message as the *external.RejectedError text.
type Transport interface {
	// Get reads path with query. With conditional set the transport sends
	// the cached validator of the exact URL, and a 304 returns status 304, no
	// body and a nil error; this package always passes false.
	Get(ctx context.Context, path string, query url.Values, conditional bool) (int, []byte, error)
	// Send sends one write request with method to path. The transport
	// encodes payload as the JSON request body, sends no body for a nil
	// payload and follows no redirect.
	Send(ctx context.Context, method, path string, payload any) (int, []byte, error)
}

// Writer sends write operations to GitHub and verifies them. It reads branch
// heads and issue lists through a forge.Reader and waits on a clock.Clock.
// It is safe for concurrent use and keeps no state between calls.
type Writer struct {
	transport Transport
	reader    forge.Reader
	clock     clock.Clock
}

// New returns a Writer that sends through t, reads through r and waits on c.
func New(t Transport, r forge.Reader, c clock.Clock) *Writer {
	return &Writer{transport: t, reader: r, clock: c}
}
