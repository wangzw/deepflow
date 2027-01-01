// Package writes is the write side of the GitHub forge: it sends the write
// operations of forge.Writer to GitHub and verifies whether they took effect.
package writes

import (
	"context"
	"fmt"
	"net/url"

	"github.com/vislake/speed/pkg/clock"

	"github.com/wangzw/deepflow/internal/external"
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

var _ forge.Writer = (*Writer)(nil)

// Apply sends op once. The operation and the repository path are checked
// first; an invalid one gives an error wrapping external.ErrInvalid and
// sends nothing.
func (w *Writer) Apply(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	if err := checkOp(repo, op); err != nil {
		return forge.Outcome{}, err
	}
	switch op.Kind {
	case forge.OpOpenIssue:
		return w.applyOpenIssue(ctx, repo, op)
	case forge.OpCloseIssue:
		return w.applyCloseIssue(ctx, repo, op)
	case forge.OpReopenIssue:
		return w.applyReopenIssue(ctx, repo, op)
	case forge.OpLinkSubIssue:
		return w.applyLinkSubIssue(ctx, repo, op)
	case forge.OpUnlinkSubIssue:
		return w.applyUnlinkSubIssue(ctx, repo, op)
	case forge.OpStartCheck:
		return w.applyStartCheck(ctx, repo, op)
	case forge.OpRetryCheck:
		return w.applyRetryCheck(ctx, repo, op)
	case forge.OpRetryBranchCheck:
		return w.applyRetryBranchCheck(ctx, repo, op)
	case forge.OpCancelCheck:
		return w.applyCancelCheck(ctx, repo, op)
	case forge.OpCloseCheckRequest:
		return w.applyCloseCheckRequest(ctx, repo, op)
	case forge.OpFastForward:
		return w.applyFastForward(ctx, repo, op)
	case forge.OpDeleteBranch:
		return w.applyDeleteBranch(ctx, repo, op)
	}
	return forge.Outcome{}, unknownKind(op.Kind)
}

// Verify looks at GitHub to see whether op took effect, as forge.Writer
// describes. The operation and the repository path are checked first, as in
// Apply.
func (w *Writer) Verify(ctx context.Context, repo forge.Repo, op forge.Op, sent *forge.Sent) (forge.Verdict, error) {
	if err := checkOp(repo, op); err != nil {
		return forge.Verdict{}, err
	}
	switch op.Kind {
	case forge.OpOpenIssue:
		return w.verifyOpenIssue(ctx, repo, op, sent)
	case forge.OpCloseIssue:
		return w.verifyCloseIssue(ctx, repo, op)
	case forge.OpReopenIssue:
		return w.verifyReopenIssue(ctx, repo, op)
	case forge.OpLinkSubIssue:
		return w.verifyLinkSubIssue(ctx, repo, op)
	case forge.OpUnlinkSubIssue:
		return w.verifyUnlinkSubIssue(ctx, repo, op)
	case forge.OpStartCheck:
		return w.verifyStartCheck(ctx, repo, op)
	case forge.OpRetryCheck:
		return w.verifyRetryCheck(ctx, repo, op, sent)
	case forge.OpRetryBranchCheck:
		return w.verifyRetryBranchCheck(ctx, repo, op, sent)
	case forge.OpCancelCheck:
		return w.verifyCancelCheck(ctx, repo, op)
	case forge.OpCloseCheckRequest:
		return w.verifyCloseCheckRequest(ctx, repo, op)
	case forge.OpFastForward:
		return w.verifyFastForward(ctx, repo, op)
	case forge.OpDeleteBranch:
		return w.verifyDeleteBranch(ctx, repo, op)
	}
	return forge.Verdict{}, unknownKind(op.Kind)
}

func checkOp(repo forge.Repo, op forge.Op) error {
	if err := op.Validate(); err != nil {
		return err
	}
	_, err := parseRepo(repo)
	return err
}

func unknownKind(k forge.OpKind) error {
	return fmt.Errorf("%w: operation kind %q is not handled", external.ErrInvalid, string(k))
}
