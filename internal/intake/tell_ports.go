package intake

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// ErrTellUnknownSession is returned by TellFlow.Tell when flow manages no
// session with the requested identifier.
var ErrTellUnknownSession = errors.New("intake: flow manages no such session")

// TellFlow is the port to flow for words addressed to sessions other than
// assistant sessions, and for reading their answers. It is declared for the
// assembly, which implements it over flow's interface.
type TellFlow interface {
	// Waiter is flow's change sequence, raised after any commit that adds a
	// reply or a result change.
	changeseq.Waiter

	// Tell hands the words to a session flow manages and returns one of the
	// three results. The same key gives the same result. It is called outside
	// any transaction. It returns ErrTellUnknownSession when flow manages no
	// such session.
	Tell(ctx context.Context, req TellFlowRequest) (TellFlowResult, error)

	// Replies reads, in tx and in commit order, the answers to words handed
	// over by Tell, after the opaque position after (empty: from the start),
	// at most limit.
	Replies(ctx context.Context, tx *gorm.DB, after string, limit int) (TellReplyPage, error)

	// TellResults reads, in tx and in commit order, the later changes of Tell
	// results after the opaque position after, at most limit. It scans until
	// it has limit changes or reaches the stream's tail, so a page shorter
	// than limit means every record up to the tail was scanned.
	TellResults(ctx context.Context, tx *gorm.DB, after string, limit int) (TellResultPage, error)
}

// TellFlowRequest is one call of TellFlow.Tell.
type TellFlowRequest struct {
	// Key is "<conversation>:<key>".
	Key          ids.IdempotencyKey
	Conversation ids.ConversationID
	Session      ids.SessionID
	Text         string
	// Words are the user's words of the caller's run.
	Words string
}

// TellFlowResult is the outcome flow answers a tell with.
type TellFlowResult struct {
	Outcome TellOutcome
	Reason  string
}

// TellReply is an answer to words handed over by Tell.
type TellReply struct {
	// ID is unique per answer.
	ID string
	// Key is the key of the tell answered.
	Key ids.IdempotencyKey
	// Session is the answering session.
	Session ids.SessionID
	Item    ids.ItemID
	Text    string
	// Words is flow's copy of the words answered.
	Words string
	At    time.Time
}

// TellReplyPage is a page of replies. Next is the position after the last
// reply returned, equal to the requested position when there is none.
type TellReplyPage struct {
	Replies []TellReply
	Next    string
}

// TellResultChange is a later change of a Tell result.
type TellResultChange struct {
	Key     ids.IdempotencyKey
	Outcome TellOutcome
	Reason  string
	At      time.Time
}

// TellResultPage is a page of result changes. Next is the position after the
// last record scanned for the page, which may lie past the last change, so an
// empty page can advance it too.
type TellResultPage struct {
	Changes []TellResultChange
	Next    string
}
