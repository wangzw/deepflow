package intake

import (
	"context"
	"fmt"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// MaxEntries is the largest page an EntryRange asks for and the most entry
// numbers it rereads.
const MaxEntries = 200

// Conversations is what dashboard calls to keep and read conversations
// (design-intake "外部接口契约").
//
// Every method takes the tenant from ctx and returns the speed
// tenant.ErrNoTenantInContext error unchanged when there is none. List and
// ReadEntries run in the caller's read-only transaction tx; a nil tx makes
// them open one with dbtx.ReadOnly. Create, Say and Discard open their own
// write transaction and take none. All methods are safe for concurrent use.
//
// The embedded Waiter reports one sequence per process. It is bumped after
// every commit that changed an intake table and whenever a live reply grows
// (design-dashboard "等变化"); it carries no tenant and no content.
//
// A repeat of a request with a known key is never an error. Other errors are
// failures and are returned as they come.
type Conversations interface {
	changeseq.Waiter

	// Create registers a conversation. The same Key in the tenant returns the
	// first conversation, whatever Project says. ErrProjectNotRegistered when
	// a non-empty Project is unknown.
	Create(ctx context.Context, req CreateRequest) (ids.ConversationID, error)

	// List returns the conversations that are not discarded, discarding ones
	// included, newest ActiveAt first. A non-empty project gives that
	// project's conversations and the global ones; an empty project gives all.
	List(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]ConversationSummary, error)

	// ReadEntries returns the entries selected by r, see EntryRange.
	// ErrConversationNotFound when the tenant has no such conversation.
	ReadEntries(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, r EntryRange) (EntryPage, error)

	// ReadLive returns the part of the reply being written that starts at
	// from. Run of the result is empty when no run of the conversation is
	// producing output. When from.Run is not the current run, the result
	// starts at 0 of the current run. Positions count UTF-16 code units.
	ReadLive(ctx context.Context, conv ids.ConversationID, from LivePosition) (LiveReply, error)

	// Say registers user words. The same Key in the conversation returns the
	// first entry. ErrConversationDiscarded when the conversation is being or
	// has been discarded.
	Say(ctx context.Context, req SayRequest) (Entry, error)

	// Discard discards the conversation and returns its state after the call:
	// StateDiscarding, or StateDiscarded for a conversation that never started
	// a session. A repeat, with the same key or another, returns the current
	// state.
	Discard(ctx context.Context, conv ids.ConversationID, key ids.IdempotencyKey) (ConversationState, error)
}

// CreateRequest asks for a new conversation.
type CreateRequest struct {
	Key ids.IdempotencyKey
	// Project is empty for a global conversation.
	Project ids.ProjectID
}

// Validate returns an error that wraps ErrInvalidRequest and names the field
// when the request is malformed.
func (r CreateRequest) Validate() error {
	if _, err := ids.ParseKey(string(r.Key)); err != nil {
		return fmt.Errorf("%w: key: %w", ErrInvalidRequest, err)
	}
	if r.Project != "" {
		if _, err := ids.Parse[ids.ProjectID](string(r.Project)); err != nil {
			return fmt.Errorf("%w: project: %w", ErrInvalidRequest, err)
		}
	}
	return nil
}

// SayRequest carries user words.
type SayRequest struct {
	Conversation ids.ConversationID
	Key          ids.IdempotencyKey
	Text         string
}

// Validate returns an error that wraps ErrInvalidRequest and names the field
// when the request is malformed.
func (r SayRequest) Validate() error {
	if _, err := ids.Parse[ids.ConversationID](string(r.Conversation)); err != nil {
		return fmt.Errorf("%w: conversation: %w", ErrInvalidRequest, err)
	}
	if _, err := ids.ParseKey(string(r.Key)); err != nil {
		return fmt.Errorf("%w: key: %w", ErrInvalidRequest, err)
	}
	if strings.TrimSpace(r.Text) == "" {
		return fmt.Errorf("%w: text: empty", ErrInvalidRequest)
	}
	return nil
}

// EntryRange selects entries of a conversation in exactly one of three forms.
//
//   - Tail: the newest Limit entries.
//   - Before > 0: the newest Limit entries numbered below Before.
//   - Otherwise: the oldest Limit entries numbered above After (After may
//     be 0).
//
// Limit is 1 to MaxEntries. Reread lists at most MaxEntries numbers that are
// returned in addition to the range; unknown numbers are ignored.
type EntryRange struct {
	Tail   bool
	Before EntryNo
	After  EntryNo
	Limit  int
	Reread []EntryNo
}

// Validate returns an error that wraps ErrInvalidRequest and names the field
// when the range is malformed.
func (r EntryRange) Validate() error {
	if r.Before < 0 {
		return fmt.Errorf("%w: before: negative", ErrInvalidRequest)
	}
	if r.After < 0 {
		return fmt.Errorf("%w: after: negative", ErrInvalidRequest)
	}
	forms := 0
	if r.Tail {
		forms++
	}
	if r.Before > 0 {
		forms++
	}
	if r.After > 0 {
		forms++
	}
	if forms > 1 {
		return fmt.Errorf("%w: tail, before and after: give one form only", ErrInvalidRequest)
	}
	if r.Limit < 1 || r.Limit > MaxEntries {
		return fmt.Errorf("%w: limit: %d, want 1 to %d", ErrInvalidRequest, r.Limit, MaxEntries)
	}
	if len(r.Reread) > MaxEntries {
		return fmt.Errorf("%w: reread: %d numbers, at most %d", ErrInvalidRequest, len(r.Reread), MaxEntries)
	}
	return nil
}

// EntryPage is the result of ReadEntries.
type EntryPage struct {
	// Entries are ascending by No without duplicates: the range part and the
	// reread entries.
	Entries []Entry
	// Earlier is true when an entry exists below the lowest number of the
	// range part.
	Earlier bool
}

// LivePosition is where a reader of the live reply stands. From counts UTF-16
// code units.
type LivePosition struct {
	Run  ids.RunID
	From int
}

// LiveReply is the text of the reply being written, from position From of
// Run, in UTF-16 code units.
type LiveReply struct {
	Run  ids.RunID
	From int
	Text string
}
