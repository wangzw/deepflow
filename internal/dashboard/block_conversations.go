package dashboard

import (
	"cmp"
	"context"
	"slices"

	"gorm.io/gorm"
)

type conversationsReader struct {
	db    *gorm.DB
	convs Conversations
}

// newConversationsReader returns the reader of the conversations block. It
// calls only Conversations.List. db is the handle a read opens its
// transaction on when it gets none.
func newConversationsReader(db *gorm.DB, c Conversations) (BlockReader, error) {
	var problems []string
	if db == nil {
		problems = append(problems, "nil db")
	}
	if c == nil {
		problems = append(problems, "nil conversations")
	}
	if err := joinProblems("dashboard: conversations reader", problems); err != nil {
		return nil, err
	}
	return &conversationsReader{db: db, convs: c}, nil
}

func (*conversationsReader) Name() BlockName { return BlockConversations }

// Read lists the conversations of the request's project, and the global ones,
// that are not discarded, latest activity first, then by id.
func (r *conversationsReader) Read(ctx context.Context, tx *gorm.DB, req ReadRequest) (BlockValue, error) {
	if err := checkTenant(ctx); err != nil {
		return nil, err
	}
	var got []ConversationSummary
	err := readIn(ctx, r.db, tx, func(tx *gorm.DB) error {
		var err error
		got, err = r.convs.List(ctx, tx, req.Project)
		return err
	})
	if err != nil {
		return nil, blockError(BlockConversations, err)
	}
	out := ConversationsBlock{Conversations: make([]ConversationSummary, 0, len(got))}
	for _, c := range got {
		if c.State == StateDiscarded {
			continue
		}
		if c.Stop != nil {
			stop := *c.Stop
			c.Stop = &stop
		}
		c.CreatedAt, c.ActiveAt = utc(c.CreatedAt), utc(c.ActiveAt)
		out.Conversations = append(out.Conversations, c)
	}
	slices.SortFunc(out.Conversations, func(a, b ConversationSummary) int {
		return cmp.Or(b.ActiveAt.Compare(a.ActiveAt), cmp.Compare(a.ID, b.ID))
	})
	return out, nil
}
