package intake

import (
	"context"
	"strconv"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

func (s *conversationService) entriesKind() intakeKind {
	return intakeKind{
		desc: querykind.Descriptor{
			Name:        ModuleName + ".entries",
			Module:      ModuleName,
			Description: "Entries of conversations: user words, replies, controls, tells and answers.",
			Tables:      []string{"intake_entries"},
			Fields: []querykind.Field{
				{Name: "conversation_id", Type: querykind.FieldID, Description: "Conversation the entry belongs to."},
				{Name: "no", Type: querykind.FieldInteger, Description: "Number of the entry in its conversation."},
				{Name: "seq", Type: querykind.FieldInteger, Description: "Registration order across the tenant."},
				{Name: "kind", Type: querykind.FieldString, Description: "Entry kind."},
				{Name: "created_at", Type: querykind.FieldTime, Description: "Registration time."},
				{Name: "updated_at", Type: querykind.FieldTime, Description: "Time of the last change."},
				{Name: "text", Type: querykind.FieldText, Description: "Words, reply text or question."},
				{Name: "key", Type: querykind.FieldString, Description: "Idempotency key of the request that registered it."},
				{Name: "delivery", Type: querykind.FieldString, Description: "How far user words got."},
				{Name: "from_conversation_id", Type: querykind.FieldID, Description: "Conversation that sent the words, empty for a person."},
				{Name: "run_id", Type: querykind.FieldID, Description: "Run that took the words or produced the reply."},
				{Name: "control", Type: querykind.FieldString, Description: "Control operation of a control entry."},
				{Name: "target", Type: querykind.FieldString, Description: "What the control applies to."},
				{Name: "words", Type: querykind.FieldText, Description: "Words attached to the control."},
				{Name: "outcome", Type: querykind.FieldString, Description: "Outcome of a control or tell."},
				{Name: "reason", Type: querykind.FieldText, Description: "Why the outcome is so."},
				{Name: "session_id", Type: querykind.FieldID, Description: "Session of a tell or answer."},
				{Name: "item_id", Type: querykind.FieldID, Description: "Ledger item of an answer."},
				{Name: "answers_no", Type: querykind.FieldInteger, Description: "Number of the entry an answer replies to."},
				{Name: "settled", Type: querykind.FieldBoolean, Description: "Whether no field will change any more."},
			},
			Filters: []querykind.Filter{
				{Name: "conversation", Type: querykind.FieldID, Description: "Only this conversation's entries."},
				{Name: "kind", Type: querykind.FieldString, Description: "Only entries of this kind.", Values: []string{
					string(EntryUser), string(EntryReply), string(EntryControl), string(EntryTell), string(EntryAnswer),
				}},
				{Name: "settled", Type: querykind.FieldBoolean, Description: "Only settled or only unsettled entries."},
			},
		},
		list: s.listEntryKind,
		get:  s.getEntryKind,
	}
}

func (s *conversationService) listEntryKind(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	conv, hasConv, err := filterID[ids.ConversationID](req.Filter, "conversation")
	if err != nil {
		return querykind.Page{}, err
	}
	kind, hasKind := filterString(req.Filter, "kind")
	settled, hasSettled := filterBool(req.Filter, "settled")
	scope := func(q *gorm.DB) *gorm.DB {
		if hasConv {
			q = q.Where("conversation_id = ?", conv)
		}
		if hasKind {
			q = q.Where("kind = ?", kind)
		}
		if hasSettled {
			q = q.Where("settled = ?", settled)
		}
		return q
	}
	var rows []entryRow
	var total int
	var next string
	err = dbtx.ReadOnly(ctx, s.c.DB, tx, func(tx *gorm.DB) error {
		var qerr error
		rows, total, next, qerr = queryPage[entryRow](tx, scope, "seq DESC", req)
		return qerr
	})
	if err != nil {
		return querykind.Page{}, err
	}
	page := querykind.Page{Items: make([]querykind.Summary, len(rows)), Total: total, Next: next}
	for i, r := range rows {
		page.Items[i] = querykind.Summary{
			ID:     entryID(r.ConversationID, r.No),
			Title:  conversationTitle(r.Text),
			Status: r.Kind,
			Time:   r.CreatedAt,
		}
	}
	return page, nil
}

func entryID(conv string, no int64) string {
	return conv + ":" + strconv.FormatInt(no, 10)
}

func (s *conversationService) getEntryKind(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	conv, rest, ok := strings.Cut(id, ":")
	if _, err := ids.Parse[ids.ConversationID](conv); !ok || err != nil {
		return nil, invalidFilter("entry identifier %q is not <conversation>:<no>", id)
	}
	no, ok := parseEntryNumber(rest)
	if !ok {
		return nil, invalidFilter("entry identifier %q: %q is not an entry number", id, rest)
	}
	var r entryRow
	err := dbtx.ReadOnly(ctx, s.c.DB, tx, func(tx *gorm.DB) error {
		var err error
		r, err = findOne[entryRow](tx, func(q *gorm.DB) *gorm.DB {
			return q.Where("conversation_id = ? AND no = ?", conv, no)
		})
		return err
	})
	if err != nil {
		return nil, err
	}
	return querykind.Record{
		"conversation_id":      r.ConversationID,
		"no":                   r.No,
		"seq":                  r.Seq,
		"kind":                 r.Kind,
		"created_at":           r.CreatedAt,
		"updated_at":           r.UpdatedAt,
		"text":                 r.Text,
		"key":                  r.Key,
		"delivery":             r.Delivery,
		"from_conversation_id": r.FromConversationID,
		"run_id":               r.RunID,
		"control":              r.Control,
		"target":               r.Target,
		"words":                r.Words,
		"outcome":              r.Outcome,
		"reason":               r.Reason,
		"session_id":           r.SessionID,
		"item_id":              r.ItemID,
		"answers_no":           r.AnswersNo,
		"settled":              r.Settled,
	}, nil
}

func (s *conversationService) positionsKind() intakeKind {
	return intakeKind{
		desc: querykind.Descriptor{
			Name:        ModuleName + ".positions",
			Module:      ModuleName,
			Description: "Positions up to which each source of changes was read.",
			Tables:      []string{"intake_positions"},
			Fields: []querykind.Field{
				{Name: "source", Type: querykind.FieldString, Description: "Name of the source of changes."},
				{Name: "position", Type: querykind.FieldString, Description: "Position read up to."},
				{Name: "updated_at", Type: querykind.FieldTime, Description: "Time the position last moved."},
			},
		},
		list: s.listPositionKind,
		get:  s.getPositionKind,
	}
}

func (s *conversationService) listPositionKind(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	var rows []positionRow
	var total int
	var next string
	err := dbtx.ReadOnly(ctx, s.c.DB, tx, func(tx *gorm.DB) error {
		var err error
		rows, total, next, err = queryPage[positionRow](tx, func(q *gorm.DB) *gorm.DB { return q }, "updated_at DESC, source DESC", req)
		return err
	})
	if err != nil {
		return querykind.Page{}, err
	}
	page := querykind.Page{Items: make([]querykind.Summary, len(rows)), Total: total, Next: next}
	for i, r := range rows {
		page.Items[i] = querykind.Summary{ID: r.Source, Title: r.Position, Time: r.UpdatedAt}
	}
	return page, nil
}

func (s *conversationService) getPositionKind(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	if id == "" {
		return nil, invalidFilter("position source is empty")
	}
	var r positionRow
	err := dbtx.ReadOnly(ctx, s.c.DB, tx, func(tx *gorm.DB) error {
		var err error
		r, err = findOne[positionRow](tx, func(q *gorm.DB) *gorm.DB { return q.Where("source = ?", id) })
		return err
	})
	if err != nil {
		return nil, err
	}
	return querykind.Record{"source": r.Source, "position": r.Position, "updated_at": r.UpdatedAt}, nil
}
