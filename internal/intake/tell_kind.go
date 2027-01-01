package intake

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

const tellTitleRunes = 60

var tellOutcomes = []string{string(TellDelivered), string(TellHandedToEngine), string(TellEnded)}

// tellsKindImpl serves what sessions said to other sessions and the answers,
// by the identifier "<conversation>:<key>" that the tell tool returns.
type tellsKindImpl struct{}

// tellsKind returns the query kind "intake.tells".
func tellsKind() querykind.Kind { return tellsKindImpl{} }

func (tellsKindImpl) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        "intake.tells",
		Module:      ModuleName,
		Description: "Words a session said to another session, with the answers to them.",
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "identifier of the tell, <conversation>:<key>"},
			{Name: "conversation", Type: querykind.FieldID, Description: "conversation of the session that spoke"},
			{Name: "session", Type: querykind.FieldID, Description: "session the words went to"},
			{Name: "text", Type: querykind.FieldText, Description: "the words"},
			{Name: "outcome", Type: querykind.FieldString, Description: "delivered, handed-to-engine or ended"},
			{Name: "reason", Type: querykind.FieldText, Description: "why, when the outcome needs one"},
			{Name: "time", Type: querykind.FieldTime, Description: "when the words were registered"},
			{Name: "answers", Type: querykind.FieldList, Description: "answers to the words: session, item, text, time"},
		},
		Filters: []querykind.Filter{
			{Name: "conversation", Type: querykind.FieldID, Description: "conversation of the session that spoke"},
			{Name: "session", Type: querykind.FieldID, Description: "session the words went to"},
			{Name: "outcome", Type: querykind.FieldString, Description: "result of the tell", Values: tellOutcomes},
			{Name: "answered", Type: querykind.FieldBoolean, Description: "whether an answer exists"},
		},
		Tables: []string{"intake_entries"},
	}
}

func (k tellsKindImpl) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	q := tx.WithContext(ctx).Model(&entryRow{}).Where("kind = ?", string(EntryTell))
	if v, ok := req.Filter["conversation"].(string); ok {
		if _, err := ids.Parse[ids.ConversationID](v); err != nil {
			return querykind.Page{}, fmt.Errorf("%w: key %q: %w", querykind.ErrInvalidFilter, "conversation", err)
		}
		q = q.Where("conversation_id = ?", v)
	}
	if v, ok := req.Filter["session"].(string); ok {
		if _, err := ids.Parse[ids.SessionID](v); err != nil {
			return querykind.Page{}, fmt.Errorf("%w: key %q: %w", querykind.ErrInvalidFilter, "session", err)
		}
		q = q.Where("session_id = ?", v)
	}
	if v, ok := req.Filter["outcome"].(string); ok {
		q = q.Where("outcome = ?", v)
	}
	if v, ok := req.Filter["answered"].(bool); ok {
		exists := "EXISTS (SELECT 1 FROM intake_entries a WHERE a.tenant_id = intake_entries.tenant_id" +
			" AND a.conversation_id = intake_entries.conversation_id AND a.kind = ? AND a.answers_no = intake_entries.no)"
		if v {
			q = q.Where(exists, string(EntryAnswer))
		} else {
			q = q.Where("NOT "+exists, string(EntryAnswer))
		}
	}

	var total int64
	if err := q.Count(&total).Error; err != nil {
		return querykind.Page{}, fmt.Errorf("intake: count tells: %w", err)
	}
	if req.Cursor != "" {
		seq, err := strconv.ParseInt(req.Cursor, 10, 64)
		if err != nil || seq <= 0 {
			return querykind.Page{}, fmt.Errorf("%w: cursor %q", querykind.ErrInvalidFilter, req.Cursor)
		}
		q = q.Where("seq < ?", seq)
	}
	var rows []entryRow
	if err := q.Order("seq DESC").Limit(req.Limit + 1).Find(&rows).Error; err != nil {
		return querykind.Page{}, fmt.Errorf("intake: list tells: %w", err)
	}
	page := querykind.Page{Total: int(total)}
	if len(rows) > req.Limit {
		rows = rows[:req.Limit]
		page.Next = strconv.FormatInt(rows[len(rows)-1].Seq, 10)
	}
	for _, r := range rows {
		page.Items = append(page.Items, querykind.Summary{
			ID:     r.ConversationID + ":" + r.Key,
			Title:  tellTitle(r.Text),
			Status: r.Outcome,
			Time:   r.CreatedAt,
		})
	}
	return page, nil
}

func (tellsKindImpl) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	convText, key, ok := strings.Cut(id, ":")
	if _, err := ids.Parse[ids.ConversationID](convText); err != nil || !ok || key == "" {
		return nil, fmt.Errorf("%w: id %q is not <conversation>:<key>", querykind.ErrInvalidFilter, id)
	}
	db := tx.WithContext(ctx)
	var tell entryRow
	err := db.Where("conversation_id = ? AND kind = ? AND key = ?", convText, string(EntryTell), key).Take(&tell).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, querykind.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("intake: read tell: %w", err)
	}
	var answers []entryRow
	if err := db.Where("conversation_id = ? AND kind = ? AND answers_no = ?", convText, string(EntryAnswer), tell.No).
		Order("no").Find(&answers).Error; err != nil {
		return nil, fmt.Errorf("intake: read answers: %w", err)
	}
	list := make([]any, 0, len(answers))
	for _, a := range answers {
		list = append(list, map[string]any{
			"session": a.SessionID,
			"item":    a.ItemID,
			"text":    a.Text,
			"time":    a.CreatedAt,
		})
	}
	return querykind.Record{
		"id":           id,
		"conversation": tell.ConversationID,
		"session":      tell.SessionID,
		"text":         tell.Text,
		"outcome":      tell.Outcome,
		"reason":       tell.Reason,
		"time":         tell.CreatedAt,
		"answers":      list,
	}, nil
}

// tellTitle is the beginning of the words, cut at a character boundary.
func tellTitle(text string) string {
	text = strings.Join(strings.Fields(text), " ")
	if utf8.RuneCountInString(text) <= tellTitleRunes {
		return text
	}
	return string([]rune(text)[:tellTitleRunes]) + "..."
}
