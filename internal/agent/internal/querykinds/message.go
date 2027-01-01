package querykinds

import (
	"context"
	"strconv"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

const messageKindName = agent.ModuleName + ".message"

var messagePurposeValues = []string{"first_input", "user", "stop"}

// messageKind is the kind over agent_input_messages. A message is unique only
// within its run, so its identifier is "<run>:<message>".
type messageKind struct{}

func (messageKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        messageKindName,
		Module:      agent.ModuleName,
		Description: "Messages sent into a run: the first input, user messages and stop requests, with write and confirmation times.",
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "run identifier and message identifier joined by a colon"},
			{Name: "run", Type: querykind.FieldID, Description: "run the message was sent into"},
			{Name: "message", Type: querykind.FieldID, Description: "message identifier within the run"},
			{Name: "purpose", Type: querykind.FieldString, Description: "first_input, user or stop"},
			{Name: "text", Type: querykind.FieldText, Description: "the message"},
			{Name: "written_at", Type: querykind.FieldTime, Description: "time it was written into the run, null before"},
			{Name: "confirmed_at", Type: querykind.FieldTime, Description: "time the run confirmed it, null before"},
		},
		Filters: []querykind.Filter{
			{Name: "run", Type: querykind.FieldID, Description: "run", Multiple: true},
			{Name: "purpose", Type: querykind.FieldString, Description: "purpose", Values: messagePurposeValues, Multiple: true},
			{Name: "confirmed", Type: querykind.FieldBoolean, Description: "true for confirmed messages, false for the others"},
		},
		Tables: []string{"agent_input_messages"},
	}
}

func (k messageKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	d := k.Descriptor()
	if err := querykind.CheckFilter(d, req.Filter); err != nil {
		return querykind.Page{}, err
	}
	db, err := scoped(ctx, tx)
	if err != nil {
		return querykind.Page{}, err
	}
	l := listing[store.InputMessageRow]{
		kind:  d.Name,
		parts: 2,
		order: "run_id, seq",
		build: func() (*gorm.DB, error) {
			q := db.Model(&store.InputMessageRow{})
			q = whereIn(q, req.Filter, "run", "run_id")
			q = whereIn(q, req.Filter, "purpose", "purpose")
			if confirmed, ok := req.Filter["confirmed"].(bool); ok {
				if confirmed {
					q = q.Where("confirmed_at IS NOT NULL")
				} else {
					q = q.Where("confirmed_at IS NULL")
				}
			}
			return q, nil
		},
		after: func(q *gorm.DB, key []string) (*gorm.DB, error) {
			seq, perr := strconv.ParseInt(key[1], 10, 64)
			if perr != nil {
				return nil, invalidCursor()
			}
			return q.Where("(run_id > ?) OR (run_id = ? AND seq > ?)", key[0], key[0], seq), nil
		},
		key: func(r store.InputMessageRow) []string {
			return []string{string(r.RunID), strconv.FormatInt(r.Seq, 10)}
		},
	}
	rows, total, next, err := l.page(req)
	if err != nil {
		return querykind.Page{}, err
	}
	items := make([]querykind.Summary, len(rows))
	for i, r := range rows {
		s := querykind.Summary{ID: messageID(r), Title: string(r.Purpose) + " message: " + shortTitle(r.Text), Status: messageStatus(r)}
		if r.WrittenAt != nil {
			s.Time = *r.WrittenAt
		}
		items[i] = s
	}
	return querykind.Page{Items: items, Total: total, Next: next}, nil
}

func (messageKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	run, msg, ok := strings.Cut(id, ":")
	if !ok || run == "" || msg == "" || strings.Contains(msg, ":") {
		return nil, querykind.ErrNotFound
	}
	db, err := scoped(ctx, tx)
	if err != nil {
		return nil, err
	}
	r, err := getRow[store.InputMessageRow](db, "run_id = ? AND id = ?", run, msg)
	if err != nil {
		return nil, err
	}
	return querykind.Record{
		"id":           messageID(r),
		"run":          string(r.RunID),
		"message":      string(r.ID),
		"purpose":      string(r.Purpose),
		"text":         r.Text,
		"written_at":   optionalTimeText(r.WrittenAt),
		"confirmed_at": optionalTimeText(r.ConfirmedAt),
	}, nil
}

func messageID(r store.InputMessageRow) string { return string(r.RunID) + ":" + string(r.ID) }

func messageStatus(r store.InputMessageRow) string {
	switch {
	case r.ConfirmedAt != nil:
		return "confirmed"
	case r.WrittenAt != nil:
		return "written"
	}
	return "registered"
}
