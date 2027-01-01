package querykinds

import (
	"context"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

const changeKindName = agent.ModuleName + ".change"

var changeKindValues = []string{"outcome", "question_asked", "question_answered", "message_confirmed", "session_ended"}

// changeKind is the kind over agent_run_changes. A record is unique by its
// stream and position, so its identifier is "<stream>/<position>".
type changeKind struct{}

func (changeKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        changeKindName,
		Module:      agent.ModuleName,
		Description: "Change records of runs: outcomes, questions asked and answered, confirmed messages and ended sessions, numbered within a stream.",
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "stream and position joined by a slash"},
			{Name: "stream", Type: querykind.FieldString, Description: "the assistant stream or project:<project>"},
			{Name: "position", Type: querykind.FieldInteger, Description: "number within the stream, from 1"},
			{Name: "kind", Type: querykind.FieldString, Description: "kind of change"},
			{Name: "at", Type: querykind.FieldTime, Description: "time of the change"},
			{Name: "run", Type: querykind.FieldID, Description: "run concerned"},
			{Name: "session", Type: querykind.FieldID, Description: "session concerned"},
			{Name: "question", Type: querykind.FieldID, Description: "question concerned, empty for none"},
			{Name: "message", Type: querykind.FieldID, Description: "message concerned, empty for none"},
			{Name: "purpose", Type: querykind.FieldString, Description: "purpose of the message concerned, empty for none"},
			{Name: "outcome", Type: querykind.FieldObject, Description: "the outcome of an outcome change, null otherwise"},
		},
		Filters: []querykind.Filter{
			{Name: "stream", Type: querykind.FieldString, Description: "one stream"},
			{Name: "kind", Type: querykind.FieldString, Description: "kind of change", Values: changeKindValues, Multiple: true},
			{Name: "run", Type: querykind.FieldID, Description: "run concerned"},
			{Name: "after", Type: querykind.FieldInteger, Description: "records whose position is greater than this"},
		},
		Tables: []string{"agent_run_changes"},
	}
}

func (k changeKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	d := k.Descriptor()
	if err := querykind.CheckFilter(d, req.Filter); err != nil {
		return querykind.Page{}, err
	}
	db, err := scoped(ctx, tx)
	if err != nil {
		return querykind.Page{}, err
	}
	_, oneStream := req.Filter["stream"].(string)
	l := listing[store.RunChangeRow]{
		kind: d.Name,
		build: func() (*gorm.DB, error) {
			q := db.Model(&store.RunChangeRow{})
			if s, ok := req.Filter["stream"].(string); ok {
				q = q.Where("stream = ?", s)
			}
			q = whereIn(q, req.Filter, "kind", "kind")
			if s, ok := req.Filter["run"].(string); ok {
				q = q.Where("run_id = ?", s)
			}
			return whereAfter(q, req.Filter, "after", "seq"), nil
		},
	}
	if oneStream {
		l.parts, l.order = 1, "seq"
		l.after = func(q *gorm.DB, key []string) (*gorm.DB, error) {
			seq, perr := strconv.ParseUint(key[0], 10, 64)
			if perr != nil {
				return nil, invalidCursor()
			}
			return q.Where("seq > ?", seq), nil
		}
		l.key = func(r store.RunChangeRow) []string { return []string{strconv.FormatUint(r.Seq, 10)} }
	} else {
		l.parts, l.order = 3, "at, stream, seq"
		l.after = func(q *gorm.DB, key []string) (*gorm.DB, error) {
			seq, perr := strconv.ParseUint(key[2], 10, 64)
			if perr != nil {
				return nil, invalidCursor()
			}
			at, perr := time.Parse(time.RFC3339Nano, key[0])
			if perr != nil {
				return nil, invalidCursor()
			}
			at = at.UTC()
			return q.Where("(at > ?) OR (at = ? AND stream > ?) OR (at = ? AND stream = ? AND seq > ?)",
				at, at, key[1], at, key[1], seq), nil
		}
		l.key = func(r store.RunChangeRow) []string {
			return []string{timeText(r.At), string(r.Stream), strconv.FormatUint(r.Seq, 10)}
		}
	}
	rows, total, next, err := l.page(req)
	if err != nil {
		return querykind.Page{}, err
	}
	items := make([]querykind.Summary, len(rows))
	for i, r := range rows {
		items[i] = querykind.Summary{
			ID: changeID(r), Title: string(r.Kind) + " in " + string(r.Stream), Status: string(r.Kind), Time: r.At,
		}
	}
	return querykind.Page{Items: items, Total: total, Next: next}, nil
}

func (changeKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	i := strings.LastIndex(id, "/")
	if i <= 0 {
		return nil, querykind.ErrNotFound
	}
	seq, err := strconv.ParseUint(id[i+1:], 10, 64)
	if err != nil {
		return nil, querykind.ErrNotFound
	}
	db, err := scoped(ctx, tx)
	if err != nil {
		return nil, err
	}
	r, err := getRow[store.RunChangeRow](db, "stream = ? AND seq = ?", id[:i], seq)
	if err != nil {
		return nil, err
	}
	return querykind.Record{
		"id":       changeID(r),
		"stream":   string(r.Stream),
		"position": r.Seq,
		"kind":     string(r.Kind),
		"at":       timeText(r.At),
		"run":      string(r.RunID),
		"session":  string(r.SessionID),
		"question": string(r.QuestionID),
		"message":  string(r.MessageID),
		"purpose":  string(r.Purpose),
		"outcome":  outcomeObject(r.Outcome),
	}, nil
}

func changeID(r store.RunChangeRow) string {
	return string(r.Stream) + "/" + strconv.FormatUint(r.Seq, 10)
}
