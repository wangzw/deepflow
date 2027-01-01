package querykinds

import (
	"context"
	"strings"
	"unicode/utf8"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

const (
	questionKindName = agent.ModuleName + ".question"
	openStatus       = "open"
	answeredStatus   = "answered"
	titleRunes       = 60
)

// questionKind is the kind over agent_questions.
type questionKind struct{}

func (questionKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        questionKindName,
		Module:      agent.ModuleName,
		Description: "Questions a run asked about an item, with the answer once there is one.",
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "question identifier"},
			{Name: "run", Type: querykind.FieldID, Description: "run that asked"},
			{Name: "session", Type: querykind.FieldID, Description: "session of the run that asked"},
			{Name: "target", Type: querykind.FieldID, Description: "item the question is about, empty for none"},
			{Name: "target_project", Type: querykind.FieldID, Description: "project of the target"},
			{Name: "text", Type: querykind.FieldText, Description: "the question"},
			{Name: "asked_at", Type: querykind.FieldTime, Description: "time the question was registered"},
			{Name: "answer", Type: querykind.FieldObject, Description: "text, source, answering run and time of the answer, null while open"},
		},
		Filters: []querykind.Filter{
			{Name: "run", Type: querykind.FieldID, Description: "run that asked", Multiple: true},
			{Name: "session", Type: querykind.FieldID, Description: "session of the run that asked", Multiple: true},
			{Name: "target", Type: querykind.FieldID, Description: "target item", Multiple: true},
			{Name: "target_project", Type: querykind.FieldID, Description: "project of the target", Multiple: true},
			{Name: "answered", Type: querykind.FieldBoolean, Description: "true for answered questions, false for open ones"},
		},
		Tables: []string{"agent_questions"},
	}
}

func (k questionKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	d := k.Descriptor()
	if err := querykind.CheckFilter(d, req.Filter); err != nil {
		return querykind.Page{}, err
	}
	db, err := scoped(ctx, tx)
	if err != nil {
		return querykind.Page{}, err
	}
	l := listing[store.QuestionRow]{
		kind:  d.Name,
		parts: 2,
		order: "asked_at, id",
		build: func() (*gorm.DB, error) {
			q := db.Model(&store.QuestionRow{})
			q = whereIn(q, req.Filter, "run", "run_id")
			q = whereIn(q, req.Filter, "session", "session_id")
			q = whereIn(q, req.Filter, "target", "target_item_id")
			q = whereIn(q, req.Filter, "target_project", "target_project_id")
			if answered, ok := req.Filter["answered"].(bool); ok {
				if answered {
					q = q.Where("answer_source <> ''")
				} else {
					q = q.Where("answer_source = ''")
				}
			}
			return q, nil
		},
		after: func(q *gorm.DB, key []string) (*gorm.DB, error) {
			return afterTime(q, "asked_at", key)
		},
		key: func(r store.QuestionRow) []string { return []string{timeText(r.AskedAt), string(r.ID)} },
	}
	rows, total, next, err := l.page(req)
	if err != nil {
		return querykind.Page{}, err
	}
	items := make([]querykind.Summary, len(rows))
	for i, r := range rows {
		items[i] = querykind.Summary{ID: string(r.ID), Title: shortTitle(r.Text), Status: questionStatus(r), Time: r.AskedAt}
	}
	return querykind.Page{Items: items, Total: total, Next: next}, nil
}

func (questionKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	db, err := scoped(ctx, tx)
	if err != nil {
		return nil, err
	}
	r, err := getRow[store.QuestionRow](db, "id = ?", id)
	if err != nil {
		return nil, err
	}
	var answer any
	if r.AnswerSource != "" {
		answer = map[string]any{
			"text":        r.AnswerText,
			"source":      string(r.AnswerSource),
			"run":         string(r.AnswerRunID),
			"answered_at": optionalTimeText(r.AnsweredAt),
		}
	}
	return querykind.Record{
		"id":             string(r.ID),
		"run":            string(r.RunID),
		"session":        string(r.SessionID),
		"target":         string(r.TargetItemID),
		"target_project": string(r.TargetProjectID),
		"text":           r.Text,
		"asked_at":       timeText(r.AskedAt),
		"answer":         answer,
	}, nil
}

func questionStatus(r store.QuestionRow) string {
	if r.AnswerSource != "" {
		return answeredStatus
	}
	return openStatus
}

// shortTitle returns the first line of text, cut to titleRunes characters.
func shortTitle(text string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(text), "\n")
	if utf8.RuneCountInString(line) <= titleRunes {
		return line
	}
	return string([]rune(line)[:titleRunes]) + "..."
}
