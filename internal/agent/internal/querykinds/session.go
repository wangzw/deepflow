package querykinds

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

const sessionKindName = agent.ModuleName + ".session"

var (
	sessionKindValues  = []string{"architect", "engineer", "reviewer", "triager", "dispatcher", "assistant"}
	sessionStateValues = []string{"idle", "running", "ended"}
)

// sessionKind is the kind over agent_sessions.
type sessionKind struct{}

func (sessionKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        sessionKindName,
		Module:      agent.ModuleName,
		Description: "Agent sessions: one conversation with Claude Code, with its owner, state and runs.",
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "session identifier"},
			{Name: "kind", Type: querykind.FieldString, Description: "session kind"},
			{Name: "owner", Type: querykind.FieldObject, Description: "what the session belongs to: project, item, submission, report, conversation"},
			{Name: "layer", Type: querykind.FieldString, Description: "level of the work the session belongs to"},
			{Name: "state", Type: querykind.FieldString, Description: "idle, running or ended"},
			{Name: "sandbox", Type: querykind.FieldID, Description: "sandbox the session runs in"},
			{Name: "brief_version", Type: querykind.FieldString, Description: "version of the role brief the session started with"},
			{Name: "launch", Type: querykind.FieldObject, Description: "launch configuration: image, mounts, working directory, memory directory, environment"},
			{Name: "created_at", Type: querykind.FieldTime, Description: "creation time"},
			{Name: "ended_at", Type: querykind.FieldTime, Description: "end time, null while the session has not ended"},
			{Name: "runs", Type: querykind.FieldList, Description: "run identifiers in start order"},
		},
		Filters: []querykind.Filter{
			{Name: "project", Type: querykind.FieldID, Description: "owning project", Multiple: true},
			{Name: "item", Type: querykind.FieldID, Description: "owning item", Multiple: true},
			{Name: "conversation", Type: querykind.FieldID, Description: "owning conversation", Multiple: true},
			{Name: "sandbox", Type: querykind.FieldID, Description: "sandbox", Multiple: true},
			{Name: "kind", Type: querykind.FieldString, Description: "session kind", Values: sessionKindValues, Multiple: true},
			{Name: "state", Type: querykind.FieldString, Description: "session state", Values: sessionStateValues, Multiple: true},
		},
		Tables: []string{"agent_sessions"},
	}
}

func (k sessionKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	d := k.Descriptor()
	if err := querykind.CheckFilter(d, req.Filter); err != nil {
		return querykind.Page{}, err
	}
	db, err := scoped(ctx, tx)
	if err != nil {
		return querykind.Page{}, err
	}
	l := listing[store.SessionRow]{
		kind:  d.Name,
		parts: 2,
		order: "created_at, id",
		build: func() (*gorm.DB, error) {
			q := db.Model(&store.SessionRow{})
			q = whereIn(q, req.Filter, "project", "project_id")
			q = whereIn(q, req.Filter, "item", "item_id")
			q = whereIn(q, req.Filter, "conversation", "conversation_id")
			q = whereIn(q, req.Filter, "sandbox", "sandbox_id")
			q = whereIn(q, req.Filter, "kind", "kind")
			q = whereIn(q, req.Filter, "state", "state")
			return q, nil
		},
		after: func(q *gorm.DB, key []string) (*gorm.DB, error) {
			return afterTime(q, "created_at", key)
		},
		key: func(r store.SessionRow) []string { return []string{timeText(r.CreatedAt), string(r.ID)} },
	}
	rows, total, next, err := l.page(req)
	if err != nil {
		return querykind.Page{}, err
	}
	items := make([]querykind.Summary, len(rows))
	for i, r := range rows {
		items[i] = querykind.Summary{
			ID:     string(r.ID),
			Title:  fmt.Sprintf("%s session of %s", r.Kind, ownerLabel(sessionOwner(r))),
			Status: string(r.State),
			Time:   r.CreatedAt,
		}
	}
	return querykind.Page{Items: items, Total: total, Next: next}, nil
}

func (sessionKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	db, err := scoped(ctx, tx)
	if err != nil {
		return nil, err
	}
	row, err := getRow[store.SessionRow](db, "id = ?", id)
	if err != nil {
		return nil, err
	}
	var runs []string
	if err := db.Model(&store.RunRow{}).Where("session_id = ?", id).Order("started_at, id").Pluck("id", &runs).Error; err != nil {
		return nil, err
	}
	owner := sessionOwner(row)
	return querykind.Record{
		"id":            string(row.ID),
		"kind":          string(row.Kind),
		"owner":         ownerObject(owner),
		"layer":         string(agent.LayerOf(row.Kind, owner)),
		"state":         string(row.State),
		"sandbox":       string(row.SandboxID),
		"brief_version": row.BriefVersion,
		"launch":        launchObject(row.Launch),
		"created_at":    timeText(row.CreatedAt),
		"ended_at":      optionalTimeText(row.EndedAt),
		"runs":          strs(runs),
	}, nil
}

func sessionOwner(r store.SessionRow) agent.Owner {
	return agent.Owner{
		Project: r.ProjectID, Item: r.ItemID, Submission: r.SubmissionID,
		Report: r.ReportID, Conversation: r.ConversationID,
	}
}

// ownerLabel names the narrowest thing the owner points at.
func ownerLabel(o agent.Owner) string {
	switch {
	case o.Item != "":
		return "item " + string(o.Item)
	case o.Submission != "":
		return "submission " + string(o.Submission)
	case o.Report != "":
		return "report " + string(o.Report)
	case o.Conversation != "":
		return "conversation " + string(o.Conversation)
	case o.Project != "":
		return "project " + string(o.Project)
	}
	return "the service"
}

func launchObject(c *port.LaunchConfig) any {
	if c == nil {
		return nil
	}
	mounts := make([]any, len(c.Mounts))
	for i, m := range c.Mounts {
		mounts[i] = map[string]any{"host": m.Host, "sandbox": m.Sandbox, "read_only": m.ReadOnly}
	}
	env := make(map[string]any, len(c.Env))
	for k, v := range c.Env {
		env[k] = v
	}
	return map[string]any{
		"image": c.Image, "mounts": mounts, "work_dir": c.WorkDir, "memory_dir": c.MemoryDir, "env": env,
	}
}

// strs returns v, or an empty list for nil so that a record never holds null
// where a list is declared.
func strs(v []string) []string {
	if v == nil {
		return []string{}
	}
	return v
}

// scoped returns the caller's transaction bound to ctx, so that the tenant
// plugin scopes every statement to the tenant of ctx.
func scoped(ctx context.Context, tx *gorm.DB) (*gorm.DB, error) {
	if tx == nil {
		return nil, errors.New("agent query kind: no transaction")
	}
	return tx.WithContext(ctx), nil
}

// getRow reads the one row of type R that the condition selects, or
// querykind.ErrNotFound.
func getRow[R any](db *gorm.DB, cond string, args ...any) (R, error) {
	var rows []R
	if err := db.Where(cond, args...).Limit(1).Find(&rows).Error; err != nil {
		var zero R
		return zero, err
	}
	if len(rows) == 0 {
		var zero R
		return zero, querykind.ErrNotFound
	}
	return rows[0], nil
}

// afterTime keeps the rows that follow the key (time text, identifier) in the
// order of the time column, then the identifier column.
func afterTime(q *gorm.DB, column string, key []string) (*gorm.DB, error) {
	at, err := time.Parse(time.RFC3339Nano, key[0])
	if err != nil {
		return nil, invalidCursor()
	}
	at = at.UTC()
	return q.Where("("+column+" > ?) OR ("+column+" = ? AND id > ?)", at, at, key[1]), nil
}

// listing is one paged selection over the rows of type R.
type listing[R any] struct {
	kind  string
	parts int
	order string
	// build returns a new filtered selection each time it is called.
	build func() (*gorm.DB, error)
	// after restricts a selection to the rows that follow a cursor's key.
	after func(q *gorm.DB, key []string) (*gorm.DB, error)
	key   func(R) []string
}

// page returns the rows of the page req asks for, the number of all matches
// and the cursor of the next page, empty on the last.
func (l listing[R]) page(req querykind.ListRequest) ([]R, int, string, error) {
	if req.Limit <= 0 {
		return nil, 0, "", fmt.Errorf("%w: limit %d is not positive", querykind.ErrInvalidFilter, req.Limit)
	}
	var key []string
	var err error
	if req.Cursor != "" {
		if key, err = decodeCursor(l.kind, req.Cursor, l.parts); err != nil {
			return nil, 0, "", err
		}
	}
	counted, err := l.build()
	if err != nil {
		return nil, 0, "", err
	}
	var total int64
	if err = counted.Count(&total).Error; err != nil {
		return nil, 0, "", err
	}
	q, err := l.build()
	if err != nil {
		return nil, 0, "", err
	}
	if key != nil {
		if q, err = l.after(q, key); err != nil {
			return nil, 0, "", err
		}
	}
	var rows []R
	if err = q.Order(l.order).Limit(req.Limit + 1).Find(&rows).Error; err != nil {
		return nil, 0, "", err
	}
	next := ""
	if len(rows) > req.Limit {
		rows = rows[:req.Limit]
		next = encodeCursor(l.kind, l.key(rows[len(rows)-1])...)
	}
	return rows, int(total), next, nil
}
