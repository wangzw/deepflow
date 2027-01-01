package intake

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

// kinds returns intake's query kinds over its own tables: conversations,
// runs, entries and positions. The kind over tells belongs to the tell tool.
func (s *conversationService) kinds() []querykind.Kind {
	return []querykind.Kind{
		s.conversationsKind(),
		s.runsKind(),
		s.entriesKind(),
		s.positionsKind(),
	}
}

// intakeKind is a querykind.Kind made of a descriptor and the two reads.
type intakeKind struct {
	desc querykind.Descriptor
	list func(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error)
	get  func(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error)
}

func (k intakeKind) Descriptor() querykind.Descriptor { return k.desc }

func (k intakeKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.desc, req.Filter); err != nil {
		return querykind.Page{}, err
	}
	return k.list(ctx, tx, req)
}

func (k intakeKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	return k.get(ctx, tx, id)
}

const cursorPrefix = "v1:"

// invalidFilter wraps querykind.ErrInvalidFilter with what was wrong.
func invalidFilter(format string, args ...any) error {
	return fmt.Errorf("%w: %s", querykind.ErrInvalidFilter, fmt.Sprintf(format, args...))
}

func encodeCursor(offset int) string {
	return base64.RawURLEncoding.EncodeToString([]byte(cursorPrefix + strconv.Itoa(offset)))
}

// decodeCursor returns the offset a cursor stands for; the empty cursor is
// offset zero.
func decodeCursor(cursor string) (int, error) {
	if cursor == "" {
		return 0, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil || !strings.HasPrefix(string(raw), cursorPrefix) {
		return 0, invalidFilter("cursor %q is not one this kind returned", cursor)
	}
	offset, err := strconv.Atoi(strings.TrimPrefix(string(raw), cursorPrefix))
	if err != nil || offset < 0 {
		return 0, invalidFilter("cursor %q is not one this kind returned", cursor)
	}
	return offset, nil
}

// nextCursor is the cursor after a page of n items starting at offset, empty
// when total items end there.
func nextCursor(offset, n, total int) string {
	if offset+n >= total {
		return ""
	}
	return encodeCursor(offset + n)
}

// queryPage reads the page of req from the rows of R that scope selects,
// ordered by order, and returns it with the count of every match.
func queryPage[R any](tx *gorm.DB, scope func(*gorm.DB) *gorm.DB, order string, req querykind.ListRequest) (rows []R, total int, next string, err error) {
	offset, err := decodeCursor(req.Cursor)
	if err != nil {
		return nil, 0, "", err
	}
	var n int64
	if err := scope(tx.Model(new(R))).Count(&n).Error; err != nil {
		return nil, 0, "", fmt.Errorf("intake: count rows: %w", err)
	}
	if err := scope(tx.Model(new(R))).Order(order).Offset(offset).Limit(req.Limit).Find(&rows).Error; err != nil {
		return nil, 0, "", fmt.Errorf("intake: list rows: %w", err)
	}
	return rows, int(n), nextCursor(offset, len(rows), int(n)), nil
}

// filterID returns the identifier of type T filter name holds and whether it
// is set.
func filterID[T ids.ID](filter map[string]any, name string) (string, bool, error) {
	v, ok := filter[name]
	if !ok {
		return "", false, nil
	}
	s, _ := v.(string)
	if _, err := ids.Parse[T](s); err != nil {
		return "", false, invalidFilter("filter %q: %v", name, err)
	}
	return s, true, nil
}

func filterString(filter map[string]any, name string) (string, bool) {
	s, ok := filter[name].(string)
	return s, ok
}

func filterBool(filter map[string]any, name string) (value, set bool) {
	b, ok := filter[name].(bool)
	return b, ok
}

// optTime is t as a record value: null when unset.
func optTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return *t
}

// parseEntryNumber parses a positive entry or run number.
func parseEntryNumber(s string) (int64, bool) {
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil && n > 0 && strconv.FormatInt(n, 10) == s
}

// findOne reads the row of R that scope selects, or reports ErrNotFound.
func findOne[R any](tx *gorm.DB, scope func(*gorm.DB) *gorm.DB) (R, error) {
	var rows []R
	if err := scope(tx.Model(new(R))).Limit(1).Find(&rows).Error; err != nil {
		var zero R
		return zero, fmt.Errorf("intake: read row: %w", err)
	}
	if len(rows) == 0 {
		var zero R
		return zero, querykind.ErrNotFound
	}
	return rows[0], nil
}

var conversationStateValues = []string{
	string(StateIdle), string(StateReplying), string(StateRetrying),
	string(StateStopped), string(StateDiscarding), string(StateDiscarded),
}

var runOutcomeValues = []string{
	"valid-result", "stopped", "lost", "login-expired", "rate-limited",
	"server-error", "no-result", "invalid-result", "not-started", "abandoned",
}

func (s *conversationService) conversationsKind() intakeKind {
	return intakeKind{
		desc: querykind.Descriptor{
			Name:        ModuleName + ".conversations",
			Module:      ModuleName,
			Description: "Assistant conversations, discarded ones included, with their derived state.",
			Tables:      []string{"intake_conversations"},
			Fields: []querykind.Field{
				{Name: "id", Type: querykind.FieldID, Description: "Conversation identifier."},
				{Name: "create_key", Type: querykind.FieldString, Description: "Key of the request that created it."},
				{Name: "project_id", Type: querykind.FieldID, Description: "Project the conversation belongs to, empty when global."},
				{Name: "session_id", Type: querykind.FieldID, Description: "Assistant session, empty before one is recorded."},
				{Name: "digest_position", Type: querykind.FieldString, Description: "Position up to which the digest was handed over."},
				{Name: "failures", Type: querykind.FieldInteger, Description: "Consecutive failed runs."},
				{Name: "stuck_raised", Type: querykind.FieldBoolean, Description: "Whether the failures were raised as stuck."},
				{Name: "stuck_run_id", Type: querykind.FieldID, Description: "Run the stuck report was made for, empty when none."},
				{Name: "discard_key", Type: querykind.FieldString, Description: "Key of the first discard request."},
				{Name: "created_at", Type: querykind.FieldTime, Description: "Creation time."},
				{Name: "active_at", Type: querykind.FieldTime, Description: "Time of the last user words or reply."},
				{Name: "discard_requested_at", Type: querykind.FieldTime, Description: "Time of the first discard request, null before."},
				{Name: "discarded_at", Type: querykind.FieldTime, Description: "Time the discard completed, null before."},
				{Name: "title", Type: querykind.FieldString, Description: "Beginning of the first user words."},
				{Name: "state", Type: querykind.FieldString, Description: "Derived state, as the conversation list shows it."},
				{Name: "stop", Type: querykind.FieldString, Description: "Why a stopped conversation stopped, empty otherwise."},
				{Name: "starting", Type: querykind.FieldBoolean, Description: "Whether a replying conversation has produced no output yet."},
				{Name: "entries", Type: querykind.FieldInteger, Description: "Number of entries."},
			},
			Filters: []querykind.Filter{
				{Name: "project", Type: querykind.FieldID, Description: "Only this project's conversations."},
				{Name: "global", Type: querykind.FieldBoolean, Description: "True for conversations without a project, false for those with one."},
				{Name: "state", Type: querykind.FieldString, Description: "Only conversations in this derived state.", Values: conversationStateValues},
			},
		},
		list: s.listConversationKind,
		get:  s.getConversationKind,
	}
}

// entryCounts returns the number of entries of each of convs.
func entryCounts(ctx context.Context, tx *gorm.DB, convs []string) (map[string]int, error) {
	counts := make(map[string]int, len(convs))
	if len(convs) == 0 {
		return counts, nil
	}
	var rows []struct {
		ConversationID string
		N              int
	}
	if err := tx.WithContext(ctx).Model(&entryRow{}).Select("conversation_id, COUNT(*) AS n").
		Where("conversation_id IN ?", convs).Group("conversation_id").Scan(&rows).Error; err != nil {
		return nil, fmt.Errorf("intake: count entries: %w", err)
	}
	for _, r := range rows {
		counts[r.ConversationID] = r.N
	}
	return counts, nil
}

func (s *conversationService) listConversationKind(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	project, hasProject, err := filterID[ids.ProjectID](req.Filter, "project")
	if err != nil {
		return querykind.Page{}, err
	}
	global, hasGlobal := filterBool(req.Filter, "global")
	state, hasState := filterString(req.Filter, "state")
	scope := func(q *gorm.DB) *gorm.DB {
		if hasProject {
			q = q.Where("project_id = ?", project)
		}
		if hasGlobal && global {
			q = q.Where("project_id = ''")
		} else if hasGlobal {
			q = q.Where("project_id <> ''")
		}
		return q
	}
	const order = "active_at DESC, created_at DESC, id DESC"

	var facts []*conversationFacts
	var total int
	var next string
	err = dbtx.ReadOnly(ctx, s.c.DB, tx, func(tx *gorm.DB) error {
		var rerr error
		if !hasState {
			var rows []conversationRow
			rows, total, next, rerr = queryPage[conversationRow](tx, scope, order, req)
			if rerr != nil {
				return rerr
			}
			facts, rerr = loadConversationFacts(ctx, tx, rows)
			return rerr
		}
		offset, rerr := decodeCursor(req.Cursor)
		if rerr != nil {
			return rerr
		}
		var rows []conversationRow
		if rerr = scope(tx.Model(&conversationRow{})).Order(order).Find(&rows).Error; rerr != nil {
			return fmt.Errorf("intake: list conversations: %w", rerr)
		}
		all, rerr := loadConversationFacts(ctx, tx, rows)
		if rerr != nil {
			return rerr
		}
		var match []*conversationFacts
		for _, f := range all {
			if string(deriveConversation(f).State) == state {
				match = append(match, f)
			}
		}
		total = len(match)
		if end := min(offset+req.Limit, total); offset < end {
			facts = match[offset:end]
		}
		next = nextCursor(offset, len(facts), total)
		return nil
	})
	if err != nil {
		return querykind.Page{}, err
	}
	views, err := s.conversationViews(ctx, facts)
	if err != nil {
		return querykind.Page{}, err
	}
	page := querykind.Page{Items: make([]querykind.Summary, len(facts)), Total: total, Next: next}
	for i, f := range facts {
		page.Items[i] = querykind.Summary{ID: f.Row.ID, Title: views[i].Title, Status: string(views[i].State), Time: f.Row.ActiveAt}
	}
	return page, nil
}

func (s *conversationService) getConversationKind(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	if _, err := ids.Parse[ids.ConversationID](id); err != nil {
		return nil, invalidFilter("conversation identifier: %v", err)
	}
	var facts []*conversationFacts
	var counts map[string]int
	var stuckRun string
	err := dbtx.ReadOnly(ctx, s.c.DB, tx, func(tx *gorm.DB) error {
		row, err := findOne[conversationRow](tx, func(q *gorm.DB) *gorm.DB { return q.Where("id = ?", id) })
		if err != nil {
			return err
		}
		if err = tx.Model(&conversationRow{}).Select("stuck_run_id").Where("id = ?", id).Scan(&stuckRun).Error; err != nil {
			return fmt.Errorf("intake: read stuck_run_id of %s: %w", id, err)
		}
		if facts, err = loadConversationFacts(ctx, tx, []conversationRow{row}); err != nil {
			return err
		}
		counts, err = entryCounts(ctx, tx, []string{id})
		return err
	})
	if err != nil {
		return nil, err
	}
	views, err := s.conversationViews(ctx, facts)
	if err != nil {
		return nil, err
	}
	r, v := facts[0].Row, views[0]
	return querykind.Record{
		"id":                   r.ID,
		"create_key":           r.CreateKey,
		"project_id":           r.ProjectID,
		"session_id":           r.SessionID,
		"digest_position":      r.DigestPosition,
		"failures":             r.Failures,
		"stuck_raised":         r.StuckRaised,
		"stuck_run_id":         stuckRun,
		"discard_key":          r.DiscardKey,
		"created_at":           r.CreatedAt,
		"active_at":            r.ActiveAt,
		"discard_requested_at": optTime(r.DiscardRequestedAt),
		"discarded_at":         optTime(r.DiscardedAt),
		"title":                v.Title,
		"state":                string(v.State),
		"stop":                 string(v.Stop),
		"starting":             v.Starting,
		"entries":              counts[id],
	}, nil
}

func (s *conversationService) runsKind() intakeKind {
	return intakeKind{
		desc: querykind.Descriptor{
			Name:        ModuleName + ".runs",
			Module:      ModuleName,
			Description: "Runs that hand entries of a conversation to its assistant session.",
			Tables:      []string{"intake_runs"},
			Fields: []querykind.Field{
				{Name: "key", Type: querykind.FieldString, Description: "Run key, intake:<conversation>:<n>."},
				{Name: "conversation_id", Type: querykind.FieldID, Description: "Conversation the run belongs to."},
				{Name: "session_id", Type: querykind.FieldID, Description: "Session the run was sent to, empty before it is recorded."},
				{Name: "run_id", Type: querykind.FieldID, Description: "Agent's run identifier, empty before it is recorded."},
				{Name: "entries", Type: querykind.FieldList, Description: "Numbers of the entries handed over."},
				{Name: "digest_to", Type: querykind.FieldString, Description: "Digest position the run's digest reaches."},
				{Name: "note", Type: querykind.FieldText, Description: "Why the run starts."},
				{Name: "planned_at", Type: querykind.FieldTime, Description: "Time the run was planned."},
				{Name: "dispatched_at", Type: querykind.FieldTime, Description: "Time the run was marked as being started, null before."},
				{Name: "outcome", Type: querykind.FieldString, Description: "How the run ended, empty while it is open."},
				{Name: "outcome_reason", Type: querykind.FieldText, Description: "Why it ended so."},
				{Name: "ended_at", Type: querykind.FieldTime, Description: "Time the run ended, null before."},
			},
			Filters: []querykind.Filter{
				{Name: "conversation", Type: querykind.FieldID, Description: "Only this conversation's runs."},
				{Name: "outcome", Type: querykind.FieldString, Description: "Only runs that ended with this outcome.", Values: runOutcomeValues},
				{Name: "open", Type: querykind.FieldBoolean, Description: "True for runs without an outcome, false for ended ones."},
			},
		},
		list: s.listRunKind,
		get:  s.getRunKind,
	}
}

func (s *conversationService) listRunKind(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	conv, hasConv, err := filterID[ids.ConversationID](req.Filter, "conversation")
	if err != nil {
		return querykind.Page{}, err
	}
	outcome, hasOutcome := filterString(req.Filter, "outcome")
	open, hasOpen := filterBool(req.Filter, "open")
	scope := func(q *gorm.DB) *gorm.DB {
		if hasConv {
			q = q.Where("conversation_id = ?", conv)
		}
		if hasOutcome {
			q = q.Where("outcome = ?", outcome)
		}
		if hasOpen && open {
			q = q.Where("outcome = ''")
		} else if hasOpen {
			q = q.Where("outcome <> ''")
		}
		return q
	}
	var rows []runRow
	var total int
	var next string
	err = dbtx.ReadOnly(ctx, s.c.DB, tx, func(tx *gorm.DB) error {
		var qerr error
		rows, total, next, qerr = queryPage[runRow](tx, scope, "planned_at DESC, key DESC", req)
		return qerr
	})
	if err != nil {
		return querykind.Page{}, err
	}
	page := querykind.Page{Items: make([]querykind.Summary, len(rows)), Total: total, Next: next}
	for i, r := range rows {
		status := r.Outcome
		if status == "" {
			status = "open"
		}
		page.Items[i] = querykind.Summary{ID: r.Key, Title: r.Key, Status: status, Time: r.PlannedAt}
	}
	return page, nil
}

// checkRunKey reports ErrInvalidFilter unless key is intake:<conversation>:<n>.
func checkRunKey(key string) error {
	parts := strings.Split(key, ":")
	if len(parts) != 3 || parts[0] != ModuleName {
		return invalidFilter("run key %q is not intake:<conversation>:<n>", key)
	}
	if _, err := ids.Parse[ids.ConversationID](parts[1]); err != nil {
		return invalidFilter("run key %q: %v", key, err)
	}
	if _, ok := parseEntryNumber(parts[2]); !ok {
		return invalidFilter("run key %q: %q is not a run number", key, parts[2])
	}
	return nil
}

func (s *conversationService) getRunKind(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	if err := checkRunKey(id); err != nil {
		return nil, err
	}
	var r runRow
	err := dbtx.ReadOnly(ctx, s.c.DB, tx, func(tx *gorm.DB) error {
		var err error
		r, err = findOne[runRow](tx, func(q *gorm.DB) *gorm.DB { return q.Where("key = ?", id) })
		return err
	})
	if err != nil {
		return nil, err
	}
	var entries []int64
	if err := json.Unmarshal([]byte(r.Entries), &entries); err != nil {
		return nil, fmt.Errorf("intake: decode entries of run %s: %w", r.Key, err)
	}
	return querykind.Record{
		"key":             r.Key,
		"conversation_id": r.ConversationID,
		"session_id":      r.SessionID,
		"run_id":          r.RunID,
		"entries":         entries,
		"digest_to":       r.DigestTo,
		"note":            r.Note,
		"planned_at":      r.PlannedAt,
		"dispatched_at":   optTime(r.DispatchedAt),
		"outcome":         r.Outcome,
		"outcome_reason":  r.OutcomeReason,
		"ended_at":        optTime(r.EndedAt),
	}, nil
}
