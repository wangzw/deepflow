package intake

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// conversationTitleRunes is the most characters a title keeps.
const conversationTitleRunes = 80

// run outcomes as stored in intake_runs.outcome. Only the ones the state
// derivation reads are named.
const (
	runOpen          = ""
	runValidResult   = "valid-result"
	runStopped       = "stopped"
	runLoginExpired  = "login-expired"
	runRateLimited   = "rate-limited"
	runLost          = "lost"
	runServerError   = "server-error"
	runNoResult      = "no-result"
	runInvalidResult = "invalid-result"
	runNotStarted    = "not-started"
)

// conversationFacts are the stored rows the state of one conversation is
// derived from.
type conversationFacts struct {
	Row  conversationRow
	Runs []runRow
	// Users are the user entries without their text, ascending by number.
	Users []entryRow
	// ReplyRuns are the run identifiers that produced a reply entry.
	ReplyRuns map[string]bool
	// FirstWords is the text of the lowest-numbered user entry.
	FirstWords string
}

// conversationView is the derived part of a conversation. Starting is final
// only when LiveRun is empty; otherwise the conversation is replying with a
// recorded run and is starting while that run has no live text.
type conversationView struct {
	State    ConversationState
	Stop     StopReason
	Starting bool
	Title    string
	LiveRun  ids.RunID
}

// loadConversationFacts reads, in tx, everything deriveConversation needs for
// rows. The result has one element per row, in the order of rows.
func loadConversationFacts(ctx context.Context, tx *gorm.DB, rows []conversationRow) ([]*conversationFacts, error) {
	facts := make([]*conversationFacts, len(rows))
	if len(rows) == 0 {
		return facts, nil
	}
	byID := make(map[string]*conversationFacts, len(rows))
	convIDs := make([]string, len(rows))
	for i, r := range rows {
		facts[i] = &conversationFacts{Row: r, ReplyRuns: map[string]bool{}}
		byID[r.ID] = facts[i]
		convIDs[i] = r.ID
	}
	db := tx.WithContext(ctx)

	var runs []runRow
	if err := db.Where("conversation_id IN ?", convIDs).Order("planned_at, key").Find(&runs).Error; err != nil {
		return nil, fmt.Errorf("intake: read runs: %w", err)
	}
	for _, r := range runs {
		if f := byID[r.ConversationID]; f != nil {
			f.Runs = append(f.Runs, r)
		}
	}

	var entries []entryRow
	if err := db.Select("conversation_id", "no", "kind", "run_id").
		Where("conversation_id IN ? AND kind IN ?", convIDs, []string{string(EntryUser), string(EntryReply)}).
		Order("no").Find(&entries).Error; err != nil {
		return nil, fmt.Errorf("intake: read entries: %w", err)
	}
	var first [][]any
	for _, e := range entries {
		f := byID[e.ConversationID]
		if f == nil {
			continue
		}
		switch EntryKind(e.Kind) {
		case EntryUser:
			if len(f.Users) == 0 {
				first = append(first, []any{e.ConversationID, e.No})
			}
			f.Users = append(f.Users, e)
		case EntryReply:
			if e.RunID != "" {
				f.ReplyRuns[e.RunID] = true
			}
		}
	}
	if len(first) > 0 {
		var texts []entryRow
		if err := db.Select("conversation_id", "no", "text").
			Where("(conversation_id, no) IN ?", first).Find(&texts).Error; err != nil {
			return nil, fmt.Errorf("intake: read first words: %w", err)
		}
		for _, e := range texts {
			if f := byID[e.ConversationID]; f != nil {
				f.FirstWords = e.Text
			}
		}
	}
	return facts, nil
}

// deriveConversation is the one derivation of a conversation's state (design-
// intake "状态一览").
func deriveConversation(f *conversationFacts) conversationView {
	v := conversationView{Title: conversationTitle(f.FirstWords)}
	r := f.Row
	switch {
	case r.DiscardedAt != nil:
		v.State = StateDiscarded
		return v
	case r.DiscardRequestedAt != nil:
		v.State = StateDiscarding
		return v
	}

	var open *runRow
	var latest *runRow
	for i := range f.Runs {
		run := &f.Runs[i]
		if run.Outcome == runOpen {
			open = run
			continue
		}
		latest = run
	}

	if open != nil {
		if open.DispatchedAt == nil && latest != nil && retriedOutcome(latest.Outcome) {
			v.State = StateRetrying
			return v
		}
		v.State = StateReplying
		if open.RunID == "" {
			v.Starting = true
		} else {
			v.LiveRun = ids.RunID(open.RunID)
		}
		return v
	}

	v.State = StateStopped
	switch {
	case r.StuckRaised:
		v.Stop = StopLimit
	case latest != nil && latest.Outcome == runLoginExpired:
		v.Stop = StopLoginExpired
	case latest != nil && latest.Outcome == runRateLimited:
		v.Stop = StopRateLimited
	case latest != nil && latest.Outcome == runStopped && hasUnansweredWords(f):
		v.Stop = StopByUser
	default:
		v.State = StateIdle
	}
	return v
}

// retriedOutcome reports whether a run that ended with outcome is followed by
// an automatic retry.
func retriedOutcome(outcome string) bool {
	switch outcome {
	case runNoResult, runInvalidResult, runLost, runServerError, runNotStarted:
		return true
	}
	return false
}

// hasUnansweredWords reports whether a user entry of f was not answered: its
// run did not end with a valid result and produced no reply for it, or no run
// received it.
func hasUnansweredWords(f *conversationFacts) bool {
	answered := map[string]bool{}
	for _, run := range f.Runs {
		if run.RunID != "" && (run.Outcome == runValidResult || f.ReplyRuns[run.RunID]) {
			answered[run.RunID] = true
		}
	}
	return slices.ContainsFunc(f.Users, func(e entryRow) bool {
		return e.RunID == "" || !answered[e.RunID]
	})
}

// conversationTitle folds every run of white space of words into one space,
// trims it and cuts it to conversationTitleRunes characters, appending "…"
// when it cut.
func conversationTitle(words string) string {
	title := strings.Join(strings.Fields(words), " ")
	runes := []rune(title)
	if len(runes) <= conversationTitleRunes {
		return title
	}
	return string(runes[:conversationTitleRunes]) + "…"
}

// conversationViews derives the view of every element of facts, asking the
// live replies for the conversations whose Starting depends on them. It must
// be called outside the transaction facts were read in.
func (s *conversationService) conversationViews(ctx context.Context, facts []*conversationFacts) ([]conversationView, error) {
	views := make([]conversationView, len(facts))
	for i, f := range facts {
		v := deriveConversation(f)
		if v.LiveRun != "" {
			live, err := s.c.Live.read(ctx, ids.ConversationID(f.Row.ID), LivePosition{Run: v.LiveRun})
			if err != nil {
				return nil, fmt.Errorf("intake: read live reply of %s: %w", f.Row.ID, err)
			}
			v.Starting = live.Text == ""
		}
		views[i] = v
	}
	return views, nil
}

// conversationSummaries derives the summaries of facts; the same call rules
// as conversationViews apply.
func (s *conversationService) conversationSummaries(ctx context.Context, facts []*conversationFacts) ([]ConversationSummary, error) {
	views, err := s.conversationViews(ctx, facts)
	if err != nil {
		return nil, err
	}
	out := make([]ConversationSummary, len(facts))
	for i, f := range facts {
		v := views[i]
		out[i] = ConversationSummary{
			ID:        ids.ConversationID(f.Row.ID),
			Project:   ids.ProjectID(f.Row.ProjectID),
			Title:     v.Title,
			State:     v.State,
			Starting:  v.Starting,
			Stop:      v.Stop,
			CreatedAt: f.Row.CreatedAt,
			ActiveAt:  f.Row.ActiveAt,
		}
	}
	return out, nil
}
