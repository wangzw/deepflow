package intake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// errTellFlowFailed is matched by every error of tellFlowTarget that comes
// from TellFlow.Tell failing, other than an unknown session; nothing is
// registered and a retry with the same key may succeed.
var errTellFlowFailed = errors.New("intake: flow failed to take the tell")

// tellFlowRequest is a tell whose target is a session flow manages.
type tellFlowRequest struct {
	// From is the caller's conversation and Run the caller's run in it.
	From ids.ConversationID
	Run  ids.RunID
	// Key is the caller's key, unique within From.
	Key    string
	Target ids.SessionID
	Text   string
	At     time.Time
}

// tellFlowTarget hands req.Text with the words of req.Run to flow under the
// key "<From>:<Key>", outside any transaction, then registers flow's result
// as a tell in From, settled unless TellDelivered, and bumps seq once after
// the commit. A tell already registered in From under req.Key is returned
// without calling flow. An entry the reply reader keeps under req.Key for
// what flow reported after a registration was lost (tellKeep) is where the
// tell is registered: it takes req's target and text, and flow's outcome and
// reason unless a reported change set them, and is settled unless that
// outcome is TellDelivered and no answer has come. From before flow is
// called until the registration has ended, the key is in tellRegistering, so
// the reply reader does not move past what flow reports for it in between.
// ErrTellUnknownSession becomes an error wrapping ErrInvalidRequest; any
// other failure of flow wraps errTellFlowFailed. On an error nothing is
// registered.
func tellFlowTarget(ctx context.Context, h *gorm.DB, flow TellFlow, seq bumper, req tellFlowRequest) (Entry, error) {
	scoped, err := toolKey(req.From, req.Key)
	if err != nil {
		return Entry{}, err
	}
	var (
		prior Entry
		found bool
		words string
	)
	err = dbtx.ReadOnly(ctx, h, nil, func(tx *gorm.DB) error {
		var row entryRow
		lookErr := tx.Where("conversation_id = ? AND kind = ? AND key = ?", string(req.From), string(EntryTell), req.Key).
			Take(&row).Error
		if lookErr == nil && row.SessionID != "" {
			prior, found = entryFromRow(row), true
			return nil
		}
		if lookErr != nil && !errors.Is(lookErr, gorm.ErrRecordNotFound) {
			return fmt.Errorf("intake: look up tell %q: %w", req.Key, lookErr)
		}
		var wordsErr error
		words, wordsErr = tellRunWords(ctx, tx, req.From, req.Run)
		return wordsErr
	})
	if err != nil || found {
		return prior, err
	}
	leave := tellRegistering.enter(scoped)
	defer leave()
	res, err := flow.Tell(ctx, TellFlowRequest{
		Key: scoped, Conversation: req.From, Session: req.Target, Text: req.Text, Words: words,
	})
	if errors.Is(err, ErrTellUnknownSession) {
		return Entry{}, fmt.Errorf("%w: session: flow manages no session %s", ErrInvalidRequest, req.Target)
	}
	if err != nil {
		return Entry{}, fmt.Errorf("%w: tell %s: %w", errTellFlowFailed, req.Target, err)
	}
	switch res.Outcome {
	case TellDelivered, TellHandedToEngine, TellEnded:
	default:
		return Entry{}, fmt.Errorf("%w: tell %s: unknown outcome %q", errTellFlowFailed, req.Target, res.Outcome)
	}
	var (
		tell  Entry
		wrote bool
	)
	err = db.Transact(ctx, h, func(ctx context.Context, tx *gorm.DB) error {
		var regErr error
		tell, wrote, regErr = appendEntry(ctx, tx, newEntry{
			Conversation: req.From, Kind: EntryTell, Time: req.At, Text: req.Text, Key: req.Key,
			Session: req.Target, Outcome: string(res.Outcome), Reason: res.Reason,
			Settled: res.Outcome != TellDelivered,
		})
		if regErr != nil || wrote || tell.Tell.Session != "" {
			return regErr
		}
		ch := entryChange{Text: &req.Text, Session: &req.Target}
		outcome := tell.Tell.Outcome
		if outcome == "" {
			outcome = res.Outcome
			stored := string(outcome)
			ch.Outcome, ch.Reason = &stored, &res.Reason
		}
		settled := outcome != TellDelivered
		if !settled {
			if settled, regErr = tellAnswered(ctx, tx, req.From, tell.No); regErr != nil {
				return regErr
			}
		}
		ch.Settled = &settled
		tell, regErr = updateEntry(ctx, tx, req.From, tell.No, ch)
		wrote = regErr == nil
		return regErr
	})
	if err != nil {
		return Entry{}, err
	}
	if wrote {
		seq.Bump()
	}
	return tell, nil
}

// tellAnswered reports whether conv holds an answer to its entry no, read in
// the caller's transaction tx.
func tellAnswered(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, no EntryNo) (bool, error) {
	var n int64
	err := tx.WithContext(ctx).Model(&entryRow{}).
		Where("conversation_id = ? AND kind = ? AND answers_no = ?", string(conv), string(EntryAnswer), int64(no)).
		Count(&n).Error
	if err != nil {
		return false, fmt.Errorf("intake: look up answers to entry %d of %s: %w", no, conv, err)
	}
	return n > 0, nil
}

// tellRunWords returns, read in the caller's transaction tx, the texts of the
// user words of conv that run received, in number order and separated by a
// blank line; words sent from another conversation are preceded by a line
// naming it. Received means listed in the entries of a row of conv in
// intake_runs whose run_id is run, or carrying run as run_id; while no row of
// conv records run, its newest row with neither an outcome nor a run
// identifier stands for run. The words are empty when the run received none.
func tellRunWords(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, run ids.RunID) (string, error) {
	if run == "" {
		return "", fmt.Errorf("intake: words of a run in %s: no run identifier", conv)
	}
	q := tx.WithContext(ctx)
	var runs []runRow
	if err := q.Select("key", "entries").Where("conversation_id = ? AND run_id = ?", string(conv), string(run)).
		Find(&runs).Error; err != nil {
		return "", fmt.Errorf("intake: read run %s of %s: %w", run, conv, err)
	}
	if len(runs) == 0 {
		if err := q.Select("key", "entries").Where("conversation_id = ? AND run_id = '' AND outcome = ''", string(conv)).
			Order("planned_at DESC").Limit(1).Find(&runs).Error; err != nil {
			return "", fmt.Errorf("intake: read the open run of %s: %w", conv, err)
		}
	}
	handed := []int64{}
	for _, r := range runs {
		if r.Entries == "" {
			continue
		}
		var nos []int64
		if err := json.Unmarshal([]byte(r.Entries), &nos); err != nil {
			return "", fmt.Errorf("intake: entries of run %s: %w", r.Key, err)
		}
		handed = append(handed, nos...)
	}
	var rows []entryRow
	if err := q.Select("no", "text", "from_conversation_id").
		Where("conversation_id = ? AND kind = ? AND (run_id = ? OR no IN ?)", string(conv), string(EntryUser), string(run), handed).
		Order("no").Find(&rows).Error; err != nil {
		return "", fmt.Errorf("intake: read the words of run %s: %w", run, err)
	}
	var b strings.Builder
	for i, r := range rows {
		if i > 0 {
			b.WriteString("\n\n")
		}
		if r.FromConversationID != "" && r.FromConversationID != string(conv) {
			fmt.Fprintf(&b, "From conversation %s:\n", r.FromConversationID)
		}
		b.WriteString(r.Text)
	}
	return b.String(), nil
}
