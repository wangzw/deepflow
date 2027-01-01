package store

import (
	"errors"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// decisions inserts the new decisions. Their corrections are written with
// Corrections, not with the decision.
func (p *persister) decisions(w model.Writes) error {
	for _, d := range w.Decisions {
		what := fmt.Sprintf("decision %s", d.ID)
		if err := checkDecision(what, d); err != nil {
			return err
		}
		if err := p.create(what, addr(newDecisionRow(d))); err != nil {
			return err
		}
	}
	return nil
}

func addr[T any](v T) *T { return &v }

func checkDecision(what string, d ledger.DecisionRecord) error {
	if err := needID(what, "ID", d.ID); err != nil {
		return err
	}
	if err := needID(what, "Project", d.Project); err != nil {
		return err
	}
	if !d.Source.Valid() {
		return invalid("%s: Source is %q", what, d.Source)
	}
	if len(d.Corrections) > 0 {
		return invalid("%s: a new decision has no Corrections", what)
	}
	return needRegistrant(what, "By.Registrant", d.By.Registrant)
}

// pendings inserts the newly raised pending items. Their notes, answer and
// withdrawal are written with PendingNotes, PendingAnswers and
// PendingWithdrawals.
func (p *persister) pendings(w model.Writes) error {
	for _, r := range w.Pendings {
		what := fmt.Sprintf("pending item %s", r.ID)
		if err := checkPending(what, r); err != nil {
			return err
		}
		if err := p.create(what, addr(newPendingRow(r))); err != nil {
			return err
		}
	}
	return nil
}

func checkPending(what string, r ledger.PendingRecord) error {
	if err := needID(what, "ID", r.ID); err != nil {
		return err
	}
	if err := needID(what, "Subject.Project", r.Subject.Project); err != nil {
		return err
	}
	if !r.Kind.Valid() {
		return invalid("%s: Kind is %q", what, r.Kind)
	}
	if !r.Stops.Valid() {
		return invalid("%s: Stops is %q", what, r.Stops)
	}
	if len(r.Notes) > 0 || r.Answer != nil || r.Withdrawn != nil {
		return invalid("%s: a new pending item has no Notes, Answer or Withdrawn", what)
	}
	return needRegistrant(what, "By.Registrant", r.By.Registrant)
}

// pendingNotes appends each note at the next position of its pending item.
func (p *persister) pendingNotes(w model.Writes) error {
	for _, n := range w.PendingNotes {
		what := fmt.Sprintf("note of pending item %s", n.Pending)
		if err := needID(what, "Pending", n.Pending); err != nil {
			return err
		}
		position, err := p.nextPosition(&pendingNoteRow{}, "pending_id = ?", n.Pending)
		if err != nil {
			return fmt.Errorf("position of %s: %w", what, err)
		}
		if err := p.create(what, addr(newPendingNoteRow(n.Pending, position, n.Note))); err != nil {
			return err
		}
	}
	return nil
}

// nextPosition returns one above the largest position of the rows of model
// that match the condition, 1 when there are none.
func (p *persister) nextPosition(model any, cond string, args ...any) (int, error) {
	var largest int
	err := p.tx.Model(model).Where(cond, args...).Select("COALESCE(MAX(position), 0)").Scan(&largest).Error
	if err != nil {
		return 0, err
	}
	return largest + 1, nil
}

// pendingAnswers records the answers of pending items that have none.
func (p *persister) pendingAnswers(w model.Writes) error {
	for _, a := range w.PendingAnswers {
		what := fmt.Sprintf("pending item %s", a.Pending)
		if err := needID(what, "Pending", a.Pending); err != nil {
			return err
		}
		if a.Answer.At.IsZero() {
			return invalid("%s: Answer.At is zero", what)
		}
		if err := needRegistrant(what, "Answer.By", a.Answer.By); err != nil {
			return err
		}
		at, by := a.Answer.At, a.Answer.By
		res := p.tx.Model(&pendingRow{}).Where("id = ? AND answered_at IS NULL", a.Pending).
			Select("answered_at", "answer_text", "answer_by").
			Updates(pendingRow{AnsweredAt: &at, AnswerText: a.Answer.Text, AnswerBy: &by})
		if res.Error != nil {
			return fmt.Errorf("answer %s: %w", what, res.Error)
		}
		if res.RowsAffected == 0 {
			return p.guarded(&pendingRow{}, what+" (answer)", "id = ?", a.Pending)
		}
	}
	return nil
}

// pendingWithdrawals withdraws the pending items that are not withdrawn.
func (p *persister) pendingWithdrawals(w model.Writes) error {
	for _, wd := range w.PendingWithdrawals {
		what := fmt.Sprintf("pending item %s", wd.Pending)
		if err := needID(what, "Pending", wd.Pending); err != nil {
			return err
		}
		if err := needRegistrant(what, "Removal.By", wd.Removal.By); err != nil {
			return err
		}
		if err := needRemovalTime(what, "Removal", &wd.Removal); err != nil {
			return err
		}
		gone := newRemoval(&wd.Removal)
		res := p.tx.Model(&pendingRow{}).Where("id = ? AND withdrawn_at IS NULL", wd.Pending).
			Select("withdrawn_at", "withdrawn_by", "withdrawn_reason").Updates(pendingRow{Withdrawn: gone})
		if res.Error != nil {
			return fmt.Errorf("withdraw %s: %w", what, res.Error)
		}
		if res.RowsAffected == 0 {
			return p.guarded(&pendingRow{}, what+" (withdrawal)", "id = ?", wd.Pending)
		}
	}
	return nil
}

// corrections appends each correction record to its target's corrections, at
// the next position, and applies the new values to the target row in place.
func (p *persister) corrections(w model.Writes) error {
	for _, c := range w.Corrections {
		switch {
		case c.Event != "" && c.Decision == "":
			if err := p.correctEvent(c); err != nil {
				return err
			}
		case c.Decision != "" && c.Event == "":
			if err := p.correctDecision(c); err != nil {
				return err
			}
		default:
			return invalid("correction: exactly one of Event and Decision is set (Event %q, Decision %q)",
				c.Event, c.Decision)
		}
	}
	return nil
}

func checkCorrectionRecord(what string, r ledger.CorrectionRecord) error {
	if r.At.IsZero() {
		return invalid("%s: Record.At is zero", what)
	}
	return needRegistrant(what, "Record.By", r.By)
}

func (p *persister) correctEvent(c model.CorrectionWrite) error {
	what := fmt.Sprintf("correction of event %s", c.Event)
	if c.NewEvent == nil {
		return invalid("%s: NewEvent is nil", what)
	}
	if c.NewDecision != nil || c.Record.Decision != nil {
		return invalid("%s: carries the values of a decision", what)
	}
	if err := checkCorrectionRecord(what, c.Record); err != nil {
		return err
	}
	var row eventRow
	if err := p.tx.Where("id = ?", c.Event).Take(&row).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return fmt.Errorf("%w: event %s", ErrNotFound, c.Event)
		}
		return fmt.Errorf("read event %s: %w", c.Event, err)
	}
	fix := c.NewEvent
	var columns []string
	if fix.Reason != nil {
		row.Reason = *fix.Reason
		columns = append(columns, "reason")
	}
	if fix.Cause != nil {
		if k := fix.Cause.Kind; k != "" && !k.Valid() {
			return invalid("%s: NewEvent.Cause.Kind is %q", what, k)
		}
		cause := fix.Cause
		row.CauseKind, row.CauseEvent, row.CauseDecision, row.CausePending = cause.Kind, cause.Event, cause.Decision, cause.Pending
		row.CauseRun, row.CauseReport, row.CauseControl = cause.Run, cause.Report, cause.Control
		columns = append(columns, "cause_kind", "cause_event", "cause_decision", "cause_pending", "cause_run",
			"cause_report", "cause_control")
	}
	if len(fix.IssueTexts) > 0 {
		payload, err := correctIssueTexts(row, fix.IssueTexts)
		if err != nil {
			return invalid("%s: %v", what, err)
		}
		row.Payload = payload
		columns = append(columns, "payload")
	}
	if len(columns) > 0 {
		err := p.tx.Model(&eventRow{}).Where("id = ?", c.Event).Select(columns).Updates(row).Error
		if err != nil {
			return fmt.Errorf("apply %s: %w", what, err)
		}
	}
	position, err := p.nextPosition(&correctionRow{}, "target_kind = ? AND target_id = ?", targetEvent, string(c.Event))
	if err != nil {
		return fmt.Errorf("position of %s: %w", what, err)
	}
	return p.create(what, addr(newCorrectionRow(targetEvent, string(c.Event), position, row.ItemID, c.Record)))
}

// correctIssueTexts returns the payload of a returned event with the texts of
// its issues replaced by issue ID. An event of another kind or an issue the
// payload does not have is an error.
func correctIssueTexts(row eventRow, texts map[string]string) (string, error) {
	if row.Kind != ledger.EventReturned {
		return "", fmt.Errorf("IssueTexts belongs to a returned event, not %q", row.Kind)
	}
	decoded, err := decodePayload(row.Kind, row.Payload, row.Size)
	if err != nil {
		return "", err
	}
	returned, ok := decoded.(ledger.Returned)
	if !ok {
		return "", fmt.Errorf("payload %T is not a returned payload", decoded)
	}
	issues := append([]ledger.ReviewIssue(nil), returned.Issues...)
	seen := make(map[string]bool, len(texts))
	for i := range issues {
		if text, ok := texts[issues[i].ID]; ok {
			issues[i].Text = text
			seen[issues[i].ID] = true
		}
	}
	for id := range texts {
		if !seen[id] {
			return "", fmt.Errorf("the event has no issue %q", id)
		}
	}
	returned.Issues = issues
	encoded, _, err := encodePayload(row.Kind, returned)
	return encoded, err
}

func (p *persister) correctDecision(c model.CorrectionWrite) error {
	what := fmt.Sprintf("correction of decision %s", c.Decision)
	if c.NewDecision == nil {
		return invalid("%s: NewDecision is nil", what)
	}
	if c.NewEvent != nil || c.Record.Event != nil {
		return invalid("%s: carries the values of an event", what)
	}
	if err := checkCorrectionRecord(what, c.Record); err != nil {
		return err
	}
	var row decisionRow
	if err := p.tx.Where("id = ?", c.Decision).Take(&row).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return fmt.Errorf("%w: decision %s", ErrNotFound, c.Decision)
		}
		return fmt.Errorf("read decision %s: %w", c.Decision, err)
	}
	fix := c.NewDecision
	var columns []string
	set := func(column string, text *string, field *string) {
		if text != nil {
			*field = *text
			columns = append(columns, column)
		}
	}
	set("question", fix.Question, &row.Question)
	set("choice", fix.Choice, &row.Choice)
	set("rationale", fix.Rationale, &row.Rationale)
	set("undo", fix.Undo, &row.Undo)
	if fix.Options != nil {
		row.Options = fix.Options
		columns = append(columns, "options")
	}
	if fix.Basis != nil {
		row.Basis = nil
		if *fix.Basis != (ledger.Basis{}) {
			row.Basis = fix.Basis
		}
		columns = append(columns, "basis")
	}
	if len(columns) > 0 {
		err := p.tx.Model(&decisionRow{}).Where("id = ?", c.Decision).Select(columns).Updates(row).Error
		if err != nil {
			return fmt.Errorf("apply %s: %w", what, err)
		}
	}
	position, err := p.nextPosition(&correctionRow{}, "target_kind = ? AND target_id = ?", targetDecision, string(c.Decision))
	if err != nil {
		return fmt.Errorf("position of %s: %w", what, err)
	}
	return p.create(what, addr(newCorrectionRow(targetDecision, string(c.Decision), position, "", c.Record)))
}
