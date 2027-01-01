package store

import (
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

func sessionStream(kind agent.SessionKind, owner agent.Owner) agent.ChangeStream {
	if kind == agent.KindAssistant {
		return agent.AssistantStream
	}
	return agent.ProjectStream(owner.Project)
}

func questionStream(targetProject ids.ProjectID) agent.ChangeStream {
	return agent.ProjectStream(targetProject)
}

// appendChange appends c to stream in tx at the position after the stream's
// last one in the context's tenant, ignoring c's Stream and Seq, and refuses an
// outcome of kind not_started. Call it only in a write transaction: its lock
// keeps a concurrent append from taking the same position.
func appendChange(tx *gorm.DB, stream agent.ChangeStream, c agent.RunChange) (agent.RunChange, error) {
	if c.Kind == agent.ChangeOutcome && c.Outcome != nil && c.Outcome.Kind == agent.OutcomeNotStarted {
		return agent.RunChange{}, fmt.Errorf("%w: a not_started outcome is not a change", agent.ErrInvalidRequest)
	}
	var last []RunChangeRow
	if err := tx.Select("seq").Where("stream = ?", string(stream)).Order("seq DESC").Limit(1).Find(&last).Error; err != nil {
		return agent.RunChange{}, err
	}
	next := uint64(1)
	if len(last) > 0 {
		next = last[0].Seq + 1
	}
	row := RunChangeRow{
		Stream: stream, Seq: next, Kind: c.Kind, At: c.At.UTC(), RunID: c.Run, SessionID: c.Session,
		QuestionID: c.Question, MessageID: c.Message, Purpose: c.Purpose, Outcome: c.Outcome,
	}
	if err := tx.Create(&row).Error; err != nil {
		return agent.RunChange{}, err
	}
	return row.change(), nil
}
