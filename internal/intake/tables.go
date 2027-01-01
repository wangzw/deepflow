package intake

import (
	"time"

	"github.com/vislake/speed/pkg/tenant"
)

// conversationRow is a row of intake_conversations.
type conversationRow struct {
	tenant.Model
	ID                 string `gorm:"primaryKey"`
	CreateKey          string
	ProjectID          string
	SessionID          string
	DigestPosition     string
	Failures           int
	StuckRaised        bool
	DiscardKey         string
	CreatedAt          time.Time
	ActiveAt           time.Time
	DiscardRequestedAt *time.Time
	DiscardedAt        *time.Time
}

// TableName names the table.
func (conversationRow) TableName() string { return "intake_conversations" }

// entryRow is a row of intake_entries.
type entryRow struct {
	tenant.Model
	ConversationID     string `gorm:"primaryKey"`
	No                 int64  `gorm:"primaryKey"`
	Seq                int64
	Kind               string
	CreatedAt          time.Time
	UpdatedAt          time.Time
	Text               string
	Key                string
	Delivery           string
	FromConversationID string
	RunID              string
	Control            string
	Target             string
	Words              string
	Outcome            string
	Reason             string
	SessionID          string
	ItemID             string
	AnswersNo          int64
	Settled            bool
}

// TableName names the table.
func (entryRow) TableName() string { return "intake_entries" }

// runRow is a row of intake_runs.
type runRow struct {
	tenant.Model
	Key            string `gorm:"primaryKey"`
	ConversationID string
	SessionID      string
	RunID          string
	Entries        string
	DigestTo       string
	Note           string
	PlannedAt      time.Time
	DispatchedAt   *time.Time
	Outcome        string
	OutcomeReason  string
	EndedAt        *time.Time
}

// TableName names the table.
func (runRow) TableName() string { return "intake_runs" }

// positionRow is a row of intake_positions.
type positionRow struct {
	tenant.Model
	Source    string `gorm:"primaryKey"`
	Position  string
	UpdatedAt time.Time
}

// TableName names the table.
func (positionRow) TableName() string { return "intake_positions" }
