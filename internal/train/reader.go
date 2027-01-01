package train

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Reader is the read interface of the train.
//
// Every method that takes tx runs in the caller's transaction, read-only or
// write, so a caller can read train state inside its own processing
// transaction. A nil tx means the method opens its own read-only transaction.
// No query writes. A project the train has never seen gives an empty list or
// view, not an error. When ctx carries no tenant, the methods return an error
// wrapping tenant.ErrNoTenantInContext of speed's tenant package.
//
// The embedded Waiter's sequence grows after every committed transaction that
// changed a train table.
type Reader interface {
	changeseq.Waiter

	// ReadEvents returns the events of the project with Seq greater than
	// after, ascending, at most limit. It requires after >= 0 and
	// 1 <= limit <= 1000, and returns ErrInvalidRequest otherwise.
	ReadEvents(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]Event, error)

	// TrainView returns the state of every target branch of the project.
	TrainView(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (TrainView, error)

	// Entry returns the unit's latest boarding entry in the project, or
	// ErrUnitNotSubmitted when the unit never had one.
	Entry(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) (EntryDetail, error)

	// Params returns the project's train params, DefaultParams until the
	// first SetParams.
	Params(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (Params, error)

	// SegmentHistory returns every segment of every boarding entry of the
	// unit, oldest first.
	SegmentHistory(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) ([]SegmentView, error)

	// BuildDurations returns the build durations of segments that boarded,
	// selected by end time.
	BuildDurations(ctx context.Context, tx *gorm.DB, f Filter) ([]BuildDuration, error)

	// CheckDurations returns the first check of each segment, selected by end
	// time.
	CheckDurations(ctx context.Context, tx *gorm.DB, f Filter) ([]CheckDuration, error)

	// UnavailablePeriods returns the periods in which a target or the project
	// could not take units, selected by overlap with the filter.
	UnavailablePeriods(ctx context.Context, tx *gorm.DB, f Filter) ([]UnavailablePeriod, error)

	// BlockedActions returns the actions that fail consecutively and are
	// still retried, the oldest first failure first.
	BlockedActions(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]BlockedAction, error)
}

var _ changeseq.Waiter = Reader(nil)
