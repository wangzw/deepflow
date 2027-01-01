package store

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// PutParams stores the project's train params. Params that
// train.Params.Validate refuses are ErrInvalid and change nothing. Like every
// write of a project's record, PutParams creates the project's row, with
// default params and counters of 1, when the project has none.
func (s *Store) PutParams(ctx context.Context, tx *gorm.DB, project ids.ProjectID, p train.Params) error {
	return s.write(ctx, tx, "put the params of project "+string(project), func(tx *gorm.DB) error {
		if err := p.Validate(); err != nil {
			return fmt.Errorf("%w: Params: %w", ErrInvalid, err)
		}
		return setProject(tx, ProjectRecord{Project: project, Params: p}, "params")
	})
}

// SetPaused records that the project is paused since the given time, or,
// with a zero since, that it is not paused.
func (s *Store) SetPaused(ctx context.Context, tx *gorm.DB, project ids.ProjectID, since time.Time) error {
	return s.write(ctx, tx, "set the pause of project "+string(project), func(tx *gorm.DB) error {
		return setProject(tx, ProjectRecord{Project: project, PausedSince: since}, "paused_since")
	})
}

// SetSandbox records the reported condition of the project's sandbox, or,
// with nil, clears it. A non-nil c without a Cause is ErrInvalid.
func (s *Store) SetSandbox(ctx context.Context, tx *gorm.DB, project ids.ProjectID, c *SandboxRecord) error {
	return s.write(ctx, tx, "set the sandbox condition of project "+string(project), func(tx *gorm.DB) error {
		if c != nil {
			if err := checkFields(ErrInvalid, "is missing", []fieldCheck{{"SandboxRecord.Cause", c.Cause != ""}}); err != nil {
				return err
			}
		}
		return setProject(tx, ProjectRecord{Project: project, Sandbox: c}, "sandbox_cause", "sandbox_directory", "sandbox_credentials")
	})
}

// AdvanceCounters sets the project's counters to c. A counter of c below 1 is
// ErrInvalid; one below the stored value is ErrConflict and changes no
// counter (design-train "核心数据结构").
func (s *Store) AdvanceCounters(ctx context.Context, tx *gorm.DB, project ids.ProjectID, c Counters) error {
	return s.write(ctx, tx, "advance the counters of project "+string(project), func(tx *gorm.DB) error {
		if err := checkProject(project); err != nil {
			return err
		}
		given := c.values()
		for i, v := range given {
			if v < 1 {
				return fmt.Errorf("%w: Counters.%s is %d, below 1", ErrInvalid, counterNames[i], v)
			}
		}
		if err := ensureProject(tx, project); err != nil {
			return err
		}
		var row projectRow
		if err := tx.Where("project_id = ?", project).Take(&row).Error; err != nil {
			return err
		}
		for i, stored := range row.record().Counters.values() {
			if given[i] < stored {
				return fmt.Errorf("%w: Counters.%s %d is below the stored %d", ErrConflict, counterNames[i], given[i], stored)
			}
		}
		return updateProject(tx, ProjectRecord{Project: project, Counters: c},
			"next_entry_seq", "next_report_number", "next_segment_number", "next_event_seq")
	})
}

// PutTarget inserts the target branch's record or replaces the stored one. It
// creates the project's row as PutParams does.
func (s *Store) PutTarget(ctx context.Context, tx *gorm.DB, t TargetRecord) error {
	return s.write(ctx, tx, fmt.Sprintf("put target %q of project %s", t.Target, t.Project), func(tx *gorm.DB) error {
		err := checkFields(ErrInvalid, "is missing", []fieldCheck{
			{"TargetRecord.Project", t.Project != ""},
			{"TargetRecord.Target", t.Target != ""},
		})
		if err != nil {
			return err
		}
		if err := ensureProject(tx, t.Project); err != nil {
			return err
		}
		row := newTargetRow(t)
		return replace(tx, &row)
	})
}

var counterNames = [4]string{"NextEntrySeq", "NextReportNumber", "NextSegmentNumber", "NextEventSeq"}

// values returns the counters in the order of counterNames.
func (c Counters) values() [4]int64 {
	return [4]int64{c.NextEntrySeq, int64(c.NextReportNumber), c.NextSegmentNumber, c.NextEventSeq}
}

func checkProject(project ids.ProjectID) error {
	return checkFields(ErrInvalid, "is missing", []fieldCheck{{"project", project != ""}})
}

// setProject creates the project's row unless it has one, then sets the named
// columns to the values p gives them.
func setProject(tx *gorm.DB, p ProjectRecord, columns ...string) error {
	if err := checkProject(p.Project); err != nil {
		return err
	}
	if err := ensureProject(tx, p.Project); err != nil {
		return err
	}
	return updateProject(tx, p, columns...)
}

func updateProject(tx *gorm.DB, p ProjectRecord, columns ...string) error {
	row := newProjectRow(p)
	return tx.Model(&projectRow{}).Where("project_id = ?", p.Project).Select(columns).Updates(&row).Error
}

// replace inserts row or, when a row with its primary key is stored, sets
// every other column of that row to row's values.
func replace[R any](tx *gorm.DB, row *R) error {
	return tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(row).Error
}

// fieldCheck names a field of a record and says whether it passes a check.
type fieldCheck struct {
	name string
	ok   bool
}

// checkFields returns sentinel, with the name of the first field that fails
// its check and the problem, or nil when every field passes.
func checkFields(sentinel error, problem string, checks []fieldCheck) error {
	for _, c := range checks {
		if !c.ok {
			return fmt.Errorf("%w: %s %s", sentinel, c.name, problem)
		}
	}
	return nil
}
