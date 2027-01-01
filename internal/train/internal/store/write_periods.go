package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

var (
	openPeriodKey = uniqueKey{columns: []string{"project_id", "target", "reason"}, where: "ended_at IS NULL"}
	baseCheckKey  = uniqueKey{columns: []string{"project_id", "base", "command_digest"}}
)

// OpenPeriod records p as the open unavailable period of its Target and
// Reason, numbered one above the largest number of the project, and returns
// it with true; the No given is ignored and an empty Target is the whole
// project. When the project has an open period of that Target and Reason,
// OpenPeriod writes nothing and returns it and false. p without a Project,
// Reason or StartedAt, or with an EndedAt, is ErrInvalid. OpenPeriod creates
// the project's row as PutParams does.
func (s *Store) OpenPeriod(ctx context.Context, tx *gorm.DB, p PeriodRecord) (PeriodRecord, bool, error) {
	var stored periodRow
	var added bool
	err := s.write(ctx, tx, fmt.Sprintf("open a %s period of target %q of project %s", p.Reason, p.Target, p.Project), func(tx *gorm.DB) error {
		err := checkFields(ErrInvalid, "is missing", []fieldCheck{
			{"PeriodRecord.Project", p.Project != ""},
			{"PeriodRecord.Reason", p.Reason != ""},
			{"PeriodRecord.StartedAt", !p.StartedAt.IsZero()},
		})
		if err == nil && !p.EndedAt.IsZero() {
			err = fmt.Errorf("%w: PeriodRecord.EndedAt is set", ErrInvalid)
		}
		if err == nil {
			err = ensureProject(tx, p.Project)
		}
		if err != nil {
			return err
		}
		row := newPeriodRow(p)
		if row.No, err = nextNumber(tx, &periodRow{}, p.Project, `"no"`); err != nil {
			return err
		}
		stored, added, err = insertOrGet(tx, row, openPeriodKey)
		return err
	})
	if err != nil {
		return PeriodRecord{}, false, err
	}
	return stored.record(), added, nil
}

// ClosePeriod ends the project's open unavailable period of target and
// reason at endedAt and reports whether there was one; an empty target is
// the whole project. A missing project, reason or endedAt is ErrInvalid.
func (s *Store) ClosePeriod(ctx context.Context, tx *gorm.DB, project ids.ProjectID, target string, reason train.UnavailableReason, endedAt time.Time) (bool, error) {
	var closed bool
	err := s.write(ctx, tx, fmt.Sprintf("close the %s period of target %q of project %s", reason, target, project), func(tx *gorm.DB) error {
		err := checkFields(ErrInvalid, "is missing", []fieldCheck{
			{"project", project != ""},
			{"reason", reason != ""},
			{"endedAt", !endedAt.IsZero()},
		})
		if err != nil {
			return err
		}
		res := tx.Model(&periodRow{}).Where("project_id = ? AND target = ? AND reason = ? AND ended_at IS NULL", project, target, reason).
			Update("ended_at", endedAt)
		closed = res.RowsAffected > 0
		return res.Error
	})
	return closed && err == nil, err
}

// PutBaseCheck records b, the result of the basic check command with b's
// CommandDigest on b's Base, and returns it with true. When the project has
// a result for that base and digest, PutBaseCheck writes nothing and returns
// the stored result and false: a result is kept, so the check does not run
// again on the same base (design-train "构建合并段"). b without a Project,
// Base, CommandDigest or RecordedAt is ErrInvalid. PutBaseCheck creates the
// project's row as PutParams does.
func (s *Store) PutBaseCheck(ctx context.Context, tx *gorm.DB, b BaseCheckRecord) (BaseCheckRecord, bool, error) {
	var stored baseCheckRow
	var added bool
	err := s.write(ctx, tx, fmt.Sprintf("put the base check of %s of project %s", b.Base, b.Project), func(tx *gorm.DB) error {
		err := checkFields(ErrInvalid, "is missing", []fieldCheck{
			{"BaseCheckRecord.Project", b.Project != ""},
			{"BaseCheckRecord.Base", b.Base != ""},
			{"BaseCheckRecord.CommandDigest", b.CommandDigest != ""},
			{"BaseCheckRecord.RecordedAt", !b.RecordedAt.IsZero()},
		})
		if err == nil {
			err = ensureProject(tx, b.Project)
		}
		if err != nil {
			return err
		}
		stored, added, err = insertOrGet(tx, newBaseCheckRow(b), baseCheckKey)
		return err
	})
	if err != nil {
		return BaseCheckRecord{}, false, err
	}
	return stored.record(), added, nil
}

// DigestCommand returns the digest of a basic check command that
// BaseCheckRecord.CommandDigest holds: the lowercase hex SHA-256 of its text.
func DigestCommand(command string) string {
	sum := sha256.Sum256([]byte(command))
	return hex.EncodeToString(sum[:])
}
