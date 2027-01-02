package store

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// SetPosition inserts p or moves the stored position of p's project and
// source to p. It returns ErrConflict when p.Position is below the stored one.
func (s *Store) SetPosition(ctx context.Context, tx *gorm.DB, p Position) error {
	return s.write(ctx, tx, "position", func(tx *gorm.DB) error {
		var stored positionRow
		ok, err := first(tx, &stored, "project_id = ? AND source = ?", p.Project, p.Source)
		switch {
		case err != nil:
			return err
		case ok && p.Position < stored.Position.Position:
			return fmt.Errorf("%w: position %d of source %q of project %q is below the stored %d", ErrConflict,
				p.Position, p.Source, p.Project, stored.Position.Position)
		}
		return put(tx, &positionRow{Position: p})
	})
}

// AddInput adds in with the next number of its project, or returns the input
// of the project with in's Kind and Identity and false, writing nothing. It
// returns ErrInvalid when in has no Kind or Identity or Payload is not JSON.
func (s *Store) AddInput(ctx context.Context, tx *gorm.DB, in Input) (Input, bool, error) {
	row := inputRow{Input: in}
	var added bool
	err := s.change(ctx, tx, "input", func(tx *gorm.DB) (bool, error) {
		if err := need(in, "Kind", "Identity"); err != nil {
			return false, err
		}
		if err := needJSON(in, "Payload"); err != nil {
			return false, err
		}
		var err error
		added, err = insertOrGet(tx, &row, numberIn[inputRow](tx, "seq", &row.Seq, in.Project),
			"project_id = ? AND kind = ? AND identity = ?", in.Project, in.Kind, in.Identity)
		return added, err
	})
	return addOutcome(row.Input, added, err)
}

// AddStall adds st with the next number of its project, or returns the stall
// of the project with st's Key that is not cleared and false, writing nothing.
// It returns ErrInvalid when st has no Key or Kind.
func (s *Store) AddStall(ctx context.Context, tx *gorm.DB, st Stall) (Stall, bool, error) {
	row := stallRow{Stall: st}
	var added bool
	err := s.change(ctx, tx, "stall", func(tx *gorm.DB) (bool, error) {
		if err := need(st, "Key", "Kind"); err != nil {
			return false, err
		}
		var err error
		added, err = insertOrGet(tx, &row, numberIn[stallRow](tx, "no", &row.No, st.Project),
			"project_id = ? AND key = ? AND cleared_at IS NULL", st.Project, st.Key)
		return added, err
	})
	return addOutcome(row.Stall, added, err)
}

// ClearStall clears at at the stall of project with key that is not cleared,
// and reports false when there is none.
func (s *Store) ClearStall(ctx context.Context, tx *gorm.DB, project ids.ProjectID, key string, at time.Time) (bool, error) {
	var cleared bool
	err := s.change(ctx, tx, "stall clearing", func(tx *gorm.DB) (bool, error) {
		var row stallRow
		ok, err := first(tx, &row, "project_id = ? AND key = ? AND cleared_at IS NULL", project, key)
		if err != nil || !ok {
			return false, err
		}
		row.ClearedAt = &at
		cleared = true
		return true, put(tx, &row)
	})
	return cleared && err == nil, err
}

// AddControlResult adds c with the tenant's next control result position, or
// returns the control result with c's ID and false, writing nothing. It
// returns ErrInvalid when c has no ID or Kind, or Request or Result is not
// JSON.
func (s *Store) AddControlResult(ctx context.Context, tx *gorm.DB, c ControlResult) (ControlResult, bool, error) {
	row := controlResultRow{ControlResult: c}
	var added bool
	err := s.change(ctx, tx, "control result", func(tx *gorm.DB) (bool, error) {
		if err := validControlResult(c); err != nil {
			return false, err
		}
		var err error
		added, err = insertOrGet(tx, &row, func() (err error) {
			row.Position, err = nextNumber(tx, &controlResultRow{}, "position", "")
			return err
		}, "id = ?", c.ID)
		return added, err
	})
	return addOutcome(row.ControlResult, added, err)
}

// PutControlResult replaces the control result with c's ID by c, keeping the
// stored CreatedAt and giving it the tenant's next control result position,
// and returns it as stored. It returns ErrNotFound when there is no such
// control result, and ErrInvalid as AddControlResult does.
func (s *Store) PutControlResult(ctx context.Context, tx *gorm.DB, c ControlResult) (ControlResult, error) {
	row := controlResultRow{ControlResult: c}
	err := s.write(ctx, tx, "control result", func(tx *gorm.DB) error {
		if err := validControlResult(c); err != nil {
			return err
		}
		var stored controlResultRow
		if err := load(tx, &stored, fmt.Sprintf("control result %q", c.ID), "id = ?", c.ID); err != nil {
			return err
		}
		position, err := nextNumber(tx, &controlResultRow{}, "position", "")
		if err != nil {
			return err
		}
		row.CreatedAt, row.Position = stored.CreatedAt, position
		return put(tx, &row)
	})
	return putOutcome(row.ControlResult, err)
}

// PruneControlResults deletes the final control results of project updated
// before before, except the tenant's control result with the largest
// position and the results of tells whose words delivery has a reply, which
// the reply stream reads the words from, then every control record whose control result no longer exists,
// except the tenant's control record with the largest position, and returns
// how many control results it deleted.
func (s *Store) PruneControlResults(ctx context.Context, tx *gorm.DB, project ids.ProjectID, before time.Time) (int, error) {
	var n int
	err := s.change(ctx, tx, "control result pruning", func(tx *gorm.DB) (bool, error) {
		top, err := largestIn(tx, &controlResultRow{}, "position", "")
		if err != nil {
			return false, err
		}
		recordTop, err := largestIn(tx, &controlRecordRow{}, "position", "")
		if err != nil {
			return false, err
		}
		res := tx.Where("project_id = ? AND final = ? AND updated_at < ? AND position < ? AND NOT EXISTS ("+
			"SELECT 1 FROM flow_deliveries d WHERE d.tenant_id = flow_control_results.tenant_id "+
			"AND d.kind = ? AND d.ref = flow_control_results.id AND d.reply_at IS NOT NULL)",
			project, true, before, top, deliveryKindWords).Delete(&controlResultRow{})
		if res.Error != nil {
			return false, res.Error
		}
		n = int(res.RowsAffected)
		orphans := tx.Where("position < ? AND NOT EXISTS (SELECT 1 FROM flow_control_results r "+
			"WHERE r.tenant_id = flow_control_records.tenant_id AND r.id = flow_control_records.control_id)",
			recordTop).Delete(&controlRecordRow{})
		return n > 0 || orphans.RowsAffected > 0, orphans.Error
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// deliveryKindWords is the kind of a delivery of a tell's words, which has the
// tell's control as its ref.
const deliveryKindWords = "words"

func validControlResult(c ControlResult) error {
	if err := need(c, "ID", "Kind"); err != nil {
		return err
	}
	return needJSON(c, "Request", "Result")
}
