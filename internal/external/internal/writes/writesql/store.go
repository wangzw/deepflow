// Package writesql is the write-record store over external's tables:
// external_write_records, external_issues and external_target_branches.
package writesql

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/internal/store"
	"github.com/wangzw/deepflow/internal/external/internal/writes"
)

var _ writes.Store = (*Store)(nil)

// Store implements writes.Store. Put commits in a transaction of its own, and
// AddTargetBranch in one only when the branch is not yet recorded; the reads,
// and AddTargetBranch's look for the branch, run in a read-only one of their
// own. The tenant is the one the context carries. A Store is safe for
// concurrent use.
type Store struct {
	gdb   *gorm.DB
	clock clock.Clock
}

// New returns a Store over the database handle gdb. clk stamps when a record
// last changed and finished and when a target branch was first recorded.
func New(gdb *gorm.DB, clk clock.Clock) *Store {
	return &Store{gdb: gdb, clock: clk}
}

// Record implements writes.Store.
func (s *Store) Record(ctx context.Context, key ids.IdempotencyKey) (writes.Record, bool, error) {
	var (
		r     writes.Record
		found bool
	)
	err := dbtx.ReadOnly(ctx, s.gdb, nil, func(tx *gorm.DB) error {
		row, ok, err := recordRow(tx, key)
		if err != nil || !ok {
			return err
		}
		r, err = recordOf(row)
		found = err == nil
		return err
	})
	return r, found, err
}

// Put implements writes.Store.
func (s *Store) Put(ctx context.Context, r writes.Record, issue *external.IssueState) error {
	if err := requireTenant(ctx); err != nil {
		return err
	}
	if r.Key == "" {
		return fmt.Errorf("%w: empty key", external.ErrInvalid)
	}
	if !r.State.Valid() {
		return fmt.Errorf("%w: state %q", external.ErrInvalid, r.State)
	}
	row, err := rowOf(r, clock.NowUTC(s.clock))
	if err != nil {
		return err
	}
	return db.Transact(ctx, s.gdb, func(_ context.Context, tx *gorm.DB) error {
		old, found, err := recordRow(tx, r.Key)
		switch {
		case err != nil:
			return err
		case found && writes.State(old.State) == writes.StateSucceeded:
			return fmt.Errorf("writesql: record %q already succeeded", r.Key)
		case found:
			err = tx.Model(&store.WriteRecordRow{}).Where("idempotency_key = ?", row.IdempotencyKey).Updates(map[string]any{
				"project_id": row.ProjectID, "op_kind": row.OpKind, "item_id": row.ItemID,
				"request_ref": row.RequestRef, "digest": row.Digest, "op": row.Op, "state": row.State,
				"sent_at": row.SentAt, "reruns": row.Reruns, "outcome": row.Outcome,
				"failure_cause": row.FailureCause, "failure_text": row.FailureText,
				"finished_at": row.FinishedAt, "updated_at": row.UpdatedAt,
			}).Error
		default:
			err = tx.Create(&row).Error
		}
		if err != nil || issue == nil {
			return err
		}
		return addIssue(tx, r.Project, *issue)
	})
}

// IssueOf implements writes.Store.
func (s *Store) IssueOf(ctx context.Context, project ids.ProjectID, item ids.ItemID) (external.IssueRef, bool, error) {
	var (
		ref   external.IssueRef
		found bool
	)
	err := dbtx.ReadOnly(ctx, s.gdb, nil, func(tx *gorm.DB) error {
		var rows []store.IssueRow
		if err := tx.Where("project_id = ? AND item_id = ?", string(project), string(item)).Limit(1).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) > 0 {
			ref, found = external.IssueRef{Ref: rows[0].IssueRef, URL: rows[0].IssueURL}, true
		}
		return nil
	})
	return ref, found, err
}

// PendingOpens implements writes.Store.
func (s *Store) PendingOpens(ctx context.Context, project ids.ProjectID, item ids.ItemID) ([]writes.Record, error) {
	var out []writes.Record
	err := dbtx.ReadOnly(ctx, s.gdb, nil, func(tx *gorm.DB) error {
		var rows []store.WriteRecordRow
		err := tx.Where("project_id = ? AND op_kind = ? AND item_id = ? AND state = ?",
			string(project), string(forge.OpOpenIssue), string(item), string(writes.StateSent)).
			Order("sent_at, idempotency_key").Find(&rows).Error
		if err != nil {
			return err
		}
		out = make([]writes.Record, 0, len(rows))
		for _, row := range rows {
			r, err := recordOf(row)
			if err != nil {
				return err
			}
			out = append(out, r)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ClosedByService implements writes.Store.
func (s *Store) ClosedByService(ctx context.Context, project ids.ProjectID, req external.CheckRequestRef) (bool, error) {
	var closed bool
	err := dbtx.ReadOnly(ctx, s.gdb, nil, func(tx *gorm.DB) error {
		var rows []store.WriteRecordRow
		err := tx.Select("idempotency_key").
			Where("project_id = ? AND op_kind = ? AND request_ref = ? AND state IN ?",
				string(project), string(forge.OpCloseCheckRequest), req.Ref,
				[]string{string(writes.StateSent), string(writes.StateSucceeded)}).
			Limit(1).Find(&rows).Error
		closed = len(rows) > 0
		return err
	})
	return closed, err
}

// AddTargetBranch implements writes.Store.
func (s *Store) AddTargetBranch(ctx context.Context, project ids.ProjectID, branch string) error {
	if err := requireTenant(ctx); err != nil {
		return err
	}
	if branch == "" {
		return fmt.Errorf("%w: empty branch", external.ErrInvalid)
	}
	var recorded bool
	err := dbtx.ReadOnly(ctx, s.gdb, nil, func(tx *gorm.DB) error {
		var rows []store.TargetBranchRow
		err := tx.Select("branch").Where("project_id = ? AND branch = ?", string(project), branch).Limit(1).Find(&rows).Error
		recorded = len(rows) > 0
		return err
	})
	if err != nil || recorded {
		return err
	}
	now := clock.NowUTC(s.clock)
	return db.Transact(ctx, s.gdb, func(_ context.Context, tx *gorm.DB) error {
		return tx.Clauses(clause.OnConflict{DoNothing: true}).
			Create(&store.TargetBranchRow{ProjectID: string(project), Branch: branch, RecordedAt: &now}).Error
	})
}

// requireTenant refuses a context without a tenant before a method checks its
// arguments, so such a context never yields external.ErrInvalid.
func requireTenant(ctx context.Context) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return fmt.Errorf("writesql: %w", tenant.ErrNoTenantInContext)
	}
	return nil
}

// addIssue maps issue.Item of project to issue.Issue unless the item is
// already mapped.
func addIssue(tx *gorm.DB, project ids.ProjectID, issue external.IssueState) error {
	var rows []store.IssueRow
	err := tx.Select("item_id").Where("project_id = ? AND item_id = ?", string(project), string(issue.Item)).Limit(1).Find(&rows).Error
	if err != nil || len(rows) > 0 {
		return err
	}
	return tx.Create(&store.IssueRow{
		ProjectID: string(project), ItemID: string(issue.Item),
		IssueRef: issue.Issue.Ref, IssueURL: issue.Issue.URL, Open: issue.Open,
	}).Error
}

func recordRow(tx *gorm.DB, key ids.IdempotencyKey) (store.WriteRecordRow, bool, error) {
	var rows []store.WriteRecordRow
	if err := tx.Where("idempotency_key = ?", string(key)).Limit(1).Find(&rows).Error; err != nil || len(rows) == 0 {
		return store.WriteRecordRow{}, false, err
	}
	return rows[0], true, nil
}

// rowOf encodes r as changed at now; the outcome is stored only for a
// succeeded record, and a sent record has not finished.
func rowOf(r writes.Record, now time.Time) (store.WriteRecordRow, error) {
	op, err := json.Marshal(r.Op)
	if err != nil {
		return store.WriteRecordRow{}, fmt.Errorf("writesql: encode operation of %q: %w", r.Key, err)
	}
	var outcome []byte
	if r.State == writes.StateSucceeded {
		if outcome, err = json.Marshal(r.Outcome); err != nil {
			return store.WriteRecordRow{}, fmt.Errorf("writesql: encode outcome of %q: %w", r.Key, err)
		}
	}
	var finished *time.Time
	if r.State == writes.StateSucceeded || r.State == writes.StateFailed {
		finished = &now
	}
	return store.WriteRecordRow{
		IdempotencyKey: string(r.Key),
		ProjectID:      string(r.Project),
		OpKind:         string(r.Op.Kind),
		ItemID:         string(r.Op.Item),
		RequestRef:     r.Op.Request.Ref,
		Digest:         r.Digest,
		Op:             string(op),
		State:          string(r.State),
		SentAt:         r.Sent.At.UTC(),
		Reruns:         r.Sent.Reruns,
		Outcome:        string(outcome),
		FailureCause:   string(r.Failure),
		FailureText:    r.Text,
		FinishedAt:     finished,
		UpdatedAt:      &now,
	}, nil
}

func recordOf(row store.WriteRecordRow) (writes.Record, error) {
	r := writes.Record{
		Key:     ids.IdempotencyKey(row.IdempotencyKey),
		Project: ids.ProjectID(row.ProjectID),
		Digest:  row.Digest,
		State:   writes.State(row.State),
		Sent:    forge.Sent{At: row.SentAt, Reruns: row.Reruns},
		Failure: external.Cause(row.FailureCause),
		Text:    row.FailureText,
	}
	if err := json.Unmarshal([]byte(row.Op), &r.Op); err != nil {
		return writes.Record{}, fmt.Errorf("writesql: decode operation of %q: %w", row.IdempotencyKey, err)
	}
	if row.Outcome != "" {
		if err := json.Unmarshal([]byte(row.Outcome), &r.Outcome); err != nil {
			return writes.Record{}, fmt.Errorf("writesql: decode outcome of %q: %w", row.IdempotencyKey, err)
		}
	}
	return r, nil
}
