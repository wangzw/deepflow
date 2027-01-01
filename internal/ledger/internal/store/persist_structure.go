package store

import (
	"fmt"

	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// items inserts the new items, each unit with its origin rows.
func (p *persister) items(w model.Writes) error {
	for _, rec := range w.Items {
		what := fmt.Sprintf("item %s", rec.ID)
		if err := checkItem(what, rec); err != nil {
			return err
		}
		row, origins, err := newItemRows(rec)
		if err != nil {
			return err
		}
		if err := p.create(what, &row); err != nil {
			return err
		}
		for i := range origins {
			if err := p.create(what+" origin", &origins[i]); err != nil {
				return err
			}
		}
		p.projects[rec.ID] = rec.Project
	}
	return nil
}

func checkItem(what string, r ledger.ItemRecord) error {
	if err := needID(what, "ID", r.ID); err != nil {
		return err
	}
	if !r.Kind.Valid() {
		return invalid("%s: Kind is %q", what, r.Kind)
	}
	if err := needID(what, "Project", r.Project); err != nil {
		return err
	}
	if r.Unit != nil && !r.Unit.Priority.Valid() {
		return invalid("%s: Unit.Priority is %q", what, r.Unit.Priority)
	}
	return needRegistrant(what, "CreatedBy", r.CreatedBy)
}

// itemUpdates replaces the attributes an update changes: the title, a task's
// scope and criteria, a unit's priority, flags and origins. Everything else of
// the row stays.
func (p *persister) itemUpdates(w model.Writes) error {
	for _, u := range w.ItemUpdates {
		rec := u.New
		what := fmt.Sprintf("item %s", rec.ID)
		if err := checkItem(what, rec); err != nil {
			return err
		}
		row, origins, err := newItemRows(rec)
		if err != nil {
			return err
		}
		var kinds []ledger.ItemKind
		err = p.tx.Model(&itemRow{}).Where("id = ?", rec.ID).Limit(1).Pluck("kind", &kinds).Error
		if err != nil {
			return fmt.Errorf("read %s: %w", what, err)
		}
		if len(kinds) == 0 {
			return fmt.Errorf("%w: %s", ErrNotFound, what)
		}
		if kinds[0] != rec.Kind {
			return invalid("%s: Kind %q differs from the stored %q", what, rec.Kind, kinds[0])
		}
		columns := []string{"title"}
		switch rec.Kind {
		case ledger.ItemTask:
			columns = append(columns, "scope", "done_criteria")
		case ledger.ItemUnit:
			columns = append(columns, "priority", "urgent", "theme", "introduced_unknown")
		}
		err = p.tx.Model(&itemRow{}).Where("id = ?", rec.ID).Select(columns).Updates(row).Error
		if err != nil {
			return fmt.Errorf("update %s: %w", what, err)
		}
		if rec.Kind != ledger.ItemUnit {
			continue
		}
		if err := p.tx.Where("unit_id = ?", rec.ID).Delete(&unitOriginRow{}).Error; err != nil {
			return fmt.Errorf("replace the origins of %s: %w", what, err)
		}
		for i := range origins {
			if err := p.create(what+" origin", &origins[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

// events inserts the new events. Their corrections are written with
// Corrections, not with the event.
func (p *persister) events(w model.Writes) error {
	for _, e := range w.Events {
		what := fmt.Sprintf("event %s", e.ID)
		if err := checkEvent(what, e); err != nil {
			return err
		}
		row, err := newEventRow(e)
		if err != nil {
			return err
		}
		if err := p.create(what, &row); err != nil {
			return err
		}
	}
	return nil
}

func checkEvent(what string, e ledger.EventRecord) error {
	if err := needID(what, "ID", e.ID); err != nil {
		return err
	}
	if err := needID(what, "Item", e.Item); err != nil {
		return err
	}
	if e.Seq < 1 {
		return invalid("%s: Seq is %d", what, e.Seq)
	}
	if !e.Kind.Valid() {
		return invalid("%s: Kind is %q", what, e.Kind)
	}
	if k := e.By.Cause.Kind; k != "" && !k.Valid() {
		return invalid("%s: By.Cause.Kind is %q", what, k)
	}
	if len(e.Corrections) > 0 {
		return invalid("%s: a new event has no Corrections", what)
	}
	if err := needRemovalTime(what, "Deleted", (*ledger.Removal)(e.Deleted)); err != nil {
		return err
	}
	return needRegistrant(what, "By.Registrant", e.By.Registrant)
}

// checkPayloads refuses an invalid enumeration in the payload of a new event
// or in the cause a correction replaced, before any statement of the write.
func checkPayloads(w model.Writes) error {
	for _, e := range w.Events {
		if err := checkPayload(fmt.Sprintf("event %s", e.ID), e.Payload); err != nil {
			return err
		}
	}
	for _, c := range w.Corrections {
		if old := c.Record.Event; old != nil && old.Cause != nil && old.Cause.Kind != "" {
			if err := needValid(fmt.Sprintf("correction of event %s", c.Event), "Record.Event.Cause.Kind", old.Cause.Kind); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkPayload(what string, p ledger.Payload) error {
	switch v := p.(type) {
	case ledger.PlanFailed:
		return needValid(what, "Failure", v.Failure)
	case ledger.PlanInvalidated:
		return needValid(what, "Invalidation", v.Invalidation)
	case ledger.DependencyArranged:
		return checkKey(what, "Dependency", v.Dependency)
	case ledger.Returned:
		for _, issue := range v.Issues {
			if err := needValid(what, fmt.Sprintf("Owner of issue %q", issue.ID), issue.Owner); err != nil {
				return err
			}
		}
		return needValid(what, "ReturnKind", v.ReturnKind)
	case ledger.Unboarded:
		return needValid(what, "Reason", v.Reason)
	}
	return nil
}

// deletions marks events deleted; the event keeps its Seq.
func (p *persister) deletions(w model.Writes) error {
	for _, d := range w.Deletions {
		what := fmt.Sprintf("event %s", d.Event)
		if err := needID(what, "Event", d.Event); err != nil {
			return err
		}
		if err := needRegistrant(what, "Deletion.By", d.Deletion.By); err != nil {
			return err
		}
		if err := needRemovalTime(what, "Deletion", (*ledger.Removal)(&d.Deletion)); err != nil {
			return err
		}
		del := newRemoval((*ledger.Removal)(&d.Deletion))
		res := p.tx.Model(&eventRow{}).Where("id = ? AND deleted_at IS NULL", d.Event).
			Select("deleted_at", "deleted_by", "deleted_reason").Updates(eventRow{Deleted: del})
		if res.Error != nil {
			return fmt.Errorf("delete %s: %w", what, res.Error)
		}
		if res.RowsAffected == 0 {
			return p.guarded(&eventRow{}, what+" (deletion)", "id = ?", d.Event)
		}
	}
	return nil
}

// sizes stores the size of a landed event that has none.
func (p *persister) sizes(w model.Writes) error {
	for _, s := range w.Sizes {
		what := fmt.Sprintf("event %s", s.Event)
		if err := needID(what, "Event", s.Event); err != nil {
			return err
		}
		size := s.New
		res := p.tx.Model(&eventRow{}).Where("id = ? AND kind = ? AND size IS NULL", s.Event, ledger.EventLanded).
			Select("size").Updates(eventRow{Size: &size})
		if res.Error != nil {
			return fmt.Errorf("size %s: %w", what, res.Error)
		}
		if res.RowsAffected > 0 {
			continue
		}
		landed, err := p.exists(&eventRow{}, "id = ? AND kind = ?", s.Event, ledger.EventLanded)
		if err != nil {
			return fmt.Errorf("look up %s: %w", what, err)
		}
		if landed {
			return fmt.Errorf("%w: %s already has a size", ErrConflict, what)
		}
		there, err := p.exists(&eventRow{}, "id = ?", s.Event)
		if err != nil {
			return fmt.Errorf("look up %s: %w", what, err)
		}
		if there {
			return invalid("%s: a size belongs to a landed event", what)
		}
		return fmt.Errorf("%w: %s", ErrNotFound, what)
	}
	return nil
}

// constraints inserts new dependencies and waits, numbering them above the
// tenant's largest seq.
func (p *persister) constraints(w model.Writes) error {
	for _, c := range w.Constraints {
		what := fmt.Sprintf("constraint of %s on %s", c.Key.Waiting, c.Key.Counterpart)
		if err := checkConstraint(what, c); err != nil {
			return err
		}
		project, err := p.projectOf(c.Key.Waiting)
		if err != nil {
			return err
		}
		seq, err := p.allocateSeq()
		if err != nil {
			return err
		}
		row := newConstraintRow(c, seq, project)
		if err := p.create(what, &row); err != nil {
			return err
		}
	}
	return nil
}

func (p *persister) allocateSeq() (int64, error) {
	if !p.seqStarted {
		var largest int64
		err := p.tx.Model(&constraintRow{}).Select("COALESCE(MAX(seq), 0)").Scan(&largest).Error
		if err != nil {
			return 0, fmt.Errorf("read the largest constraint seq: %w", err)
		}
		p.nextSeq, p.seqStarted = largest, true
	}
	p.nextSeq++
	return p.nextSeq, nil
}

func checkConstraint(what string, c ledger.ConstraintRecord) error {
	if err := checkKey(what, "Key", c.Key); err != nil {
		return err
	}
	if err := needRemovalTime(what, "Removed", c.Removed); err != nil {
		return err
	}
	return needRegistrant(what, "RegisteredBy", c.RegisteredBy)
}

// checkKey refuses a constraint key, named field in the message, of an invalid
// kind or step or without its items.
func checkKey(what, field string, k ledger.ConstraintKey) error {
	if err := needValid(what, field+".Kind", k.Kind); err != nil {
		return err
	}
	if err := needID(what, field+".Waiting", k.Waiting); err != nil {
		return err
	}
	if err := needID(what, field+".Counterpart", k.Counterpart); err != nil {
		return err
	}
	if k.Kind == ledger.ConstraintDependency {
		if err := needValid(what, field+".Until", k.Until); err != nil {
			return err
		}
		return needValid(what, field+".Blocks", k.Blocks)
	}
	if k.Until != "" || k.Blocks != "" {
		return invalid("%s: a wait has no Until or Blocks", what)
	}
	return nil
}

// liveKey selects the unremoved row of a constraint key.
const liveKey = "kind = ? AND waiting_id = ? AND counterpart_id = ? AND until = ? AND blocks = ? AND removed_at IS NULL"

func keyArgs(k ledger.ConstraintKey) []any {
	return []any{k.Kind, k.Waiting, k.Counterpart, k.Until, k.Blocks}
}

// constraintReasons replaces the reason of the live row of each key.
func (p *persister) constraintReasons(w model.Writes) error {
	for _, r := range w.ConstraintReasons {
		what := fmt.Sprintf("constraint of %s on %s", r.Key.Waiting, r.Key.Counterpart)
		res := p.tx.Model(&constraintRow{}).Where(liveKey, keyArgs(r.Key)...).
			Select("reason").Updates(constraintRow{Reason: r.New})
		if res.Error != nil {
			return fmt.Errorf("update the reason of %s: %w", what, res.Error)
		}
		if res.RowsAffected == 0 {
			return fmt.Errorf("%w: no live %s", ErrNotFound, what)
		}
	}
	return nil
}

// constraintRemovals marks the live row of each key removed; an earlier
// removed row of the key stays as it is.
func (p *persister) constraintRemovals(w model.Writes) error {
	for _, r := range w.ConstraintRemovals {
		what := fmt.Sprintf("constraint of %s on %s", r.Key.Waiting, r.Key.Counterpart)
		if err := needRegistrant(what, "Removal.By", r.Removal.By); err != nil {
			return err
		}
		if err := needRemovalTime(what, "Removal", &r.Removal); err != nil {
			return err
		}
		removed := newRemoval(&r.Removal)
		res := p.tx.Model(&constraintRow{}).Where(liveKey, keyArgs(r.Key)...).
			Select("removed_at", "removed_by", "removed_reason").Updates(constraintRow{Removed: removed})
		if res.Error != nil {
			return fmt.Errorf("remove %s: %w", what, res.Error)
		}
		if res.RowsAffected == 0 {
			return fmt.Errorf("%w: no live %s", ErrNotFound, what)
		}
	}
	return nil
}

// holds inserts the new holds with the project of the held item.
func (p *persister) holds(w model.Writes) error {
	for _, h := range w.Holds {
		what := fmt.Sprintf("hold %s", h.ID)
		if err := needID(what, "ID", h.ID); err != nil {
			return err
		}
		if err := needID(what, "Item", h.Item); err != nil {
			return err
		}
		if err := needID(what, "Reason", h.Reason); err != nil {
			return err
		}
		if err := needRegistrant(what, "PlacedBy", h.PlacedBy); err != nil {
			return err
		}
		if err := needRemovalTime(what, "Released", h.Released); err != nil {
			return err
		}
		project, err := p.projectOf(h.Item)
		if err != nil {
			return err
		}
		row := newHoldRow(h, project)
		if err := p.create(what, &row); err != nil {
			return err
		}
	}
	return nil
}

// holdUpdates changes what a hold waits for.
func (p *persister) holdUpdates(w model.Writes) error {
	for _, u := range w.HoldUpdates {
		what := fmt.Sprintf("hold %s", u.Hold)
		if err := needID(what, "Hold", u.Hold); err != nil {
			return err
		}
		res := p.tx.Model(&holdRow{}).Where("id = ?", u.Hold).Select("awaiting_pending", "awaiting_change").
			Updates(holdRow{AwaitingPending: u.New.Pending, AwaitingChange: u.New.Change})
		if res.Error != nil {
			return fmt.Errorf("update %s: %w", what, res.Error)
		}
		if res.RowsAffected == 0 {
			return fmt.Errorf("%w: %s", ErrNotFound, what)
		}
	}
	return nil
}

// holdReleases marks holds released.
func (p *persister) holdReleases(w model.Writes) error {
	for _, r := range w.HoldReleases {
		what := fmt.Sprintf("hold %s", r.Hold)
		if err := needID(what, "Hold", r.Hold); err != nil {
			return err
		}
		if err := needRegistrant(what, "Removal.By", r.Removal.By); err != nil {
			return err
		}
		if err := needRemovalTime(what, "Removal", &r.Removal); err != nil {
			return err
		}
		released := newRemoval(&r.Removal)
		res := p.tx.Model(&holdRow{}).Where("id = ? AND released_at IS NULL", r.Hold).
			Select("released_at", "released_by", "released_reason").Updates(holdRow{Released: released})
		if res.Error != nil {
			return fmt.Errorf("release %s: %w", what, res.Error)
		}
		if res.RowsAffected == 0 {
			return p.guarded(&holdRow{}, what+" (release)", "id = ?", r.Hold)
		}
	}
	return nil
}

// planVersions inserts the new plan versions.
func (p *persister) planVersions(w model.Writes) error {
	for _, v := range w.PlanVersions {
		what := fmt.Sprintf("plan version %d of %s", v.Version, v.Item)
		if err := needID(what, "Item", v.Item); err != nil {
			return err
		}
		if v.Version < 1 {
			return invalid("%s: Version is %d", what, v.Version)
		}
		if err := needRegistrant(what, "RegisteredBy", v.RegisteredBy); err != nil {
			return err
		}
		row := newPlanVersionRow(v)
		if err := p.create(what, &row); err != nil {
			return err
		}
	}
	return nil
}

// submissions inserts the new submissions.
func (p *persister) submissions(w model.Writes) error {
	for _, s := range w.Submissions {
		what := fmt.Sprintf("submission %s", s.ID)
		if err := needID(what, "ID", s.ID); err != nil {
			return err
		}
		if err := needID(what, "Unit", s.Unit); err != nil {
			return err
		}
		if s.PlanVersion < 1 {
			return invalid("%s: PlanVersion is %d", what, s.PlanVersion)
		}
		if err := needRegistrant(what, "RegisteredBy", s.RegisteredBy); err != nil {
			return err
		}
		row := newSubmissionRow(s)
		if err := p.create(what, &row); err != nil {
			return err
		}
	}
	return nil
}

// repoints points submissions at another plan version of their unit.
func (p *persister) repoints(w model.Writes) error {
	for _, r := range w.Repoints {
		what := fmt.Sprintf("submission %s", r.Submission)
		if err := needID(what, "Submission", r.Submission); err != nil {
			return err
		}
		if r.New < 1 {
			return invalid("%s: New plan version is %d", what, r.New)
		}
		res := p.tx.Model(&submissionRow{}).Where("id = ?", r.Submission).
			Select("plan_version").Updates(submissionRow{PlanVersion: r.New})
		if res.Error != nil {
			return fmt.Errorf("repoint %s: %w", what, res.Error)
		}
		if res.RowsAffected == 0 {
			return fmt.Errorf("%w: %s", ErrNotFound, what)
		}
	}
	return nil
}
