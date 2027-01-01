package executor

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// execKey is the idempotency key of the command the current try of r starts. It changes with every try and every
// renewal of r and is the same for a try resumed after a restart.
func execKey(r store.ActionRecord) ids.IdempotencyKey {
	return ids.IdempotencyKey(fmt.Sprintf("train/%s/%d/%d", r.Project, r.Seq, r.Attempts))
}

// platformKey is the idempotency key of r's calls to the platform. It is the same for every try of r and changes
// only when r is renewed.
func platformKey(r store.ActionRecord) ids.IdempotencyKey {
	return ids.IdempotencyKey(fmt.Sprintf("train/%s/%d", r.Project, r.Seq))
}

// reissue finishes r, the stored record of a retry of checks that the platform reported as not applied, and renews
// it in tx, so that it is due at once under the project's next Seq and so a new platform key. It works on the record
// tx reads, not on r, so the attempts and failures written since r was read are kept. It returns the renewed
// record. Like finish, it returns errStale, changing nothing, when the project's record of r's key is finished or
// has another Seq.
func (e *Executor) reissue(ctx context.Context, tx *gorm.DB, r store.ActionRecord, now time.Time) (store.ActionRecord, error) {
	stored, err := e.current(ctx, tx, r)
	if err != nil {
		return store.ActionRecord{}, err
	}
	stored.FinishedAt = now
	if _, err := e.repo.UpdateAction(ctx, tx, stored); err != nil {
		return store.ActionRecord{}, err
	}
	stored.NextTryAt = time.Time{}
	return e.repo.RenewAction(ctx, tx, stored, true)
}
