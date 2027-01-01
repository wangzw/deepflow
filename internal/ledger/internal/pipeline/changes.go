package pipeline

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/vislake/speed/pkg/changelog"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// maxPage is the most entries one read of the change log returns and the
// largest limit of a change query.
const maxPage = 1000

// ChangeLog answers the change queries of ledger.Reader from the change
// stream. Its ChangeSeq and WaitChange are those of the sequence the Runner
// bumps. It keeps nothing between calls and is safe for concurrent use when
// its parts are.
type ChangeLog struct {
	changeseq.Waiter
	db   *gorm.DB
	log  changelog.Log
	keys changelog.KeyReader
}

// NewChangeLog returns the ChangeLog over c. A nil DB, Log, Keys or Seq is an
// error wrapping ErrInvalidConfig that names each one missing.
func NewChangeLog(c Config) (*ChangeLog, error) {
	var missing []string
	for _, part := range []struct {
		name   string
		absent bool
	}{
		{"DB", c.DB == nil},
		{"Log", c.Log == nil},
		{"Keys", c.Keys == nil},
		{"Seq", c.Seq == nil},
	} {
		if part.absent {
			missing = append(missing, part.name)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("%w: NewChangeLog needs %s", ErrInvalidConfig, strings.Join(missing, ", "))
	}
	return &ChangeLog{Waiter: c.Seq, db: c.DB, log: c.Log, keys: c.Keys}, nil
}

// Changes returns the changes q selects, in ascending number, of the tenant of
// ctx. A Limit outside 1 to 1000 is an error wrapping ledger.ErrInvalidQuery,
// and an After below 0 is read as 0. With a project the page holds that
// project's changes. Without one it holds the tenant's, found by reading the
// stream and keeping the entries of the tenant; Next is then the last position
// examined, so no entry is read twice, and More reports whether a change of
// the tenant follows. An empty page has Next equal to After unless entries of
// other tenants were examined.
func (l *ChangeLog) Changes(ctx context.Context, tx *gorm.DB, q ledger.ChangeQuery) (ledger.ChangePage, error) {
	t, key, err := scopeOf(ctx, q.Project, q.Limit)
	if err != nil {
		return ledger.ChangePage{}, err
	}
	after := max(q.After, 0)
	var page ledger.ChangePage
	err = dbtx.ReadOnly(ctx, l.db, tx, func(h *gorm.DB) error {
		var rerr error
		if key != "" {
			page, rerr = l.readProject(h, key, after, q.Limit)
		} else {
			page, rerr = l.readTenant(h, t, after, q.Limit)
		}
		return rerr
	})
	if err != nil {
		return ledger.ChangePage{}, err
	}
	return page, nil
}

// Change returns the change with number n of the tenant of ctx, or
// *ledger.NotFoundError of kind change when n is below 1, no entry has that
// position or the entry belongs to another tenant.
func (l *ChangeLog) Change(ctx context.Context, tx *gorm.DB, n int64) (ledger.Change, error) {
	t, ok := tenant.FromContext(ctx)
	if !ok {
		return ledger.Change{}, fmt.Errorf("pipeline: change: %w", tenant.ErrNoTenantInContext)
	}
	notFound := &ledger.NotFoundError{Kind: ledger.RecordKindChange, ID: strconv.FormatInt(n, 10)}
	if n < 1 {
		return ledger.Change{}, notFound
	}
	var c ledger.Change
	err := dbtx.ReadOnly(ctx, l.db, tx, func(h *gorm.DB) error {
		p, rerr := l.log.Read(h, StreamName, n-1, 1)
		if rerr != nil {
			return fmt.Errorf("pipeline: read change %d: %w", n, rerr)
		}
		if len(p.Entries) == 0 || p.Entries[0].Position != n || p.Entries[0].Tenant != string(t) {
			return notFound
		}
		var derr error
		c, derr = decodeChange(p.Entries[0])
		return derr
	})
	if err != nil {
		return ledger.Change{}, err
	}
	return c, nil
}

// RecentChanges returns the newest changes q selects of the tenant of ctx,
// newest first, at most Limit. A Limit outside 1 to 1000 is an error wrapping
// ledger.ErrInvalidQuery. Empty Kinds selects every kind, and a change of kind
// event passes only when EventKinds is empty or holds its event kind.
func (l *ChangeLog) RecentChanges(ctx context.Context, tx *gorm.DB, q ledger.RecentQuery) ([]ledger.Change, error) {
	t, key, err := scopeOf(ctx, q.Project, q.Limit)
	if err != nil {
		return nil, err
	}
	var out []ledger.Change
	err = dbtx.ReadOnly(ctx, l.db, tx, func(h *gorm.DB) error {
		var rerr error
		if key != "" && len(q.Kinds) == 0 && len(q.EventKinds) == 0 {
			var entries []changelog.Entry
			if entries, rerr = l.keys.NewestByKey(h, StreamName, key, q.Limit); rerr != nil {
				return fmt.Errorf("pipeline: newest changes: %w", rerr)
			}
			out, rerr = decodeAll(entries)
			return rerr
		}
		return l.newestFirst(h, func(e changelog.Entry) (bool, error) {
			if e.Tenant != string(t) || (key != "" && e.Key != key) {
				return false, nil
			}
			if len(q.Kinds) > 0 && !slices.Contains(q.Kinds, ledger.ChangeKind(e.Kind)) {
				return false, nil
			}
			c, derr := decodeChange(e)
			if derr != nil {
				return false, derr
			}
			if c.Kind == ledger.ChangeEvent && len(q.EventKinds) > 0 && !slices.Contains(q.EventKinds, c.Detail.EventKind) {
				return false, nil
			}
			out = append(out, c)
			return len(out) == q.Limit, nil
		})
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// LatestChange returns the number of the newest change of project, of every
// project of the tenant of ctx when project is empty, and 0 when there is none.
func (l *ChangeLog) LatestChange(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (int64, error) {
	t, key, err := scopeOf(ctx, project, 1)
	if err != nil {
		return 0, err
	}
	var latest int64
	err = dbtx.ReadOnly(ctx, l.db, tx, func(h *gorm.DB) error {
		if key != "" {
			entries, rerr := l.keys.NewestByKey(h, StreamName, key, 1)
			if rerr != nil {
				return fmt.Errorf("pipeline: newest change: %w", rerr)
			}
			if len(entries) > 0 {
				latest = entries[0].Position
			}
			return nil
		}
		return l.newestFirst(h, func(e changelog.Entry) (bool, error) {
			if e.Tenant != string(t) {
				return false, nil
			}
			latest = e.Position
			return true, nil
		})
	})
	if err != nil {
		return 0, err
	}
	return latest, nil
}

// scopeOf returns the tenant of ctx and, when project is not empty, its key,
// after checking limit.
func scopeOf(ctx context.Context, project ids.ProjectID, limit int) (tenant.ID, string, error) {
	t, ok := tenant.FromContext(ctx)
	if !ok {
		return "", "", fmt.Errorf("pipeline: %w", tenant.ErrNoTenantInContext)
	}
	if limit < 1 || limit > maxPage {
		return "", "", fmt.Errorf("%w: limit %d is not between 1 and %d", ledger.ErrInvalidQuery, limit, maxPage)
	}
	if project == "" {
		return t, "", nil
	}
	key, err := changeKey(t, project)
	if err != nil {
		return "", "", fmt.Errorf("%w: %w", ledger.ErrInvalidQuery, err)
	}
	return t, key, nil
}

func (l *ChangeLog) readProject(h *gorm.DB, key string, after int64, limit int) (ledger.ChangePage, error) {
	p, err := l.keys.ReadByKey(h, StreamName, key, after, limit)
	if err != nil {
		return ledger.ChangePage{}, fmt.Errorf("pipeline: read changes: %w", err)
	}
	changes, err := decodeAll(p.Entries)
	if err != nil {
		return ledger.ChangePage{}, err
	}
	return ledger.ChangePage{Changes: changes, Next: p.Next, More: p.More}, nil
}

// readTenant reads the stream from after on and keeps the entries of t, up to
// limit. When limit is reached it goes on to the next entry of t, if any, to
// set More.
func (l *ChangeLog) readTenant(h *gorm.DB, t tenant.ID, after int64, limit int) (ledger.ChangePage, error) {
	page := ledger.ChangePage{Next: after}
	var kept []changelog.Entry
	for {
		p, err := l.log.Read(h, StreamName, page.Next, maxPage)
		if err != nil {
			return ledger.ChangePage{}, fmt.Errorf("pipeline: read changes: %w", err)
		}
		for _, e := range p.Entries {
			if e.Tenant == string(t) {
				if len(kept) == limit {
					page.More = true
					return l.finish(page, kept)
				}
				kept = append(kept, e)
			}
			page.Next = e.Position
		}
		if !p.More {
			return l.finish(page, kept)
		}
	}
}

func (l *ChangeLog) finish(page ledger.ChangePage, kept []changelog.Entry) (ledger.ChangePage, error) {
	changes, err := decodeAll(kept)
	if err != nil {
		return ledger.ChangePage{}, err
	}
	page.Changes = changes
	return page, nil
}

// newestFirst calls visit with the entries of the stream, newest first, until
// visit reports that it is done or the oldest kept entry has been visited.
func (l *ChangeLog) newestFirst(h *gorm.DB, visit func(changelog.Entry) (bool, error)) error {
	hi, err := l.log.Latest(h, StreamName)
	if err != nil {
		return fmt.Errorf("pipeline: latest change: %w", err)
	}
	for hi > 0 {
		lo := max(hi-maxPage, 0)
		p, rerr := l.log.Read(h, StreamName, lo, int(hi-lo))
		if rerr != nil {
			return fmt.Errorf("pipeline: read changes: %w", rerr)
		}
		for _, e := range slices.Backward(p.Entries) {
			done, verr := visit(e)
			if verr != nil || done {
				return verr
			}
		}
		hi = lo
	}
	return nil
}

func decodeAll(entries []changelog.Entry) ([]ledger.Change, error) {
	changes := make([]ledger.Change, 0, len(entries))
	for _, e := range entries {
		c, err := decodeChange(e)
		if err != nil {
			return nil, err
		}
		changes = append(changes, c)
	}
	return changes, nil
}
