package writes

import (
	"context"
	"sync"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external/forge"
)

type lockScope string

const (
	scopeKey    lockScope = "key"
	scopeItem   lockScope = "item"
	scopeBranch lockScope = "branch"
)

// lockName names an in-process lock within a tenant: an idempotency key, the
// item of an open-issue or the branch of a start-check.
type lockName struct {
	tenant  tenant.ID
	scope   lockScope
	project ids.ProjectID
	name    string
}

// lockNames returns the locks a write takes, in the order it takes them.
func lockNames(id tenant.ID, project ids.ProjectID, key ids.IdempotencyKey, op forge.Op) []lockName {
	k := lockName{tenant: id, scope: scopeKey, name: string(key)}
	// The key lock comes last in every write, so no two writes wait on each
	// other.
	switch op.Kind {
	case forge.OpOpenIssue:
		return []lockName{{tenant: id, scope: scopeItem, project: project, name: string(op.Item)}, k}
	case forge.OpStartCheck:
		return []lockName{{tenant: id, scope: scopeBranch, project: project, name: op.Branch}, k}
	}
	return []lockName{k}
}

// keyLocks is a set of exclusive locks by name. A name has an entry only while
// a caller holds or waits for it. The zero value is ready for use.
type keyLocks struct {
	mu      sync.Mutex
	entries map[lockName]*lockEntry
}

type lockEntry struct {
	// held has room for one token, present while the lock is held.
	held chan struct{}
	refs int
}

// lock takes the locks of names in order and returns the function that
// releases them. When ctx ends while it waits, it releases what it took and
// returns ctx's error.
func (l *keyLocks) lock(ctx context.Context, names ...lockName) (func(), error) {
	for i, n := range names {
		if err := l.acquire(ctx, n); err != nil {
			l.release(names[:i])
			return nil, err
		}
	}
	return func() { l.release(names) }, nil
}

func (l *keyLocks) acquire(ctx context.Context, n lockName) error {
	l.mu.Lock()
	if l.entries == nil {
		l.entries = map[lockName]*lockEntry{}
	}
	e := l.entries[n]
	if e == nil {
		e = &lockEntry{held: make(chan struct{}, 1)}
		l.entries[n] = e
	}
	e.refs++
	l.mu.Unlock()
	select {
	case e.held <- struct{}{}:
		return nil
	case <-ctx.Done():
		l.mu.Lock()
		l.unref(n, e)
		l.mu.Unlock()
		return ctx.Err()
	}
}

func (l *keyLocks) release(names []lockName) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i := len(names) - 1; i >= 0; i-- {
		e := l.entries[names[i]]
		<-e.held
		l.unref(names[i], e)
	}
}

// unref drops one reference to the entry of n. The caller holds l.mu.
func (l *keyLocks) unref(n lockName, e *lockEntry) {
	e.refs--
	if e.refs == 0 {
		delete(l.entries, n)
	}
}
