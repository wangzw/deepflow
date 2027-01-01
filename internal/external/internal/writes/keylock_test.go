package writes

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// WriteOp runs the write path for tests outside the package, which import
// writestest and so cannot be in this package.
func (s *Service) WriteOp(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, op forge.Op) (forge.Outcome, error) {
	return s.write(ctx, write{key: key, project: project, op: op})
}

// KeyHolders returns how many calls hold or wait for the lock of key in the
// tenant.
func (s *Service) KeyHolders(id tenant.ID, key ids.IdempotencyKey) int {
	return s.locks.refs(lockName{tenant: id, scope: scopeKey, name: string(key)})
}

// BranchHolders returns how many calls hold or wait for the lock of branch in
// the tenant's project.
func (s *Service) BranchHolders(id tenant.ID, project ids.ProjectID, branch string) int {
	return s.locks.refs(lockName{tenant: id, scope: scopeBranch, project: project, name: branch})
}

func (l *keyLocks) refs(n lockName) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if e := l.entries[n]; e != nil {
		return e.refs
	}
	return 0
}

func waitRefs(t *testing.T, l *keyLocks, n lockName, want int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for l.refs(n) != want {
		if time.Now().After(deadline) {
			t.Fatalf("lock %v has %d holders and waiters, want %d", n, l.refs(n), want)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestKeyLockOrder checks that a write takes the lock of its item or branch
// before the lock of its key, that a lock is exclusive per tenant and name,
// and that a waiter whose context ends gives back what it took.
func TestKeyLockOrder(t *testing.T) {
	t.Run("order", func(t *testing.T) {
		key := lockName{tenant: "tenant-a", scope: scopeKey, name: "k1"}
		cases := []struct {
			op   forge.Op
			want []lockName
		}{
			{forge.Op{Kind: forge.OpOpenIssue, Item: "i1", Title: "t"}, []lockName{{tenant: "tenant-a", scope: scopeItem, project: "p", name: "i1"}, key}},
			{forge.Op{Kind: forge.OpStartCheck, Branch: "b", Target: "main", Head: "c1"}, []lockName{{tenant: "tenant-a", scope: scopeBranch, project: "p", name: "b"}, key}},
			{forge.Op{Kind: forge.OpCloseIssue}, []lockName{key}},
			{forge.Op{Kind: forge.OpFastForward}, []lockName{key}},
		}
		for _, c := range cases {
			if got := lockNames("tenant-a", "p", "k1", c.op); !slices.Equal(got, c.want) {
				t.Errorf("lockNames(%s) = %v, want %v", c.op.Kind, got, c.want)
			}
		}
	})

	t.Run("exclusive per tenant and name", func(t *testing.T) {
		var l keyLocks
		ctx := context.Background()
		a := lockName{tenant: "tenant-a", scope: scopeKey, name: "k1"}
		other := lockName{tenant: "tenant-b", scope: scopeKey, name: "k1"}
		unlock, err := l.lock(ctx, a)
		if err != nil {
			t.Fatal(err)
		}
		unlockOther, err := l.lock(ctx, other)
		if err != nil {
			t.Fatal(err)
		}
		unlockOther()
		got := make(chan error, 1)
		go func() {
			u, err := l.lock(ctx, a)
			if err == nil {
				u()
			}
			got <- err
		}()
		waitRefs(t, &l, a, 2)
		unlock()
		if err := <-got; err != nil {
			t.Fatalf("second lock: %v", err)
		}
		if n := len(l.entries); n != 0 {
			t.Errorf("%d entries left after every lock was released", n)
		}
	})

	t.Run("cancelled waiter gives back", func(t *testing.T) {
		var l keyLocks
		first := lockName{tenant: "tenant-a", scope: scopeItem, project: "p", name: "i1"}
		key := lockName{tenant: "tenant-a", scope: scopeKey, name: "k1"}
		unlock, err := l.lock(context.Background(), key)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		got := make(chan error, 1)
		go func() {
			_, err := l.lock(ctx, first, key)
			got <- err
		}()
		waitRefs(t, &l, key, 2)
		cancel()
		if err := <-got; !errors.Is(err, context.Canceled) {
			t.Fatalf("lock after cancel = %v, want context.Canceled", err)
		}
		if n := l.refs(first); n != 0 {
			t.Errorf("first lock has %d holders after the waiter gave up, want 0", n)
		}
		unlock()
		if n := len(l.entries); n != 0 {
			t.Errorf("%d entries left after every lock was released", n)
		}
	})
}
