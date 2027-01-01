package token

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/external"
)

// storeFake is an in-memory Store keyed by the tenant of ctx and the forge. It
// appends one change per confirmed project when the stored token state flips,
// and answers an injected error once per queued entry.
type storeFake struct {
	mu       sync.Mutex
	ids      map[storeKey]string
	states   map[storeKey]storedState
	projects map[storeKey]int
	changes  []storeChange
	fail     map[string][]error
	calls    map[string]int
}

type storeKey struct {
	tenant tenant.ID
	forge  string
}

type storedState struct {
	invalid bool
	failure external.TokenFailure
}

type storeChange struct {
	tenant  tenant.ID
	forge   string
	kind    external.ChangeKind
	failure external.TokenFailure
	at      time.Time
}

func newStoreFake() *storeFake {
	return &storeFake{
		ids:      map[storeKey]string{},
		states:   map[storeKey]storedState{},
		projects: map[storeKey]int{},
		fail:     map[string][]error{},
		calls:    map[string]int{},
	}
}

var errNoTenant = errors.New("storefake: ctx carries no tenant")

// failNext makes the next call of method answer err.
func (s *storeFake) failNext(method string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail[method] = append(s.fail[method], err)
}

// setProjects sets how many confirmed projects of the forge the tenant has.
func (s *storeFake) setProjects(id tenant.ID, forgeURL string, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.projects[storeKey{id, forgeURL}] = n
}

// recordedID returns the credential id recorded for the forge in the tenant.
func (s *storeFake) recordedID(id tenant.ID, forgeURL string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ids[storeKey{id, forgeURL}]
}

// appended returns a copy of the changes appended so far.
func (s *storeFake) appended() []storeChange {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]storeChange(nil), s.changes...)
}

// called returns how many times method was called.
func (s *storeFake) called(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[method]
}

// enter records the call and returns its key or the injected error; the
// caller holds s.mu.
func (s *storeFake) enter(ctx context.Context, method, forgeURL string) (storeKey, error) {
	s.calls[method]++
	if q := s.fail[method]; len(q) > 0 {
		s.fail[method] = q[1:]
		return storeKey{}, q[0]
	}
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return storeKey{}, errNoTenant
	}
	return storeKey{id, forgeURL}, nil
}

func (s *storeFake) ForgeCredential(ctx context.Context, forgeURL string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k, err := s.enter(ctx, "ForgeCredential", forgeURL)
	if err != nil {
		return "", err
	}
	return s.ids[k], nil
}

func (s *storeFake) RecordForgeCredential(ctx context.Context, forgeURL, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	k, err := s.enter(ctx, "RecordForgeCredential", forgeURL)
	if err != nil {
		return err
	}
	s.ids[k] = id
	return nil
}

func (s *storeFake) TokenState(ctx context.Context, forgeURL string) (bool, external.TokenFailure, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k, err := s.enter(ctx, "TokenState", forgeURL)
	if err != nil {
		return false, "", err
	}
	st := s.states[k]
	return st.invalid, st.failure, nil
}

func (s *storeFake) SetTokenState(ctx context.Context, forgeURL string, invalid bool, failure external.TokenFailure, at time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k, err := s.enter(ctx, "SetTokenState", forgeURL)
	if err != nil {
		return false, err
	}
	flipped := s.states[k].invalid != invalid
	s.states[k] = storedState{invalid: invalid, failure: failure}
	if !flipped {
		return false, nil
	}
	kind := external.ChangeTokenRestored
	if invalid {
		kind = external.ChangeTokenInvalid
	}
	for range s.projects[k] {
		s.changes = append(s.changes, storeChange{tenant: k.tenant, forge: forgeURL, kind: kind, failure: failure, at: at})
	}
	return true, nil
}
