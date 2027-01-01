package assembly_test

import (
	"context"
	"fmt"
	"maps"
	"sync"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/tenant"
)

// credFake is speed's credential.Credentials and credential.Uses for the seven
// methods the keeper calls, per tenant of ctx; any other method panics on the
// nil embedded interfaces. Names are unique per owner and an id once created
// stays taken; Replace keeps a disabled credential disabled and Value answers
// credential.ErrUnavailable while it is disabled. Every call is recorded; an
// error queued for a method is answered once, before the call takes effect.
// Values are kept for comparison and never printed. It is safe for concurrent
// use.
type credFake struct {
	credential.Credentials
	credential.Uses

	mu sync.Mutex
	// calls are the calls so far, in order.
	calls []credCall
	// failures queues, by method name, the errors the next calls answer.
	failures map[string][]error
	tenants  map[tenant.ID]*credTenant
}

// credCall is a recorded call: the method and the credential id it names, for
// Hold the one held and for Value none.
type credCall struct {
	method, id string
}

// credTenant is one tenant's credentials by id, the ids ever created and the
// aliases each holder holds.
type credTenant struct {
	creds map[string]*fakeCred
	taken map[string]bool
	holds map[credential.Holder]map[string]string
}

type fakeCred struct {
	name     string
	owner    credential.Owner
	fields   map[string][]byte
	version  int64
	disabled bool
}

func newCredFake() *credFake {
	return &credFake{failures: map[string][]error{}, tenants: map[tenant.ID]*credTenant{}}
}

// enter records the call and returns, with f.mu held, the tenant of ctx or
// the error queued for the method; the caller unlocks.
func (f *credFake) enter(ctx context.Context, c credCall) (*credTenant, error) {
	f.mu.Lock()
	f.calls = append(f.calls, c)
	if q := f.failures[c.method]; len(q) > 0 {
		f.failures[c.method] = q[1:]
		return nil, q[0]
	}
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return nil, fmt.Errorf("%w: ctx carries no tenant", credential.ErrNotFound)
	}
	t := f.tenants[id]
	if t == nil {
		t = &credTenant{creds: map[string]*fakeCred{}, taken: map[string]bool{}, holds: map[credential.Holder]map[string]string{}}
		f.tenants[id] = t
	}
	return t, nil
}

func (t *credTenant) get(id string) (*fakeCred, error) {
	if c := t.creds[id]; c != nil {
		return c, nil
	}
	return nil, fmt.Errorf("%w: credential %q", credential.ErrNotFound, id)
}

func (c *fakeCred) view(id string) credential.Credential {
	v := credential.Credential{
		ID: id, Name: c.name, Owner: c.owner, Kind: "static", Form: credential.FormValue,
		Version: c.version, State: credential.StateValid,
	}
	if c.disabled {
		v.Unavailable = credential.UnavailableDisabled
	}
	return v
}

func (f *credFake) Create(ctx context.Context, s credential.Spec) (credential.Credential, error) {
	t, err := f.enter(ctx, credCall{method: "Create", id: s.ID})
	defer f.mu.Unlock()
	switch {
	case err != nil:
		return credential.Credential{}, err
	case s.ID == "" || s.Name == "":
		return credential.Credential{}, fmt.Errorf("%w: id and name are required", credential.ErrInvalidSpec)
	case t.taken[s.ID]:
		return credential.Credential{}, fmt.Errorf("%w: %w: id %q", credential.ErrIDTaken, credential.ErrInvalidSpec, s.ID)
	}
	for _, c := range t.creds {
		if c.owner == s.Owner && c.name == s.Name {
			return credential.Credential{}, fmt.Errorf("%w: %q", credential.ErrNameTaken, s.Name)
		}
	}
	c := &fakeCred{name: s.Name, owner: s.Owner, fields: maps.Clone(s.Fields), version: 1}
	t.creds[s.ID], t.taken[s.ID] = c, true
	return c.view(s.ID), nil
}

func (f *credFake) Get(ctx context.Context, id string) (credential.Credential, error) {
	t, err := f.enter(ctx, credCall{method: "Get", id: id})
	defer f.mu.Unlock()
	if err != nil {
		return credential.Credential{}, err
	}
	c, err := t.get(id)
	if err != nil {
		return credential.Credential{}, err
	}
	return c.view(id), nil
}

func (f *credFake) Replace(ctx context.Context, id string, fields map[string][]byte) (credential.Credential, error) {
	t, err := f.enter(ctx, credCall{method: "Replace", id: id})
	defer f.mu.Unlock()
	if err != nil {
		return credential.Credential{}, err
	}
	c, err := t.get(id)
	if err != nil {
		return credential.Credential{}, err
	}
	c.fields, c.version = maps.Clone(fields), c.version+1
	return c.view(id), nil
}

func (f *credFake) Enable(ctx context.Context, id string) error {
	return f.setDisabled(ctx, "Enable", id, false)
}

func (f *credFake) Disable(ctx context.Context, id string) error {
	return f.setDisabled(ctx, "Disable", id, true)
}

func (f *credFake) setDisabled(ctx context.Context, method, id string, disabled bool) error {
	t, err := f.enter(ctx, credCall{method: method, id: id})
	defer f.mu.Unlock()
	if err != nil {
		return err
	}
	c, err := t.get(id)
	if err != nil {
		return err
	}
	c.disabled = disabled
	return nil
}

func (f *credFake) Hold(ctx context.Context, h credential.Holder, _ credential.HoldOptions, uses map[string]credential.Use) error {
	held := ""
	for _, u := range uses {
		held = u.Credential
	}
	t, err := f.enter(ctx, credCall{method: "Hold", id: held})
	defer f.mu.Unlock()
	if err != nil {
		return err
	}
	aliases := map[string]string{}
	for alias, u := range uses {
		if _, err = t.get(u.Credential); err != nil {
			return err
		}
		aliases[alias] = u.Credential
	}
	t.holds[h] = aliases
	return nil
}

func (f *credFake) Value(ctx context.Context, h credential.Holder, alias string) (credential.Value, error) {
	t, err := f.enter(ctx, credCall{method: "Value"})
	defer f.mu.Unlock()
	if err != nil {
		return credential.Value{}, err
	}
	id, ok := t.holds[h][alias]
	if !ok {
		return credential.Value{}, fmt.Errorf("%w: holder %s/%s has no alias %q", credential.ErrNotFound, h.Kind, h.ID, alias)
	}
	c, err := t.get(id)
	switch {
	case err != nil:
		return credential.Value{}, fmt.Errorf("%w: alias %q: reason %q", credential.ErrUnavailable, alias, credential.ReasonDeleted)
	case c.disabled:
		return credential.Value{}, fmt.Errorf("%w: alias %q: reason %q", credential.ErrUnavailable, alias, credential.ReasonDisabled)
	}
	return credential.Value{Fields: maps.Clone(c.fields), Version: c.version}, nil
}
