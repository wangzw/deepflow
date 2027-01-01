package token

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/external"
)

// credFake is a test double of the speed credential methods the keeper calls,
// per tenant of ctx; every other method answers credential.ErrUnsupported. An id
// stays referenced after a forced delete, names are unique per owner, Replace
// keeps a disabled credential disabled and Value answers ErrUnavailable while it
// is disabled. Calls are logged; an injected error is answered once per queued
// entry, before the call takes effect.
type credFake struct {
	// hook, set before use, is called for every call once it is logged, outside
	// the fake's lock.
	hook func(credCall)

	mu      sync.Mutex
	tenants map[tenant.ID]*fakeTenant
	calls   []credCall
	fail    map[string][]error
}

// credCall is one logged call: the credential id it names (for Hold, the one
// held), Create's name and the holder of Hold and Value.
type credCall struct {
	method string
	id     string
	name   string
	holder string
}

type fakeTenant struct {
	creds map[string]*fakeCred
	taken map[string]bool
	uses  map[credential.Holder]map[string]string
}

type fakeCred struct {
	name        string
	owner       credential.Owner
	fields      map[string][]byte
	version     int64
	disabled    bool
	unavailable credential.Unavailable
}

var credWrites = []string{"Create", "Replace", "Update", "Disable", "Enable", "Delete", "Hold", "Release"}

func newCredFake() *credFake {
	return &credFake{tenants: map[tenant.ID]*fakeTenant{}, fail: map[string][]error{}}
}

// failNext makes the next call of method answer err.
func (f *credFake) failNext(method string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail[method] = append(f.fail[method], err)
}

// log returns a copy of the calls so far.
func (f *credFake) log() []credCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// writes returns the methods of the logged calls that write.
func (f *credFake) writes() []string {
	var out []string
	for _, c := range f.log() {
		if slices.Contains(credWrites, c.method) {
			out = append(out, c.method)
		}
	}
	return out
}

// resetLog forgets the logged calls.
func (f *credFake) resetLog() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = nil
}

// password returns the password field of the credential and whether it exists.
func (f *credFake) password(id tenant.ID, credID string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t := f.tenants[id]
	if t == nil || t.creds[credID] == nil {
		return nil, false
	}
	return t.creds[credID].fields[external.CredentialFieldPassword], true
}

// ids returns the ids of the tenant's credentials, sorted.
func (f *credFake) ids(id tenant.ID) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if t := f.tenants[id]; t != nil {
		return slices.Sorted(maps.Keys(t.creds))
	}
	return nil
}

// setUnavailable makes Get report the credential unavailable for reason.
func (f *credFake) setUnavailable(id tenant.ID, credID string, reason credential.Unavailable) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tenants[id].creds[credID].unavailable = reason
}

// enter logs the call, runs the hook, then returns the tenant's state or the
// injected error with f.mu held; the caller unlocks.
func (f *credFake) enter(ctx context.Context, c credCall) (*fakeTenant, error) {
	f.mu.Lock()
	f.calls = append(f.calls, c)
	f.mu.Unlock()
	if f.hook != nil {
		f.hook(c)
	}
	f.mu.Lock()
	if q := f.fail[c.method]; len(q) > 0 {
		f.fail[c.method] = q[1:]
		return nil, q[0]
	}
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return nil, fmt.Errorf("%w: ctx carries no tenant", credential.ErrNotFound)
	}
	t := f.tenants[id]
	if t == nil {
		t = &fakeTenant{creds: map[string]*fakeCred{}, taken: map[string]bool{}, uses: map[credential.Holder]map[string]string{}}
		f.tenants[id] = t
	}
	return t, nil
}

func (t *fakeTenant) get(id string) (*fakeCred, error) {
	if c := t.creds[id]; c != nil {
		return c, nil
	}
	return nil, fmt.Errorf("%w: credential %q", credential.ErrNotFound, id)
}

func (c *fakeCred) view(id string) credential.Credential {
	v := credential.Credential{
		ID: id, Name: c.name, Owner: c.owner, Kind: staticKind, Form: credential.FormValue,
		Version: c.version, State: credential.StateValid, Unavailable: c.unavailable,
	}
	if c.disabled {
		v.Unavailable = credential.UnavailableDisabled
	}
	return v
}

func (f *credFake) Create(ctx context.Context, s credential.Spec) (credential.Credential, error) {
	t, err := f.enter(ctx, credCall{method: "Create", id: s.ID, name: s.Name})
	defer f.mu.Unlock()
	switch {
	case err != nil:
		return credential.Credential{}, err
	case s.Kind != staticKind:
		return credential.Credential{}, fmt.Errorf("%w: %q", credential.ErrUnknownKind, s.Kind)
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

func (f *credFake) Disable(ctx context.Context, id string) error {
	return f.setDisabled(ctx, "Disable", id, true)
}

func (f *credFake) Enable(ctx context.Context, id string) error {
	return f.setDisabled(ctx, "Enable", id, false)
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

func (f *credFake) Delete(ctx context.Context, id string, o credential.DeleteOptions) error {
	t, err := f.enter(ctx, credCall{method: "Delete", id: id})
	defer f.mu.Unlock()
	if err != nil {
		return err
	}
	if _, err = t.get(id); err != nil {
		return err
	}
	if !o.Force {
		for _, aliases := range t.uses {
			if slices.Contains(slices.Collect(maps.Values(aliases)), id) {
				return fmt.Errorf("%w: credential %q", credential.ErrInUse, id)
			}
		}
	}
	delete(t.creds, id)
	return nil
}

func (f *credFake) Hold(ctx context.Context, h credential.Holder, _ credential.HoldOptions, uses map[string]credential.Use) error {
	held := ""
	for _, u := range uses {
		held = u.Credential
	}
	t, err := f.enter(ctx, credCall{method: "Hold", id: held, holder: h.ID})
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
	t.uses[h] = aliases
	return nil
}

func (f *credFake) Value(ctx context.Context, h credential.Holder, alias string) (credential.Value, error) {
	t, err := f.enter(ctx, credCall{method: "Value", holder: h.ID})
	defer f.mu.Unlock()
	if err != nil {
		return credential.Value{}, err
	}
	id, ok := t.uses[h][alias]
	if !ok {
		return credential.Value{}, fmt.Errorf("%w: holder %s/%s has no alias %q", credential.ErrNotFound, h.Kind, h.ID, alias)
	}
	c := t.creds[id]
	switch {
	case c == nil:
		return credential.Value{}, fmt.Errorf("%w: alias %q: reason %q", credential.ErrUnavailable, alias, credential.ReasonDeleted)
	case c.disabled:
		return credential.Value{}, fmt.Errorf("%w: alias %q: reason %q", credential.ErrUnavailable, alias, credential.ReasonDisabled)
	case c.unavailable != "":
		return credential.Value{}, fmt.Errorf("%w: alias %q: reason %q", credential.ErrUnavailable, alias, c.unavailable)
	}
	return credential.Value{Fields: maps.Clone(c.fields), Version: c.version}, nil
}

func (f *credFake) Update(context.Context, string, credential.Patch) (credential.Credential, error) {
	return credential.Credential{}, credential.ErrUnsupported
}

func (f *credFake) List(context.Context, credential.ListQuery) ([]credential.Credential, error) {
	return nil, credential.ErrUnsupported
}

func (f *credFake) Holders(context.Context, string) ([]credential.Holder, error) {
	return nil, credential.ErrUnsupported
}

func (f *credFake) Kinds(context.Context) ([]credential.KindInfo, error) {
	return nil, credential.ErrUnsupported
}

func (f *credFake) Preview(context.Context, credential.HoldOptions, map[string]credential.Use) (map[string]credential.DirRef, error) {
	return nil, credential.ErrUnsupported
}

func (f *credFake) Refresh(context.Context, credential.Holder) error {
	return credential.ErrUnsupported
}

func (f *credFake) Snapshot(context.Context, credential.Holder) (credential.Snapshot, error) {
	return credential.Snapshot{}, credential.ErrUnsupported
}

func (f *credFake) Directory(context.Context, credential.Holder, string) (credential.DirRef, error) {
	return credential.DirRef{}, credential.ErrUnsupported
}

func (f *credFake) Release(context.Context, credential.Holder) error {
	return credential.ErrUnsupported
}

func (f *credFake) Sequences(context.Context, string, credential.Cursor, int) ([]credential.HolderSequence, credential.Cursor, error) {
	return nil, "", credential.ErrUnsupported
}

func (f *credFake) Keys(context.Context, credential.Holder, string) ([]credential.PublicKey, error) {
	return nil, credential.ErrUnsupported
}

func (f *credFake) Sign(context.Context, credential.Holder, string, credential.SignRequest) ([]byte, error) {
	return nil, credential.ErrUnsupported
}
