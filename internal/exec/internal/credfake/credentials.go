// Package credfake is an in-memory double of speed's credential.Credentials
// and credential.Uses for exec's tests. It follows speed's credential design
// for the methods exec uses, keeps tenants apart as speed does, and is driven
// by explicit test controls with no timers of its own.
package credfake

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"unicode/utf8"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/tenant"
)

const (
	kindStatic        = "static"
	kindSSHAgent      = "ssh-agent"
	fieldAgent        = "agent"
	fieldFingerprints = "fingerprints"
	maxNameLength     = 128
)

// Method names a modelled method for FailNext, BlockNext and Calls.
type Method string

// The modelled methods of credential.Credentials and credential.Uses.
const (
	MethodCreate  Method = "Create"
	MethodReplace Method = "Replace"
	MethodDisable Method = "Disable"
	MethodEnable  Method = "Enable"
	MethodGet     Method = "Get"
	MethodList    Method = "List"
	MethodDelete  Method = "Delete"
	MethodHold    Method = "Hold"
	MethodValue   Method = "Value"
	MethodRelease Method = "Release"
)

// Call is one call of a modelled method as Calls reports it. It carries no
// field of a credential.
type Call struct {
	Method Method
	// Tenant is the tenant of the call's context, empty when it has none.
	Tenant tenant.ID
	// ID is the credential of Replace, Disable, Enable, Get and Delete.
	ID string
	// Name is the name in Create's spec.
	Name string
	// Kind is the kind in Create's spec and List's filter.
	Kind string
	// Holder is the holder of Hold, Value and Release.
	Holder credential.Holder
	// Alias is the alias of Value.
	Alias string
}

// Stored is a credential as the fake holds it, with its fields.
type Stored struct {
	Tenant     tenant.ID
	Credential credential.Credential
	Fields     map[string][]byte
}

// Holding is a holder and the uses it holds; an alias whose credential was
// deleted keeps its use.
type Holding struct {
	Tenant tenant.ID
	Holder credential.Holder
	Uses   map[string]credential.Use
}

// Fake holds credentials and holders in memory. Its methods are safe for
// concurrent use.
type Fake struct {
	mu        sync.Mutex
	nextID    int
	creds     map[tenant.ID]map[string]*entry
	holders   map[tenant.ID]map[credential.Holder]map[string]held
	calls     []Call
	failNext  map[Method][]error
	blockNext map[Method][]gate
}

type entry struct {
	view     credential.Credential
	fields   map[string][]byte
	disabled bool
	reason   credential.Unavailable
}

type held struct {
	use     credential.Use
	deleted bool
}

type gate struct {
	entered chan struct{}
	release <-chan struct{}
}

// New returns a Fake without credentials or holders.
func New() *Fake {
	return &Fake{
		creds:     map[tenant.ID]map[string]*entry{},
		holders:   map[tenant.ID]map[credential.Holder]map[string]held{},
		failNext:  map[Method][]error{},
		blockNext: map[Method][]gate{},
	}
}

// Credentials returns the fake as speed's credential.Credentials. Update,
// Holders and Kinds answer an error wrapping credential.ErrUnsupported.
func (f *Fake) Credentials() credential.Credentials { return credentials{f} }

// Uses returns the fake as speed's credential.Uses. Every method other than
// Hold, Value and Release answers an error wrapping credential.ErrUnsupported.
func (f *Fake) Uses() credential.Uses { return uses{f} }

// FailNext makes the next call of m return err once the call is logged and no
// BlockNext gate holds it. Several errors queue up in order.
func (f *Fake) FailNext(m Method, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failNext[m] = append(f.failNext[m], err)
}

// BlockNext makes the next call of m wait, once it is logged and before it
// does anything else, until release is closed; if the call's context ends
// first, the call returns the context's error. The returned channel is closed
// when that call starts waiting. Several gates queue up in order.
func (f *Fake) BlockNext(m Method, release <-chan struct{}) <-chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	g := gate{entered: make(chan struct{}), release: release}
	f.blockNext[m] = append(f.blockNext[m], g)
	return g.entered
}

// SetUnavailable sets why credential id of tenant t cannot be handed out while
// it is not disabled; the empty reason clears it. It answers an error wrapping
// credential.ErrNotFound for an unknown credential.
func (f *Fake) SetUnavailable(t tenant.ID, id string, reason credential.Unavailable) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, err := f.lookup(t, id)
	if err != nil {
		return err
	}
	e.reason = reason
	return nil
}

// Calls returns the calls of the modelled methods in the order they were
// made, failed ones included.
func (f *Fake) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// Stored returns every tenant's credentials with copies of their fields,
// ordered by tenant, owner and name.
func (f *Fake) Stored() []Stored {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []Stored
	for t, byID := range f.creds {
		for _, e := range byID {
			out = append(out, Stored{Tenant: t, Credential: e.viewOf(), Fields: cloneFields(e.fields)})
		}
	}
	slices.SortFunc(out, func(a, b Stored) int {
		return cmp.Or(cmp.Compare(a.Tenant, b.Tenant), compareCredentials(a.Credential, b.Credential))
	})
	return out
}

// Holdings returns every holder with its uses, ordered by tenant, holder kind
// and holder ID.
func (f *Fake) Holdings() []Holding {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []Holding
	for t, byHolder := range f.holders {
		for h, aliases := range byHolder {
			set := make(map[string]credential.Use, len(aliases))
			for alias, u := range aliases {
				set[alias] = cloneUse(u.use)
			}
			out = append(out, Holding{Tenant: t, Holder: h, Uses: set})
		}
	}
	slices.SortFunc(out, func(a, b Holding) int {
		return cmp.Or(cmp.Compare(a.Tenant, b.Tenant), cmp.Compare(a.Holder.Kind, b.Holder.Kind),
			cmp.Compare(a.Holder.ID, b.Holder.ID))
	})
	return out
}

// enter logs c, waits at the method's next gate, and returns the tenant of ctx
// or the error the call answers before it changes anything.
func (f *Fake) enter(ctx context.Context, c Call) (tenant.ID, error) {
	t, ok := tenant.FromContext(ctx)
	c.Tenant = t
	f.mu.Lock()
	f.calls = append(f.calls, c)
	q := f.blockNext[c.Method]
	var g *gate
	if len(q) > 0 {
		g, f.blockNext[c.Method] = &q[0], q[1:]
	}
	f.mu.Unlock()
	if g != nil {
		close(g.entered)
		select {
		case <-g.release:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	f.mu.Lock()
	var err error
	if fails := f.failNext[c.Method]; len(fails) > 0 {
		err, f.failNext[c.Method] = fails[0], fails[1:]
	}
	f.mu.Unlock()
	if err != nil {
		return "", err
	}
	if !ok {
		return "", fmt.Errorf("%w: credfake: the context carries no tenant", credential.ErrNotFound)
	}
	return t, nil
}

// lookup returns credential id of tenant t. The caller holds f.mu.
func (f *Fake) lookup(t tenant.ID, id string) (*entry, error) {
	e, ok := f.creds[t][id]
	if !ok {
		return nil, fmt.Errorf("%w: credential %s", credential.ErrNotFound, id)
	}
	return e, nil
}

func (e *entry) unavailable() credential.Unavailable {
	if e.disabled {
		return credential.UnavailableDisabled
	}
	return e.reason
}

func (e *entry) viewOf() credential.Credential {
	c := e.view
	c.Unavailable = e.unavailable()
	return c
}

func compareCredentials(a, b credential.Credential) int {
	return cmp.Or(cmp.Compare(a.Owner.User, b.Owner.User), cmp.Compare(a.Name, b.Name))
}

func cloneFields(fields map[string][]byte) map[string][]byte {
	out := make(map[string][]byte, len(fields))
	for k, v := range fields {
		out[k] = slices.Clone(v)
	}
	return out
}

func cloneUse(u credential.Use) credential.Use {
	u.Params = maps.Clone(u.Params)
	return u
}

func unsupported(what string) error {
	return fmt.Errorf("%w: credfake does not model %s", credential.ErrUnsupported, what)
}

// checkFields returns the form of kind when fields and owner suit it, and the
// error speed answers otherwise.
func checkFields(kind string, owner credential.Owner, fields map[string][]byte) (credential.Form, error) {
	switch kind {
	case kindStatic:
		if len(fields) == 0 {
			return "", fmt.Errorf("%w: kind static needs at least one field", credential.ErrInvalidSpec)
		}
		return credential.FormValue, nil
	case kindSSHAgent:
		for _, name := range slices.Sorted(maps.Keys(fields)) {
			if name != fieldAgent && name != fieldFingerprints {
				return "", fmt.Errorf("%w: kind ssh-agent declares no field %q", credential.ErrInvalidSpec, name)
			}
		}
		if len(fields[fieldAgent]) == 0 {
			return "", fmt.Errorf("%w: kind ssh-agent needs the field %q", credential.ErrInvalidSpec, fieldAgent)
		}
		if owner.User != "" {
			return "", fmt.Errorf("%w: an ssh-agent credential belongs to the tenant", credential.ErrInvalidSpec)
		}
		return credential.FormSigning, nil
	}
	return "", fmt.Errorf("%w: %q", credential.ErrUnknownKind, kind)
}

type credentials struct{ f *Fake }

var _ credential.Credentials = credentials{}

// Create registers a tenant's static or ssh-agent credential at version 1
// under a generated ID; a given ID answers credential.ErrUnsupported.
func (c credentials) Create(ctx context.Context, s credential.Spec) (credential.Credential, error) {
	t, err := c.f.enter(ctx, Call{Method: MethodCreate, Name: s.Name, Kind: s.Kind})
	if err != nil {
		return credential.Credential{}, err
	}
	if s.ID != "" {
		return credential.Credential{}, unsupported("a given credential ID")
	}
	if s.Name == "" || utf8.RuneCountInString(s.Name) > maxNameLength {
		return credential.Credential{}, fmt.Errorf("%w: a name is 1 to %d characters", credential.ErrInvalidSpec,
			maxNameLength)
	}
	form, err := checkFields(s.Kind, s.Owner, s.Fields)
	if err != nil {
		return credential.Credential{}, err
	}
	f := c.f
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, e := range f.creds[t] {
		if e.view.Owner == s.Owner && e.view.Name == s.Name {
			return credential.Credential{}, fmt.Errorf("%w: the owner already has a credential named %q",
				credential.ErrNameTaken, s.Name)
		}
	}
	f.nextID++
	e := &entry{
		view: credential.Credential{
			ID: "credfake-" + strconv.Itoa(f.nextID), Name: s.Name, Description: s.Description, Owner: s.Owner,
			Kind: s.Kind, Form: form, Version: 1, State: credential.StateValid, Unattended: s.Unattended,
			CreatedBy: s.CreatedBy,
		},
		fields: cloneFields(s.Fields),
	}
	if f.creds[t] == nil {
		f.creds[t] = map[string]*entry{}
	}
	f.creds[t][e.view.ID] = e
	return e.viewOf(), nil
}

// Replace swaps the fields of a credential and raises its version; whether it
// can be handed out does not change.
func (c credentials) Replace(ctx context.Context, id string, fields map[string][]byte) (credential.Credential, error) {
	t, err := c.f.enter(ctx, Call{Method: MethodReplace, ID: id})
	if err != nil {
		return credential.Credential{}, err
	}
	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	e, err := c.f.lookup(t, id)
	if err != nil {
		return credential.Credential{}, err
	}
	if _, err = checkFields(e.view.Kind, e.view.Owner, fields); err != nil {
		return credential.Credential{}, err
	}
	e.fields = cloneFields(fields)
	e.view.Version++
	return e.viewOf(), nil
}

// Update answers an error wrapping credential.ErrUnsupported.
func (credentials) Update(context.Context, string, credential.Patch) (credential.Credential, error) {
	return credential.Credential{}, unsupported("Update")
}

// Disable marks a credential disabled. It is idempotent.
func (c credentials) Disable(ctx context.Context, id string) error {
	return c.setDisabled(ctx, MethodDisable, id, true)
}

// Enable clears the disabled mark. It is idempotent.
func (c credentials) Enable(ctx context.Context, id string) error {
	return c.setDisabled(ctx, MethodEnable, id, false)
}

func (c credentials) setDisabled(ctx context.Context, m Method, id string, disabled bool) error {
	t, err := c.f.enter(ctx, Call{Method: m, ID: id})
	if err != nil {
		return err
	}
	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	e, err := c.f.lookup(t, id)
	if err != nil {
		return err
	}
	e.disabled = disabled
	return nil
}

// Get returns one credential of the tenant.
func (c credentials) Get(ctx context.Context, id string) (credential.Credential, error) {
	t, err := c.f.enter(ctx, Call{Method: MethodGet, ID: id})
	if err != nil {
		return credential.Credential{}, err
	}
	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	e, err := c.f.lookup(t, id)
	if err != nil {
		return credential.Credential{}, err
	}
	return e.viewOf(), nil
}

// List returns the tenant's credentials matching q, ordered by owner and name.
func (c credentials) List(ctx context.Context, q credential.ListQuery) ([]credential.Credential, error) {
	t, err := c.f.enter(ctx, Call{Method: MethodList, Kind: q.Kind})
	if err != nil {
		return nil, err
	}
	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	out := []credential.Credential{}
	for _, e := range c.f.creds[t] {
		if (q.Owner == nil || *q.Owner == e.view.Owner) && (q.Kind == "" || q.Kind == e.view.Kind) {
			out = append(out, e.viewOf())
		}
	}
	slices.SortFunc(out, compareCredentials)
	return out, nil
}

// Holders answers an error wrapping credential.ErrUnsupported.
func (credentials) Holders(context.Context, string) ([]credential.Holder, error) {
	return nil, unsupported("Holders")
}

// Delete removes a credential, answering credential.ErrInUse while a holder
// uses it unless o.Force is set; the uses stay, marked deleted.
func (c credentials) Delete(ctx context.Context, id string, o credential.DeleteOptions) error {
	t, err := c.f.enter(ctx, Call{Method: MethodDelete, ID: id})
	if err != nil {
		return err
	}
	f := c.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, err = f.lookup(t, id); err != nil {
		return err
	}
	for _, aliases := range f.holders[t] {
		for alias, u := range aliases {
			if u.use.Credential != id || u.deleted {
				continue
			}
			if !o.Force {
				return fmt.Errorf("%w: credential %s", credential.ErrInUse, id)
			}
			u.deleted = true
			aliases[alias] = u
		}
	}
	delete(f.creds[t], id)
	return nil
}

// Kinds answers an error wrapping credential.ErrUnsupported.
func (credentials) Kinds(context.Context) ([]credential.KindInfo, error) {
	return nil, unsupported("Kinds")
}
