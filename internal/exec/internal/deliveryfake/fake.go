// Package deliveryfake is an in-memory double of speed's delivery.Deliveries
// for exec's tests. It is built over doubles of credential.Credentials and
// credential.Uses (normally credfake's), checks plans as speed does for what
// exec's plans can get wrong, and is driven by explicit test controls with no
// timers of its own.
package deliveryfake

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"sync"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/credential/delivery"
	"github.com/vislake/speed/pkg/tenant"
)

const (
	protocolGit      = "git-credential"
	protocolPlain    = "plain"
	protocolSSHAgent = "ssh-agent"
	slotKey          = "key"
	maxSocketPath    = 100

	reasonPending      = string(credential.ReasonPending)
	reasonDeleted      = string(credential.ReasonDeleted)
	reasonMissingField = string(credential.ReasonMissingField)
)

var errMissingField = errors.New("deliveryfake: missing field")

var protocolSlots = map[string][]string{
	protocolGit:      {"username", "password"},
	protocolPlain:    {"value"},
	protocolSSHAgent: {slotKey},
}

// Method names a modelled method for FailNext, BlockNext and Calls.
type Method string

// The methods of delivery.Deliveries.
const (
	MethodPrepare  Method = "Prepare"
	MethodApply    Method = "Apply"
	MethodEnv      Method = "Env"
	MethodSync     Method = "Sync"
	MethodForget   Method = "Forget"
	MethodStatus   Method = "Status"
	MethodWithdraw Method = "Withdraw"
)

// Call is one call as Calls reports it. It carries no plan and no value.
type Call struct {
	Method Method
	// Tenant is the tenant of the call's context, empty when it has none.
	Tenant tenant.ID
	// Environment is the environment of the call; for Prepare only its Kind
	// is set.
	Environment delivery.Environment
}

type envKey struct {
	tenant tenant.ID
	env    delivery.Environment
}

type heldPath struct {
	envKey
	path string
}

type gate struct {
	entered chan struct{}
	release <-chan struct{}
}

// Fake keeps one plan per environment of each tenant. Its methods are safe
// for concurrent use.
type Fake struct {
	creds credential.Credentials
	uses  credential.Uses

	mu        sync.Mutex
	plans     map[envKey]delivery.Plan
	held      map[heldPath]string
	calls     []Call
	failNext  map[Method][]error
	blockNext map[Method][]gate
}

// New returns a Fake over creds and uses.
func New(creds credential.Credentials, uses credential.Uses) *Fake {
	return &Fake{
		creds:     creds,
		uses:      uses,
		plans:     map[envKey]delivery.Plan{},
		held:      map[heldPath]string{},
		failNext:  map[Method][]error{},
		blockNext: map[Method][]gate{},
	}
}

// Deliveries returns the fake as speed's delivery.Deliveries.
func (f *Fake) Deliveries() delivery.Deliveries { return deliveries{f} }

// HoldUndelivered makes Status report the file or helper at path in env of
// tenant t as not delivered with reason, until ReleaseHeld.
func (f *Fake) HoldUndelivered(t tenant.ID, env delivery.Environment, path, reason string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.held[heldPath{envKey{t, env}, path}] = reason
}

// ReleaseHeld ends HoldUndelivered for path.
func (f *Fake) ReleaseHeld(t tenant.ID, env delivery.Environment, path string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.held, heldPath{envKey{t, env}, path})
}

// FailNext makes the next call of m return err, once the call is logged and
// no BlockNext gate holds it. Several errors queue up in order.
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

// Plan returns a copy of the plan of env of tenant t and whether it has one.
func (f *Fake) Plan(t tenant.ID, env delivery.Environment) (delivery.Plan, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p, ok := f.plans[envKey{t, env}]
	return clonePlan(p), ok
}

// Calls returns the calls in the order they were made, failed ones included.
func (f *Fake) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// enter logs the call, waits at the method's next gate and returns the tenant
// of ctx, or the error the call answers before it changes anything.
func (f *Fake) enter(ctx context.Context, m Method, env delivery.Environment) (tenant.ID, error) {
	t, ok := tenant.FromContext(ctx)
	f.mu.Lock()
	f.calls = append(f.calls, Call{Method: m, Tenant: t, Environment: env})
	var g *gate
	if q := f.blockNext[m]; len(q) > 0 {
		g, f.blockNext[m] = &q[0], q[1:]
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
	if fails := f.failNext[m]; len(fails) > 0 {
		err, f.failNext[m] = fails[0], fails[1:]
	}
	f.mu.Unlock()
	if err != nil {
		return "", err
	}
	if !ok {
		return "", tenant.ErrNoTenantInContext
	}
	return t, nil
}

type deliveries struct{ f *Fake }

var _ delivery.Deliveries = deliveries{}

// Prepare checks p and answers whether it has a helper item. It records
// nothing.
func (d deliveries) Prepare(ctx context.Context, kind string, p delivery.Plan) (delivery.Prepared, error) {
	if _, err := d.f.enter(ctx, MethodPrepare, delivery.Environment{Kind: kind}); err != nil {
		return delivery.Prepared{}, err
	}
	if kind == "" {
		return delivery.Prepared{}, fmt.Errorf("%w: no carrier of kind %q is registered", delivery.ErrUnsupported, kind)
	}
	if err := d.f.checkPlan(ctx, p); err != nil {
		return delivery.Prepared{}, err
	}
	return delivery.Prepared{Helper: slices.ContainsFunc(p.Items, func(it delivery.Item) bool { return it.Helper != nil })}, nil
}

// Apply checks p, holds its uses with env as the holder and stores p as the
// plan of env.
func (d deliveries) Apply(ctx context.Context, env delivery.Environment, p delivery.Plan) error {
	t, err := d.f.enter(ctx, MethodApply, env)
	if err != nil {
		return err
	}
	if err = d.f.checkPlan(ctx, p); err != nil {
		return err
	}
	if err = d.f.uses.Hold(ctx, env, credential.HoldOptions{OnBehalfOf: p.OnBehalfOf, User: p.User}, p.Use); err != nil {
		return err
	}
	d.f.mu.Lock()
	defer d.f.mu.Unlock()
	d.f.plans[envKey{t, env}] = clonePlan(p)
	return nil
}

// Env renders the variable items of env's plan. A variable that needs an alias
// without a value is listed in Missing with the credential's reason and the
// others are returned.
func (d deliveries) Env(ctx context.Context, env delivery.Environment) (delivery.EnvResult, error) {
	p, err := d.f.planOf(ctx, MethodEnv, env)
	if err != nil {
		return delivery.EnvResult{}, err
	}
	result := delivery.EnvResult{Env: map[string]string{}}
	values := map[string]*given{}
	for _, it := range p.Items {
		if it.Env == "" {
			continue
		}
		parts, err := parseTemplate(it.Value)
		if err != nil {
			return delivery.EnvResult{}, fmt.Errorf("deliveryfake: the plan of %s:%s: %w", env.Kind, env.ID, err)
		}
		reason, fields, err := d.f.resolve(ctx, env, p, parts, values)
		if err != nil {
			return delivery.EnvResult{}, err
		}
		if reason != "" {
			result.Missing = append(result.Missing, delivery.MissingEnv{Name: it.Env, Reason: reason})
			continue
		}
		out, err := render(parts, fields, socketOf(p))
		switch {
		case errors.Is(err, errMissingField):
			result.Missing = append(result.Missing, delivery.MissingEnv{Name: it.Env, Reason: reasonMissingField})
		case err != nil:
			return delivery.EnvResult{}, fmt.Errorf("deliveryfake: rendering variable %q: %w", it.Env, err)
		default:
			result.Env[it.Env] = out
		}
	}
	slices.SortFunc(result.Missing, func(a, b delivery.MissingEnv) int { return strings.Compare(a.Name, b.Name) })
	return result, nil
}

// Sync records the call. An environment without a plan is not an error, as
// in speed's delivery.
func (d deliveries) Sync(ctx context.Context, env delivery.Environment) error {
	_, err := d.f.enter(ctx, MethodSync, env)
	return err
}

// Forget releases env from the uses double and drops its plan; an environment
// without a plan is released all the same.
func (d deliveries) Forget(ctx context.Context, env delivery.Environment) error {
	t, err := d.f.enter(ctx, MethodForget, env)
	if err != nil {
		return err
	}
	if err = d.f.uses.Release(ctx, env); err != nil {
		return err
	}
	d.f.mu.Lock()
	defer d.f.mu.Unlock()
	delete(d.f.plans, envKey{t, env})
	for k := range d.f.held {
		if k.envKey == (envKey{t, env}) {
			delete(d.f.held, k)
		}
	}
	return nil
}

// Status reports every item of env's plan: a file as delivered, an ssh-agent
// helper as delivered, another helper as delivered when one of its routes'
// aliases gives a value, a variable as whether it can be given; a path held by
// HoldUndelivered is not delivered with its reason.
func (d deliveries) Status(ctx context.Context, env delivery.Environment) (delivery.PlanStatus, error) {
	p, err := d.f.planOf(ctx, MethodStatus, env)
	if err != nil {
		return delivery.PlanStatus{}, err
	}
	t, _ := tenant.FromContext(ctx)
	out := delivery.PlanStatus{Items: make([]delivery.ItemStatus, 0, len(p.Items))}
	values := map[string]*given{}
	for _, it := range p.Items {
		st := delivery.ItemStatus{Item: cloneItem(it)}
		switch {
		case it.File != nil:
			st.Delivered = true
		case it.Helper != nil && it.Helper.Protocol == protocolSSHAgent:
			st.Delivered = true
		case it.Helper != nil:
			err = d.f.helperStatus(ctx, env, p, &st, values)
		default:
			err = d.f.fillStatus(ctx, env, p, &st, it.Value, values)
			st.Delivered = st.Reason == ""
		}
		if err != nil {
			return delivery.PlanStatus{}, err
		}
		if placed := itemPath(it); placed != "" {
			d.f.mu.Lock()
			reason, held := d.f.held[heldPath{envKey{t, env}, placed}]
			d.f.mu.Unlock()
			if held {
				st.Delivered, st.Reason = false, reason
			}
		}
		out.Items = append(out.Items, st)
	}
	return out, nil
}

// Withdraw answers delivery.ErrUnsupported.
func (d deliveries) Withdraw(ctx context.Context, env delivery.Environment) error {
	if _, err := d.f.enter(ctx, MethodWithdraw, env); err != nil {
		return err
	}
	return fmt.Errorf("%w: deliveryfake does not model Withdraw", delivery.ErrUnsupported)
}

func itemPath(it delivery.Item) string {
	switch {
	case it.File != nil:
		return it.File.Path
	case it.Helper != nil:
		return it.Helper.Path
	}
	return ""
}

// planOf returns a copy of the plan of env, or delivery.ErrNotFound.
func (f *Fake) planOf(ctx context.Context, m Method, env delivery.Environment) (delivery.Plan, error) {
	t, err := f.enter(ctx, m, env)
	if err != nil {
		return delivery.Plan{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	p, ok := f.plans[envKey{t, env}]
	if !ok {
		return delivery.Plan{}, fmt.Errorf("%w: environment %s:%s has no plan", delivery.ErrNotFound, env.Kind, env.ID)
	}
	return clonePlan(p), nil
}

// given is what asking the uses double for one alias returned.
type given struct {
	fields  map[string][]byte
	version int64
	reason  string
}

// value asks for alias once per call of the method that holds cache.
func (f *Fake) value(ctx context.Context, env delivery.Environment, p delivery.Plan, alias string, cache map[string]*given) (*given, error) {
	if g, ok := cache[alias]; ok {
		return g, nil
	}
	v, err := f.uses.Value(ctx, env, alias)
	g := &given{}
	switch {
	case err == nil:
		g.fields, g.version = v.Fields, v.Version
	case errors.Is(err, credential.ErrNotFound):
		g.reason = reasonPending
	case errors.Is(err, credential.ErrUnavailable):
		g.reason = f.unavailableReason(ctx, p.Use[alias].Credential)
	default:
		return nil, fmt.Errorf("deliveryfake: the value of alias %q of %s:%s: %w", alias, env.Kind, env.ID, err)
	}
	cache[alias] = g
	return g, nil
}

func (f *Fake) unavailableReason(ctx context.Context, id string) string {
	c, err := f.creds.Get(ctx, id)
	switch {
	case errors.Is(err, credential.ErrNotFound):
		return reasonDeleted
	case err != nil || c.Unavailable == "":
		return reasonPending
	}
	return string(c.Unavailable)
}

// resolve asks for every alias parts reference. It returns the reason of the
// first alias without a value, or the fields of all of them.
func (f *Fake) resolve(ctx context.Context, env delivery.Environment, p delivery.Plan, parts []part, cache map[string]*given) (string, map[string]map[string][]byte, error) {
	fields := map[string]map[string][]byte{}
	for _, r := range refs(parts) {
		g, err := f.value(ctx, env, p, r.alias, cache)
		if err != nil {
			return "", nil, err
		}
		if g.reason != "" {
			return g.reason, nil, nil
		}
		fields[r.alias] = g.fields
	}
	return "", fields, nil
}

// fillStatus sets the reason, versions of a file or variable item.
func (f *Fake) fillStatus(ctx context.Context, env delivery.Environment, p delivery.Plan, st *delivery.ItemStatus, text string, cache map[string]*given) error {
	parts, err := parseTemplate(text)
	if err != nil {
		return fmt.Errorf("deliveryfake: the plan of %s:%s: %w", env.Kind, env.ID, err)
	}
	if st.Item.Env == "" {
		return nil
	}
	for _, r := range refs(parts) {
		g, err := f.value(ctx, env, p, r.alias, cache)
		if err != nil {
			return err
		}
		if g.reason != "" {
			if st.Reason == "" {
				st.Reason = g.reason
			}
			continue
		}
		if st.Versions == nil {
			st.Versions = map[string]int64{}
		}
		st.Versions[r.alias] = g.version
		if _, ok := g.fields[r.field]; !ok && st.Reason == "" {
			st.Reason = reasonMissingField
		}
	}
	return nil
}

// helperStatus reports a value helper: delivered when one route's aliases all
// give a value, else not delivered with the reason of the first that does not.
func (f *Fake) helperStatus(ctx context.Context, env delivery.Environment, p delivery.Plan, st *delivery.ItemStatus, cache map[string]*given) error {
	first := ""
	for _, route := range st.Item.Helper.Routes {
		routeReason := ""
		for _, slot := range slices.Sorted(maps.Keys(route.Slots)) {
			parts, err := parseTemplate(route.Slots[slot])
			if err != nil {
				return fmt.Errorf("deliveryfake: the plan of %s:%s: %w", env.Kind, env.ID, err)
			}
			reason, _, err := f.resolve(ctx, env, p, parts, cache)
			if err != nil {
				return err
			}
			if reason != "" {
				routeReason = reason
				break
			}
		}
		if routeReason == "" {
			st.Delivered = true
			return nil
		}
		if first == "" {
			first = routeReason
		}
	}
	if first == "" {
		first = reasonPending
	}
	st.Reason = first
	return nil
}

// socketOf resolves ${socket(path)} to the Socket of the ssh-agent helper item
// at path.
func socketOf(p delivery.Plan) func(string) (string, error) {
	return func(helper string) (string, error) {
		for _, it := range p.Items {
			if h := it.Helper; h != nil && h.Protocol == protocolSSHAgent && path.Clean(h.Path) == path.Clean(helper) {
				return h.Socket, nil
			}
		}
		return "", fmt.Errorf("%w: ${socket(%s)} names no ssh-agent helper item", delivery.ErrInvalidPlan, helper)
	}
}

func clonePlan(p delivery.Plan) delivery.Plan {
	out := p
	if p.User != nil {
		u := *p.User
		out.User = &u
	}
	out.Use = make(map[string]credential.Use, len(p.Use))
	for alias, u := range p.Use {
		u.Params = maps.Clone(u.Params)
		out.Use[alias] = u
	}
	out.Items = make([]delivery.Item, len(p.Items))
	for i, it := range p.Items {
		out.Items[i] = cloneItem(it)
	}
	out.Dirs = slices.Clone(p.Dirs)
	return out
}

func cloneItem(it delivery.Item) delivery.Item {
	if it.File != nil {
		f := *it.File
		it.File = &f
	}
	if it.Helper != nil {
		h := *it.Helper
		h.Routes = make([]delivery.Route, len(it.Helper.Routes))
		for i, r := range it.Helper.Routes {
			h.Routes[i] = delivery.Route{Host: r.Host, Slots: maps.Clone(r.Slots)}
		}
		it.Helper = &h
	}
	return it
}
