package exectest

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

const defaultUsePageSize = 100

// SetCredentialMissing makes the named credential unobtainable for the given reason; an empty reason makes
// it available again. Credentials are available by default.
func (f *Fake) SetCredentialMissing(name string, reason exec.MissingReason) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if reason == "" {
		delete(f.credentialReasons, name)
		return
	}
	f.credentialReasons[name] = reason
}

// SeedUse adds a credential use the credential module audited for the sandbox.
func (f *Fake) SeedUse(sandbox ids.SandboxID, u exec.CredentialUse) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.uses[sandbox] = append(f.uses[sandbox], u)
}

// Declared returns what a module declared with DeclareVariables.
func (f *Fake) Declared(module string) (names, prefixes []string, ok bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.declared[module]
	return slices.Clone(d.names), slices.Clone(d.prefixes), ok
}

type credentialsView struct{ f *Fake }

func (v credentialsView) Check(_ context.Context, names []string) ([]exec.MissingCredential, error) {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, n := range names {
		if err := exec.CheckVariableName(n); err != nil {
			f.calls = append(f.calls, MethodCheck)
			return nil, fmt.Errorf("%w: credential name %q: %w", exec.ErrInvalidRequest, n, err)
		}
	}
	if err := f.enter(MethodCheck); err != nil {
		return nil, err
	}
	return f.missing(names), nil
}

func (v credentialsView) DeclareVariables(_ context.Context, module string, names, prefixes []string) error {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	var bad []string
	if module == "" {
		bad = append(bad, "empty module")
	}
	for _, n := range slices.Concat(names, prefixes) {
		if err := exec.CheckVariableName(n); err != nil {
			bad = append(bad, fmt.Sprintf("%q", n))
		}
	}
	if len(bad) > 0 {
		f.calls = append(f.calls, MethodDeclareVariables)
		return fmt.Errorf("%w: %s", exec.ErrInvalidRequest, strings.Join(bad, ", "))
	}
	if err := f.enter(MethodDeclareVariables); err != nil {
		return err
	}
	f.declared[module] = declaration{names: slices.Clone(names), prefixes: slices.Clone(prefixes)}
	return nil
}

func (v credentialsView) CheckName(_ context.Context, name string) error {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := exec.CheckVariableName(name); err != nil {
		f.calls = append(f.calls, MethodCheckName)
		return err
	}
	if err := f.enter(MethodCheckName); err != nil {
		return err
	}
	modules := make([]string, 0, len(f.declared))
	for m := range f.declared {
		modules = append(modules, m)
	}
	slices.Sort(modules)
	for _, m := range modules {
		d := f.declared[m]
		if slices.Contains(d.names, name) || slices.ContainsFunc(d.prefixes, func(p string) bool { return strings.HasPrefix(name, p) }) {
			return &exec.BadNameError{Name: name, Reason: exec.NameReserved, Module: m}
		}
	}
	return nil
}

type usesView struct{ f *Fake }

func (v usesView) List(_ context.Context, sandbox ids.SandboxID, q exec.UseQuery) (exec.UsePage, error) {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := q.Validate(); err != nil {
		f.calls = append(f.calls, MethodListCredentialUses)
		return exec.UsePage{}, err
	}
	start := 0
	if q.Cursor != "" {
		n, err := strconv.Atoi(q.Cursor)
		if err != nil || n < 0 {
			f.calls = append(f.calls, MethodListCredentialUses)
			return exec.UsePage{}, fmt.Errorf("%w: bad cursor", exec.ErrInvalidRequest)
		}
		start = n
	}
	if err := f.enter(MethodListCredentialUses); err != nil {
		return exec.UsePage{}, err
	}
	if f.sandboxByID(sandbox) == nil {
		return exec.UsePage{}, fmt.Errorf("%w: %s", exec.ErrNoSuchSandbox, sandbox)
	}
	var all []exec.CredentialUse
	for _, u := range f.uses[sandbox] {
		if (!q.Since.IsZero() && u.At.Before(q.Since)) || (!q.Until.IsZero() && !u.At.Before(q.Until)) {
			continue
		}
		all = append(all, u)
	}
	slices.Reverse(all)
	slices.SortStableFunc(all, func(a, b exec.CredentialUse) int { return b.At.Compare(a.At) })
	limit := q.Limit
	if limit == 0 {
		limit = defaultUsePageSize
	}
	start = min(start, len(all))
	end := min(start+limit, len(all))
	page := exec.UsePage{Uses: slices.Clone(all[start:end])}
	if end < len(all) {
		page.Next = strconv.Itoa(end)
	}
	return page, nil
}
