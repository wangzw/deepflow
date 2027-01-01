package cred

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/exec"
)

// ValueField is the field of a named credential's static credential that
// holds the value.
const ValueField = "value"

const (
	kindStatic = "static"
	// namedPrefix followed by the credential name is the name of its static
	// credential and the ID of the holder that compares values.
	namedPrefix = "named:"
)

// Check brings the credential module in line with the credential directory
// for names and returns the names that cannot be obtained, in the order given.
func (s *Service) Check(ctx context.Context, names []string) ([]exec.MissingCredential, error) {
	_, missing, err := s.Sync(ctx, names)
	return missing, err
}

// Sync does what Check does and also returns the credential ID of every name
// that can be obtained. A name starting with the skip prefix is only looked up
// in the credential module: the directory is not read for it and its
// credential is not changed. An error of the credential module ends the call;
// what was changed before it stays, and a repeat reaches the same state.
func (s *Service) Sync(ctx context.Context, names []string) (map[string]string, []exec.MissingCredential, error) {
	t, ok := tenant.FromContext(ctx)
	if !ok {
		return nil, nil, tenant.ErrNoTenantInContext
	}
	if len(names) == 0 {
		return nil, nil, nil
	}
	if err := s.checkNames(ctx, names); err != nil {
		return nil, nil, err
	}
	r := &syncRun{s: s, tenant: t}
	if slices.ContainsFunc(names, func(n string) bool { return !s.skipped(n) }) {
		dir, err := s.openCredentialDir()
		if err != nil {
			return nil, nil, err
		}
		defer dir.close()
		r.dir = dir
	}
	if err := r.list(ctx); err != nil {
		return nil, nil, err
	}
	ids := make(map[string]string, len(names))
	var missing []exec.MissingCredential
	for _, name := range names {
		var (
			id     string
			reason exec.MissingReason
			err    error
		)
		if s.skipped(name) {
			id, reason = r.found(name)
		} else if id, reason, err = r.syncName(ctx, name); err != nil {
			return nil, nil, fmt.Errorf("sync credential %s: %w", name, err)
		}
		if reason != "" {
			missing = append(missing, exec.MissingCredential{Name: name, Reason: reason})
			continue
		}
		ids[name] = id
	}
	return ids, missing, nil
}

func (s *Service) skipped(name string) bool {
	return s.skipPrefix != "" && strings.HasPrefix(name, s.skipPrefix)
}

// checkNames refuses duplicates and names CheckName refuses; a name starting
// with the skip prefix is only checked for syntax, because the module that
// registers its credential reserves the prefix.
func (s *Service) checkNames(ctx context.Context, names []string) error {
	var problems []error
	seen := make(map[string]bool, len(names))
	for _, n := range names {
		err := exec.CheckVariableName(n)
		if err == nil && !s.skipped(n) {
			err = s.CheckName(ctx, n)
		}
		if err != nil {
			problems = append(problems, err)
		}
		if seen[n] {
			problems = append(problems, fmt.Errorf("credential name %q given more than once", n))
		}
		seen[n] = true
	}
	if len(problems) > 0 {
		return &invalidNamesError{problems: problems}
	}
	return nil
}

// invalidNamesError lists the problems of the names given to Sync; it matches
// exec.ErrInvalidRequest and each problem, a *exec.BadNameError among them.
type invalidNamesError struct {
	problems []error
}

func (e *invalidNamesError) Error() string {
	parts := make([]string, len(e.problems))
	for i, p := range e.problems {
		parts[i] = p.Error()
	}
	return "exec: invalid request: " + strings.Join(parts, "; ")
}

func (e *invalidNamesError) Unwrap() []error {
	return append([]error{exec.ErrInvalidRequest}, e.problems...)
}

// syncRun is one call of Sync.
type syncRun struct {
	s      *Service
	tenant tenant.ID
	dir    *credentialDir
	// listed is the tenant's static credentials by name; seen is the value of
	// the service's change count taken before they were listed.
	listed map[string]credential.Credential
	seen   uint64
}

func (r *syncRun) list(ctx context.Context) error {
	r.seen = r.s.locks.changes.Load()
	cs, err := r.s.creds.List(ctx, credential.ListQuery{Owner: &credential.Owner{}, Kind: kindStatic})
	if err != nil {
		return speedError("list the named credentials", err)
	}
	r.listed = make(map[string]credential.Credential, len(cs))
	for _, c := range cs {
		r.listed[c.Name] = c
	}
	return nil
}

// found gives the result for name from the listed credentials alone.
func (r *syncRun) found(name string) (string, exec.MissingReason) {
	c, ok := r.listed[namedPrefix+name]
	switch {
	case !ok:
		return "", exec.MissingAbsent
	case c.Unavailable != "":
		return "", exec.MissingUnavailable
	}
	return c.ID, ""
}

// syncName reads the file of name and brings its credential in line, as one
// step under the lock of the name. A step that may have changed a credential
// raises the service's change count before it releases the lock; a later step
// that finds the count moved since its call listed the credentials lists them
// again, so it never acts on a state another step has changed.
func (r *syncRun) syncName(ctx context.Context, name string) (string, exec.MissingReason, error) {
	unlock, err := r.s.locks.lock(ctx, nameKey{tenant: r.tenant, name: name})
	if err != nil {
		return "", "", err
	}
	defer unlock()
	if r.s.locks.changes.Load() != r.seen {
		if err = r.list(ctx); err != nil {
			return "", "", err
		}
	}
	changing := false
	defer func() {
		if changing && r.s.locks.changes.Add(1) == r.seen+1 {
			r.seen++
		}
	}()

	state, value := r.dir.read(name)
	c, registered := r.listed[namedPrefix+name]
	switch state {
	case fileUnreadable:
		return "", exec.MissingUnreadable, nil
	case fileAbsent:
		if registered && c.Unavailable != credential.UnavailableDisabled {
			changing = true
			if err = r.s.creds.Disable(ctx, c.ID); err != nil {
				return "", "", speedError("disable the credential", err)
			}
		}
		return "", exec.MissingAbsent, nil
	}
	c, err = r.present(ctx, name, value, &changing)
	if err != nil {
		return "", "", err
	}
	if c.Unavailable != "" {
		return "", exec.MissingUnavailable, nil
	}
	return c.ID, "", nil
}

// present brings the credential of name in line with value, read from its
// file, and returns the credential as it is afterwards.
func (r *syncRun) present(ctx context.Context, name string, value []byte, changing *bool) (credential.Credential, error) {
	full := namedPrefix + name
	fields := map[string][]byte{ValueField: value}
	c, ok := r.listed[full]
	if !ok {
		*changing = true
		created, err := r.s.creds.Create(ctx, credential.Spec{Name: full, Kind: kindStatic, Fields: fields})
		if !errors.Is(err, credential.ErrNameTaken) {
			return created, speedError("create the credential", err)
		}
		if lerr := r.list(ctx); lerr != nil {
			return credential.Credential{}, lerr
		}
		if c, ok = r.listed[full]; !ok {
			return credential.Credential{}, speedError(
				"the credential name is taken by a credential that is not the tenant's static credential", err)
		}
	}

	switch c.Unavailable {
	case credential.UnavailableDisabled:
		*changing = true
		replaced, err := r.s.creds.Replace(ctx, c.ID, fields)
		if err != nil {
			return credential.Credential{}, speedError("replace the credential", err)
		}
		if err := r.s.creds.Enable(ctx, c.ID); err != nil {
			return credential.Credential{}, speedError("enable the credential", err)
		}
		replaced.Unavailable = ""
		return replaced, nil
	case "":
		h := credential.Holder{Kind: exec.ModuleName, ID: full}
		if err := r.s.uses.Hold(ctx, h, credential.HoldOptions{}, map[string]credential.Use{name: {Credential: c.ID}}); err != nil {
			return credential.Credential{}, speedError("hold the credential", err)
		}
		v, err := r.s.uses.Value(ctx, h, name)
		if err != nil {
			return credential.Credential{}, speedError("read the credential's value", err)
		}
		if bytes.Equal(v.Fields[ValueField], value) {
			return c, nil
		}
		*changing = true
		replaced, err := r.s.creds.Replace(ctx, c.ID, fields)
		return replaced, speedError("replace the credential", err)
	}
	return c, nil
}

// nameLocks serializes the steps for one name in one tenant. Its zero value is
// ready for use.
type nameLocks struct {
	mu      sync.Mutex
	held    map[nameKey]*nameLock
	changes atomic.Uint64
}

type nameKey struct {
	tenant tenant.ID
	name   string
}

type nameLock struct {
	sem  chan struct{}
	refs int
}

// lock waits for the lock of k, or for the end of ctx, and returns the
// function that releases it.
func (l *nameLocks) lock(ctx context.Context, k nameKey) (func(), error) {
	l.mu.Lock()
	if l.held == nil {
		l.held = make(map[nameKey]*nameLock)
	}
	e := l.held[k]
	if e == nil {
		e = &nameLock{sem: make(chan struct{}, 1)}
		l.held[k] = e
	}
	e.refs++
	l.mu.Unlock()
	select {
	case e.sem <- struct{}{}:
		return func() {
			<-e.sem
			l.drop(k, e)
		}, nil
	case <-ctx.Done():
		l.drop(k, e)
		return nil, ctx.Err()
	}
}

func (l *nameLocks) drop(k nameKey, e *nameLock) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if e.refs--; e.refs == 0 {
		delete(l.held, k)
	}
}
