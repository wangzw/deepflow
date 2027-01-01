package cred

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/exec"
)

type declaration struct {
	names    []string
	prefixes []string
}

// DeclareVariables replaces the declaration of module.
func (s *Service) DeclareVariables(_ context.Context, module string, names, prefixes []string) error {
	var bad []string
	if module == "" {
		bad = append(bad, "empty module")
	}
	for _, n := range slices.Concat(names, prefixes) {
		if exec.CheckVariableName(n) != nil {
			bad = append(bad, fmt.Sprintf("name %q", n))
		}
	}
	if len(bad) > 0 {
		return fmt.Errorf("%w: %s", exec.ErrInvalidRequest, strings.Join(bad, ", "))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.declared[module] = declaration{names: slices.Clone(names), prefixes: slices.Clone(prefixes)}
	return nil
}

// CheckName returns nil when name can be a credential name.
func (s *Service) CheckName(_ context.Context, name string) error {
	if err := exec.CheckVariableName(name); err != nil {
		return err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	modules := make([]string, 0, len(s.declared))
	for m := range s.declared {
		modules = append(modules, m)
	}
	slices.Sort(modules)
	for _, m := range modules {
		d := s.declared[m]
		if slices.Contains(d.names, name) || slices.ContainsFunc(d.prefixes, func(p string) bool { return strings.HasPrefix(name, p) }) {
			return &exec.BadNameError{Name: name, Reason: exec.NameReserved, Module: m}
		}
	}
	return nil
}
