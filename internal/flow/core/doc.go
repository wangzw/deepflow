// Package core holds the types and seams of flow's decision core: the closed
// sets of inputs and actions, the snapshot a decision reads, the plan it
// returns, the state functions and the registries the decision units fill,
// the routes of an input, RouteInput over a Resolver, and the evaluation of
// the registered rules, Rules.Register for a route of an input and
// Rules.NextStep for the next step of an object.
//
// The core is pure: apart from Handler.Execute, no function takes a context,
// reads a clock, does I/O or starts a goroutine; time enters through the
// snapshot and the inputs. No value carries a tenant: a snapshot belongs to
// one tenant's project, and the tenant travels in the context of the
// processing line and the executor.
//
// Every enumeration is a string type with Valid, String, Values and a Parse
// function that accepts exactly the constants' texts; the zero value is
// invalid. The texts are stored, so a text never changes once it has landed.
package core

import (
	"errors"
	"fmt"
	"slices"
)

// The errors of the core; callers match them with errors.Is.
var (
	// ErrInvalid marks a value that fails validation or parsing; the message
	// names the field.
	ErrInvalid = errors.New("flow core: invalid value")
	// ErrDuplicate marks a registration for a key that already has one.
	ErrDuplicate = errors.New("flow core: duplicate registration")
	// ErrNoRule marks a registration of a cell that has no entry.
	ErrNoRule = errors.New("flow core: no rule")
)

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

func duplicate(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrDuplicate, fmt.Sprintf(format, args...))
}

func parseEnum[T ~string](name string, all []T, s string) (T, error) {
	if i := slices.Index(all, T(s)); i >= 0 {
		return all[i], nil
	}
	return "", invalid("unknown %s %q", name, s)
}
