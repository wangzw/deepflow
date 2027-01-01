package deliveryfake

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/credential/delivery"
)

func invalidPlan(format string, args ...any) error {
	return fmt.Errorf("%w: %s", delivery.ErrInvalidPlan, fmt.Sprintf(format, args...))
}

func itemLabel(i int, it delivery.Item) string {
	switch {
	case it.Env != "":
		return fmt.Sprintf("item %d (env %q)", i, it.Env)
	case it.File != nil:
		return fmt.Sprintf("item %d (file %q)", i, it.File.Path)
	case it.Helper != nil:
		return fmt.Sprintf("item %d (helper %q)", i, it.Helper.Path)
	}
	return fmt.Sprintf("item %d", i)
}

// checkPlan applies the rules of speed's plan check that exec's plans can
// break. An error wraps delivery.ErrInvalidPlan and names an item, path, alias
// or variable, never a template or a value.
func (f *Fake) checkPlan(ctx context.Context, p delivery.Plan) error {
	forms, err := f.aliasForms(ctx, p.Use)
	if err != nil {
		return err
	}
	agents := map[string]bool{}
	names := map[string]int{}
	for i, it := range p.Items {
		label := itemLabel(i, it)
		n := 0
		for _, set := range []bool{it.Env != "", it.File != nil, it.Helper != nil} {
			if set {
				n++
			}
		}
		if n != 1 {
			return invalidPlan("item %d: exactly one of Env, File and Helper must be set", i)
		}
		switch {
		case it.Env != "":
			if strings.ContainsAny(it.Env, "=\x00") {
				return invalidPlan("%s: the variable name holds = or NUL", label)
			}
			if j, dup := names[it.Env]; dup {
				return invalidPlan("items %d and %d both declare the variable %q", j, i, it.Env)
			}
			names[it.Env] = i
		case it.Helper != nil:
			if err = helperShape(label, it.Helper, agents); err != nil {
				return err
			}
		}
	}
	if err = checkPaths(p); err != nil {
		return err
	}
	return checkTemplates(p, forms, agents)
}

func helperShape(label string, h *delivery.HelperTarget, agents map[string]bool) error {
	slots, ok := protocolSlots[h.Protocol]
	if !ok {
		return invalidPlan("%s: unknown protocol %q", label, h.Protocol)
	}
	for r, route := range h.Routes {
		for _, slot := range slices.Sorted(maps.Keys(route.Slots)) {
			if !slices.Contains(slots, slot) {
				return invalidPlan("%s: route %d: protocol %s has no slot %q", label, r, h.Protocol, slot)
			}
		}
	}
	if h.Protocol != protocolSSHAgent {
		if h.Socket != "" {
			return invalidPlan("%s: only an ssh-agent helper takes a Socket", label)
		}
		return nil
	}
	switch {
	case h.Socket == "":
		return invalidPlan("%s: an ssh-agent helper needs a Socket", label)
	case !path.IsAbs(h.Socket):
		return invalidPlan("%s: the Socket is not an absolute path", label)
	case len(h.Socket) > maxSocketPath:
		return invalidPlan("%s: the Socket is %d bytes long, more than %d", label, len(h.Socket), maxSocketPath)
	case len(h.Routes) == 0:
		return invalidPlan("%s: an ssh-agent helper needs a route", label)
	}
	for r, route := range h.Routes {
		if _, ok := route.Slots[slotKey]; !ok {
			return invalidPlan("%s: route %d has no %s slot", label, r, slotKey)
		}
	}
	agents[path.Clean(h.Path)] = true
	return nil
}

// checkPaths requires absolute paths and no two placed paths, helper
// configuration files and sockets included, to coincide once cleaned.
func checkPaths(p delivery.Plan) error {
	seen := map[string]string{}
	place := func(what, at string) error {
		at = path.Clean(at)
		if first, dup := seen[at]; dup {
			return invalidPlan("%s and %s are both at %q", first, what, at)
		}
		seen[at] = what
		return nil
	}
	for i, it := range p.Items {
		label := itemLabel(i, it)
		switch {
		case it.File != nil:
			if !path.IsAbs(it.File.Path) {
				return invalidPlan("%s: the path is not absolute", label)
			}
			if err := place(label, it.File.Path); err != nil {
				return err
			}
		case it.Helper != nil:
			if !path.IsAbs(it.Helper.Path) {
				return invalidPlan("%s: the path is not absolute", label)
			}
			if err := place(label, it.Helper.Path); err != nil {
				return err
			}
			if err := place(label+" configuration file", path.Clean(it.Helper.Path)+".conf"); err != nil {
				return err
			}
			if it.Helper.Socket != "" {
				if err := place(label+" socket", it.Helper.Socket); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// aliasForms returns the form of the credential behind each alias whose
// credential exists.
func (f *Fake) aliasForms(ctx context.Context, use map[string]credential.Use) (map[string]credential.Form, error) {
	out := map[string]credential.Form{}
	for _, alias := range slices.Sorted(maps.Keys(use)) {
		c, err := f.creds.Get(ctx, use[alias].Credential)
		switch {
		case err == nil:
			out[alias] = c.Form
		case errors.Is(err, credential.ErrNotFound):
		default:
			return nil, err
		}
	}
	return out, nil
}

func checkTemplates(p delivery.Plan, forms map[string]credential.Form, agents map[string]bool) error {
	check := func(where, text string) error {
		parts, err := parseTemplate(text)
		if err != nil {
			return fmt.Errorf("%s: %w", where, err)
		}
		for _, r := range refs(parts) {
			if _, ok := p.Use[r.alias]; !ok {
				return invalidPlan("%s: alias %q is not in Use", where, r.alias)
			}
			switch forms[r.alias] {
			case credential.FormDirectory:
				return invalidPlan("%s: alias %q names a directory credential, which has no fields", where, r.alias)
			case credential.FormSigning:
				return invalidPlan("%s: alias %q names a signing credential, which only an ssh-agent %s slot may reference",
					where, r.alias, slotKey)
			}
		}
		for _, s := range sockets(parts) {
			if !agents[path.Clean(s)] {
				return invalidPlan("%s: ${socket(%s)} names no ssh-agent helper item", where, s)
			}
		}
		return nil
	}
	for i, it := range p.Items {
		label := itemLabel(i, it)
		if it.Helper == nil {
			if err := check(label, it.Value); err != nil {
				return err
			}
			continue
		}
		for r, route := range it.Helper.Routes {
			for _, slot := range slices.Sorted(maps.Keys(route.Slots)) {
				where := fmt.Sprintf("%s route %d slot %q", label, r, slot)
				var err error
				if it.Helper.Protocol == protocolSSHAgent && slot == slotKey {
					err = checkKeySlot(where, route.Slots[slot], p, forms)
				} else {
					err = check(where, route.Slots[slot])
				}
				if err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// checkKeySlot requires a single ${alias.key} whose alias names a signing
// credential.
func checkKeySlot(where, text string, p delivery.Plan, forms map[string]credential.Form) error {
	parts, err := parseTemplate(text)
	if err != nil {
		return fmt.Errorf("%s: %w", where, err)
	}
	if len(parts) != 1 || parts[0].kind != partField || parts[0].field != slotKey {
		return invalidPlan("%s: the slot must be a single ${alias.%s}", where, slotKey)
	}
	alias := parts[0].alias
	if _, ok := p.Use[alias]; !ok {
		return invalidPlan("%s: alias %q is not in Use", where, alias)
	}
	if form, known := forms[alias]; known && form != credential.FormSigning {
		return invalidPlan("%s: alias %q names a %s credential, not a signing one", where, alias, form)
	}
	return nil
}
