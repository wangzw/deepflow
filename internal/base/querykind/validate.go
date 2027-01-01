package querykind

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"
)

var identPattern = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

func validType(t FieldType) bool {
	switch t {
	case FieldString, FieldText, FieldInteger, FieldBoolean, FieldTime, FieldID, FieldList, FieldObject:
		return true
	}
	return false
}

func scalarType(t FieldType) bool {
	switch t {
	case FieldString, FieldInteger, FieldBoolean, FieldTime, FieldID:
		return true
	}
	return false
}

// Validate reports every problem of d in one error, or nil.
func Validate(d Descriptor) error {
	var errs []error
	add := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(format, args...))
	}

	if d.Module == "" {
		add("module is empty")
	} else if !identPattern.MatchString(d.Module) {
		add("module %q is not lowercase", d.Module)
	}
	module, kind, ok := strings.Cut(d.Name, ".")
	switch {
	case !ok || !identPattern.MatchString(module) || !identPattern.MatchString(kind):
		add("name %q is not <module>.<kind> in lowercase", d.Name)
	case d.Module != "" && module != d.Module:
		add("name %q does not start with module %q", d.Name, d.Module)
	}
	if strings.TrimSpace(d.Description) == "" {
		add("description is empty")
	}

	seen := map[string]bool{}
	for _, f := range d.Fields {
		switch {
		case f.Name == "":
			add("field name is empty")
		case seen[f.Name]:
			add("field %q is listed twice", f.Name)
		}
		seen[f.Name] = true
		if !validType(f.Type) {
			add("field %q has unknown type %q", f.Name, f.Type)
		}
	}

	seen = map[string]bool{}
	for _, f := range d.Filters {
		switch {
		case f.Name == "":
			add("filter name is empty")
		case seen[f.Name]:
			add("filter %q is listed twice", f.Name)
		}
		seen[f.Name] = true
		switch {
		case !validType(f.Type):
			add("filter %q has unknown type %q", f.Name, f.Type)
		case !scalarType(f.Type):
			add("filter %q has non-scalar type %q", f.Name, f.Type)
		}
		if len(f.Values) > 0 && f.Type != FieldString {
			add("filter %q has values but is not a string filter", f.Name)
		}
	}

	seen = map[string]bool{}
	for _, t := range d.Tables {
		if d.Module != "" && !strings.HasPrefix(t, d.Module+"_") {
			add("table %q does not start with %q", t, d.Module+"_")
		}
		if seen[t] {
			add("table %q is listed twice", t)
		}
		seen[t] = true
	}

	if len(errs) == 0 {
		return nil
	}
	return fmt.Errorf("querykind: descriptor %q: %w", d.Name, errors.Join(errs...))
}

// CheckFilter checks a JSON-decoded filter against the filters of d. Every
// failure wraps ErrInvalidFilter and names the key.
func CheckFilter(d Descriptor, filter map[string]any) error {
	keys := make([]string, 0, len(filter))
	for k := range filter {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, key := range keys {
		idx := slices.IndexFunc(d.Filters, func(f Filter) bool { return f.Name == key })
		if idx < 0 {
			return fmt.Errorf("%w: unknown key %q", ErrInvalidFilter, key)
		}
		f := d.Filters[idx]
		value := filter[key]
		if arr, isArray := value.([]any); isArray {
			if !f.Multiple {
				return fmt.Errorf("%w: key %q does not take an array", ErrInvalidFilter, key)
			}
			for _, elem := range arr {
				if err := checkScalar(f, elem); err != nil {
					return fmt.Errorf("%w: key %q: %w", ErrInvalidFilter, key, err)
				}
			}
			continue
		}
		if err := checkScalar(f, value); err != nil {
			return fmt.Errorf("%w: key %q: %w", ErrInvalidFilter, key, err)
		}
	}
	return nil
}

func checkScalar(f Filter, v any) error {
	switch f.Type {
	case FieldString, FieldID:
		s, ok := v.(string)
		if !ok {
			return fmt.Errorf("want a string, got %T", v)
		}
		if len(f.Values) > 0 && !slices.Contains(f.Values, s) {
			return fmt.Errorf("value %q is not one of %v", s, f.Values)
		}
	case FieldInteger:
		n, ok := v.(float64)
		if !ok {
			return fmt.Errorf("want an integer, got %T", v)
		}
		if n != math.Trunc(n) || math.IsInf(n, 0) {
			return fmt.Errorf("want an integer, got %v", n)
		}
	case FieldBoolean:
		if _, ok := v.(bool); !ok {
			return fmt.Errorf("want a boolean, got %T", v)
		}
	case FieldTime:
		s, ok := v.(string)
		if !ok {
			return fmt.Errorf("want RFC 3339 text, got %T", v)
		}
		if _, err := time.Parse(time.RFC3339, s); err != nil {
			return fmt.Errorf("want RFC 3339 text, got %q", s)
		}
	default:
		return fmt.Errorf("type %q cannot be filtered", f.Type)
	}
	return nil
}

// CoverageError lists the tables that kinds and the table list disagree on.
type CoverageError struct {
	// Missing are tables no kind covers.
	Missing []string
	// Unknown are tables a kind claims that are not in the table list.
	Unknown []string
}

func (e *CoverageError) Error() string {
	return fmt.Sprintf("querykind: tables without a kind: %v; tables claimed by a kind but unknown: %v", e.Missing, e.Unknown)
}

// Coverage returns nil when every table in tables is covered by some kind and
// every table a kind claims is in tables. Otherwise it returns a
// *CoverageError with sorted names.
func Coverage(tables []string, kinds []Kind) error {
	claimed := map[string]bool{}
	for _, k := range kinds {
		for _, t := range k.Descriptor().Tables {
			claimed[t] = true
		}
	}
	have := map[string]bool{}
	var missing, unknown []string
	for _, t := range tables {
		if have[t] {
			continue
		}
		have[t] = true
		if !claimed[t] {
			missing = append(missing, t)
		}
	}
	for t := range claimed {
		if !have[t] {
			unknown = append(unknown, t)
		}
	}
	if len(missing) == 0 && len(unknown) == 0 {
		return nil
	}
	sort.Strings(missing)
	sort.Strings(unknown)
	return &CoverageError{Missing: missing, Unknown: unknown}
}
