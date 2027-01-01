package kinds

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
)

var (
	// ErrUnknownKind is matched by the error of Decode when the kind member is
	// missing, is not a string or names no registered kind.
	ErrUnknownKind = errors.New("unknown result kind")
	// ErrMalformed is matched by the error of Decode when the document is not
	// a JSON object, a member has the wrong JSON type or is null, a member is
	// unknown, an integer is outside ±(2^53-1), data follows the document or a
	// local identifier repeats. The message names the JSON pointer of the
	// offending member when it is known, and the error is then a
	// *PointerError.
	ErrMalformed = errors.New("malformed result")
)

// PointerError is the error of Decode for a malformed member it can locate.
// Its message is the message of Err.
type PointerError struct {
	// Pointer is the JSON pointer (RFC 6901) of the offending member.
	Pointer string
	// Err describes the problem and wraps ErrMalformed.
	Err error
}

func (e *PointerError) Error() string { return e.Err.Error() }

// Unwrap returns Err.
func (e *PointerError) Unwrap() error { return e.Err }

// Decode decodes a result document into the Go type of the kind its kind
// member names, then checks that the kind's local identifiers do not repeat.
// Member names match exactly; unknown members, members of the wrong JSON type
// and data after the document are errors, as is a null member or an integer
// member outside ±(2^53-1). Decode does not check required members, value
// sets or forms: callers decode documents that passed the kind's schema. An
// integer member written with a zero fraction or an exponent, which the schema
// counts as an integer, decodes to its value. The error wraps ErrUnknownKind
// or ErrMalformed; a malformed member Decode can locate, a repeated local
// identifier included, is reported as a *PointerError. Safe for concurrent
// use.
func Decode(data []byte) (Result, error) {
	return global.decode(data)
}

func (r *registry) decode(data []byte) (Result, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: data follows the document", ErrMalformed)
	}
	obj, ok := doc.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: the document is not a JSON object", ErrMalformed)
	}
	k, err := r.kindOf(obj)
	if err != nil {
		return nil, err
	}
	canonical, err := canonicalValue(obj, k.typ, "")
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(canonical)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	res := k.spec.New()
	if err := json.Unmarshal(encoded, res); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	if c, ok := res.(duplicateChecker); ok {
		if err := c.checkDuplicates(); err != nil {
			return nil, err
		}
	}
	return res, nil
}

func (r *registry) kindOf(obj map[string]any) (registeredKind, error) {
	v, ok := obj["kind"]
	if !ok {
		return registeredKind{}, fmt.Errorf("%w: the document has no kind member", ErrUnknownKind)
	}
	name, ok := v.(string)
	if !ok {
		return registeredKind{}, fmt.Errorf("%w: /kind is not a string", ErrUnknownKind)
	}
	k, ok := r.lookup(Name(name))
	if !ok {
		return registeredKind{}, fmt.Errorf("%w: %q", ErrUnknownKind, name)
	}
	return k, nil
}

// canonicalValue checks the JSON value v, decoded with UseNumber, against the
// Go type t as encoding/json would decode it, except that member names match
// exactly. It returns v with every integer member as an int64.
func canonicalValue(v any, t reflect.Type, ptr string) (any, error) {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if v == nil {
		return nil, atPointer(ptr, fmt.Errorf("%w: %s: null is not a value", ErrMalformed, displayPointer(ptr)))
	}
	if t == timeType {
		s, ok := v.(string)
		if !ok {
			return nil, wrongType(ptr, "a string")
		}
		encoded, err := json.Marshal(s)
		if err != nil {
			return nil, atPointer(ptr, fmt.Errorf("%w: %s: %w", ErrMalformed, displayPointer(ptr), err))
		}
		var tm time.Time
		if err := tm.UnmarshalJSON(encoded); err != nil {
			return nil, atPointer(ptr, fmt.Errorf("%w: %s: %w", ErrMalformed, displayPointer(ptr), err))
		}
		return s, nil
	}
	switch t.Kind() {
	case reflect.Struct:
		obj, ok := v.(map[string]any)
		if !ok {
			return nil, wrongType(ptr, "an object")
		}
		fields := map[string]reflect.Type{}
		for _, f := range jsonFields(t) {
			fields[f.name] = f.typ
		}
		for _, name := range slices.Sorted(maps.Keys(obj)) {
			ft, ok := fields[name]
			if !ok {
				p := pointer(ptr, name)
				return nil, atPointer(p, fmt.Errorf("%w: %s: unknown member", ErrMalformed, p))
			}
			c, err := canonicalValue(obj[name], ft, pointer(ptr, name))
			if err != nil {
				return nil, err
			}
			obj[name] = c
		}
		return obj, nil
	case reflect.Slice:
		list, ok := v.([]any)
		if !ok {
			return nil, wrongType(ptr, "an array")
		}
		for i, e := range list {
			c, err := canonicalValue(e, t.Elem(), pointer(ptr, i))
			if err != nil {
				return nil, err
			}
			list[i] = c
		}
		return list, nil
	case reflect.String:
		if _, ok := v.(string); !ok {
			return nil, wrongType(ptr, "a string")
		}
	case reflect.Bool:
		if _, ok := v.(bool); !ok {
			return nil, wrongType(ptr, "a boolean")
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, ok := v.(json.Number)
		if !ok {
			return nil, wrongType(ptr, "an integer")
		}
		i, ok := integerValue(n.String(), t.Bits())
		if !ok || i > maxSafeInteger || i < -maxSafeInteger {
			return nil, atPointer(ptr, fmt.Errorf("%w: %s: %s is not an integer within ±%d that fits %v", ErrMalformed, displayPointer(ptr), n, int64(maxSafeInteger), t))
		}
		return i, nil
	default:
		return nil, atPointer(ptr, fmt.Errorf("%w: %s: result documents do not use Go kind %v", ErrMalformed, displayPointer(ptr), t.Kind()))
	}
	return v, nil
}

// integerValue returns the value of the JSON number literal lit when it is an
// integer that fits a signed integer of the given bit size. It reads the
// literal as decimal digits with a point position instead of converting it,
// so that an exponent of any size costs nothing.
func integerValue(lit string, bits int) (int64, bool) {
	if i, err := strconv.ParseInt(lit, 10, bits); err == nil {
		return i, true
	}
	mantissa, exp := lit, int64(0)
	if i := strings.IndexAny(lit, "eE"); i >= 0 {
		mantissa = lit[:i]
		// Out of range, ParseInt returns the bound with the right sign, which
		// decides the result just as well as the exact exponent.
		exp, _ = strconv.ParseInt(lit[i+1:], 10, 32)
	}
	sign := ""
	if rest, ok := strings.CutPrefix(mantissa, "-"); ok {
		sign, mantissa = "-", rest
	}
	whole, fraction, _ := strings.Cut(mantissa, ".")
	digits := whole + fraction
	significant := strings.TrimLeft(digits, "0")
	// point is the number of significant digits before the decimal point.
	point := int64(len(whole)) + exp - int64(len(digits)-len(significant))
	significant = strings.TrimRight(significant, "0")
	switch {
	case significant == "":
		return 0, true
	case point < int64(len(significant)), point > 19:
		return 0, false
	}
	i, err := strconv.ParseInt(sign+significant+strings.Repeat("0", int(point)-len(significant)), 10, bits)
	return i, err == nil
}

func wrongType(ptr, want string) error {
	return atPointer(ptr, fmt.Errorf("%w: %s: want %s", ErrMalformed, displayPointer(ptr), want))
}

func atPointer(ptr string, err error) error {
	return &PointerError{Pointer: ptr, Err: err}
}

// duplicateChecker is implemented by a kind type that has duplicate rules.
// Decode calls it on the decoded value and returns its error as is: a
// *PointerError that names the repeated value.
type duplicateChecker interface {
	checkDuplicates() error
}

// uniqueValues finds the first value that repeats among the values of one
// member.
type uniqueValues struct {
	member string
	first  map[string]string
}

func newUniqueValues(member string) *uniqueValues {
	return &uniqueValues{member: member, first: map[string]string{}}
}

// add records value, found at the JSON pointer ptr. It returns a *PointerError
// at ptr, whose message names both pointers, when the value was added before.
func (u *uniqueValues) add(value, ptr string) error {
	if first, ok := u.first[value]; ok {
		return atPointer(ptr, fmt.Errorf("%w: %s: %s %q repeats %s", ErrMalformed, ptr, u.member, value, first))
	}
	u.first[value] = ptr
	return nil
}

var pointerEscaper = strings.NewReplacer("~", "~0", "/", "~1")

// pointer appends reference tokens to the JSON pointer ptr.
func pointer(ptr string, tokens ...any) string {
	var b strings.Builder
	b.WriteString(ptr)
	for _, t := range tokens {
		b.WriteByte('/')
		b.WriteString(pointerEscaper.Replace(fmt.Sprint(t)))
	}
	return b.String()
}

func displayPointer(ptr string) string {
	if ptr == "" {
		return "the document"
	}
	return ptr
}
