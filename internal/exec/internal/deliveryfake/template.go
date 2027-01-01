package deliveryfake

import (
	"fmt"
	"slices"
	"strings"
	"unicode"

	"github.com/vislake/speed/pkg/credential/delivery"
)

type partKind int

const (
	partText partKind = iota
	partField
	partSocket
)

// part is one element of a template: literal text, a ${alias.field}
// reference, or a ${socket(path)} reference whose path is in text.
type part struct {
	kind         partKind
	text         string
	alias, field string
}

type fieldRef struct{ alias, field string }

// parseTemplate parses the template language exec's plans use: text, $$,
// ${alias.field} and ${socket(path)} with $$ and $) escapes in the path. Any
// other $ is refused with an error wrapping delivery.ErrInvalidPlan that names
// a byte offset and no text of the template.
func parseTemplate(s string) ([]part, error) {
	var parts []part
	var text strings.Builder
	flush := func() {
		if text.Len() > 0 {
			parts = append(parts, part{kind: partText, text: text.String()})
			text.Reset()
		}
	}
	for i := 0; i < len(s); {
		if s[i] != '$' {
			text.WriteByte(s[i])
			i++
			continue
		}
		if i+1 == len(s) {
			return nil, syntaxError(i, "lone $")
		}
		switch s[i+1] {
		case '$':
			text.WriteByte('$')
			i += 2
		case '{':
			p, n, err := expansion(s, i)
			if err != nil {
				return nil, err
			}
			flush()
			parts = append(parts, p)
			i += n
		default:
			return nil, syntaxError(i, "$ followed by a character that starts nothing")
		}
	}
	flush()
	return parts, nil
}

func syntaxError(at int, format string, args ...any) error {
	return fmt.Errorf("%w: template at byte %d: %s", delivery.ErrInvalidPlan, at, fmt.Sprintf(format, args...))
}

// expansion parses the reference that starts with "${" at offset at of s and
// returns it with the number of bytes it takes.
func expansion(s string, at int) (part, int, error) {
	rest := s[at+2:]
	if path, ok := strings.CutPrefix(rest, "socket("); ok {
		var b strings.Builder
		for i := 0; i < len(path); i++ {
			switch {
			case path[i] == ')':
				if i+1 >= len(path) || path[i+1] != '}' {
					return part{}, 0, syntaxError(at, "socket() not followed by }")
				}
				return part{kind: partSocket, text: b.String()}, 2 + len("socket(") + i + 2, nil
			case path[i] == '$' && i+1 < len(path) && (path[i+1] == '$' || path[i+1] == ')'):
				b.WriteByte(path[i+1])
				i++
			case path[i] == '$':
				return part{}, 0, syntaxError(at, "a $ inside socket() starts nothing")
			default:
				b.WriteByte(path[i])
			}
		}
		return part{}, 0, syntaxError(at, "unterminated socket()")
	}
	end := strings.IndexByte(rest, '}')
	if end < 0 {
		return part{}, 0, syntaxError(at, "unterminated ${")
	}
	body := rest[:end]
	if strings.Contains(body, "(") {
		return part{}, 0, syntaxError(at, "unknown function")
	}
	alias, field, _ := strings.Cut(body, ".")
	if !validName(alias) || !validName(field) {
		return part{}, 0, syntaxError(at, "invalid reference")
	}
	return part{kind: partField, alias: alias, field: field}, 2 + end + 1, nil
}

func validName(s string) bool {
	return s != "" && !strings.ContainsFunc(s, func(r rune) bool {
		return strings.ContainsRune("${}()", r) || unicode.IsSpace(r)
	})
}

// refs returns the field references in order of first appearance.
func refs(parts []part) []fieldRef {
	var out []fieldRef
	for _, p := range parts {
		if r := (fieldRef{p.alias, p.field}); p.kind == partField && !slices.Contains(out, r) {
			out = append(out, r)
		}
	}
	return out
}

// sockets returns the helper paths of the ${socket(...)} references.
func sockets(parts []part) []string {
	var out []string
	for _, p := range parts {
		if p.kind == partSocket && !slices.Contains(out, p.text) {
			out = append(out, p.text)
		}
	}
	return out
}

// render fills parts from values (alias, then field); socket resolves a
// ${socket(path)}. A missing alias or field returns errMissingField.
func render(parts []part, values map[string]map[string][]byte, socket func(path string) (string, error)) (string, error) {
	var b strings.Builder
	for _, p := range parts {
		switch p.kind {
		case partText:
			b.WriteString(p.text)
		case partField:
			v, ok := values[p.alias][p.field]
			if !ok {
				return "", fmt.Errorf("%w: %s.%s", errMissingField, p.alias, p.field)
			}
			b.Write(v)
		case partSocket:
			addr, err := socket(p.text)
			if err != nil {
				return "", err
			}
			b.WriteString(addr)
		}
	}
	return b.String(), nil
}
