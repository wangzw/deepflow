package registry

import (
	"bytes"
	"fmt"
	"strings"
)

// configEntry is one variable of a git configuration file.
type configEntry struct {
	// section is the section name, lower-cased.
	section string
	// subsection is the subsection as written in the quoted form, lower-cased
	// in the dotted form, and "" when the header has none.
	subsection string
	// key is the variable name, lower-cased.
	key string
	// value is the value with quotes, escapes, comments and unquoted
	// surrounding whitespace removed.
	value string
	// hasValue is false for a variable written without "=".
	hasValue bool
}

// configSyntaxError is a line of a git configuration file that does not
// parse. Its text carries no content of the file.
type configSyntaxError struct {
	line int
	msg  string
}

func (e *configSyntaxError) Error() string {
	return fmt.Sprintf("line %d: %s", e.line, e.msg)
}

// parseConfig parses a git configuration file: section headers [section],
// [section "sub"] and [section.sub], variables with and without "=", quoted
// values, the escapes \\ \" \n \t \b, a trailing backslash continuing the
// line, comments from # or ; outside quotes and a leading UTF-8 byte-order
// mark. Includes are not followed. Anything else is a *configSyntaxError.
func parseConfig(data []byte) ([]configEntry, error) {
	p := &configParser{data: bytes.TrimPrefix(data, []byte("\xef\xbb\xbf")), line: 1}
	var entries []configEntry
	var section, subsection string
	inSection := false
	for {
		p.skipSpace()
		c, ok := p.peek()
		switch {
		case !ok:
			return entries, nil
		case c == '\n':
			p.pos++
			p.line++
		case c == '#' || c == ';':
			p.skipComment()
		case c == '[':
			var err error
			if section, subsection, err = p.header(); err != nil {
				return nil, err
			}
			inSection = true
			p.skipSpace()
			if !p.atLineEnd() {
				return nil, p.fail("text after the section header")
			}
		case isAlpha(c):
			if !inSection {
				return nil, p.fail("variable outside a section")
			}
			e, err := p.variable()
			if err != nil {
				return nil, err
			}
			e.section, e.subsection = section, subsection
			entries = append(entries, e)
		default:
			return nil, p.fail("unexpected character")
		}
	}
}

// originURL returns the first url of the remote "origin" that is not empty
// after its surrounding whitespace is removed, without that whitespace.
func originURL(entries []configEntry) (string, bool) {
	for _, e := range entries {
		if e.section != "remote" || e.subsection != "origin" || e.key != "url" {
			continue
		}
		if u := strings.TrimSpace(e.value); u != "" {
			return u, true
		}
	}
	return "", false
}

type configParser struct {
	data []byte
	pos  int
	line int
}

func (p *configParser) peek() (byte, bool) {
	if p.pos >= len(p.data) {
		return 0, false
	}
	return p.data[p.pos], true
}

// next consumes and returns the next byte when it is one of want.
func (p *configParser) next(want string) (byte, bool) {
	c, ok := p.peek()
	if !ok || !strings.ContainsRune(want, rune(c)) {
		return 0, false
	}
	p.pos++
	return c, true
}

// atLineEnd reports whether the rest of the line is empty or a comment.
func (p *configParser) atLineEnd() bool {
	c, ok := p.peek()
	return !ok || c == '\n' || c == '#' || c == ';'
}

func (p *configParser) fail(msg string) error {
	return &configSyntaxError{line: p.line, msg: msg}
}

func (p *configParser) skipSpace() {
	for p.pos < len(p.data) && isSpace(p.data[p.pos]) {
		p.pos++
	}
}

// skipComment moves to the end of the line, leaving the newline.
func (p *configParser) skipComment() {
	if i := bytes.IndexByte(p.data[p.pos:], '\n'); i >= 0 {
		p.pos += i
	} else {
		p.pos = len(p.data)
	}
}

// header parses a section header from "[" through "]".
func (p *configParser) header() (string, string, error) {
	p.pos++
	start := p.pos
	for p.pos < len(p.data) && (isKeyChar(p.data[p.pos]) || p.data[p.pos] == '.') {
		p.pos++
	}
	name := strings.ToLower(string(p.data[start:p.pos]))
	if _, ok := p.next("]"); ok {
		section, sub, dotted := strings.Cut(name, ".")
		if section == "" || dotted && sub == "" {
			return "", "", p.fail("malformed section header")
		}
		return section, sub, nil
	}
	if name == "" || strings.Contains(name, ".") {
		return "", "", p.fail("malformed section header")
	}
	if _, ok := p.next(" \t"); !ok {
		return "", "", p.fail("malformed section header")
	}
	p.skipSpace()
	if _, ok := p.next(`"`); !ok {
		return "", "", p.fail("malformed section header")
	}
	sub, err := p.quotedSubsection()
	if err != nil {
		return "", "", err
	}
	if _, ok := p.next("]"); !ok {
		return "", "", p.fail("malformed section header")
	}
	return name, sub, nil
}

// quotedSubsection parses a subsection after its opening quote, through the
// closing one.
func (p *configParser) quotedSubsection() (string, error) {
	var b strings.Builder
	for {
		c, ok := p.peek()
		if !ok || c == '\n' {
			return "", p.fail("unterminated subsection")
		}
		p.pos++
		switch c {
		case '"':
			return b.String(), nil
		case '\\':
			e, ok := p.next(`"\`)
			if !ok {
				return "", p.fail("invalid escape in the subsection")
			}
			b.WriteByte(e)
		default:
			b.WriteByte(c)
		}
	}
}

// variable parses a variable from its first letter through its value,
// leaving the newline that ends it.
func (p *configParser) variable() (configEntry, error) {
	start := p.pos
	for p.pos < len(p.data) && isKeyChar(p.data[p.pos]) {
		p.pos++
	}
	e := configEntry{key: strings.ToLower(string(p.data[start:p.pos]))}
	p.skipSpace()
	if p.atLineEnd() {
		p.skipComment()
		return e, nil
	}
	if _, ok := p.next("="); !ok {
		return configEntry{}, p.fail("malformed variable")
	}
	v, err := p.value()
	if err != nil {
		return configEntry{}, err
	}
	e.value, e.hasValue = v, true
	return e, nil
}

// value parses a value after its "=": whitespace outside quotes is dropped
// at both ends and kept inside, a comment runs to the end of the line, and a
// backslash before the newline joins the next line.
func (p *configParser) value() (string, error) {
	var v []byte
	trimTo := -1
	quoted, comment := false, false
	for {
		c, ok := p.peek()
		if !ok || c == '\n' {
			if quoted {
				return "", p.fail("unterminated quote")
			}
			if trimTo >= 0 {
				v = v[:trimTo]
			}
			return string(v), nil
		}
		p.pos++
		switch {
		case comment:
			continue
		case !quoted && isSpace(c):
			if len(v) > 0 {
				if trimTo < 0 {
					trimTo = len(v)
				}
				v = append(v, c)
			}
			continue
		case !quoted && (c == '#' || c == ';'):
			comment = true
			continue
		}
		trimTo = -1
		switch c {
		case '"':
			quoted = !quoted
		case '\\':
			e, ok := p.peek()
			if !ok {
				continue
			}
			p.pos++
			switch e {
			case '\n':
				p.line++
				continue
			case 'n':
				e = '\n'
			case 't':
				e = '\t'
			case 'b':
				e = '\b'
			case '\\', '"':
			default:
				return "", p.fail("invalid escape")
			}
			v = append(v, e)
		default:
			v = append(v, c)
		}
	}
}

func isSpace(c byte) bool { return c == ' ' || c == '\t' }

func isAlpha(c byte) bool { return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' }

func isKeyChar(c byte) bool { return isAlpha(c) || '0' <= c && c <= '9' || c == '-' }
