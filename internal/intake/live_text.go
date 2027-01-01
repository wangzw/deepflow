package intake

import (
	"bytes"
	"encoding/json"
	"strings"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

// maxLiveValueRunes is the longest tool name or argument value a tool line
// shows before it is cut.
const maxLiveValueRunes = 80

// liveText is the reply text of one run, built from its live items. Text only
// grows, and positions count UTF-16 code units. It is not safe for concurrent
// use and must not be copied after the first add.
type liveText struct {
	text  strings.Builder
	units int
}

// add appends item and reports whether the text grew. A text item adds its
// fragment with invalid UTF-8 replaced by U+FFFD; a tool call adds its line;
// an item of another kind adds nothing.
func (t *liveText) add(item LiveItem) bool {
	switch item.Kind {
	case LiveItemText:
		return t.write(item.Text)
	case LiveItemToolCall:
		line := toolLine(item) + "\n"
		if s := t.text.String(); s != "" && !strings.HasSuffix(s, "\n") {
			line = "\n" + line
		}
		return t.write(line)
	}
	return false
}

func (t *liveText) write(s string) bool {
	s = strings.ToValidUTF8(s, "\uFFFD")
	for _, r := range s {
		t.units += utf16.RuneLen(r)
	}
	t.text.WriteString(s)
	return s != ""
}

// length returns the length of the text in UTF-16 code units.
func (t *liveText) length() int {
	return t.units
}

// rest returns the text after UTF-16 position pos. It reports false when pos
// is negative, beyond the text or inside a surrogate pair.
func (t *liveText) rest(pos int) (string, bool) {
	if pos < 0 || pos > t.units {
		return "", false
	}
	// Walking back from the end costs only the part returned.
	s := t.text.String()
	i, u := len(s), t.units
	for u > pos {
		r, w := utf8.DecodeLastRuneInString(s[:i])
		i -= w
		u -= utf16.RuneLen(r)
	}
	if u != pos {
		return "", false
	}
	return s[i:], true
}

// toolLine returns the line, without newlines, that stands for a tool call in
// the text. Only intake's own tools show arguments.
func toolLine(item LiveItem) string {
	parts := []string{"→", liveValue(item.Tool)}
	if item.Server == mcpServer {
		parts = append(parts, toolArgs(item.Tool, item.Input)...)
	}
	return strings.Join(parts, " ")
}

func toolArgs(tool string, input json.RawMessage) []string {
	switch tool {
	case "query_get":
		return inputValues(input, "kind", "id")
	case "query_list":
		return inputValues(input, "kind")
	case "query_overview":
		return inputValues(input, "project")
	case "session_tell":
		return inputValues(input, "session")
	case "query_output":
		fields := inputFields(input)
		for _, name := range []string{"run", "command"} {
			if v, ok := scalarValue(fields[name]); ok {
				return []string{name, v}
			}
		}
		if fields["log"] == true {
			return []string{"log"}
		}
	}
	return nil
}

func inputValues(input json.RawMessage, names ...string) []string {
	fields := inputFields(input)
	var values []string
	for _, name := range names {
		if v, ok := scalarValue(fields[name]); ok {
			values = append(values, v)
		}
	}
	return values
}

// inputFields returns the input as a JSON object with numbers kept as
// written, or nil when the input is not one.
func inputFields(input json.RawMessage) map[string]any {
	if !json.Valid(input) {
		return nil
	}
	var fields map[string]any
	d := json.NewDecoder(bytes.NewReader(input))
	d.UseNumber()
	if d.Decode(&fields) != nil {
		return nil
	}
	return fields
}

// scalarValue returns a string or number field for display; it reports false
// for other types, an absent field and a value that is empty.
func scalarValue(field any) (string, bool) {
	var s string
	switch f := field.(type) {
	case string:
		s = f
	case json.Number:
		s = f.String()
	default:
		return "", false
	}
	s = liveValue(s)
	return s, s != ""
}

// liveValue returns s with control characters as spaces, cut after
// maxLiveValueRunes characters with "…".
func liveValue(s string) string {
	var b strings.Builder
	n := 0
	for _, r := range s {
		if n == maxLiveValueRunes {
			b.WriteString("…")
			break
		}
		if unicode.IsControl(r) {
			r = ' '
		}
		b.WriteRune(r)
		n++
	}
	return b.String()
}
