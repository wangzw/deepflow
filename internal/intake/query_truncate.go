package intake

import (
	"fmt"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

const (
	// queryMaxText bounds one text field in one answer. Eight KiB is a few
	// screens of text, so several cut fields still fit in one answer.
	queryMaxText = 8 << 10
	// queryMaxRecord bounds an encoded record after its text fields are cut.
	// A record larger than this holds more than cut text fields can explain,
	// which is the module's fault, and stays well below the output limit of
	// the MCP client.
	queryMaxRecord = 32 << 10
)

// queryTruncated tells that a text field was cut: its size in bytes and the
// offset to continue from.
type queryTruncated struct {
	Field string `json:"field"`
	Size  int    `json:"size"`
	Next  int    `json:"next"`
}

// queryCutBytes returns the end of the longest prefix of s from offset from
// that holds at most max bytes and ends on a UTF-8 boundary.
func queryCutBytes(s string, from, max int) int {
	end := from + max
	if end >= len(s) {
		return len(s)
	}
	for end > from && !utf8.RuneStart(s[end]) {
		end--
	}
	return end
}

// queryTruncateRecord copies r with every string value of a FieldText field
// cut to queryMaxText bytes, and lists the cut fields.
func queryTruncateRecord(d querykind.Descriptor, r querykind.Record) (querykind.Record, []queryTruncated) {
	out := make(querykind.Record, len(r))
	for k, v := range r {
		out[k] = v
	}
	cut := []queryTruncated{}
	for _, f := range d.Fields {
		if f.Type != querykind.FieldText {
			continue
		}
		s, ok := out[f.Name].(string)
		if !ok || len(s) <= queryMaxText {
			continue
		}
		end := queryCutBytes(s, 0, queryMaxText)
		out[f.Name] = s[:end]
		cut = append(cut, queryTruncated{Field: f.Name, Size: len(s), Next: end})
	}
	return out, cut
}

// queryContinueField returns the part of text field name of r that starts at
// byte from, cut to queryMaxText bytes. A from that splits a character or lies
// beyond the value, and a field that is not declared as text, are errors.
func queryContinueField(d querykind.Descriptor, r querykind.Record, name string, from int) (querykind.Record, []queryTruncated, error) {
	isText := false
	for _, f := range d.Fields {
		if f.Name == name && f.Type == querykind.FieldText {
			isText = true
		}
	}
	if !isText {
		return nil, nil, fmt.Errorf("%w: field %q is not a text field of kind %s", ErrInvalidRequest, name, d.Name)
	}
	s, _ := r[name].(string)
	if from < 0 || from > len(s) {
		return nil, nil, fmt.Errorf("%w: from %d is outside the value of %q, which has %d bytes", ErrInvalidRequest, from, name, len(s))
	}
	if from < len(s) && !utf8.RuneStart(s[from]) {
		return nil, nil, fmt.Errorf("%w: from %d is inside a character of %q", ErrInvalidRequest, from, name)
	}
	end := queryCutBytes(s, from, queryMaxText)
	cut := []queryTruncated{}
	if end < len(s) {
		cut = append(cut, queryTruncated{Field: name, Size: len(s), Next: end})
	}
	return querykind.Record{name: s[from:end]}, cut, nil
}
