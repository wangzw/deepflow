package intake

import (
	"encoding/json"
	"fmt"
	"sort"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

const (
	// queryMaxText bounds one text field in one answer. Eight KiB is a few
	// screens of text, so several cut fields still fit in one answer.
	queryMaxText = 8 << 10
	// queryMaxReply bounds the JSON encoding of the answer of every query
	// tool, so that an answer stays well below the output limit of the MCP
	// client. An answer that would be larger is cut and marked truncated.
	queryMaxReply = 32 << 10
	// queryMinCutText is the size below which a text field is left out of an
	// answer whole instead of being cut again.
	queryMinCutText = 1 << 10
)

// queryEncodedLen returns the length of the JSON encoding of v, which is what
// the reply limit counts.
func queryEncodedLen(v any) (int, error) {
	raw, err := json.Marshal(v)
	return len(raw), err
}

// queryTruncated tells that a text field was cut: its size in bytes and the
// offset to continue from.
type queryTruncated struct {
	Field string `json:"field"`
	Size  int    `json:"size"`
	Next  int    `json:"next"`
	// Omitted reports that the value is not in the record at all because the
	// reply limit left no room for it. A text field is read with field and
	// from=next; another value is not readable.
	Omitted bool `json:"omitted,omitempty"`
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

// queryBoundGet cuts out until its encoding fits queryMaxReply: it takes the
// largest value of the record and halves it when it is text of more than
// queryMinCutText bytes, or leaves it out whole otherwise. from and total give,
// for each text field, the offset the record's value starts at and the size of
// the whole value. It fails only for an answer that cannot fit although no
// value is left.
func queryBoundGet(out *queryGetOut, from, total map[string]int) error {
	for {
		size, err := queryEncodedLen(out)
		if err != nil {
			return err
		}
		if size <= queryMaxReply {
			return nil
		}
		names := make([]string, 0, len(out.Record))
		sizes := map[string]int{}
		for k, v := range out.Record {
			n, err := queryEncodedLen(v)
			if err != nil {
				return err
			}
			names = append(names, k)
			sizes[k] = n + len(k)
		}
		if len(names) == 0 {
			return fmt.Errorf("answer has %d bytes without any value, limit %d", size, queryMaxReply)
		}
		sort.Slice(names, func(i, j int) bool {
			if sizes[names[i]] != sizes[names[j]] {
				return sizes[names[i]] > sizes[names[j]]
			}
			return names[i] < names[j]
		})
		name := names[0]
		entry := queryTruncated{Field: name, Size: sizes[name] - len(name)}
		s, isString := out.Record[name].(string)
		if t, isText := total[name]; isText {
			entry.Size, entry.Next = t, from[name]
			if isString && len(s) > queryMinCutText {
				end := queryCutBytes(s, 0, len(s)/2)
				out.Record[name] = s[:end]
				entry.Next = from[name] + end
				out.Truncated = queryUpsertTruncated(out.Truncated, entry)
				continue
			}
		}
		entry.Omitted = true
		delete(out.Record, name)
		out.Truncated = queryUpsertTruncated(out.Truncated, entry)
	}
}

// queryUpsertTruncated replaces the entry of e's field in list, or appends e.
func queryUpsertTruncated(list []queryTruncated, e queryTruncated) []queryTruncated {
	for i := range list {
		if list[i].Field == e.Field {
			list[i] = e
			return list
		}
	}
	return append(list, e)
}
