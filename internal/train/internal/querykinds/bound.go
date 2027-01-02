package querykinds

import (
	"encoding/json"
	"unicode/utf8"
)

const (
	// listBudget bounds the JSON encoding of one list field of a record.
	listBudget = 8 << 10
	// entryTextLimit bounds one string inside an entry of a list field.
	entryTextLimit = 512
)

// boundList returns the longest prefix of list whose JSON encoding takes at
// most budget bytes, and the length of list. The prefix is never nil, so a
// list field encodes as a JSON array. It returns an error when an entry
// cannot be encoded.
func boundList[T any](list []T, budget int) ([]T, int, error) {
	size := len("[]")
	for i, e := range list {
		b, err := json.Marshal(e)
		if err != nil {
			return nil, 0, err
		}
		size += len(b)
		if i > 0 {
			size += len(",")
		}
		if size > budget {
			return list[:i], len(list), nil
		}
	}
	if list == nil {
		return []T{}, 0, nil
	}
	return list, len(list), nil
}

// cutText returns the longest prefix of s that takes at most limit bytes and
// ends on a UTF-8 boundary.
func cutText(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	end := limit
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}
