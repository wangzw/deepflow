package querykinds

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

const cursorSumLen = 8

// encodeCursor returns the opaque cursor of a page of kind that ends at key.
// The cursor carries a checksum so that an altered one is refused.
func encodeCursor(kind string, key ...string) string {
	payload, err := json.Marshal(append([]string{kind}, key...))
	if err != nil {
		// A slice of strings always encodes.
		panic(err)
	}
	sum := sha256.Sum256(payload)
	return base64.RawURLEncoding.EncodeToString(append(sum[:cursorSumLen:cursorSumLen], payload...))
}

// decodeCursor returns the key of a cursor that encodeCursor made for kind
// with parts key values. The empty cursor means no position, the first
// page, and returns a nil key. Any other text wraps querykind.ErrInvalidFilter.
func decodeCursor(kind, cursor string, parts int) ([]string, error) {
	if cursor == "" {
		return nil, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil || len(raw) <= cursorSumLen {
		return nil, invalidCursor()
	}
	sum, payload := raw[:cursorSumLen], raw[cursorSumLen:]
	want := sha256.Sum256(payload)
	if !slices.Equal(sum, want[:cursorSumLen]) {
		return nil, invalidCursor()
	}
	var fields []string
	if err := json.Unmarshal(payload, &fields); err != nil || len(fields) != parts+1 || fields[0] != kind {
		return nil, invalidCursor()
	}
	return fields[1:], nil
}

func invalidCursor() error {
	return fmt.Errorf("%w: cursor", querykind.ErrInvalidFilter)
}
