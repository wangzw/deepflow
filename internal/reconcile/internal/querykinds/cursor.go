package querykinds

import (
	"encoding/base64"
	"fmt"
	"hash/crc32"
	"net/url"
	"strings"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

// cursorSep separates the parts of a cursor's text; url.QueryEscape escapes
// it inside every part.
const cursorSep = "|"

// encodeCursor returns the cursor that continues the list of the kind named
// kind after the row whose key values are keys. Its text is the kind's name,
// the key values and a checksum of both.
func encodeCursor(kind string, keys ...string) string {
	parts := make([]string, 0, len(keys)+1)
	parts = append(parts, url.QueryEscape(kind))
	for _, k := range keys {
		parts = append(parts, url.QueryEscape(k))
	}
	body := strings.Join(parts, cursorSep)
	text := fmt.Sprintf("%s%s%08x", body, cursorSep, crc32.ChecksumIEEE([]byte(body)))
	return base64.RawURLEncoding.EncodeToString([]byte(text))
}

// decodeCursor returns the n key values that encodeCursor put into cursor for
// the kind named kind, and nil for the empty cursor, which asks for the first
// page. A cursor that is malformed, altered, truncated or given for another
// kind is an error wrapping querykind.ErrInvalidFilter.
func decodeCursor(kind, cursor string, n int) ([]string, error) {
	if cursor == "" {
		return nil, nil
	}
	invalid := fmt.Errorf("%w: the cursor was not given by %s", querykind.ErrInvalidFilter, kind)
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return nil, invalid
	}
	parts := strings.Split(string(raw), cursorSep)
	if len(parts) != n+2 {
		return nil, invalid
	}
	keys := make([]string, n)
	for i, p := range parts[1 : n+1] {
		if keys[i], err = url.QueryUnescape(p); err != nil {
			return nil, invalid
		}
	}
	// Encoding again checks the tag, the checksum and that every part is in
	// the one form encodeCursor writes.
	if encodeCursor(kind, keys...) != cursor {
		return nil, invalid
	}
	return keys, nil
}
