package querykinds

import (
	"encoding/base64"
	"fmt"
	"hash/crc32"
	"net/url"
	"strconv"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// cursorSep separates the parts of a cursor's text; url.QueryEscape escapes
// it inside every part.
const cursorSep = "|"

// cursorParts is the number of parts of a cursor's text: the kind's name,
// the four fields of a store.Position and the checksum.
const cursorParts = 6

// encodeCursor returns the cursor that continues the list of the kind named
// kind after the record at p. Its text holds the kind's name, p and a
// checksum of both.
func encodeCursor(kind string, p store.Position) string {
	parts := []string{kind, string(p.Project), strconv.FormatInt(p.Number, 10), string(p.Base), p.Digest}
	for i, part := range parts {
		parts[i] = url.QueryEscape(part)
	}
	body := strings.Join(parts, cursorSep)
	text := fmt.Sprintf("%s%s%08x", body, cursorSep, crc32.ChecksumIEEE([]byte(body)))
	return base64.RawURLEncoding.EncodeToString([]byte(text))
}

// decodeCursor returns the position encodeCursor put into cursor for the
// kind named kind, and nil for the empty cursor, which asks for the first
// page. A cursor that is malformed, altered, truncated or given for another
// kind is an error wrapping querykind.ErrInvalidFilter.
func decodeCursor(kind, cursor string) (*store.Position, error) {
	if cursor == "" {
		return nil, nil
	}
	invalid := fmt.Errorf("%w: the cursor was not given by %s", querykind.ErrInvalidFilter, kind)
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return nil, invalid
	}
	parts := strings.Split(string(raw), cursorSep)
	if len(parts) != cursorParts {
		return nil, invalid
	}
	fields := parts[1:5]
	for i, part := range fields {
		if fields[i], err = url.QueryUnescape(part); err != nil {
			return nil, invalid
		}
	}
	number, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		return nil, invalid
	}
	p := store.Position{Project: ids.ProjectID(fields[0]), Number: number, Base: train.Commit(fields[2]), Digest: fields[3]}
	// Encoding again checks the kind, the checksum and that every part is in
	// the one form encodeCursor writes.
	if encodeCursor(kind, p) != cursor {
		return nil, invalid
	}
	return &p, nil
}
