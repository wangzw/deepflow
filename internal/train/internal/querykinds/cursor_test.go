package querykinds

import (
	"encoding/base64"
	"errors"
	"fmt"
	"hash/crc32"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// rawCursor returns the cursor of body with a correct checksum appended, as
// encodeCursor writes it but without escaping.
func rawCursor(body string) string {
	text := fmt.Sprintf("%s|%08x", body, crc32.ChecksumIEEE([]byte(body)))
	return base64.RawURLEncoding.EncodeToString([]byte(text))
}

// TestCursorRoundTripAndRejects checks that a cursor gives back the position
// it was made from, whatever its texts hold, that it is URL safe, that the
// empty cursor is the first page, and that a cursor of another kind, an
// altered, truncated or malformed one is ErrInvalidFilter.
func TestCursorRoundTripAndRejects(t *testing.T) {
	const kind = "train.entry"
	project := "00000000-0000-4000-8000-000000000001"
	positions := []store.Position{
		{Project: "00000000-0000-4000-8000-000000000001", Number: 7},
		{Project: "00000000-0000-4000-8000-000000000002", Number: 9223372036854775807},
		{Project: "00000000-0000-4000-8000-000000000003", Base: "p|1/x", Digest: "a%7Cb 中文 +"},
		{},
	}
	for _, p := range positions {
		cursor := encodeCursor(kind, p)
		if cursor == "" || strings.ContainsAny(cursor, "+/=|% ") {
			t.Errorf("cursor %q of %+v is empty or not URL safe", cursor, p)
		}
		got, err := decodeCursor(kind, cursor)
		if err != nil || got == nil || *got != p {
			t.Errorf("decodeCursor(encodeCursor(%+v)) = %+v, %v; want the position back", p, got, err)
		}
	}
	if got, err := decodeCursor(kind, ""); got != nil || err != nil {
		t.Errorf("decodeCursor of the empty cursor = %+v, %v; want nil, nil", got, err)
	}

	valid := encodeCursor(kind, store.Position{Project: "00000000-0000-4000-8000-000000000001", Number: 42})
	if len(valid) < 8 {
		t.Fatalf("encodeCursor gave %q, too short to alter", valid)
	}
	rejected := map[string]string{
		"other kind":            encodeCursor("train.segment", store.Position{Project: "00000000-0000-4000-8000-000000000001", Number: 42}),
		"other kind, same body": rawCursor("train.entryx|" + project + "|42||"),
		"one character short":   valid[:len(valid)-1],
		"four characters short": valid[:len(valid)-4],
		"only the start":        valid[:4],
		"padded":                valid + "=",
		"space":                 " ",
		"one character":         "A",
		"no checksum":           base64.RawURLEncoding.EncodeToString([]byte(kind + "|" + project + "|42||")),
		"wrong checksum":        base64.RawURLEncoding.EncodeToString([]byte(kind + "|" + project + "|42|||00000000")),
		"part missing":          rawCursor(kind + "|" + project + "|42|"),
		"part added":            rawCursor(kind + "|" + project + "|42|||"),
		"number not a number":   rawCursor(kind + "|" + project + "|x||"),
		"number with a sign":    rawCursor(kind + "|" + project + "|+42||"),
		"number with a zero":    rawCursor(kind + "|" + project + "|042||"),
		"number empty":          rawCursor(kind + "|" + project + "|||"),
		"lowercase escape":      rawCursor(kind + "|" + project + "|42|a%7cb|"),
		"bad escape":            rawCursor(kind + "|" + project + "|42|a%zz|"),
	}
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	for i := range valid {
		next := alphabet[(strings.IndexByte(alphabet, valid[i])+1)%len(alphabet)]
		rejected[fmt.Sprintf("character %d altered to %c", i, next)] = valid[:i] + string(next) + valid[i+1:]
	}
	for name, cursor := range rejected {
		got, err := decodeCursor(kind, cursor)
		if !errors.Is(err, querykind.ErrInvalidFilter) || got != nil {
			t.Errorf("%s: decodeCursor(%q) = %+v, %v; want nil and ErrInvalidFilter", name, cursor, got, err)
		}
	}
}
