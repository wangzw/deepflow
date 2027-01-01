package querykinds

import (
	"encoding/base64"
	"errors"
	"fmt"
	"hash/crc32"
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

// rawCursor returns the cursor of text with a correct checksum of body
// appended, as encodeCursor writes it but without escaping.
func rawCursor(body string) string {
	text := fmt.Sprintf("%s|%08x", body, crc32.ChecksumIEEE([]byte(body)))
	return base64.RawURLEncoding.EncodeToString([]byte(text))
}

// TestCursorRoundTrip checks that decoding gives back the key values a cursor
// was encoded with, whatever characters they hold, that the cursor is URL
// safe, and that the empty cursor is the first page.
func TestCursorRoundTrip(t *testing.T) {
	cases := [][]string{
		{"42"},
		{"2027-01-01T05:17:15.123456789Z", "hold", "p|1", "release/1.0:x", "", "a%7Cb", "中文 +"},
		{},
	}
	for _, keys := range cases {
		cursor := encodeCursor("reconcile.period", keys...)
		if strings.ContainsAny(cursor, "+/=|% ") {
			t.Errorf("cursor %q of %q is not URL safe", cursor, keys)
		}
		got, err := decodeCursor("reconcile.period", cursor, len(keys))
		if err != nil || !reflect.DeepEqual(got, keys) {
			t.Errorf("decodeCursor(encodeCursor(%q)) = %q, %v; want the keys back", keys, got, err)
		}
	}
	if got, err := decodeCursor("reconcile.period", "", 5); got != nil || err != nil {
		t.Errorf("decodeCursor of the empty cursor = %q, %v; want nil, nil", got, err)
	}
}

// TestCursorRejected checks that a truncated, altered, malformed or foreign
// cursor, or one with another number of key values, is ErrInvalidFilter.
func TestCursorRejected(t *testing.T) {
	const kind = "reconcile.anomaly"
	valid := encodeCursor(kind, "42")
	rejected := map[string]string{
		"one character short":   valid[:len(valid)-1],
		"four characters short": valid[:len(valid)-4],
		"only the start":        valid[:4],
		"padded":                valid + "=",
		"space":                 " ",
		"one character":         "A",
		"one zero byte":         "AA",
		"padding only":          "====",
		"no checksum":           base64.RawURLEncoding.EncodeToString([]byte(kind + "|42")),
		"wrong checksum":        base64.RawURLEncoding.EncodeToString([]byte(kind + "|42|00000000")),
		"other kind":            encodeCursor("reconcile.period", "42"),
		"other kind, same key":  rawCursor("reconcile.anomalyx|42"),
		"more key values":       encodeCursor(kind, "42", "43"),
		"no key value":          encodeCursor(kind),
		"lowercase escape":      rawCursor(kind + "|4%7c2"),
		"bad escape":            rawCursor(kind + "|4%zz"),
	}
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	for i := range valid {
		for _, c := range []byte{'A', 'B'} {
			if valid[i] != c {
				rejected[fmt.Sprintf("character %d altered to %c", i, c)] = valid[:i] + string(c) + valid[i+1:]
				break
			}
		}
		next := alphabet[(strings.IndexByte(alphabet, valid[i])+1)%len(alphabet)]
		rejected[fmt.Sprintf("character %d altered to %c", i, next)] = valid[:i] + string(next) + valid[i+1:]
	}
	for name, cursor := range rejected {
		got, err := decodeCursor(kind, cursor, 1)
		if !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: decodeCursor(%q) = %q, %v; want ErrInvalidFilter", name, cursor, got, err)
		}
	}
}
