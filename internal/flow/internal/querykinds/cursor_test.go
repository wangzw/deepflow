package querykinds

import (
	"encoding/base64"
	"errors"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

// TestListCursor checks that a cursor gives back the key its kind wrote, that
// the empty cursor is the first page, that an altered cursor, another kind's
// or one of another key shape is an invalid filter, and which texts read back
// as the value of an integer key column.
func TestListCursor(t *testing.T) {
	t.Run("round trip", func(t *testing.T) {
		for _, key := range [][]string{{"a"}, {"p1", "10"}, {"", "x:y/z", "é\x00"}} {
			cursor := encodeCursor("flow.pause", key...)
			if cursor == "" {
				t.Fatalf("empty cursor for %q", key)
			}
			got, err := decodeCursor("flow.pause", cursor, len(key))
			if err != nil || !slices.Equal(got, key) {
				t.Errorf("key %q: got %q, %v", key, got, err)
			}
		}
	})

	t.Run("first page", func(t *testing.T) {
		if key, err := decodeCursor("flow.pause", "", 2); key != nil || err != nil {
			t.Errorf("got %q, %v; want no position and no error", key, err)
		}
	})

	t.Run("refused", func(t *testing.T) {
		good := encodeCursor("flow.pause", "p1", "10")
		if len(good) < 8 {
			t.Fatalf("cursor %q is too short to alter", good)
		}
		altered := []byte(good)
		altered[len(altered)-2] ^= 1
		for name, c := range map[string]struct {
			cursor, kind string
			parts        int
		}{
			"not base64":  {"!!not base64!!", "flow.pause", 2},
			"short":       {base64.RawURLEncoding.EncodeToString([]byte("short")), "flow.pause", 2},
			"truncated":   {good[:len(good)-4], "flow.pause", 2},
			"altered":     {string(altered), "flow.pause", 2},
			"no checksum": {base64.RawURLEncoding.EncodeToString([]byte(`["flow.pause","p1","10"]`)), "flow.pause", 2},
			"other kind":  {good, "flow.policy", 2},
			"wrong parts": {good, "flow.pause", 1},
			"no key":      {encodeCursor("flow.pause"), "flow.pause", 1},
		} {
			if _, err := decodeCursor(c.kind, c.cursor, c.parts); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("%s: got %v, want ErrInvalidFilter", name, err)
			}
		}
	})

	t.Run("integer key", func(t *testing.T) {
		for text, want := range map[string]any{
			"0": int64(0), "10": int64(10), "-3": int64(-3),
			"010": nil, "+1": nil, "1.0": nil, "": nil, "x": nil, "9223372036854775808": nil,
		} {
			got, ok := intKey("no").value(text)
			if got != want || ok != (want != nil) {
				t.Errorf("%q: got %v, %v; want %v", text, got, ok, want)
			}
		}
		if got, ok := textKey("project_id").value("a:b"); got != "a:b" || !ok {
			t.Errorf("text column: got %v, %v", got, ok)
		}
	})
}
