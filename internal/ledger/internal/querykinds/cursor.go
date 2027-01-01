package querykinds

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

const cursorVersion = 1

// cursorBody is the content of a cursor: its version, the kind that issued it
// and the key of the last record of the page.
type cursorBody struct {
	V    int      `json:"v"`
	Kind string   `json:"k"`
	Key  []string `json:"key"`
}

// encodeCursor returns the opaque cursor of a page of kind that ends at key.
func encodeCursor(kind string, key ...string) string {
	payload, err := json.Marshal(cursorBody{V: cursorVersion, Kind: kind, Key: key})
	if err != nil {
		// A struct of an integer and strings always encodes.
		panic(err)
	}
	return base64.RawURLEncoding.EncodeToString(payload)
}

// decodeCursor returns the key of a cursor that encodeCursor made for kind
// with parts key values. The empty cursor means the first page and returns a
// nil key. Any other text that is not such a cursor wraps
// querykind.ErrInvalidFilter.
func decodeCursor(kind, cursor string, parts int) ([]string, error) {
	if cursor == "" {
		return nil, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return nil, invalidCursor()
	}
	var body cursorBody
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil || dec.More() ||
		body.V != cursorVersion || body.Kind != kind || len(body.Key) != parts {
		return nil, invalidCursor()
	}
	return body.Key, nil
}

func invalidCursor() error {
	return fmt.Errorf("%w: cursor", querykind.ErrInvalidFilter)
}
