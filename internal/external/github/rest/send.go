package rest

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/wangzw/deepflow/internal/external"
)

// Send makes one write request with method to path below the API base; path
// is as for Get. A non-nil payload is sent JSON-encoded. Send follows no
// redirect. It returns the reply's status whenever a reply came and the body
// of a 2xx reply; a write sent without a definite reply is external.ErrUnknown.
func (c *Client) Send(ctx context.Context, method, path string, payload any) (int, []byte, error) {
	u, err := c.urlFor(path, nil)
	if err != nil {
		return 0, nil, err
	}
	r := request{method: method, url: u, path: path, write: true}
	if payload != nil {
		r.body, err = json.Marshal(payload)
		if err != nil {
			return 0, nil, fmt.Errorf("%w: rest: %s %s: payload: %w", external.ErrInvalid, method, path, err)
		}
	}
	status, _, body, err := c.do(ctx, r)
	if err != nil {
		return status, nil, err
	}
	return status, body, nil
}
