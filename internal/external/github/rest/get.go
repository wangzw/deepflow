package rest

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
)

// Get reads the resource at path below the API base, with query appended.
// path starts with /, has its segments escaped and carries no query. Get
// follows same-origin redirects only. It returns the reply's status whenever
// a reply came and the body of a 2xx reply.
//
// With conditional, Get sends the ETag cached for the full URL and returns a
// not-modified reply as status 304 with the cached body; a 200 reply replaces
// the cached ETag and body. Without it, Get neither reads nor updates the
// cache.
func (c *Client) Get(ctx context.Context, path string, query url.Values, conditional bool) (int, []byte, error) {
	u, err := c.urlFor(path, query)
	if err != nil {
		return 0, nil, err
	}
	r := request{method: http.MethodGet, url: u, path: path}
	var cached []byte
	if conditional {
		r.etag, cached, _ = c.cache.lookup(u)
	}
	status, header, body, err := c.do(ctx, r)
	if err != nil {
		return status, nil, err
	}
	if status == http.StatusNotModified {
		if r.etag == "" {
			return status, nil, fmt.Errorf("rest: GET %s: not modified without a cached reply", path)
		}
		return status, cached, nil
	}
	if conditional {
		if etag := header.Get("ETag"); status == http.StatusOK && etag != "" {
			c.cache.store(u, etag, body)
		} else {
			c.cache.remove(u)
		}
	}
	return status, body, nil
}
