package rest

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/http/egress"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// APIVersion is the GitHub REST API version every request asks for.
const APIVersion = "2026-03-10"

// DefaultAPIBase is the root of GitHub's REST API.
const DefaultAPIBase = "https://api.github.com"

const (
	requestTimeout = 20 * time.Second
	maxBodyBytes   = 64 << 20
	rateLimitWait  = time.Minute
	userAgent      = "deepflow"
	redirectText   = "redirect not followed: it leads to another origin or past the tenth redirect"
	emptyTokenText = "the token source gave an empty token"
)

// Options configures New.
type Options struct {
	// ForgeURL is the forge the token and the gate state belong to, such as
	// https://github.com.
	ForgeURL string
	// APIBase is the root of the REST API, DefaultAPIBase in production.
	APIBase string
	// Tokens gives the token of every request. A request whose token is empty
	// is not sent and fails with a *external.TokenError of TokenUnobtainable.
	Tokens forge.TokenSource
	// Gate admits every request and learns of every reply.
	Gate forge.Gate
	// Clock bounds requests and dates rate limits.
	Clock clock.Clock
	// AllowLoopback and RootCAs are passed to the egress client; both are
	// zero in production.
	AllowLoopback bool
	RootCAs       *x509.CertPool

	// bodyLimit replaces maxBodyBytes when positive.
	bodyLimit int64
}

// Client sends requests to GitHub's REST API. It is safe for concurrent use.
type Client struct {
	forgeURL string
	base     string
	origin   *url.URL
	tokens   forge.TokenSource
	gate     forge.Gate
	clock    clock.Clock
	reads    *http.Client
	writes   *http.Client
	limit    int64
	cache    *cache
}

// New returns a client for o, or an error wrapping external.ErrInvalid that
// names the field o gets wrong.
func New(o Options) (*Client, error) {
	if !isForgeURL(o.ForgeURL) {
		return nil, invalidOption("ForgeURL is not https://<host>")
	}
	base := strings.TrimRight(o.APIBase, "/")
	origin, err := url.Parse(base)
	if err != nil || origin.Scheme != "https" || origin.Host == "" || origin.User != nil ||
		origin.RawQuery != "" || origin.ForceQuery || origin.Fragment != "" {
		return nil, invalidOption("APIBase is not an https URL without user information, query or fragment")
	}
	switch {
	case o.Tokens == nil:
		return nil, invalidOption("Tokens is nil")
	case o.Gate == nil:
		return nil, invalidOption("Gate is nil")
	case o.Clock == nil:
		return nil, invalidOption("Clock is nil")
	}
	limit := o.bodyLimit
	if limit <= 0 {
		limit = maxBodyBytes
	}
	eo := egress.Options{AllowLoopback: o.AllowLoopback, RootCAs: o.RootCAs, MaxBodyBytes: limit}
	reads, writes := eo, eo
	reads.Redirect = egress.RedirectSameOrigin
	writes.Redirect = egress.RedirectNone
	return &Client{
		forgeURL: o.ForgeURL,
		base:     base,
		origin:   origin,
		tokens:   o.Tokens,
		gate:     o.Gate,
		clock:    o.Clock,
		reads:    egress.New(reads),
		writes:   egress.New(writes),
		limit:    limit,
		cache:    newCache(cacheEntryLimit, cacheTotalLimit),
	}, nil
}

func isForgeURL(s string) bool {
	u, err := url.Parse(s)
	return err == nil && u.Scheme == "https" && u.Host != "" && u.User == nil && u.Path == "" &&
		u.RawQuery == "" && !u.ForceQuery && u.Fragment == ""
}

func invalidOption(text string) error {
	return fmt.Errorf("%w: rest: Options.%s", external.ErrInvalid, text)
}

// urlFor returns the API base followed by path and the encoded query, or an
// error wrapping external.ErrInvalid when the result would leave the API
// base's origin or path is not an escaped path without query.
func (c *Client) urlFor(path string, query url.Values) (string, error) {
	if !strings.HasPrefix(path, "/") || strings.ContainsAny(path, "?#") {
		return "", fmt.Errorf("%w: rest: path %q does not start with / or carries a query", external.ErrInvalid, path)
	}
	raw := c.base + path
	if len(query) > 0 {
		raw += "?" + query.Encode()
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != c.origin.Scheme || u.Host != c.origin.Host {
		return "", fmt.Errorf("%w: rest: path %q leaves the API origin", external.ErrInvalid, path)
	}
	return raw, nil
}

// request is one request as the shared exchange sends it.
type request struct {
	method string
	url    string
	path   string
	// body is the JSON body; nil sends none.
	body  []byte
	write bool
	// etag is sent as If-None-Match when not empty.
	etag string
}

// do admits r at the gate, attaches the token, runs the exchange within
// requestTimeout, reports the reply to the gate and classifies it. It returns
// the reply's status whenever a reply came, and its header and body when the
// error is nil.
func (c *Client) do(ctx context.Context, r request) (int, http.Header, []byte, error) {
	if err := c.gate.Admit(ctx, c.forgeURL); err != nil {
		return 0, nil, nil, err
	}
	token, err := c.tokens.Token(ctx, c.forgeURL)
	if err != nil {
		return 0, nil, nil, err
	}
	if token == "" {
		return 0, nil, nil, &external.TokenError{Failure: external.TokenUnobtainable, Text: emptyTokenText}
	}
	rctx, cancel := clock.WithTimeout(ctx, c.clock, requestTimeout)
	defer cancel()
	var written atomic.Bool
	rctx = httptrace.WithClientTrace(rctx, &httptrace.ClientTrace{
		WroteRequest: func(httptrace.WroteRequestInfo) { written.Store(true) },
	})
	var body io.Reader
	if r.body != nil {
		body = bytes.NewReader(r.body)
	}
	req, err := http.NewRequestWithContext(rctx, r.method, r.url, body)
	if err != nil {
		return 0, nil, nil, fmt.Errorf("%w: rest: %s %s: %w", external.ErrInvalid, r.method, r.path, err)
	}
	c.setHeaders(req.Header, token, r)
	client := c.reads
	if r.write {
		client = c.writes
	}
	resp, err := client.Do(req)
	if resp != nil {
		defer func() { _ = resp.Body.Close() }()
	}
	// net/http hands back a reply that races the end of rctx; it counts as none.
	if err == nil && rctx.Err() != nil {
		err = fmt.Errorf("rest: %s %s: %w", r.method, r.path, context.Cause(rctx))
	}
	if err != nil {
		if resp != nil && errors.Is(err, egress.ErrRedirectRefused) {
			c.gate.Report(c.forgeURL, replyOf(c.clock, resp.StatusCode, resp.Header, ""))
			return resp.StatusCode, nil, nil, &external.RejectedError{Text: redirectText}
		}
		return 0, nil, nil, classifyFailure(ctx, err, r.write, written.Load(), token)
	}
	status := resp.StatusCode
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		c.gate.Report(c.forgeURL, replyOf(c.clock, status, resp.Header, ""))
		return status, nil, nil, c.bodyFailure(ctx, err, r, token)
	}
	var docs string
	if !succeeded(status) {
		docs = parseError(data).DocumentationURL
	}
	reply := replyOf(c.clock, status, resp.Header, docs)
	c.gate.Report(c.forgeURL, reply)
	x := exchange{Write: r.write, Token: token, Status: status, Header: resp.Header, Body: data, Now: c.clock.Now()}
	if reply.Limited {
		x.Fallback = c.resumeFallback(x.Now)
	}
	if rerr := classifyReply(x); rerr != nil {
		return status, nil, nil, rerr
	}
	return status, resp.Header, data, nil
}

func (c *Client) setHeaders(h http.Header, token string, r request) {
	h.Set("Accept", "application/vnd.github+json")
	h.Set("X-GitHub-Api-Version", APIVersion)
	h.Set("Authorization", "Bearer "+token)
	h.Set("User-Agent", userAgent)
	if r.body != nil {
		h.Set("Content-Type", "application/json")
	}
	if r.etag != "" {
		h.Set("If-None-Match", r.etag)
	}
}

// bodyFailure is the error of a reply whose body could not be read whole. A
// body over the limit is a plain error for a read and unknown for a write;
// any other failure is a written request without a complete reply.
func (c *Client) bodyFailure(ctx context.Context, err error, r request, token string) error {
	if !errors.Is(err, egress.ErrBodyTooLarge) {
		return classifyFailure(ctx, err, r.write, true, token)
	}
	if r.write {
		return fmt.Errorf("%w: rest: %s %s: reply body over %d bytes", external.ErrUnknown, r.method, r.path, c.limit)
	}
	return fmt.Errorf("rest: %s %s: reply body over %d bytes", r.method, r.path, c.limit)
}

// resumeFallback is the resume time of a rate limit whose reply states none:
// the gate's resume time when it is after now, else now plus rateLimitWait.
func (c *Client) resumeFallback(now time.Time) time.Time {
	if at := c.gate.State(c.forgeURL).ResumeAt; at.After(now) {
		return at
	}
	return now.Add(rateLimitWait)
}

func succeeded(status int) bool {
	return status >= 200 && status < 300 || status == http.StatusNotModified
}
