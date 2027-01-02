//go:build browser

package webtest

import (
	"bytes"
	"fmt"
	"io/fs"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/chromedp/chromedp"
)

// fixturePageVersion is the page version of the event fixtures' snapshots,
// which the page OpenSkeleton serves from the source directory carries.
const fixturePageVersion = "2027.1"

// pageVersionPlaceholder is what the page's assets replace in index.html
// with the page version.
const pageVersionPlaceholder = "{{page-version}}"

// booted is true once the page has rendered its header.
const booted = `document.getElementById("header")?.childElementCount > 0`

// SkeletonOptions says what OpenSkeleton serves and installs.
type SkeletonOptions struct {
	// Assets is the page's files as dashboard.Assets gives them; nil serves
	// web/ from the source directory with the page version of the event
	// fixtures' snapshots, "2027.1", in index.html.
	Assets fs.FS
	// Policy is the content security policy of every answer; empty means
	// the page's.
	Policy string
	// Views serves files of the harness directory in place of view modules:
	// a path under web/, such as "views/now.js", maps to a file name, such
	// as "sample-view.js".
	Views map[string]string
	// API, when set, answers every request under /api/v1/ but the stream.
	API http.Handler
	// Stream, when set, serves the event stream in place of the scripted
	// one, and Skeleton.Stream is nil: a test that sets it must not call the
	// scripted stream's methods. Its requests are in Requests. The handler
	// must return once the request's context is done; cleanup waits for it.
	Stream http.Handler
	// Clock installs the fake clock before any script of the page.
	Clock bool
	// Query is the query of the page's address, such as "view=work".
	Query string
	// Lang, "zh" or "en", is stored as the user's language before the page
	// first loads; empty leaves the choice to the browser.
	Lang string
	// AllowViolations keeps console errors, uncaught exceptions and content
	// security policy violations from failing the test.
	AllowViolations bool
}

// Skeleton is the real page in its own browser, served with a scripted event
// stream or the handler of SkeletonOptions.Stream. Its methods fail the test
// on any error; they are not safe for concurrent use.
type Skeleton struct {
	// Clock is the page's fake clock; nil unless SkeletonOptions.Clock.
	Clock *Clock
	// Stream is the page's scripted event stream; nil when
	// SkeletonOptions.Stream serves the stream.
	Stream *Stream

	page     *Page
	mu       sync.Mutex
	requests []string
}

// OpenSkeleton serves the page over httptest as o says, starts the browser
// as Open does, loads the page and waits until it has rendered its header.
// Harness files that replace views import web/ modules through /web/, which
// serves the same files. At cleanup it fails the test for every console
// error, uncaught exception and content security policy violation of the
// page unless o.AllowViolations, then closes the browser.
func OpenSkeleton(t testing.TB, o SkeletonOptions) *Skeleton {
	t.Helper()
	r := sourceRoots()
	assets := o.Assets
	if assets == nil {
		assets = fixtureAssets(t, r.web)
	}
	s := &Skeleton{}
	mux := http.NewServeMux()
	mux.Handle("/", http.FileServerFS(assets))
	mux.Handle("/web/", http.StripPrefix("/web", http.FileServerFS(assets)))
	if o.Stream != nil {
		mux.Handle(streamPath, o.Stream)
	} else {
		s.Stream = newStream(t, r.testdata)
		mux.HandleFunc(streamPath, s.Stream.serve)
	}
	for path, file := range o.Views {
		if !fs.ValidPath(path) || !exists(r.harness, file) {
			t.Fatalf("webtest: view replacement %q -> %q is not a path and a harness file", path, file)
		}
		mux.HandleFunc("/"+path, func(w http.ResponseWriter, req *http.Request) {
			http.ServeFileFS(w, req, r.harness, file)
		})
	}
	if o.API != nil {
		mux.Handle("/api/v1/", o.API)
	}
	policy := o.Policy
	if policy == "" {
		policy = csp
	}
	srv := serveWithPolicy(t, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		s.mu.Lock()
		s.requests = append(s.requests, req.URL.RequestURI())
		s.mu.Unlock()
		mux.ServeHTTP(w, req)
	}), policy)
	if s.Stream != nil {
		t.Cleanup(s.Stream.close)
	}

	var scripts []string
	if o.Clock {
		scripts = append(scripts, clockSource())
	}
	switch o.Lang {
	case "":
	case "zh", "en":
		scripts = append(scripts, fmt.Sprintf(`try {
  if (localStorage.getItem("deepflow.lang") === null) localStorage.setItem("deepflow.lang", %s);
} catch {}`, jsString(jsString(o.Lang))))
	default:
		t.Fatalf("webtest: language %q is neither zh nor en", o.Lang)
	}
	s.page = startBrowser(t, o.AllowViolations, scripts...)
	if o.Clock {
		s.Clock = &Clock{p: s.page}
	}
	s.page.do(chromedp.Navigate(srv.URL + "/?" + o.Query))
	s.page.wait(booted)
	return s
}

// fixtureAssets is web/ with fixturePageVersion in index.html.
func fixtureAssets(t testing.TB, web fs.FS) fs.FS {
	t.Helper()
	files := fstest.MapFS{}
	err := fs.WalkDir(web, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := fs.ReadFile(web, path)
		if path == "index.html" {
			data = bytes.Replace(data, []byte(pageVersionPlaceholder), []byte(fixturePageVersion), 1)
		}
		files[path] = &fstest.MapFile{Data: data}
		return err
	})
	if err != nil {
		t.Fatalf("webtest: reading web/: %v", err)
	}
	return files
}

// Eval evaluates expr in the page, waits for a promise it returns, and
// decodes the JSON of the result into out; a nil out discards it.
func (s *Skeleton) Eval(expr string, out any) {
	s.page.t.Helper()
	s.page.eval(expr, out)
}

// Wait evaluates cond in the page until it is true and fails the test when it
// is not true within 20 seconds of real time.
func (s *Skeleton) Wait(cond string) {
	s.page.t.Helper()
	s.page.wait(cond)
}

// Text returns the text content of the first element matching the CSS
// selector; no match fails the test.
func (s *Skeleton) Text(selector string) string {
	s.page.t.Helper()
	return s.page.Text(selector)
}

// Count returns the number of elements matching the CSS selector.
func (s *Skeleton) Count(selector string) int {
	s.page.t.Helper()
	return s.page.Count(selector)
}

// Click clicks the first element matching the CSS selector with the mouse;
// no match fails the test.
func (s *Skeleton) Click(selector string) {
	s.page.t.Helper()
	s.page.Click(selector)
}

// Attr returns the attribute name of the first element matching the CSS
// selector, "" when it has none; no match fails the test.
func (s *Skeleton) Attr(selector, name string) string {
	s.page.t.Helper()
	var value *string
	s.page.eval(fmt.Sprintf(`(() => { const e = document.querySelector(%s); return e === null ? null : e.getAttribute(%s) ?? ""; })()`,
		jsString(selector), jsString(name)), &value)
	if value == nil {
		s.page.t.Fatalf("webtest: no element matches %q", selector)
	}
	return *value
}

// Type focuses the first element matching the CSS selector and types text
// into it.
func (s *Skeleton) Type(selector, text string) {
	s.page.t.Helper()
	s.page.do(chromedp.SendKeys(chromedp.CSS(selector), text))
}

// Location returns the page's address.
func (s *Skeleton) Location() *url.URL {
	s.page.t.Helper()
	var href string
	s.page.eval(`location.href`, &href)
	u, err := url.Parse(href)
	if err != nil {
		s.page.t.Fatalf("webtest: the page's address %q: %v", href, err)
	}
	return u
}

// Title returns the document's title.
func (s *Skeleton) Title() string {
	s.page.t.Helper()
	var title string
	s.page.eval(`document.title`, &title)
	return title
}

// Reload reloads the page and waits until it has rendered its header again.
func (s *Skeleton) Reload() {
	s.page.t.Helper()
	s.page.do(chromedp.Reload())
	s.page.wait(booted)
}

// Resize sets the size of the page's window in CSS pixels.
func (s *Skeleton) Resize(width, height int64) {
	s.page.t.Helper()
	s.page.do(chromedp.EmulateViewport(width, height))
}

// Requests returns the path and query of every request the server saw, in
// order.
func (s *Skeleton) Requests() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.requests...)
}

// Violations returns the console errors, uncaught exceptions and content
// security policy violations the page reported so far, in order.
func (s *Skeleton) Violations() []string {
	return s.page.taskViolations()
}
