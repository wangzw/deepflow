//go:build browser

// Package webtest mounts a dashboard view module in a fake page skeleton in a
// real browser, for the browser tests of the views, the skeleton and the
// dashboard's browser properties.
package webtest

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chromedp/cdproto/cdp"
	"github.com/chromedp/cdproto/page"
	"github.com/chromedp/cdproto/runtime"
	"github.com/chromedp/chromedp"
)

const (
	browserEnv      = "DEEPFLOW_BROWSER"
	csp             = "default-src 'self'; frame-ancestors 'none'"
	waitLimit       = 20 * time.Second
	violationHook   = "__webtestViolation"
	violationScript = `document.addEventListener("securitypolicyviolation", (e) => {
  globalThis.` + violationHook + `(e.effectiveDirective + " blocked " + (e.blockedURI || "inline") + " at " + e.sourceFile + ":" + e.lineNumber);
}, true);`
)

// Options says what Open mounts.
type Options struct {
	// View is the view module, a path under web/, for example "views/now.js".
	View string
	// Fixture is the snapshot event the view starts from, a path under
	// testdata/events, for example "snapshot.json".
	Fixture string
	// Lang is "zh" or "en"; empty means "en".
	Lang string
	// AllowViolations keeps console errors, uncaught exceptions and content
	// security policy violations from failing the test.
	AllowViolations bool
}

// Call is one call the view made on ctx: Name is "navigate", "talk",
// "ui.set", "local.set", "api.create", "api.earlier", "api.say" or
// "api.discard", and Args are its arguments as JSON.
type Call struct {
	Name string            `json:"name"`
	Args []json.RawMessage `json:"args"`
}

// Page is a view mounted in the harness in its own browser. Its methods fail
// the test on any error; they are not safe for concurrent use.
type Page struct {
	t   testing.TB
	ctx context.Context

	mu         sync.Mutex
	violations []string
}

type roots struct {
	web, testdata, harness fs.FS
}

func sourceRoots() roots {
	_, file, _, ok := goruntime.Caller(0)
	if !ok {
		panic("webtest: the source directory is unknown")
	}
	dir := filepath.Dir(file)
	return roots{
		web:      os.DirFS(filepath.Join(dir, "..", "web")),
		testdata: os.DirFS(filepath.Join(dir, "..", "testdata")),
		harness:  os.DirFS(filepath.Join(dir, "harness")),
	}
}

// Open serves web/, testdata/ and the harness over httptest with the page's
// content security policy, starts the browser named by DEEPFLOW_BROWSER (or
// found by chromedp's default lookup) with a fresh profile, and mounts
// o.View on o.Fixture. It fails the test when the browser cannot start or the
// view does not mount. At cleanup it fails the test for every console error,
// uncaught exception and content security policy violation of the page unless
// o.AllowViolations, then closes the browser.
func Open(t testing.TB, o Options) *Page {
	t.Helper()
	r := sourceRoots()
	if !fs.ValidPath(o.View) || !strings.HasSuffix(o.View, ".js") || !exists(r.web, o.View) {
		t.Fatalf("webtest: view %q is not a module under web/", o.View)
	}
	return open(t, r, o, "/web/"+o.View)
}

func exists(fsys fs.FS, name string) bool {
	info, err := fs.Stat(fsys, name)
	return err == nil && !info.IsDir()
}

func open(t testing.TB, r roots, o Options, viewPath string) *Page {
	t.Helper()
	if !fs.ValidPath(o.Fixture) || !exists(r.testdata, "events/"+o.Fixture) {
		t.Fatalf("webtest: fixture %q is not a file under testdata/events", o.Fixture)
	}
	lang := o.Lang
	switch lang {
	case "":
		lang = "en"
	case "en", "zh":
	default:
		t.Fatalf("webtest: language %q is neither zh nor en", o.Lang)
	}

	mux := http.NewServeMux()
	mux.Handle("/web/", http.StripPrefix("/web", http.FileServerFS(r.web)))
	mux.Handle("/testdata/", http.StripPrefix("/testdata", http.FileServerFS(r.testdata)))
	mux.Handle("/harness/", http.StripPrefix("/harness", http.FileServerFS(r.harness)))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Security-Policy", csp)
		w.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, req)
	}))
	t.Cleanup(srv.Close)

	opts := browserOptions(t)
	allocCtx, cancelAlloc := chromedp.NewExecAllocator(context.Background(), opts...)
	p := &Page{t: t}
	tabCtx, cancelTab := chromedp.NewContext(allocCtx, chromedp.WithListener(p.listen))
	p.ctx = tabCtx
	t.Cleanup(func() {
		_ = chromedp.Cancel(tabCtx)
		cancelTab()
		cancelAlloc()
	})
	t.Cleanup(func() {
		if o.AllowViolations {
			return
		}
		for _, v := range p.Violations() {
			t.Errorf("webtest: the page reported %s", v)
		}
	})

	if err := chromedp.Do(tabCtx, chromedp.Func(watchViolations)); err != nil {
		t.Fatalf("webtest: starting the browser (set %s to its executable): %v", browserEnv, err)
	}
	q := url.Values{"view": {viewPath}, "fixture": {"/testdata/events/" + o.Fixture}, "lang": {lang}}
	p.do(chromedp.Navigate(srv.URL + "/harness/?" + q.Encode()))
	p.waitMounted(viewPath)
	return p
}

// browserOptions returns the allocator options every browser of the harness
// starts with.
//
// Chrome's own sandbox needs unprivileged user namespaces, which hosts such as
// Ubuntu 24.04 and GitHub's runners restrict; the browser loads only the
// harness's pages.
//
// Chrome puts its process singleton socket in a directory under TMPDIR, and a
// Unix socket path holds about 108 bytes, which a checkout with a deep path
// exceeds. The browser therefore starts in its profile directory with a
// relative TMPDIR, so the socket path stays short and every file of the
// browser stays in the test's own temporary directory.
func browserOptions(t testing.TB) []chromedp.ExecAllocatorOption {
	profile := t.TempDir()
	opts := append(chromedp.DefaultExecAllocatorOptions[:],
		chromedp.UserDataDir(profile),
		chromedp.NoSandbox,
		chromedp.ModifyCmdFunc(func(cmd *exec.Cmd) {
			cmd.Dir = profile
			cmd.Env = append(os.Environ(), "TMPDIR=.")
		}),
	)
	if exe := os.Getenv(browserEnv); exe != "" {
		opts = append(opts, chromedp.ExecPath(exe))
	}
	return opts
}

func watchViolations(ctx context.Context, tg *chromedp.Target) error {
	if _, err := cdp.Call(ctx, tg, runtime.AddBinding, runtime.AddBindingParams{Name: violationHook}); err != nil {
		return err
	}
	_, err := cdp.Call(ctx, tg, page.AddScriptToEvaluateOnNewDocument, page.AddScriptToEvaluateOnNewDocumentParams{Source: violationScript})
	return err
}

// listen runs on the tab's event loop, so every event that arrived before an
// evaluation's answer is recorded when the evaluation returns.
func (p *Page) listen(ev any) {
	var v string
	switch e := ev.(type) {
	case *runtime.EventConsoleAPICalled:
		if e.Type != runtime.ConsoleAPICalledTypeError {
			return
		}
		v = "console error: " + consoleText(e.Args)
	case *runtime.EventExceptionThrown:
		v = "uncaught exception: " + exceptionText(e.ExceptionDetails)
	case *runtime.EventBindingCalled:
		if e.Name != violationHook {
			return
		}
		v = "content security policy violation: " + e.Payload
	default:
		return
	}
	p.mu.Lock()
	p.violations = append(p.violations, v)
	p.mu.Unlock()
}

func remoteText(o *runtime.RemoteObject) string {
	if o.Type == runtime.RemoteObjectTypeString {
		var s string
		if err := json.Unmarshal(o.Value, &s); err == nil {
			return s
		}
	}
	if o.Description != "" {
		return o.Description
	}
	if len(o.Value) > 0 {
		return string(o.Value)
	}
	return string(o.Type)
}

func consoleText(args []*runtime.RemoteObject) string {
	parts := make([]string, 0, len(args))
	for _, a := range args {
		parts = append(parts, remoteText(a))
	}
	return strings.Join(parts, " ")
}

func exceptionText(d *runtime.ExceptionDetails) string {
	if d == nil {
		return "(no details)"
	}
	text := d.Text
	if d.Exception != nil {
		desc, _, _ := strings.Cut(remoteText(d.Exception), "\n")
		text += " " + desc
	}
	return fmt.Sprintf("%s (%s:%d:%d)", text, d.URL, d.LineNumber+1, d.ColumnNumber+1)
}

func (p *Page) do(a chromedp.Action[chromedp.Void]) {
	p.t.Helper()
	ctx, cancel := context.WithTimeout(p.ctx, waitLimit)
	defer cancel()
	if err := chromedp.Do(ctx, a); err != nil {
		p.t.Fatalf("webtest: %v", err)
	}
}

// eval evaluates expr in the page, waits for a promise it returns, and decodes
// the JSON of the result into out.
func (p *Page) eval(expr string, out any) {
	p.t.Helper()
	ctx, cancel := context.WithTimeout(p.ctx, waitLimit)
	defer cancel()
	raw, err := chromedp.Run(ctx, chromedp.Evaluate[[]byte](expr, chromedp.EvalAwaitPromise))
	if err != nil {
		p.t.Fatalf("webtest: evaluating %s: %v", expr, err)
	}
	if out == nil {
		return
	}
	if len(raw) == 0 {
		raw = []byte("null")
	}
	if err := json.Unmarshal(raw, out); err != nil {
		p.t.Fatalf("webtest: decoding the result of %s: %v", expr, err)
	}
}

func jsString(s string) string {
	b, err := json.Marshal(s)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func (p *Page) waitMounted(viewPath string) {
	p.t.Helper()
	deadline := time.Now().Add(waitLimit)
	for {
		var st *struct {
			Ready bool    `json:"ready"`
			Error *string `json:"error"`
		}
		p.eval(`globalThis.__webtest === undefined ? null : {ready: __webtest.ready, error: __webtest.error}`, &st)
		switch {
		case st != nil && st.Error != nil:
			p.t.Fatalf("webtest: mounting %s: %s", viewPath, *st.Error)
		case st != nil && st.Ready:
			return
		case time.Now().After(deadline):
			p.t.Fatalf("webtest: %s did not mount within %v; page reports: %v", viewPath, waitLimit, p.Violations())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Text returns the text content of the first element matching the CSS
// selector; no match fails the test.
func (p *Page) Text(selector string) string {
	p.t.Helper()
	var text *string
	p.eval(fmt.Sprintf(`document.querySelector(%s)?.textContent ?? null`, jsString(selector)), &text)
	if text == nil {
		p.t.Fatalf("webtest: no element matches %q", selector)
	}
	return *text
}

// Count returns the number of elements matching the CSS selector.
func (p *Page) Count(selector string) int {
	p.t.Helper()
	var n int
	p.eval(fmt.Sprintf(`document.querySelectorAll(%s).length`, jsString(selector)), &n)
	return n
}

// Click clicks the first element matching the CSS selector with the mouse,
// after scrolling it into view; no match fails the test.
func (p *Page) Click(selector string) {
	p.t.Helper()
	if p.Count(selector) == 0 {
		p.t.Fatalf("webtest: no element matches %q", selector)
	}
	p.do(chromedp.Click(chromedp.CSS(selector)))
}

// Apply applies the update, message, reply, ping or snapshot event fixture at
// fixture, a path under testdata/events, and rebuilds the panels. A fixture
// the harness refuses, or a panel that fails to build, fails the test.
func (p *Page) Apply(fixture string) {
	p.t.Helper()
	p.eval(fmt.Sprintf(`__webtest.apply(%s)`, jsString("/testdata/events/"+fixture)), nil)
}

// Calls returns the calls the view made on ctx so far, in order.
func (p *Page) Calls() []Call {
	p.t.Helper()
	var calls []Call
	p.eval(`__webtest.calls`, &calls)
	return calls
}

// SetAPI makes every later ctx.api.<op> call resolve to result, which is
// {"ok": true, "status": ..., "body": ...} or {"ok": false, "status": ...,
// "problem": ...}; op is "create", "earlier", "say" or "discard". Until
// then an api call resolves as if no answer came: {"ok": false, "status": 0,
// "problem": null}.
func (p *Page) SetAPI(op string, result json.RawMessage) {
	p.t.Helper()
	if !json.Valid(result) {
		p.t.Fatalf("webtest: the result for %q is not JSON", op)
	}
	p.eval(fmt.Sprintf(`__webtest.setAPI(%s, %s)`, jsString(op), result), nil)
}

// Violations returns the console errors, uncaught exceptions and content
// security policy violations the page reported so far, in order.
func (p *Page) Violations() []string {
	ctx, cancel := context.WithTimeout(p.ctx, waitLimit)
	defer cancel()
	// The page dispatches violation events as tasks; waiting for a later task
	// lets the queued ones fire, and the round trip makes the listener see
	// every event sent before the answer.
	_ = chromedp.Do(ctx, chromedp.Evaluate[chromedp.Void](`new Promise((resolve) => setTimeout(resolve, 0))`, chromedp.EvalAwaitPromise))
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.violations...)
}
