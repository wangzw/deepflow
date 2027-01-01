//go:build browser

package webtest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/chromedp/cdproto/cdp"
	"github.com/chromedp/cdproto/page"
	"github.com/chromedp/chromedp"
)

// nextTask resolves in a later task of the page without using its timers,
// which may be the fake clock's.
const nextTask = `new Promise((resolve) => {
  const channel = new MessageChannel();
  channel.port1.onmessage = () => resolve();
  channel.port2.postMessage(null);
})`

// ProbeOptions says what OpenProbe installs besides the probe page.
type ProbeOptions struct {
	// Clock installs the fake clock before any script of the page.
	Clock bool
	// Stream serves a scripted event stream where the page opens it.
	Stream bool
	// API, when set, serves every other request under /api/v1/.
	API http.Handler
	// AllowViolations keeps console errors, uncaught exceptions and content
	// security policy violations from failing the test.
	AllowViolations bool
}

// Probe is the probe page in its own browser: a page that loads no skeleton
// code, in which a test imports the modules it checks with
// __probe.load("<path under web/>") and keeps what it builds on __probe.
// Its methods fail the test on any error; they are not safe for concurrent
// use.
type Probe struct {
	// Clock is the page's fake clock; nil unless ProbeOptions.Clock.
	Clock *Clock
	// Stream is the scripted event stream; nil unless ProbeOptions.Stream.
	Stream *Stream

	page *Page
}

// OpenProbe serves web/, testdata/ and the harness over httptest with the
// page's content security policy, starts the browser as Open does, installs
// what o asks for and loads the probe page. At cleanup it fails the test for
// every console error, uncaught exception and content security policy
// violation of the page unless o.AllowViolations, then closes the browser.
func OpenProbe(t testing.TB, o ProbeOptions) *Probe {
	t.Helper()
	r := sourceRoots()
	p := &Probe{}
	mux := http.NewServeMux()
	mux.Handle("/web/", http.StripPrefix("/web", http.FileServerFS(r.web)))
	mux.Handle("/testdata/", http.StripPrefix("/testdata", http.FileServerFS(r.testdata)))
	mux.Handle("/harness/", http.StripPrefix("/harness", http.FileServerFS(r.harness)))
	if o.Stream {
		p.Stream = newStream(t, r.testdata)
		mux.HandleFunc(streamPath, p.Stream.serve)
	}
	if o.API != nil {
		mux.Handle("/api/v1/", o.API)
	}
	srv := serveWithPolicy(t, mux, csp)
	if p.Stream != nil {
		t.Cleanup(p.Stream.close)
	}
	var scripts []string
	if o.Clock {
		scripts = append(scripts, clockSource())
	}
	p.page = startBrowser(t, o.AllowViolations, scripts...)
	if o.Clock {
		p.Clock = &Clock{p: p.page}
	}
	p.page.do(chromedp.Navigate(srv.URL + "/harness/probe.html"))
	p.Wait("globalThis.__probe?.ready === true")
	return p
}

// serveWithPolicy serves h over httptest with the content security policy
// and no caching, and closes the server at cleanup.
func serveWithPolicy(t testing.TB, h http.Handler, policy string) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Security-Policy", policy)
		w.Header().Set("Cache-Control", "no-store")
		h.ServeHTTP(w, req)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// startBrowser starts the browser as Open does, with the violation hook and
// scripts to run before any script of each new document. At cleanup it fails
// the test for every violation the page reported unless allow, then closes
// the browser.
func startBrowser(t testing.TB, allow bool, scripts ...string) *Page {
	t.Helper()
	// NoSandbox for the same reason as in open.
	opts := append(chromedp.DefaultExecAllocatorOptions[:],
		chromedp.UserDataDir(t.TempDir()),
		chromedp.NoSandbox,
	)
	if exe := os.Getenv(browserEnv); exe != "" {
		opts = append(opts, chromedp.ExecPath(exe))
	}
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
		if allow {
			return
		}
		for _, v := range p.taskViolations() {
			t.Errorf("webtest: the page reported %s", v)
		}
	})
	err := chromedp.Do(tabCtx, chromedp.Func(func(ctx context.Context, tg *chromedp.Target) error {
		if err := watchViolations(ctx, tg); err != nil {
			return err
		}
		for _, src := range scripts {
			params := page.AddScriptToEvaluateOnNewDocumentParams{Source: src}
			if _, err := cdp.Call(ctx, tg, page.AddScriptToEvaluateOnNewDocument, params); err != nil {
				return err
			}
		}
		return nil
	}))
	if err != nil {
		t.Fatalf("webtest: starting the browser (set %s to its executable): %v", browserEnv, err)
	}
	return p
}

// taskViolations is Violations for a page whose timers may be fake.
func (p *Page) taskViolations() []string {
	ctx, cancel := context.WithTimeout(p.ctx, waitLimit)
	defer cancel()
	_ = chromedp.Do(ctx, chromedp.Evaluate[chromedp.Void](nextTask, chromedp.EvalAwaitPromise))
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.violations...)
}

// wait evaluates cond until it is true, polling in real time, and fails the
// test when it is not true within the wait limit.
func (p *Page) wait(cond string) {
	p.t.Helper()
	deadline := time.Now().Add(waitLimit)
	for {
		var ok bool
		p.eval("Boolean("+cond+")", &ok)
		if ok {
			return
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("webtest: %s is not true within %v; page reports: %v", cond, waitLimit, p.taskViolations())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Eval evaluates expr in the page, waits for a promise it returns, and
// decodes the JSON of the result into out; a nil out discards it.
func (p *Probe) Eval(expr string, out any) {
	p.page.t.Helper()
	p.page.eval(expr, out)
}

// Wait evaluates cond in the page until it is true and fails the test when it
// is not true within 20 seconds of real time.
func (p *Probe) Wait(cond string) {
	p.page.t.Helper()
	p.page.wait(cond)
}

// Violations returns the console errors, uncaught exceptions and content
// security policy violations the page reported so far, in order.
func (p *Probe) Violations() []string {
	return p.page.taskViolations()
}
