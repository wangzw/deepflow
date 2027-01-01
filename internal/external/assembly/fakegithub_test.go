package assembly_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock"
)

const (
	// fakeRepo is the repository the fake GitHub holds issues, comments and
	// branch heads of.
	fakeRepo   = "acme/widget"
	fakeRepoID = 4201
	// fakeAPIRepo is fakeRepo's path below the API root.
	fakeAPIRepo = "/repos/" + fakeRepo
)

// fakeGitHub is GitHub's REST API on a loopback TLS server (HTTP/1.1): one
// repository with its issues, comments and branch heads, and further
// repositories that only answer the repository read. It answers the
// requests of the GitHub forge's reads and writes that the scenarios make,
// with rate-limit headers on every reply, answers 401 to a bearer token it
// was not told to accept and fails the test on any other request. It records
// every request it served, without the token. It is safe for concurrent use.
type fakeGitHub struct {
	t      *testing.T
	server *httptest.Server
	clock  clock.Clock
	mux    *http.ServeMux

	mu       sync.Mutex
	accepted map[string]bool
	repos    map[string]int64
	issues   []*fakeIssue
	comments []fakeComment
	heads    map[string]string
	faults   []fakeFault
	served   []fakeRequest
	// changed is closed and replaced whenever a request is recorded.
	changed chan struct{}
}

type fakeIssue struct {
	number             int64
	title, body        string
	state, stateReason string
	created, updated   time.Time
}

type fakeComment struct {
	id, issue     int64
	author, body  string
	created       time.Time
	updated       time.Time
	htmlURL, link string
}

// fakeRequest is a request the fake served.
type fakeRequest struct {
	method, path string
	query        url.Values
}

// fakeFault is how the fake answers the next request with its method and
// path: with status and header, the request not applied, or, when status is
// 0, by applying the request and closing the connection without a reply.
type fakeFault struct {
	method, path string
	status       int
	header       map[string]string
}

func newFakeGitHub(t *testing.T, c clock.Clock) *fakeGitHub {
	t.Helper()
	f := &fakeGitHub{
		t: t, clock: c, accepted: map[string]bool{}, repos: map[string]int64{fakeRepo: fakeRepoID},
		heads: map[string]string{}, changed: make(chan struct{}),
	}
	f.mux = http.NewServeMux()
	f.mux.HandleFunc("GET /repos/{owner}/{name}", f.getRepo)
	f.mux.HandleFunc("GET "+fakeAPIRepo+"/issues", f.listIssues)
	f.mux.HandleFunc("POST "+fakeAPIRepo+"/issues", f.createIssue)
	f.mux.HandleFunc("GET "+fakeAPIRepo+"/issues/comments", f.listComments)
	f.mux.HandleFunc("GET "+fakeAPIRepo+"/issues/{number}", f.getIssue)
	f.mux.HandleFunc("PATCH "+fakeAPIRepo+"/issues/{number}", f.updateIssue)
	f.mux.HandleFunc("GET "+fakeAPIRepo+"/git/ref/heads/{branch...}", f.getRef)
	f.mux.HandleFunc("GET "+fakeAPIRepo+"/branches/{branch...}", f.getBranch)
	f.mux.HandleFunc("GET "+fakeAPIRepo+"/commits/{sha}/check-runs", emptyList("check_runs"))
	f.mux.HandleFunc("GET "+fakeAPIRepo+"/commits/{sha}/status", emptyList("statuses"))
	f.mux.HandleFunc("GET "+fakeAPIRepo+"/actions/runs", emptyList("workflow_runs"))
	f.server = httptest.NewTLSServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.server.Close)
	return f
}

// accept makes the fake accept token as a bearer token.
func (f *fakeGitHub) accept(token string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.accepted[token] = true
}

// addRepo lets the fake answer the read of the repository path with id.
func (f *fakeGitHub) addRepo(path string, id int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.repos[path] = id
}

// push sets the head of branch.
func (f *fakeGitHub) push(branch, head string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heads[branch] = head
}

// comment adds a comment by author on issue n and returns its id.
func (f *fakeGitHub) comment(n int64, author, body string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := int64(7001 + len(f.comments))
	now := f.clock.Now().UTC()
	issue := "https://github.com/" + fakeRepo + "/issues/" + strconv.FormatInt(n, 10)
	f.comments = append(f.comments, fakeComment{
		id: id, issue: n, author: author, body: body, created: now, updated: now,
		htmlURL: issue + "#issuecomment-" + strconv.FormatInt(id, 10),
		link:    "https://api.github.com" + fakeAPIRepo + "/issues/" + strconv.FormatInt(n, 10),
	})
	return id
}

// closeIssue closes issue n with GitHub's state reason.
func (f *fakeGitHub) closeIssue(n int64, reason string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if is := f.issue(n); is != nil {
		is.state, is.stateReason, is.updated = "closed", reason, f.clock.Now().UTC()
	}
}

// failNext answers the next request with method and path with status and the
// header values, without applying it.
func (f *fakeGitHub) failNext(method, path string, status int, header map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.faults = append(f.faults, fakeFault{method: method, path: path, status: status, header: header})
}

// dropNext applies the next request with method and path and closes its
// connection without a reply.
func (f *fakeGitHub) dropNext(method, path string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.faults = append(f.faults, fakeFault{method: method, path: path})
}

// mark returns the number of requests served so far.
func (f *fakeGitHub) mark() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.served)
}

// requestsSince returns the requests served after mark that match.
func (f *fakeGitHub) requestsSince(mark int, match func(fakeRequest) bool) []fakeRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []fakeRequest
	for _, r := range f.served[mark:] {
		if match(r) {
			out = append(out, r)
		}
	}
	return out
}

// waitServed waits until a request served after mark matches; it gives an
// error naming what when none does within waitLimit.
func (f *fakeGitHub) waitServed(mark int, what string, match func(fakeRequest) bool) error {
	_, err := f.waitServedPast(mark, what, match)
	return err
}

// waitServedPast waits as waitServed does and returns the mark just past the
// first request served after mark that matches.
func (f *fakeGitHub) waitServedPast(mark int, what string, match func(fakeRequest) bool) (int, error) {
	deadline := time.After(waitLimit)
	for {
		f.mu.Lock()
		changed := f.changed
		i := slices.IndexFunc(f.served[mark:], match)
		f.mu.Unlock()
		if i >= 0 {
			return mark + i + 1, nil
		}
		select {
		case <-changed:
		case <-deadline:
			return 0, fmt.Errorf("the fake GitHub served no request %s within %v", what, waitLimit)
		}
	}
}

// matching matches the requests with method and path.
func matching(method, path string) func(fakeRequest) bool {
	return func(r fakeRequest) bool { return r.method == method && r.path == path }
}

// anyRequest matches every request.
func anyRequest(fakeRequest) bool { return true }

func (f *fakeGitHub) serve(w http.ResponseWriter, req *http.Request) {
	defer f.record(fakeRequest{method: req.Method, path: req.URL.Path, query: req.URL.Query()})
	if _, pattern := f.mux.Handler(req); pattern == "" {
		f.t.Errorf("fake GitHub: unexpected request %s %s", req.Method, req.URL.Path)
		http.NotFound(w, req)
		return
	}
	h := w.Header()
	h.Set("X-RateLimit-Limit", "5000")
	h.Set("X-RateLimit-Remaining", "4999")
	h.Set("X-RateLimit-Reset", strconv.FormatInt(f.clock.Now().Add(time.Hour).Unix(), 10))
	h.Set("X-RateLimit-Resource", "core")
	if !f.authorized(req) {
		reply(w, http.StatusUnauthorized, map[string]string{"message": "Bad credentials"})
		return
	}
	fault, ok := f.takeFault(req)
	switch {
	case !ok:
		f.mux.ServeHTTP(w, req)
	case fault.status == 0:
		f.mux.ServeHTTP(httptest.NewRecorder(), req)
		if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
			_ = conn.Close()
		}
	default:
		for k, v := range fault.header {
			h.Set(k, v)
		}
		reply(w, fault.status, map[string]string{
			"message":           "API rate limit exceeded",
			"documentation_url": "https://docs.github.com/rest/using-the-rest-api/rate-limits-for-the-rest-api",
		})
	}
}

func (f *fakeGitHub) record(r fakeRequest) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.served = append(f.served, r)
	close(f.changed)
	f.changed = make(chan struct{})
}

func (f *fakeGitHub) authorized(req *http.Request) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	const bearer = "Bearer "
	auth := req.Header.Get("Authorization")
	return len(auth) > len(bearer) && auth[:len(bearer)] == bearer && f.accepted[auth[len(bearer):]]
}

func (f *fakeGitHub) takeFault(req *http.Request) (fakeFault, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	i := slices.IndexFunc(f.faults, func(x fakeFault) bool { return x.method == req.Method && x.path == req.URL.Path })
	if i < 0 {
		return fakeFault{}, false
	}
	fault := f.faults[i]
	f.faults = slices.Delete(f.faults, i, i+1)
	return fault, true
}

// issue returns issue n, nil when there is none; the caller holds f.mu.
func (f *fakeGitHub) issue(n int64) *fakeIssue {
	if n < 1 || n > int64(len(f.issues)) {
		return nil
	}
	return f.issues[n-1]
}

func (f *fakeGitHub) getRepo(w http.ResponseWriter, req *http.Request) {
	path := req.PathValue("owner") + "/" + req.PathValue("name")
	f.mu.Lock()
	id, ok := f.repos[path]
	f.mu.Unlock()
	if !ok {
		notFound(w)
		return
	}
	reply(w, http.StatusOK, map[string]any{
		"id": id, "full_name": path, "default_branch": "main", "permissions": map[string]bool{"admin": false},
	})
}

func (f *fakeGitHub) listIssues(w http.ResponseWriter, req *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	list := []map[string]any{}
	if req.URL.Query().Get("page") == "1" {
		for _, is := range f.issues {
			list = append(list, is.reply())
		}
	}
	reply(w, http.StatusOK, list)
}

func (f *fakeGitHub) createIssue(w http.ResponseWriter, req *http.Request) {
	var in struct{ Title, Body string }
	if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
		reply(w, http.StatusUnprocessableEntity, map[string]string{"message": "Problems parsing JSON"})
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.clock.Now().UTC()
	is := &fakeIssue{
		number: int64(len(f.issues) + 1), title: in.Title, body: in.Body, state: "open", created: now, updated: now,
	}
	f.issues = append(f.issues, is)
	reply(w, http.StatusCreated, is.reply())
}

func (f *fakeGitHub) getIssue(w http.ResponseWriter, req *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	is := f.issue(number(req))
	if is == nil {
		notFound(w)
		return
	}
	reply(w, http.StatusOK, is.reply())
}

func (f *fakeGitHub) updateIssue(w http.ResponseWriter, req *http.Request) {
	var in struct {
		State       string `json:"state"`
		StateReason string `json:"state_reason"`
	}
	if err := json.NewDecoder(req.Body).Decode(&in); err != nil {
		reply(w, http.StatusUnprocessableEntity, map[string]string{"message": "Problems parsing JSON"})
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	is := f.issue(number(req))
	if is == nil {
		notFound(w)
		return
	}
	switch in.State {
	case "closed":
		is.state, is.stateReason = "closed", in.StateReason
		if is.stateReason == "" {
			is.stateReason = "completed"
		}
	case "open":
		is.state, is.stateReason = "open", "reopened"
	}
	is.updated = f.clock.Now().UTC()
	reply(w, http.StatusOK, is.reply())
}

func (f *fakeGitHub) listComments(w http.ResponseWriter, req *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	list := []map[string]any{}
	if req.URL.Query().Get("page") == "1" {
		for _, c := range f.comments {
			list = append(list, map[string]any{
				"id": c.id, "html_url": c.htmlURL, "issue_url": c.link, "body": c.body,
				"created_at": c.created, "updated_at": c.updated, "user": map[string]string{"login": c.author},
			})
		}
	}
	reply(w, http.StatusOK, list)
}

func (f *fakeGitHub) getRef(w http.ResponseWriter, req *http.Request) {
	branch := req.PathValue("branch")
	f.mu.Lock()
	head, ok := f.heads[branch]
	f.mu.Unlock()
	if !ok {
		notFound(w)
		return
	}
	reply(w, http.StatusOK, map[string]any{
		"ref": "refs/heads/" + branch, "object": map[string]string{"sha": head, "type": "commit"},
	})
}

func (f *fakeGitHub) getBranch(w http.ResponseWriter, req *http.Request) {
	branch := req.PathValue("branch")
	f.mu.Lock()
	_, ok := f.heads[branch]
	f.mu.Unlock()
	if !ok {
		notFound(w)
		return
	}
	reply(w, http.StatusOK, map[string]any{"name": branch, "protected": false})
}

// emptyList answers a list read whose entries are under key with none.
func emptyList(key string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, map[string]any{"total_count": 0, key: []any{}})
	}
}

func (is *fakeIssue) reply() map[string]any {
	n := strconv.FormatInt(is.number, 10)
	var reason any
	if is.stateReason != "" {
		reason = is.stateReason
	}
	return map[string]any{
		"id": 9000 + is.number, "number": is.number, "html_url": "https://github.com/" + fakeRepo + "/issues/" + n,
		"title": is.title, "body": is.body, "state": is.state, "state_reason": reason,
		"created_at": is.created, "updated_at": is.updated,
	}
}

// number is the issue number of req's path, 0 when it is not one.
func number(req *http.Request) int64 {
	n, err := strconv.ParseInt(req.PathValue("number"), 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func notFound(w http.ResponseWriter) {
	reply(w, http.StatusNotFound, map[string]string{"message": "Not Found"})
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
