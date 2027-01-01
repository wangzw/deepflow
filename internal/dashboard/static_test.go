package dashboard

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"net/http/httptest"
	"regexp"
	"slices"
	"testing"
	"testing/fstest"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/http"
)

var pageVersionMeta = regexp.MustCompile(`<meta name="page-version" content="([^"]*)">`)

// TestAssetsEntryCarriesPageVersion checks that Assets serves index.html with
// the page version in its meta tag, consistently through every fs interface,
// and every other embedded file unchanged.
func TestAssetsEntryCarriesPageVersion(t *testing.T) {
	a := Assets()
	entry, err := fs.ReadFile(a, entryName)
	if err != nil {
		t.Fatal(err)
	}
	metas := pageVersionMeta.FindAllSubmatch(entry, -1)
	if len(metas) != 1 || string(metas[0][1]) != PageVersion() {
		t.Errorf("page-version meta tags %q, want one with %q", metas, PageVersion())
	}
	if n := bytes.Count(entry, []byte("page-version")); n != 1 {
		t.Errorf("%s names page-version %d times, want once", entryName, n)
	}
	if bytes.Contains(entry, []byte(pageVersionPlaceholder)) {
		t.Errorf("%s still holds the placeholder", entryName)
	}

	info, err := fs.Stat(a, entryName)
	if err != nil || info.Size() != int64(len(entry)) {
		t.Errorf("Stat(%s) = %v, %v; want size %d", entryName, info, err, len(entry))
	}
	f, err := a.Open(entryName)
	if err != nil {
		t.Fatal(err)
	}
	read, err := io.ReadAll(f)
	if err != nil || !bytes.Equal(read, entry) {
		t.Errorf("Open(%s) read %q, %v; want the ReadFile bytes", entryName, read, err)
	}
	entries, err := fs.ReadDir(a, ".")
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(entries, func(e fs.DirEntry) bool { return e.Name() == entryName })
	if i < 0 {
		t.Fatalf("ReadDir(.) lists no %s", entryName)
	}
	if ei, infoErr := entries[i].Info(); infoErr != nil || ei.Size() != int64(len(entry)) {
		t.Errorf("ReadDir(.) info of %s = %v, %v; want size %d", entryName, ei, infoErr, len(entry))
	}
	if err = fstest.TestFS(a, entryName, "lib/contract.js", "lib/dom.js"); err != nil {
		t.Error(err)
	}

	base := staticAssets().base
	err = fs.WalkDir(base, ".", func(name string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() || name == entryName {
			return walkErr
		}
		want, _ := fs.ReadFile(base, name)
		got, readErr := fs.ReadFile(a, name)
		if readErr != nil || !bytes.Equal(got, want) {
			t.Errorf("%s differs from the embedded file (%v)", name, readErr)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{"../index.html", "/index.html", "./index.html", "lib/../index.html", "lib/", ""} {
		_, openErr := a.Open(name)
		_, statErr := fs.Stat(a, name)
		_, readErr := fs.ReadFile(a, name)
		_, dirErr := fs.ReadDir(a, name)
		for _, e := range []error{openErr, statErr, readErr, dirErr} {
			if !errors.Is(e, fs.ErrInvalid) && !errors.Is(e, fs.ErrNotExist) {
				t.Errorf("%q: err = %v, want fs.ErrInvalid or fs.ErrNotExist", name, e)
			}
		}
	}
}

// TestPageVersionStable checks that the page version depends on the paths and
// contents of the files and on nothing else, and that the committed
// index.html holds the placeholder once.
func TestPageVersionStable(t *testing.T) {
	files := []struct{ name, data string }{
		{"index.html", "<title>x</title>"},
		{"lib/a.js", "export const a = 1;"},
		{"css/b.css", "body{}"},
	}
	build := func(order []int) fstest.MapFS {
		m := fstest.MapFS{}
		for _, i := range order {
			m[files[i].name] = &fstest.MapFile{Data: []byte(files[i].data)}
		}
		return m
	}
	version := func(fsys fs.FS) string {
		t.Helper()
		v, err := pageVersionOf(fsys)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}

	want := version(build([]int{0, 1, 2}))
	if got := version(build([]int{0, 1, 2})); got != want {
		t.Errorf("repeated call: %s, want %s", got, want)
	}
	if got := version(build([]int{2, 0, 1})); got != want {
		t.Errorf("files added in another order: %s, want %s", got, want)
	}
	for i, f := range files {
		changed := build([]int{0, 1, 2})
		data := []byte(f.data)
		data[len(data)-1] ^= 1
		changed[f.name] = &fstest.MapFile{Data: data}
		if version(changed) == want {
			t.Errorf("file %d: a changed byte keeps the version", i)
		}
	}
	added := build([]int{0, 1, 2})
	added["lib/c.js"] = &fstest.MapFile{}
	if version(added) == want {
		t.Error("an added empty file keeps the version")
	}
	if version(fstest.MapFS{"a": {Data: []byte("bc")}}) == version(fstest.MapFS{"ab": {Data: []byte("c")}}) {
		t.Error("moving a byte from the content to the path keeps the version")
	}

	a := staticAssets()
	if got := version(a.base); got != PageVersion() || len(got) != 64 {
		t.Errorf("PageVersion() = %q, want the 64-digit digest %q of the embedded files", PageVersion(), got)
	}
	raw, err := fs.ReadFile(a.base, entryName)
	if err != nil {
		t.Fatal(err)
	}
	if n := bytes.Count(raw, []byte(pageVersionPlaceholder)); n != 1 {
		t.Errorf("the committed %s holds the placeholder %d times, want once", entryName, n)
	}
}

// TestPageHeadersMiddleware checks that PageHeaders is a named guard-stage
// layer that sets both headers and hands the request on.
func TestPageHeadersMiddleware(t *testing.T) {
	gin.SetMode(gin.TestMode)
	mw := PageHeaders()
	if mw.Stage != http.StageGuard || mw.Name == "" || mw.Handler == nil {
		t.Fatalf("stage %d, name %q, handler set %v; want the guard stage, a name and a handler", mw.Stage, mw.Name, mw.Handler != nil)
	}
	w := httptest.NewRecorder()
	_, engine := gin.CreateTestContext(w)
	engine.Use(mw.Handler)
	ran := false
	engine.GET("/", func(c *gin.Context) {
		ran = true
		c.Status(204)
	})
	engine.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))

	if !ran || w.Code != 204 {
		t.Errorf("next handler ran %v, status %d; want it to run and answer 204", ran, w.Code)
	}
	if got := w.Header().Get("Content-Security-Policy"); got != "default-src 'self'; frame-ancestors 'none'" {
		t.Errorf("Content-Security-Policy = %q", got)
	}
	if got := w.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("X-Content-Type-Options = %q, want nosniff", got)
	}
}
