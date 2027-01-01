package dashboard

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"io/fs"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/http"
)

// ContentSecurityPolicy is the Content-Security-Policy value PageHeaders sets.
const ContentSecurityPolicy = "default-src 'self'; frame-ancestors 'none'"

const (
	entryName = "index.html"
	// pageVersionPlaceholder is written once in the committed index.html.
	pageVersionPlaceholder = "{{page-version}}"
)

//go:embed web
var embedded embed.FS

var staticAssets = sync.OnceValue(func() *assetsFS {
	a, err := newAssetsFS(embedded, "web")
	if err != nil {
		panic(fmt.Sprintf("dashboard: embedded page files: %v", err))
	}
	return a
})

// Assets returns the embedded page files with the web directory as the root.
// index.html carries PageVersion as the content of its page-version meta tag;
// every other file is byte-identical to the embedded one. The value implements
// fs.StatFS, fs.ReadFileFS and fs.ReadDirFS consistently with Open, its files
// implement io.ReadSeeker, and it is read-only and safe for concurrent use.
// The first call of Assets or PageVersion panics when the embedded index.html
// does not hold the version placeholder exactly once.
func Assets() fs.FS { return staticAssets() }

// PageVersion returns the hex SHA-256 digest over the path and content of
// every embedded page file, index.html taken with its placeholder. It is the
// value a snapshot's page_version carries, and it is the same on every call.
func PageVersion() string { return staticAssets().version }

// PageHeaders returns a guard-stage middleware that sets Content-Security-Policy
// to ContentSecurityPolicy and X-Content-Type-Options to nosniff on every
// response, then hands the request on.
func PageHeaders() http.Middleware {
	return http.Middleware{
		Name:  ModuleName + ":page-headers",
		Stage: http.StageGuard,
		Handler: func(c *gin.Context) {
			h := c.Writer.Header()
			h.Set("Content-Security-Policy", ContentSecurityPolicy)
			h.Set("X-Content-Type-Options", "nosniff")
			c.Next()
		},
	}
}

// pageVersionOf returns the digest of every regular file of fsys, taken in
// the lexical order of fs.WalkDir; each path and content is prefixed with its
// length, so moving bytes between a path and a content changes the digest.
func pageVersionOf(fsys fs.FS) (string, error) {
	h := sha256.New()
	err := fs.WalkDir(fsys, ".", func(name string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || !d.Type().IsRegular() {
			return walkErr
		}
		content, err := fs.ReadFile(fsys, name)
		if err != nil {
			return err
		}
		h.Write(fmt.Appendf(nil, "%d:%s,%d:%s,", len(name), name, len(content), content))
		return nil
	})
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// assetsFS is base with the placeholder of index.html replaced by version.
type assetsFS struct {
	base    fs.FS
	version string
	entry   []byte
	info    fs.FileInfo
}

func newAssetsFS(fsys fs.FS, dir string) (*assetsFS, error) {
	base, err := fs.Sub(fsys, dir)
	if err != nil {
		return nil, err
	}
	version, err := pageVersionOf(base)
	if err != nil {
		return nil, err
	}
	raw, err := fs.ReadFile(base, entryName)
	if err != nil {
		return nil, err
	}
	if n := bytes.Count(raw, []byte(pageVersionPlaceholder)); n != 1 {
		return nil, fmt.Errorf("%s holds the page version placeholder %d times, want once", entryName, n)
	}
	info, err := fs.Stat(base, entryName)
	if err != nil {
		return nil, err
	}
	entry := bytes.Replace(raw, []byte(pageVersionPlaceholder), []byte(version), 1)
	return &assetsFS{
		base:    base,
		version: version,
		entry:   entry,
		info:    sizedInfo{FileInfo: info, size: int64(len(entry))},
	}, nil
}

func (a *assetsFS) Open(name string) (fs.File, error) {
	if name == entryName {
		return &entryFile{Reader: bytes.NewReader(a.entry), info: a.info}, nil
	}
	f, err := a.base.Open(name)
	if dir, ok := f.(fs.ReadDirFile); ok && name == "." {
		return &rootDir{ReadDirFile: dir, info: a.info}, nil
	}
	return f, err
}

func (a *assetsFS) Stat(name string) (fs.FileInfo, error) {
	if name == entryName {
		return a.info, nil
	}
	return fs.Stat(a.base, name)
}

func (a *assetsFS) ReadFile(name string) ([]byte, error) {
	if name == entryName {
		return bytes.Clone(a.entry), nil
	}
	return fs.ReadFile(a.base, name)
}

func (a *assetsFS) ReadDir(name string) ([]fs.DirEntry, error) {
	entries, err := fs.ReadDir(a.base, name)
	if name == "." {
		withEntryInfo(entries, a.info)
	}
	return entries, err
}

func withEntryInfo(entries []fs.DirEntry, info fs.FileInfo) {
	for i, e := range entries {
		if e.Name() == entryName {
			entries[i] = entryDirEntry{DirEntry: e, info: info}
		}
	}
}

type sizedInfo struct {
	fs.FileInfo
	size int64
}

func (i sizedInfo) Size() int64 { return i.size }

type entryDirEntry struct {
	fs.DirEntry
	info fs.FileInfo
}

func (e entryDirEntry) Info() (fs.FileInfo, error) { return e.info, nil }

type entryFile struct {
	*bytes.Reader
	info fs.FileInfo
}

func (f *entryFile) Stat() (fs.FileInfo, error) { return f.info, nil }

func (f *entryFile) Close() error { return nil }

type rootDir struct {
	fs.ReadDirFile
	info fs.FileInfo
}

func (d *rootDir) ReadDir(n int) ([]fs.DirEntry, error) {
	entries, err := d.ReadDirFile.ReadDir(n)
	withEntryInfo(entries, d.info)
	return entries, err
}
