package intake

import (
	"context"
	"errors"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

const queryProjectFilesName = "intake.project_files"

// queryProjectFilesUUIDLen is the length of the project id that starts a
// record id.
const queryProjectFilesUUIDLen = 36

// QueryFileKind is what a directory entry is.
type QueryFileKind string

// The kinds of directory entry. They are also the status of a listed summary.
const (
	QueryFileRegular QueryFileKind = "file"
	QueryFileDir     QueryFileKind = "dir"
	QueryFileSymlink QueryFileKind = "symlink"
)

// QueryFileEntry is one entry of a directory in a project directory.
type QueryFileEntry struct {
	Name    string
	Kind    QueryFileKind
	ModTime time.Time
}

// Errors an implementation of QueryProjectFiles returns, matched with
// errors.Is. Any other error is a module failure.
var (
	// ErrQueryFileNotFound means the directory or file does not exist, or the
	// path names the other kind.
	ErrQueryFileNotFound = errors.New("intake: project file not found")
	// ErrQueryPathRefused means the path is not clean, leaves the project
	// directory or goes through a symbolic link.
	ErrQueryPathRefused = errors.New("intake: project path refused")
)

// QueryProjectFiles reads files in a project's directory, read-only. It is
// exported for intake's assembly, whose adapter over exec implements it.
// Paths are relative to the project's root and use forward slashes; the
// empty dir is the root.
type QueryProjectFiles interface {
	ListDir(ctx context.Context, project ids.ProjectID, dir string) ([]QueryFileEntry, error)
	ReadFile(ctx context.Context, project ids.ProjectID, file string) ([]byte, error)
}

// queryFilesRefusal is the error of a directory the port refused or does not
// have. Its text is fixed, because it reaches the caller as the detail of a
// 422 and the port's error may hold host paths; the port's error stays in the
// chain for the tool-call log.
type queryFilesRefusal struct {
	dir   string
	cause error
}

func (e queryFilesRefusal) Error() string {
	return fmt.Sprintf("%s: dir %q is not a directory of the project that can be read", querykind.ErrInvalidFilter, e.dir)
}

func (e queryFilesRefusal) Unwrap() []error { return []error{querykind.ErrInvalidFilter, e.cause} }

type queryFilesKind struct {
	files QueryProjectFiles
}

// queryProjectFilesKind returns intake's kind for the files in a project
// directory. It reads no table, so it takes no transaction: holding one
// across the file reads of exec would serve nothing.
func queryProjectFilesKind(f QueryProjectFiles) querykind.Kind {
	return queryFilesKind{files: f}
}

func (queryFilesKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        queryProjectFilesName,
		Module:      "intake",
		Description: "Files in a project directory: plans, interface lists, evidence and code. The id is <project>/<relative path>; list gives the entries of one directory.",
		Fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "The project."},
			{Name: "path", Type: querykind.FieldString, Description: "The path relative to the project directory."},
			{Name: "size", Type: querykind.FieldInteger, Description: "The size in bytes."},
			{Name: "binary", Type: querykind.FieldBoolean, Description: "True when the file is not valid UTF-8; it then has no content."},
			{Name: "content", Type: querykind.FieldText, Description: "The content of a text file."},
		},
		Filters: []querykind.Filter{
			{Name: "project", Type: querykind.FieldID, Description: "The project to read; required."},
			{Name: "dir", Type: querykind.FieldString, Description: "The directory to list, relative to the project directory; the default is the root."},
		},
		OwnTransaction: true,
	}
}

func (k queryFilesKind) List(ctx context.Context, _ *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	raw, ok := req.Filter["project"].(string)
	if !ok || raw == "" {
		return querykind.Page{}, fmt.Errorf("%w: filter project is required", querykind.ErrInvalidFilter)
	}
	project, err := ids.Parse[ids.ProjectID](raw)
	if err != nil {
		return querykind.Page{}, fmt.Errorf("%w: filter project: %w", querykind.ErrInvalidFilter, err)
	}
	dir := ""
	if v, present := req.Filter["dir"]; present {
		if dir, ok = v.(string); !ok {
			return querykind.Page{}, fmt.Errorf("%w: filter dir is not a string", querykind.ErrInvalidFilter)
		}
	}
	offset := 0
	if req.Cursor != "" {
		if offset, err = strconv.Atoi(req.Cursor); err != nil || offset < 0 {
			return querykind.Page{}, fmt.Errorf("%w: cursor %q", querykind.ErrInvalidFilter, req.Cursor)
		}
	}

	entries, err := k.files.ListDir(ctx, project, dir)
	switch {
	case errors.Is(err, ErrQueryPathRefused), errors.Is(err, ErrQueryFileNotFound):
		return querykind.Page{}, queryFilesRefusal{dir: dir, cause: err}
	case err != nil:
		return querykind.Page{}, fmt.Errorf("intake: list project directory: %w", err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })

	page := querykind.Page{Total: len(entries)}
	if offset > len(entries) {
		offset = len(entries)
	}
	end := len(entries)
	if req.Limit > 0 && offset+req.Limit < end {
		end = offset + req.Limit
		page.Next = strconv.Itoa(end)
	}
	for _, e := range entries[offset:end] {
		title := e.Name
		if e.Kind == QueryFileDir {
			title += "/"
		}
		page.Items = append(page.Items, querykind.Summary{
			ID:     string(project) + "/" + path.Join(dir, e.Name),
			Title:  title,
			Status: string(e.Kind),
			Time:   e.ModTime,
		})
	}
	return page, nil
}

func (k queryFilesKind) Get(ctx context.Context, _ *gorm.DB, id string) (querykind.Record, error) {
	raw, file, ok := strings.Cut(id, "/")
	if !ok || len(raw) != queryProjectFilesUUIDLen || file == "" {
		return nil, fmt.Errorf("%w: id %q is not <project>/<path>", querykind.ErrNotFound, id)
	}
	project, err := ids.Parse[ids.ProjectID](raw)
	if err != nil {
		return nil, fmt.Errorf("%w: id %q: %w", querykind.ErrNotFound, id, err)
	}
	data, err := k.files.ReadFile(ctx, project, file)
	switch {
	case errors.Is(err, ErrQueryPathRefused), errors.Is(err, ErrQueryFileNotFound):
		return nil, fmt.Errorf("%w: %w", querykind.ErrNotFound, err)
	case err != nil:
		return nil, fmt.Errorf("intake: read project file: %w", err)
	}
	rec := querykind.Record{
		"project": raw,
		"path":    file,
		"size":    len(data),
		"binary":  !utf8.Valid(data),
	}
	if utf8.Valid(data) {
		rec["content"] = string(data)
	}
	return rec, nil
}
