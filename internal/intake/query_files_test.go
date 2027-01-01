package intake

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

const queryFilesProject = "11111111-2222-3333-4444-555555555555"

// queryFilesFake is a read-only project directory in memory. The port has no
// write method, so the kind cannot write.
type queryFilesFake struct {
	dirs    map[string][]QueryFileEntry
	files   map[string][]byte
	refused map[string]bool
	err     error

	listed []string
	read   []string
}

func (f *queryFilesFake) ListDir(_ context.Context, _ ids.ProjectID, dir string) ([]QueryFileEntry, error) {
	f.listed = append(f.listed, dir)
	if f.err != nil {
		return nil, f.err
	}
	if f.refused[dir] {
		return nil, ErrQueryPathRefused
	}
	e, ok := f.dirs[dir]
	if !ok {
		return nil, ErrQueryFileNotFound
	}
	return append([]QueryFileEntry(nil), e...), nil
}

func (f *queryFilesFake) ReadFile(_ context.Context, _ ids.ProjectID, file string) ([]byte, error) {
	f.read = append(f.read, file)
	if f.err != nil {
		return nil, f.err
	}
	if f.refused[file] {
		return nil, ErrQueryPathRefused
	}
	d, ok := f.files[file]
	if !ok {
		return nil, ErrQueryFileNotFound
	}
	return d, nil
}

func queryFilesNewFake() *queryFilesFake {
	t := time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)
	return &queryFilesFake{
		dirs: map[string][]QueryFileEntry{
			"": {
				{Name: "plan.md", Kind: QueryFileRegular, ModTime: t},
				{Name: "docs", Kind: QueryFileDir, ModTime: t},
				{Name: "link", Kind: QueryFileSymlink, ModTime: t},
			},
			"docs": {{Name: "a.txt", Kind: QueryFileRegular, ModTime: t}},
		},
		files: map[string][]byte{
			"plan.md":    []byte("# plan\n"),
			"docs/a.txt": []byte("hello"),
			"blob.bin":   {0xff, 0xfe, 0x00},
			"docs/empty": {},
		},
		refused: map[string]bool{"../etc": true, "link/x": true},
	}
}

func TestProjectFilesKindListsDirectory(t *testing.T) {
	fake := queryFilesNewFake()
	k := queryProjectFilesKind(fake)
	if err := querykind.Validate(k.Descriptor()); err != nil {
		t.Fatalf("descriptor: %v", err)
	}
	if !k.Descriptor().OwnTransaction {
		t.Fatal("OwnTransaction not set")
	}
	ctx := queryTestContext(t)
	filter := map[string]any{"project": queryFilesProject}

	page, err := k.List(ctx, nil, querykind.ListRequest{Filter: filter, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if page.Total != 3 || page.Next != "2" || len(page.Items) != 2 {
		t.Fatalf("page 1 = %+v", page)
	}
	if got := page.Items[0]; got.ID != queryFilesProject+"/docs" || got.Title != "docs/" || got.Status != "dir" {
		t.Fatalf("first item = %+v", got)
	}
	if got := page.Items[1]; got.ID != queryFilesProject+"/link" || got.Status != "symlink" {
		t.Fatalf("second item = %+v", got)
	}

	page, err = k.List(ctx, nil, querykind.ListRequest{Filter: filter, Cursor: page.Next, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if page.Next != "" || len(page.Items) != 1 || page.Items[0].Title != "plan.md" || page.Items[0].Status != "file" || page.Items[0].Time.IsZero() {
		t.Fatalf("page 2 = %+v", page)
	}

	page, err = k.List(ctx, nil, querykind.ListRequest{Filter: map[string]any{"project": queryFilesProject, "dir": "docs"}, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].ID != queryFilesProject+"/docs/a.txt" {
		t.Fatalf("docs page = %+v", page)
	}

	for name, req := range map[string]querykind.ListRequest{
		"missing project": {Filter: map[string]any{}, Limit: 5},
		"bad project":     {Filter: map[string]any{"project": "nope"}, Limit: 5},
		"bad cursor":      {Filter: filter, Cursor: "x", Limit: 5},
		"negative cursor": {Filter: filter, Cursor: strconv.Itoa(-1), Limit: 5},
		"missing dir":     {Filter: map[string]any{"project": queryFilesProject, "dir": "nowhere"}, Limit: 5},
	} {
		if _, err := k.List(ctx, nil, req); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: err = %v, want ErrInvalidFilter", name, err)
		}
	}
}

func TestProjectFilesKindReadsFile(t *testing.T) {
	fake := queryFilesNewFake()
	k := queryProjectFilesKind(fake)
	ctx := queryTestContext(t)

	rec, err := k.Get(ctx, nil, queryFilesProject+"/docs/a.txt")
	if err != nil {
		t.Fatal(err)
	}
	if rec["content"] != "hello" || rec["size"] != 5 || rec["binary"] != false ||
		rec["project"] != queryFilesProject || rec["path"] != "docs/a.txt" {
		t.Fatalf("record = %v", rec)
	}

	rec, err = k.Get(ctx, nil, queryFilesProject+"/blob.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, has := rec["content"]; has || rec["binary"] != true || rec["size"] != 3 {
		t.Fatalf("binary record = %v", rec)
	}

	for _, id := range []string{queryFilesProject + "/missing", "nope", queryFilesProject, queryFilesProject + "/", "short/x"} {
		if _, err := k.Get(ctx, nil, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q) err = %v, want ErrNotFound", id, err)
		}
	}
}

func TestProjectFilesKindMapsRefusals(t *testing.T) {
	fake := queryFilesNewFake()
	k := queryProjectFilesKind(fake)
	ctx := queryTestContext(t)

	_, err := k.List(ctx, nil, querykind.ListRequest{Filter: map[string]any{"project": queryFilesProject, "dir": "../etc"}, Limit: 5})
	if !errors.Is(err, querykind.ErrInvalidFilter) || !errors.Is(err, ErrQueryPathRefused) {
		t.Fatalf("List refused: %v", err)
	}

	_, err = k.Get(ctx, nil, queryFilesProject+"/link/x")
	if !errors.Is(err, querykind.ErrNotFound) || !strings.Contains(err.Error(), ErrQueryPathRefused.Error()) {
		t.Fatalf("Get refused: %v", err)
	}

	boom := errors.New("exec is down")
	fake.err = boom
	_, err = k.List(ctx, nil, querykind.ListRequest{Filter: map[string]any{"project": queryFilesProject}, Limit: 5})
	if !errors.Is(err, boom) || errors.Is(err, querykind.ErrInvalidFilter) {
		t.Fatalf("List failure: %v", err)
	}
	_, err = k.Get(ctx, nil, queryFilesProject+"/plan.md")
	if !errors.Is(err, boom) || errors.Is(err, querykind.ErrNotFound) {
		t.Fatalf("Get failure: %v", err)
	}
}
