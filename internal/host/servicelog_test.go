package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
)

var serviceLogBase0 = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

// serviceLogSetup prepares a data directory and returns it with its log directory.
func serviceLogSetup(t *testing.T) (string, string) {
	t.Helper()
	dataDir := t.TempDir()
	if _, err := PrepareServiceLog(dataDir); err != nil {
		t.Fatalf("PrepareServiceLog: %v", err)
	}
	return dataDir, filepath.Join(dataDir, serviceLogDirName)
}

func serviceLogContext(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), "t_one")
}

// serviceLogRecord is record n as speed writes it: its time is n seconds after
// serviceLogBase0, extra holds further members.
func serviceLogRecord(n int, extra string) string {
	at := serviceLogBase0.Add(time.Duration(n) * time.Second).Format(time.RFC3339Nano)
	return fmt.Sprintf(`{"time":%q,"level":"INFO","msg":"record","module":"test","n":%d%s}`, at, n, extra)
}

// serviceLogWrite writes lines, each ending in a newline, to name in logDir and
// sets its modification time to mod unless mod is zero.
func serviceLogWrite(t *testing.T, logDir, name string, mod time.Time, lines ...string) {
	t.Helper()
	path := filepath.Join(logDir, name)
	var body strings.Builder
	for _, line := range lines {
		body.WriteString(line + "\n")
	}
	if err := os.WriteFile(path, []byte(body.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	if !mod.IsZero() {
		if err := os.Chtimes(path, mod, mod); err != nil {
			t.Fatal(err)
		}
	}
}

func serviceLogAppend(t *testing.T, logDir, name, text string) {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(logDir, name), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(text); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// serviceLogReadAll reads pages from req.From until AtEnd and returns every
// item and the last page.
func serviceLogReadAll(t *testing.T, ctx context.Context, l *ServiceLog, req LogRequest) ([]LogItem, LogPage) {
	t.Helper()
	var items []LogItem
	for range 10000 {
		page, err := l.Read(ctx, req)
		if err != nil {
			t.Fatalf("Read(%+v): %v", req, err)
		}
		items = append(items, page.Items...)
		if page.AtEnd {
			return items, page
		}
		req.From = page.Next
	}
	t.Fatalf("Read did not reach the end")
	return nil, LogPage{}
}

// serviceLogNumbers returns the n member of each record item, -1 for a gap
// and 0 for a record without n.
func serviceLogNumbers(t *testing.T, items []LogItem) []int {
	t.Helper()
	numbers := make([]int, 0, len(items))
	for _, item := range items {
		if item.Gap {
			numbers = append(numbers, -1)
			continue
		}
		var rec struct {
			N int `json:"n"`
		}
		_ = json.Unmarshal(item.Record, &rec)
		numbers = append(numbers, rec.N)
	}
	return numbers
}

// TestServiceLogFile checks the log file's path and the creation of its
// directories.
func TestServiceLogFile(t *testing.T) {
	if got, want := ServiceLogFile("/srv/deepflow"), "/srv/deepflow/logs/deepflow.log"; got != want {
		t.Errorf("ServiceLogFile = %q, want %q", got, want)
	}
	t.Run("creates", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "data")
		path, err := PrepareServiceLog(dataDir)
		if err != nil || path != ServiceLogFile(dataDir) {
			t.Fatalf("PrepareServiceLog = %q, %v, want %q", path, err, ServiceLogFile(dataDir))
		}
		for _, dir := range []string{dataDir, filepath.Join(dataDir, "logs")} {
			info, err := os.Stat(dir)
			if err != nil || !info.IsDir() || info.Mode().Perm() != 0o700 {
				t.Errorf("%s: %v, %v, want a directory with mode 0700", dir, info, err)
			}
		}
	})
	t.Run("keeps existing", func(t *testing.T) {
		dataDir := t.TempDir()
		logDir := filepath.Join(dataDir, "logs")
		if err := os.Mkdir(logDir, 0o700); err != nil {
			t.Fatal(err)
		}
		for dir, mode := range map[string]os.FileMode{dataDir: 0o750, logDir: 0o755} {
			if err := os.Chmod(dir, mode); err != nil {
				t.Fatal(err)
			}
		}
		serviceLogWrite(t, logDir, "deepflow.log", time.Time{}, serviceLogRecord(1, ""))
		if _, err := PrepareServiceLog(dataDir); err != nil {
			t.Fatalf("PrepareServiceLog: %v", err)
		}
		for dir, mode := range map[string]os.FileMode{dataDir: 0o750, logDir: 0o755} {
			if info, err := os.Stat(dir); err != nil || info.Mode().Perm() != mode {
				t.Errorf("%s: %v, %v, want mode %v kept", dir, info, err, mode)
			}
		}
		if raw, err := os.ReadFile(filepath.Join(logDir, "deepflow.log")); err != nil || string(raw) != serviceLogRecord(1, "")+"\n" {
			t.Errorf("the existing log file changed: %q, %v", raw, err)
		}
	})
	t.Run("logs is a file", func(t *testing.T) {
		dataDir := t.TempDir()
		logs := filepath.Join(dataDir, "logs")
		if err := os.WriteFile(logs, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := PrepareServiceLog(dataDir); err == nil || !strings.Contains(err.Error(), logs) {
			t.Errorf("PrepareServiceLog = %v, want an error naming %s", err, logs)
		}
	})
	t.Run("relative", func(t *testing.T) {
		if _, err := PrepareServiceLog("data"); err == nil {
			t.Errorf("PrepareServiceLog(data) succeeded, want an error")
		}
	})
}

// TestServiceLogRead checks the order of files and records, paging, positions
// across rotation and deletion, truncation, the scan limit and invalid
// requests.
func TestServiceLogRead(t *testing.T) {
	ctx := serviceLogContext(t)
	wide := LogRequest{Limit: 1 << 20}

	t.Run("no log", func(t *testing.T) {
		prepared, _ := serviceLogSetup(t)
		for _, dataDir := range []string{t.TempDir(), prepared} {
			page, err := NewServiceLog(dataDir).Read(ctx, wide)
			if err != nil || len(page.Items) != 0 || !page.AtEnd || page.Next != "" {
				t.Errorf("Read = %+v, %v, want an empty page at the end with no next position", page, err)
			}
		}
	})

	t.Run("equal modification times ordered by name", func(t *testing.T) {
		dataDir, logDir := serviceLogSetup(t)
		for i, name := range []string{
			"deepflow-20270101-120000.log", "deepflow-20270101-120000-1.log", "deepflow-20270101-120000-2.log",
			"deepflow-20270101-120000-10.log", "deepflow-20270101-120001.log",
		} {
			serviceLogWrite(t, logDir, name, serviceLogBase0, serviceLogRecord(2*i+1, ""), serviceLogRecord(2*i+2, ""))
		}
		serviceLogWrite(t, logDir, "deepflow.log", serviceLogBase0, serviceLogRecord(11, ""))
		for _, name := range []string{
			"other.log", "deepflow-20270101-1200.log", "deepflow-20270101-120000-x.log",
			"deepflow-20270101-120000-1-2.log", "20270101-120000.log", "deepflow.log.1",
		} {
			serviceLogWrite(t, logDir, name, serviceLogBase0, serviceLogRecord(99, ""))
		}
		if err := os.Mkdir(filepath.Join(logDir, "deepflow-20270101-115959.log"), 0o700); err != nil {
			t.Fatal(err)
		}
		items, _ := serviceLogReadAll(t, ctx, NewServiceLog(dataDir), wide)
		if got, want := serviceLogNumbers(t, items), []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}; !slices.Equal(got, want) {
			t.Errorf("records = %v, want %v", got, want)
		}
	})

	t.Run("modification time before name", func(t *testing.T) {
		dataDir, logDir := serviceLogSetup(t)
		serviceLogWrite(t, logDir, "deepflow-20270101-120009.log", serviceLogBase0, serviceLogRecord(1, ""))
		serviceLogWrite(t, logDir, "deepflow-20270101-120000-10.log", serviceLogBase0.Add(time.Second), serviceLogRecord(2, ""))
		serviceLogWrite(t, logDir, "deepflow-20270101-120000-2.log", serviceLogBase0.Add(2*time.Second), serviceLogRecord(3, ""))
		serviceLogWrite(t, logDir, "deepflow.log", serviceLogBase0, serviceLogRecord(4, ""))
		items, _ := serviceLogReadAll(t, ctx, NewServiceLog(dataDir), wide)
		if got, want := serviceLogNumbers(t, items), []int{1, 2, 3, 4}; !slices.Equal(got, want) {
			t.Errorf("records = %v, want %v", got, want)
		}
	})

	t.Run("paging by limit", func(t *testing.T) {
		dataDir, logDir := serviceLogSetup(t)
		serviceLogWrite(t, logDir, "deepflow-20270101-120000.log", serviceLogBase0,
			serviceLogRecord(1, ""), serviceLogRecord(2, ""), serviceLogRecord(3, ""))
		serviceLogWrite(t, logDir, "deepflow.log", time.Time{},
			serviceLogRecord(4, ""), serviceLogRecord(5, ""), serviceLogRecord(6, ""))
		size := len(serviceLogRecord(1, ""))
		for _, limit := range []int{size, 2*size + 1} {
			req := LogRequest{Limit: limit}
			var numbers []int
			for pages := 0; ; pages++ {
				page, err := NewServiceLog(dataDir).Read(ctx, req)
				if err != nil || pages > 10 {
					t.Fatalf("Read = %v after %d pages", err, pages)
				}
				total := 0
				for _, item := range page.Items {
					total += len(item.Record)
				}
				if total > limit {
					t.Errorf("limit %d: a page holds %d bytes of records", limit, total)
				}
				numbers = append(numbers, serviceLogNumbers(t, page.Items)...)
				if page.AtEnd {
					break
				}
				req.From = page.Next
			}
			if want := []int{1, 2, 3, 4, 5, 6}; !slices.Equal(numbers, want) {
				t.Errorf("limit %d: records = %v, want %v", limit, numbers, want)
			}
		}
	})

	t.Run("partial trailing line", func(t *testing.T) {
		dataDir, logDir := serviceLogSetup(t)
		third := serviceLogRecord(3, "")
		serviceLogWrite(t, logDir, "deepflow.log", time.Time{}, serviceLogRecord(1, ""), serviceLogRecord(2, ""))
		serviceLogAppend(t, logDir, "deepflow.log", third[:20])
		items, page := serviceLogReadAll(t, ctx, NewServiceLog(dataDir), wide)
		if got := serviceLogNumbers(t, items); !slices.Equal(got, []int{1, 2}) {
			t.Fatalf("records = %v, want [1 2]", got)
		}
		serviceLogAppend(t, logDir, "deepflow.log", third[20:]+"\n")
		items, _ = serviceLogReadAll(t, ctx, NewServiceLog(dataDir), LogRequest{From: page.Next, Limit: 1 << 20})
		if len(items) != 1 || string(items[0].Record) != third {
			t.Errorf("items = %+v, want the completed record 3 alone", items)
		}
	})

	t.Run("position survives rotation", func(t *testing.T) {
		dataDir, logDir := serviceLogSetup(t)
		l := NewServiceLog(dataDir)
		serviceLogWrite(t, logDir, "deepflow.log", time.Time{}, serviceLogRecord(1, ""), serviceLogRecord(2, ""))
		items, page := serviceLogReadAll(t, ctx, l, wide)
		if len(items) != 2 {
			t.Fatalf("items = %+v, want two records", items)
		}
		if err := os.Rename(filepath.Join(logDir, "deepflow.log"), filepath.Join(logDir, "deepflow-20270101-120000.log")); err != nil {
			t.Fatal(err)
		}
		serviceLogWrite(t, logDir, "deepflow.log", time.Time{}, serviceLogRecord(3, ""))
		for from, want := range map[string][]int{page.Next: {3}, items[1].Position: {2, 3}} {
			got, _ := serviceLogReadAll(t, ctx, l, LogRequest{From: from, Limit: 1 << 20})
			if numbers := serviceLogNumbers(t, got); !slices.Equal(numbers, want) {
				t.Errorf("from %s: records = %v, want %v", from, numbers, want)
			}
		}
	})

	t.Run("deleted file gives a gap", func(t *testing.T) {
		dataDir, logDir := serviceLogSetup(t)
		l := NewServiceLog(dataDir)
		serviceLogWrite(t, logDir, "deepflow-20270101-120000.log", serviceLogBase0, serviceLogRecord(1, ""), serviceLogRecord(2, ""))
		serviceLogWrite(t, logDir, "deepflow-20270101-120001.log", serviceLogBase0.Add(time.Second),
			serviceLogRecord(3, ""), serviceLogRecord(4, ""))
		serviceLogWrite(t, logDir, "deepflow.log", time.Time{}, serviceLogRecord(5, ""))
		page, err := l.Read(ctx, LogRequest{Limit: len(serviceLogRecord(1, ""))})
		if err != nil || len(page.Items) != 1 {
			t.Fatalf("Read = %+v, %v, want record 1 alone", page, err)
		}
		if err := os.Remove(filepath.Join(logDir, "deepflow-20270101-120000.log")); err != nil {
			t.Fatal(err)
		}
		items, _ := serviceLogReadAll(t, ctx, l, LogRequest{From: page.Next, Limit: 1 << 20})
		if got, want := serviceLogNumbers(t, items), []int{-1, 3, 4, 5}; !slices.Equal(got, want) {
			t.Errorf("records = %v, want %v", got, want)
		}
		if gap := items[0]; gap.Position != "" || gap.Record != nil || gap.Truncated {
			t.Errorf("gap item = %+v, want Gap alone", gap)
		}
	})

	t.Run("record longer than limit", func(t *testing.T) {
		dataDir, logDir := serviceLogSetup(t)
		long := serviceLogRecord(2, `,"pad":"`+strings.Repeat("x", 200)+`"`)
		serviceLogWrite(t, logDir, "deepflow.log", time.Time{}, serviceLogRecord(1, ""), long, serviceLogRecord(3, ""))
		limit := len(serviceLogRecord(1, "")) + 5
		var pages [][]LogItem
		req := LogRequest{Limit: limit}
		for {
			page, err := NewServiceLog(dataDir).Read(ctx, req)
			if err != nil || len(pages) > 5 {
				t.Fatalf("Read = %v after %d pages", err, len(pages))
			}
			pages = append(pages, page.Items)
			if page.AtEnd {
				break
			}
			req.From = page.Next
		}
		if len(pages) != 3 || len(pages[0]) != 1 || len(pages[1]) != 1 || len(pages[2]) != 1 {
			t.Fatalf("pages = %+v, want three pages of one record each", pages)
		}
		if cut := pages[1][0]; !cut.Truncated || string(cut.Record) != long[:limit] {
			t.Errorf("long record = %q, truncated %v, want its first %d bytes, truncated", cut.Record, cut.Truncated, limit)
		}
		if pages[0][0].Truncated || pages[2][0].Truncated {
			t.Errorf("short records marked truncated: %+v", pages)
		}
	})

	t.Run("scan limit", func(t *testing.T) {
		dataDir, logDir := serviceLogSetup(t)
		var lines []string
		for n := 1; n <= 10; n++ {
			lines = append(lines, serviceLogRecord(n, ""))
		}
		lines = append(lines, strings.Replace(serviceLogRecord(11, ""), `"module":"test"`, `"module":"wanted"`, 1))
		serviceLogWrite(t, logDir, "deepflow.log", time.Time{}, lines...)
		l := NewServiceLog(dataDir)
		l.scanLimit = 3 * int64(len(lines[0])+1)
		page, err := l.Read(ctx, LogRequest{Limit: 1 << 20, Module: "wanted"})
		if err != nil || len(page.Items) != 0 || page.AtEnd || page.Next == "" {
			t.Fatalf("Read = %+v, %v, want an empty page short of the end with a next position", page, err)
		}
		l.scanLimit = serviceLogScanLimit
		items, _ := serviceLogReadAll(t, ctx, l, LogRequest{From: page.Next, Limit: 1 << 20})
		if got := serviceLogNumbers(t, items); len(got) != 8 || got[0] != 4 {
			t.Errorf("records after the first page = %v, want 4 to 11", got)
		}
		l.scanLimit = 3 * int64(len(lines[0])+1)
		items, _ = serviceLogReadAll(t, ctx, l, LogRequest{Limit: 1 << 20, Module: "wanted"})
		if got := serviceLogNumbers(t, items); !slices.Equal(got, []int{11}) {
			t.Errorf("records = %v, want [11]", got)
		}
	})

	t.Run("invalid position", func(t *testing.T) {
		dataDir, logDir := serviceLogSetup(t)
		l := NewServiceLog(dataDir)
		serviceLogWrite(t, logDir, "deepflow.log", time.Time{}, serviceLogRecord(1, ""), serviceLogRecord(2, ""))
		items, page := serviceLogReadAll(t, ctx, l, wide)
		second, err := parseServiceLogPosition(items[1].Position)
		if err != nil {
			t.Fatal(err)
		}
		end, err := parseServiceLogPosition(page.Next)
		if err != nil {
			t.Fatal(err)
		}
		key := second.key
		for _, from := range []string{
			"x", "nodot", key + ".", key + ".-1", key + ".01", key + ".+1", strings.ToUpper(key) + ".0",
			key[:30] + ".0", key + "0.0", strings.Repeat("a", 65), key + ".0.0",
			serviceLogPosition{key: key, offset: second.offset + 1}.String(),
			serviceLogPosition{key: key, offset: end.offset + 1}.String(),
		} {
			if _, err := l.Read(ctx, LogRequest{From: from, Limit: 1 << 20}); !errors.Is(err, ErrInvalidPosition) {
				t.Errorf("Read from %q = %v, want ErrInvalidPosition", from, err)
			}
		}
	})

	t.Run("invalid request", func(t *testing.T) {
		dataDir, _ := serviceLogSetup(t)
		for _, req := range []LogRequest{
			{Limit: 0},
			{Limit: -1},
			{Limit: 1, Since: serviceLogBase0.Add(time.Second), Until: serviceLogBase0},
		} {
			if _, err := NewServiceLog(dataDir).Read(ctx, req); !errors.Is(err, ErrInvalidLogRequest) {
				t.Errorf("Read(%+v) = %v, want ErrInvalidLogRequest", req, err)
			}
		}
	})
}

// TestServiceLogFilters checks the time, module and text filters alone and
// combined, and how they treat records without the fields.
func TestServiceLogFilters(t *testing.T) {
	ctx := serviceLogContext(t)
	dataDir, logDir := serviceLogSetup(t)
	exec := func(n int, extra string) string {
		return strings.Replace(serviceLogRecord(n, extra), `"module":"test"`, `"module":"exec"`, 1)
	}
	lines := []string{
		exec(1, `,"run":"run-42"`),
		serviceLogRecord(2, ""),
		exec(3, `,"run":"run-42"`),
		exec(4, ""),
		`{"level":"INFO","msg":"no time","module":"exec","n":5}`,
		"plain text about run-42",
		`{"time":"yesterday","level":"INFO","msg":"bad time","module":"test","n":7}`,
	}
	serviceLogWrite(t, logDir, "deepflow.log", time.Time{}, lines...)
	at := func(n int) time.Time { return serviceLogBase0.Add(time.Duration(n) * time.Second) }
	for name, c := range map[string]struct {
		req  LogRequest
		want []int
	}{
		"none":     {LogRequest{}, []int{0, 1, 2, 3, 4, 5, 6}},
		"since":    {LogRequest{Since: at(2)}, []int{1, 2, 3}},
		"until":    {LogRequest{Until: at(3)}, []int{0, 1}},
		"range":    {LogRequest{Since: at(2), Until: at(4)}, []int{1, 2}},
		"empty":    {LogRequest{Since: at(2), Until: at(2)}, nil},
		"module":   {LogRequest{Module: "exec"}, []int{0, 2, 3, 4}},
		"contains": {LogRequest{Contains: "run-42"}, []int{0, 2, 5}},
		"all":      {LogRequest{Since: at(1), Until: at(4), Module: "exec", Contains: "run-42"}, []int{0, 2}},
	} {
		c.req.Limit = 1 << 20
		items, _ := serviceLogReadAll(t, ctx, NewServiceLog(dataDir), c.req)
		var got []int
		for _, item := range items {
			got = append(got, slices.Index(lines, string(item.Record)))
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: lines = %v, want %v", name, got, c.want)
		}
	}
}

// TestServiceLogTenant checks that a reader sees its own tenant's records and
// those of no tenant, and needs a tenant in its context.
func TestServiceLogTenant(t *testing.T) {
	dataDir, logDir := serviceLogSetup(t)
	serviceLogWrite(t, logDir, "deepflow.log", time.Time{},
		serviceLogRecord(1, `,"tenant_id":"t_one"`),
		serviceLogRecord(2, `,"tenant_id":"t_two"`),
		serviceLogRecord(3, ""),
		`{"msg":"cut","tenant_id":"t_two",`,
	)
	l := NewServiceLog(dataDir)
	for id, want := range map[tenant.ID][]int{"t_one": {1, 3}, "t_two": {2, 3}} {
		items, _ := serviceLogReadAll(t, tenanttest.Enter(t, context.Background(), id), l, LogRequest{Limit: 1 << 20})
		if got := serviceLogNumbers(t, items); !slices.Equal(got, want) {
			t.Errorf("tenant %s: records = %v, want %v", id, got, want)
		}
	}
	_, err := l.Read(context.Background(), LogRequest{Limit: 1 << 20})
	if err == nil || errors.Is(err, ErrInvalidPosition) || errors.Is(err, ErrInvalidLogRequest) ||
		!errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("Read without a tenant = %v, want an error wrapping tenant.ErrNoTenantInContext only", err)
	}
}

// TestServiceLogErrorsNameFilesByBaseName checks that no error of the reader
// carries the data directory: the errors reach assistant sessions, and a file
// is named by its base name alone.
func TestServiceLogErrorsNameFilesByBaseName(t *testing.T) {
	ctx := serviceLogContext(t)
	wide := LogRequest{Limit: 1 << 20}
	noDir := func(t *testing.T, err error, dataDir string) {
		t.Helper()
		if err == nil {
			t.Fatal("error = nil")
		}
		if strings.Contains(err.Error(), dataDir) {
			t.Errorf("error %q carries the data directory %q", err, dataDir)
		}
	}

	t.Run("position past the end", func(t *testing.T) {
		dataDir, logDir := serviceLogSetup(t)
		serviceLogWrite(t, logDir, "deepflow.log", time.Time{}, serviceLogRecord(1, ""))
		_, page := serviceLogReadAll(t, ctx, NewServiceLog(dataDir), wide)
		end, err := parseServiceLogPosition(page.Next)
		if err != nil {
			t.Fatal(err)
		}
		from := serviceLogPosition{key: end.key, offset: end.offset + 1}.String()
		_, err = NewServiceLog(dataDir).Read(ctx, LogRequest{From: from, Limit: 1 << 20})
		if !errors.Is(err, ErrInvalidPosition) {
			t.Fatalf("Read = %v, want ErrInvalidPosition", err)
		}
		noDir(t, err, dataDir)
		if !strings.Contains(err.Error(), "deepflow.log") {
			t.Errorf("error %q does not name deepflow.log", err)
		}
	})

	t.Run("position off a record boundary", func(t *testing.T) {
		dataDir, logDir := serviceLogSetup(t)
		serviceLogWrite(t, logDir, "deepflow-20270101-120000.log", serviceLogBase0, serviceLogRecord(1, ""), serviceLogRecord(2, ""))
		items, _ := serviceLogReadAll(t, ctx, NewServiceLog(dataDir), wide)
		first, err := parseServiceLogPosition(items[0].Position)
		if err != nil {
			t.Fatal(err)
		}
		from := serviceLogPosition{key: first.key, offset: first.offset + 1}.String()
		_, err = NewServiceLog(dataDir).Read(ctx, LogRequest{From: from, Limit: 1 << 20})
		if !errors.Is(err, ErrInvalidPosition) {
			t.Fatalf("Read = %v, want ErrInvalidPosition", err)
		}
		noDir(t, err, dataDir)
		if !strings.Contains(err.Error(), "deepflow-20270101-120000.log") {
			t.Errorf("error %q does not name the archive", err)
		}
	})

	t.Run("position of a deleted file", func(t *testing.T) {
		dataDir, logDir := serviceLogSetup(t)
		serviceLogWrite(t, logDir, "deepflow-20270101-120000.log", serviceLogBase0, serviceLogRecord(1, ""))
		items, _ := serviceLogReadAll(t, ctx, NewServiceLog(dataDir), wide)
		if err := os.Remove(filepath.Join(logDir, "deepflow-20270101-120000.log")); err != nil {
			t.Fatal(err)
		}
		page, err := NewServiceLog(dataDir).Read(ctx, LogRequest{From: items[0].Position, Limit: 1 << 20})
		if err != nil || len(page.Items) != 1 || !page.Items[0].Gap {
			t.Fatalf("Read = %+v, %v, want a gap alone", page, err)
		}
	})

	t.Run("unreadable log directory", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("permissions do not bind root")
		}
		dataDir, logDir := serviceLogSetup(t)
		serviceLogWrite(t, logDir, "deepflow.log", time.Time{}, serviceLogRecord(1, ""))
		if err := os.Chmod(logDir, 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(logDir, 0o700) })
		_, err := NewServiceLog(dataDir).Read(ctx, wide)
		if !errors.Is(err, fs.ErrPermission) {
			t.Fatalf("Read = %v, want a permission error", err)
		}
		noDir(t, err, dataDir)
	})

	t.Run("failure reading an open file", func(t *testing.T) {
		dataDir, logDir := serviceLogSetup(t)
		serviceLogWrite(t, logDir, "deepflow.log", time.Time{}, serviceLogRecord(1, ""), serviceLogRecord(2, ""))
		files, err := NewServiceLog(dataDir).open()
		if err != nil || len(files) != 1 {
			t.Fatalf("open = %d files, %v", len(files), err)
		}
		closeServiceLogFiles(files)
		f := &files[0]

		err = f.check(1)
		if !errors.Is(err, os.ErrClosed) {
			t.Fatalf("check = %v, want a closed file error", err)
		}
		noDir(t, err, dataDir)
		if !strings.Contains(err.Error(), "deepflow.log") {
			t.Errorf("error %q does not name deepflow.log", err)
		}

		s := &serviceLogScan{req: wide, tenant: "t_one", budget: serviceLogScanLimit, hold: serviceLogScanLimit + 1, room: wide.Limit}
		_, err = s.file(f, 0)
		if !errors.Is(err, os.ErrClosed) {
			t.Fatalf("file = %v, want a closed file error", err)
		}
		noDir(t, err, dataDir)
		if !strings.Contains(err.Error(), "deepflow.log") {
			t.Errorf("error %q does not name deepflow.log", err)
		}
	})
}

// TestServiceLogListsArchivesInWriteOrder checks that the files are listed in
// the order speed's log.ArchivesInWriteOrder gives and read in that order,
// where the names alone would give another: the clock was set back between the
// first two archives, and the numbers run past 9.
func TestServiceLogListsArchivesInWriteOrder(t *testing.T) {
	dataDir, logDir := serviceLogSetup(t)
	archives := []struct {
		name string
		mod  time.Duration
	}{
		{"deepflow-20270101-130000.log", 0},
		{"deepflow-20270101-120500.log", time.Second},
		{"deepflow-20270101-120500-2.log", 2 * time.Second},
		{"deepflow-20270101-120500-10.log", 3 * time.Second},
		{"deepflow-20270101-120500-1.log", 4 * time.Second},
	}
	for i, a := range archives {
		serviceLogWrite(t, logDir, a.name, serviceLogBase0.Add(a.mod), serviceLogRecord(i+1, ""))
	}
	serviceLogWrite(t, logDir, "deepflow.log", time.Time{}, serviceLogRecord(len(archives)+1, ""))

	paths, err := log.ArchivesInWriteOrder(ServiceLogFile(dataDir))
	if err != nil {
		t.Fatal(err)
	}
	want := make([]string, 0, len(archives)+1)
	for _, a := range archives {
		want = append(want, a.name)
	}
	want = append(want, "deepflow.log")
	names, err := NewServiceLog(dataDir).list()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(names, want) {
		t.Errorf("listed %v, want %v", names, want)
	}
	for i, path := range paths {
		if filepath.Base(path) != want[i] {
			t.Errorf("speed lists %s at %d, want %s", filepath.Base(path), i, want[i])
		}
	}
	items, _ := serviceLogReadAll(t, serviceLogContext(t), NewServiceLog(dataDir), LogRequest{Limit: 1 << 20})
	if got, want := serviceLogNumbers(t, items), []int{1, 2, 3, 4, 5, 6}; !slices.Equal(got, want) {
		t.Errorf("records = %v, want %v", got, want)
	}
}
