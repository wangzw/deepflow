package host

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	filesource "github.com/vislake/speed/pkg/config/source/file"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
)

const (
	serviceLogSpeedModule  = "host.servicelogtest"
	serviceLogSpeedRecords = 9000
	serviceLogSpeedFirst   = 100
)

// serviceLogSpeedDrive drives speed's configuration and log modules with a
// file output at ServiceLogFile(dataDir) and runs action with them.
func serviceLogSpeedDrive(t *testing.T, dataDir string, action func(context.Context, *core.Registry) error) {
	t.Helper()
	path, err := PrepareServiceLog(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	output := map[string]any{"to": "file", "format": "json", "path": path, "max-size-mb": 1, "max-files": 2, "max-age-days": 0}
	raw, err := json.Marshal(map[string]any{"log": map[string]any{"level": "info", "outputs": []any{output}}})
	if err != nil {
		t.Fatal(err)
	}
	document := filepath.Join(dataDir, "speed.json")
	if err = os.WriteFile(document, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	reg := core.New()
	for _, m := range []core.Module{config.Module(), jsonformat.Module(), filesource.Module(), log.Module()} {
		reg.Register(m)
	}
	var diag bytes.Buffer
	reader, err := config.LoadWith(ctx, reg, []string{"--config=file://" + document}, config.LoadOptions{Stderr: &diag})
	if err != nil {
		t.Fatalf("loading the document: %v\n%s", err, diag.String())
	}
	reg.Supply(reader, config.ModuleName)
	var names []string
	for _, m := range reg.Modules() {
		names = append(names, m.Name)
	}
	if err := reg.Drive(ctx, core.Drive{Depth: core.StageInit, Participants: names, Action: action}); err != nil {
		t.Fatalf("driving the registry: %v", err)
	}
}

// TestServiceLogFollowsSpeedRotation checks that reading, positions and gaps
// follow the rotation and pruning of speed's file output.
func TestServiceLogFollowsSpeedRotation(t *testing.T) {
	dataDir := t.TempDir()
	ctx := serviceLogContext(t)
	l := NewServiceLog(dataDir)
	wide := LogRequest{Limit: 1 << 20, Module: serviceLogSpeedModule}
	pad := strings.Repeat("x", 300)
	var early string
	serviceLogSpeedDrive(t, dataDir, func(driveCtx context.Context, reg *core.Registry) error {
		named, err := log.NamedFor(reg, serviceLogSpeedModule)
		if err != nil {
			return err
		}
		logger := log.FromContext(tenanttest.Enter(t, log.WithLogger(driveCtx, named), "t_one"))
		for n := 1; n <= serviceLogSpeedRecords; n++ {
			logger.Info("record", "n", n, "pad", pad)
			if n != serviceLogSpeedFirst {
				continue
			}
			page, err := l.Read(ctx, wide)
			if err != nil || len(page.Items) != serviceLogSpeedFirst {
				return fmt.Errorf("reading the first records: %d items, %w", len(page.Items), err)
			}
			early = page.Next
		}
		log.FromContext(tenanttest.Enter(t, log.WithLogger(driveCtx, named), "t_two")).Info("other tenant", "n", -2)
		return nil
	})

	entries, err := os.ReadDir(filepath.Join(dataDir, serviceLogDirName))
	if err != nil {
		t.Fatal(err)
	}
	var archives []string
	for _, entry := range entries {
		parsed, ok := parseServiceLogName(entry.Name())
		switch {
		case !ok:
			t.Errorf("speed left %s, which is neither the active file nor an archive", entry.Name())
		case !parsed.active:
			archives = append(archives, entry.Name())
		}
	}
	if len(archives) != 2 || len(entries) != 3 {
		t.Fatalf("log directory holds %d entries with archives %v, want the active file and 2 archives", len(entries), archives)
	}

	items, _ := serviceLogReadAll(t, ctx, l, wide)
	numbers := serviceLogNumbers(t, items)
	if len(numbers) == 0 || numbers[0] <= serviceLogSpeedFirst || numbers[len(numbers)-1] != serviceLogSpeedRecords {
		t.Fatalf("records run %v ... %v, want a run past the pruned records ending with %d",
			numbers[:min(3, len(numbers))], numbers[max(0, len(numbers)-3):], serviceLogSpeedRecords)
	}
	for i, n := range numbers {
		if n != numbers[0]+i {
			t.Fatalf("record %d is %d, want %d: the run is not contiguous", i, n, numbers[0]+i)
		}
	}
	for _, item := range items {
		var rec struct {
			Time     string `json:"time"`
			Module   string `json:"module"`
			TenantID string `json:"tenant_id"`
		}
		parseErr := json.Unmarshal(item.Record, &rec)
		_, timeErr := time.Parse(time.RFC3339Nano, rec.Time)
		if parseErr != nil || timeErr != nil || rec.Module != serviceLogSpeedModule || rec.TenantID != "t_one" {
			t.Fatalf("record %s lacks its time, module or tenant_id", item.Record)
		}
	}

	resumed, _ := serviceLogReadAll(t, ctx, l, LogRequest{From: early, Limit: 1 << 20, Module: serviceLogSpeedModule})
	if got := serviceLogNumbers(t, resumed); len(got) != len(numbers)+1 || got[0] != -1 || !slices.Equal(got[1:], numbers) {
		t.Errorf("from the early position: %d items starting %v, want a gap and then the %d retained records",
			len(got), got[:min(3, len(got))], len(numbers))
	}

	inside := items[10]
	page, err := l.Read(ctx, LogRequest{From: inside.Position, Limit: len(inside.Record), Module: serviceLogSpeedModule})
	if err != nil || len(page.Items) != 1 || string(page.Items[0].Record) != string(inside.Record) {
		t.Fatalf("Read from a position inside an archive = %+v, %v, want its record alone", page, err)
	}
	page, err = l.Read(ctx, LogRequest{From: page.Next, Limit: 1 << 20, Module: serviceLogSpeedModule})
	if err != nil || len(page.Items) == 0 {
		t.Fatalf("Read after it = %+v, %v", page, err)
	}
	if got := serviceLogNumbers(t, page.Items[:1]); got[0] != numbers[10]+1 {
		t.Errorf("record after %d is %d, want the next number", numbers[10], got[0])
	}
}
