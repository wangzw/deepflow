package ledgerdbtest_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/changelog"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/ledger/internal/ledgerdbtest"
	"github.com/wangzw/deepflow/internal/ledger/internal/pipeline"
)

// TestFixtureServesLedgerStream checks the ledger's stream declaration and that
// the fixture, opened with foreign keys on, serves appends to that stream and
// reads of them by position and by key.
func TestFixtureServesLedgerStream(t *testing.T) {
	if pipeline.StreamName != "ledger.changes" {
		t.Fatalf("StreamName = %q, want ledger.changes", pipeline.StreamName)
	}
	stream := pipeline.Stream()
	if want := (changelog.Stream{Name: pipeline.StreamName}); stream != want {
		t.Fatalf("Stream() = %+v, want %+v", stream, want)
	}
	wantRequires := []core.Requirement{{Token: (*changelog.Log)(nil)}, {Token: (*changelog.KeyReader)(nil)}}
	if got := pipeline.Requires(); !slices.Equal(got, wantRequires) {
		t.Fatalf("Requires() = %#v, want %#v", got, wantRequires)
	}

	f := ledgerdbtest.Open(t, []changelog.Stream{stream})
	var foreignKeys int
	if err := f.DB.Raw("PRAGMA foreign_keys").Scan(&foreignKeys).Error; err != nil || foreignKeys != 1 {
		t.Fatalf("PRAGMA foreign_keys = %d, %v; want 1", foreignKeys, err)
	}

	rec := changelog.Record{
		Kind: "item-created", Key: "tenant-a/project-a", Tenant: "tenant-a",
		Data: json.RawMessage(`{"item":"item-1"}`),
	}
	var pos int64
	err := db.Transact(context.Background(), f.DB, func(_ context.Context, tx *gorm.DB) error {
		var err error
		if pos, err = f.Log.Append(tx, pipeline.StreamName, rec); err != nil {
			return err
		}
		page, err := f.Log.Read(tx, pipeline.StreamName, pos-1, 1)
		if err != nil {
			return err
		}
		if len(page.Entries) != 1 || page.Entries[0].Position != pos || page.Entries[0].Key != rec.Key {
			return fmt.Errorf("Read in the appending transaction = %+v, want the entry at %d", page.Entries, pos)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("appending: %v", err)
	}

	page, err := f.Keys.ReadByKey(f.DB, pipeline.StreamName, rec.Key, 0, 10)
	if err != nil {
		t.Fatalf("ReadByKey: %v", err)
	}
	if len(page.Entries) != 1 {
		t.Fatalf("ReadByKey after commit = %+v, want one entry", page.Entries)
	}
	got := page.Entries[0]
	if got.Position != pos || got.Kind != rec.Kind || got.Key != rec.Key || got.Tenant != rec.Tenant ||
		string(got.Data) != string(rec.Data) {
		t.Fatalf("ReadByKey after commit = %+v, want %+v at %d", got, rec, pos)
	}
	other, err := f.Keys.ReadByKey(f.DB, pipeline.StreamName, "tenant-a/project-b", 0, 10)
	if err != nil || len(other.Entries) != 0 {
		t.Fatalf("ReadByKey of another key = %+v, %v; want no entry", other.Entries, err)
	}
}
