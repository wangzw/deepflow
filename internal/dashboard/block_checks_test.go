package dashboard

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
)

// checkReaderContract checks what every block reader guarantees, reading with
// req: without a tenant Read returns tenant.ErrNoTenantInContext itself; Name
// is name and the value's Block equals it; the value leaves no list nil and
// holds every time in UTC; its encoding decodes strictly into
// NewBlockValue(name) and encodes back to the same bytes; two reads, and a
// read over the facts in reverse order, encode identically; with a nil tx the
// ports get one non-nil transaction, and with a caller's transaction they get
// that one.
//
// build returns a new reader on db over fakes that hold the test's facts, in
// reverse order when reversed is true, and a function listing the tx of every
// port call those fakes have received so far.
func checkReaderContract(t *testing.T, name BlockName, req ReadRequest,
	build func(t *testing.T, db *gorm.DB, reversed bool) (BlockReader, func() []*gorm.DB),
) {
	t.Helper()
	handle := sqlitetest.Open(t).DB()
	ctx := inTenant(t)
	r, seen := build(t, handle, false)

	var visit func(v reflect.Value, path string)
	visit = func(v reflect.Value, path string) {
		switch v.Kind() {
		case reflect.Pointer, reflect.Interface:
			if !v.IsNil() {
				visit(v.Elem(), path)
			}
		case reflect.Slice:
			if v.IsNil() {
				t.Errorf("%s is a nil list", path)
			}
			for i := range v.Len() {
				visit(v.Index(i), path+"[]")
			}
		case reflect.Struct:
			if tm, ok := v.Interface().(time.Time); ok {
				if tm.Location() != time.UTC {
					t.Errorf("%s = %v is not in UTC", path, tm)
				}
				return
			}
			for i := range v.NumField() {
				if f := v.Type().Field(i); f.IsExported() {
					visit(v.Field(i), path+"."+f.Name)
				}
			}
		default:
		}
	}

	if _, err := r.Read(context.Background(), nil, req); !errors.Is(err, tenant.ErrNoTenantInContext) || errors.Unwrap(err) != nil {
		t.Errorf("Read without a tenant: error %v, want tenant.ErrNoTenantInContext itself", err)
	}
	if r.Name() != name {
		t.Fatalf("Name() = %q, want %q", r.Name(), name)
	}

	read := func(tx *gorm.DB) ([]byte, []*gorm.DB) {
		t.Helper()
		before := len(seen())
		v, err := r.Read(ctx, tx, req)
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		if v == nil || v.Block() != name {
			t.Fatalf("Read returned %#v, want a value of block %q", v, name)
		}
		visit(reflect.ValueOf(v), string(name))
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		return raw, seen()[before:]
	}

	first, txs := read(nil)
	if len(txs) == 0 {
		t.Fatal("Read with a nil tx called no port")
	}
	for _, tx := range txs {
		if tx == nil {
			t.Fatal("Read with a nil tx passed a nil tx to a port")
		}
		if tx.Statement.ConnPool != txs[0].Statement.ConnPool {
			t.Fatal("Read with a nil tx used more than one transaction")
		}
	}

	decoded, ok := NewBlockValue(name)
	if !ok {
		t.Fatalf("NewBlockValue(%q) refused", name)
	}
	if err := strictDecode(first, decoded); err != nil {
		t.Fatalf("decode into %T: %v\n%s", decoded, err, first)
	}
	if again, err := json.Marshal(decoded); err != nil || !bytes.Equal(again, first) {
		t.Errorf("re-encoding gives %s (error %v), want %s", again, err, first)
	}

	if second, _ := read(nil); !bytes.Equal(second, first) {
		t.Errorf("a second read gives\n%s\nwant\n%s", second, first)
	}

	if err := dbtx.ReadOnly(ctx, handle, nil, func(caller *gorm.DB) error {
		given, txs := read(caller)
		if !bytes.Equal(given, first) {
			t.Errorf("a read in the caller's transaction gives\n%s\nwant\n%s", given, first)
		}
		for _, tx := range txs {
			if tx == nil || tx.Statement.ConnPool != caller.Statement.ConnPool {
				t.Error("a port did not get the caller's transaction")
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("caller's transaction: %v", err)
	}

	r, seen = build(t, handle, true)
	if reversed, _ := read(nil); !bytes.Equal(reversed, first) {
		t.Errorf("a read over the facts in reverse order gives\n%s\nwant\n%s", reversed, first)
	}
}

// blockSampleReader reads the projects block through the label ports, the
// way the block readers are built, so that checkReaderContract can be run on
// a reader that keeps the contract.
type blockSampleReader struct {
	db       *gorm.DB
	projects ProjectsPort
	labeler  *Labeler
}

func (blockSampleReader) Name() BlockName { return BlockProjects }

func (r blockSampleReader) Read(ctx context.Context, tx *gorm.DB, _ ReadRequest) (BlockValue, error) {
	if err := checkTenant(ctx); err != nil {
		return nil, err
	}
	out := ProjectsBlock{Projects: []Project{}}
	err := readIn(ctx, r.db, tx, func(tx *gorm.DB) error {
		ps, err := r.projects.Projects(ctx, tx)
		if err != nil {
			return err
		}
		need := &LabelNeed{}
		for _, p := range ps {
			need.Object(ObjectRef{Kind: ObjectProject, ID: string(p.ID)})
		}
		labels, err := r.labeler.Resolve(ctx, tx, need)
		if err != nil {
			return err
		}
		for _, p := range ps {
			out.Projects = append(out.Projects, Project{ID: p.ID, Name: labels.Object(ObjectRef{Kind: ObjectProject, ID: string(p.ID)}).Title})
		}
		return nil
	})
	if err != nil {
		return nil, blockError(BlockProjects, err)
	}
	slices.SortFunc(out.Projects, func(a, b Project) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
	})
	return out, nil
}

// TestReaderContractAcceptsSampleReader checks that checkReaderContract and
// the label fakes pass a reader that keeps the contract.
func TestReaderContractAcceptsSampleReader(t *testing.T) {
	checkReaderContract(t, BlockProjects, ReadRequest{Project: "p1"},
		func(t *testing.T, db *gorm.DB, reversed bool) (BlockReader, func() []*gorm.DB) {
			p := newFakeLabelPorts()
			p.projects.projects = []Project{{ID: "p2", Name: "Beta"}, {ID: "p3", Name: "Alpha"}, {ID: "p1", Name: "Alpha"}}
			if reversed {
				p.reverse()
			}
			return blockSampleReader{db: db, projects: p.projects, labeler: p.labeler(t)}, p.txs
		})
}
