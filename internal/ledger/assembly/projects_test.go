package assembly_test

import (
	"context"
	"errors"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/ledger/assembly"
)

type projectSource struct {
	result external.Project
	err    error
	gotTx  *gorm.DB
	gotID  ids.ProjectID
}

func (s *projectSource) Project(_ context.Context, tx *gorm.DB, id ids.ProjectID) (external.Project, error) {
	s.gotTx, s.gotID = tx, id
	return s.result, s.err
}

func TestProjectsAdapter(t *testing.T) {
	errSource := errors.New("source failed")
	for _, c := range []struct {
		name    string
		src     projectSource
		want    bool
		wantErr error
	}{
		{name: "confirmed", src: projectSource{result: external.Project{ID: "project-p"}}, want: true},
		{name: "pending", src: projectSource{result: external.Project{ID: "project-p", Pending: true}}},
		{name: "unknown", src: projectSource{err: external.ErrProjectNotFound}},
		{name: "source error", src: projectSource{err: errSource}, wantErr: errSource},
	} {
		t.Run(c.name, func(t *testing.T) {
			tx := &gorm.DB{}
			got, err := assembly.NewProjects(&c.src).Registered(context.Background(), tx, "project-p")
			if got != c.want || !errors.Is(err, c.wantErr) || (c.wantErr == nil && err != nil) {
				t.Errorf("Registered = %v, %v; want %v, %v", got, err, c.want, c.wantErr)
			}
			if c.src.gotTx != tx || c.src.gotID != "project-p" {
				t.Errorf("source called with tx %p and id %q, want %p and project-p", c.src.gotTx, c.src.gotID, tx)
			}
		})
	}
}
