package errclass_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"testing"

	"github.com/wangzw/deepflow/internal/base/errclass"
)

func TestOf(t *testing.T) {
	sentinel := errors.New("sentinel")
	known := []errclass.Named{
		{Err: fs.ErrNotExist, Name: "not-exist"},
		{Err: sentinel, Name: "sentinel"},
	}
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"nil", nil, ""},
		{"canceled", fmt.Errorf("x: %w", context.Canceled), "canceled"},
		{"deadline", fmt.Errorf("x: %w", context.DeadlineExceeded), "deadline"},
		{"known wrapped", fmt.Errorf("open /srv/secret/a: %w", sentinel), "sentinel"},
		{"first known wins", errors.Join(fs.ErrNotExist, sentinel), "not-exist"},
		{"unknown with path", errors.New("open /srv/secret/a: boom"), "failed"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := errclass.Of(c.err, known...); got != c.want {
				t.Fatalf("Of = %q, want %q", got, c.want)
			}
		})
	}
}

func TestOfCancelBeatsKnown(t *testing.T) {
	err := fmt.Errorf("%w: %w", context.Canceled, fs.ErrNotExist)
	if got := errclass.Of(err, errclass.Named{Err: fs.ErrNotExist, Name: "not-exist"}); got != "canceled" {
		t.Fatalf("Of = %q, want canceled", got)
	}
}
