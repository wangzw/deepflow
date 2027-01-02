package assembly

import (
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/intake"
)

func TestAdapterErrorsHideCause(t *testing.T) {
	path := &fs.PathError{Op: "open", Path: "/home/u/secret/state.db", Err: fs.ErrPermission}
	cause := fmt.Errorf("intake: database is locked: %w", path)
	for _, tc := range []struct {
		name string
		err  error
		text string
		is   error
	}{
		{"failure", failure("intake", "list conversations", cause), "dashboard: intake: list conversations", nil},
		{"mapped", mapped(dashboard.ErrConversationNotFound, cause), dashboard.ErrConversationNotFound.Error(), dashboard.ErrConversationNotFound},
		{"invalid", invalid(fmt.Errorf("%w: limit: 0, want 1 to 200", intake.ErrInvalidRequest)), dashboard.ErrInvalidRequest.Error() + ": limit: 0, want 1 to 200", dashboard.ErrInvalidRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.err.Error() != tc.text {
				t.Errorf("Error() = %q, want %q", tc.err.Error(), tc.text)
			}
			if tc.is != nil && !errors.Is(tc.err, tc.is) {
				t.Errorf("%q does not match %q", tc.err, tc.is)
			}
		})
	}
	for _, err := range []error{
		failure("intake", "list conversations", cause),
		mapped(dashboard.ErrConversationNotFound, cause),
	} {
		for _, leak := range []string{"/home/u/secret", "database is locked", "permission denied"} {
			if strings.Contains(err.Error(), leak) {
				t.Errorf("Error() = %q shows %q", err.Error(), leak)
			}
		}
		var pe *fs.PathError
		if !errors.Is(err, fs.ErrPermission) || !errors.As(err, &pe) || pe != path {
			t.Errorf("%q does not reach its cause", err)
		}
	}
}

func TestAdapterFailureKeepsNoTenant(t *testing.T) {
	err := failure("intake", "list conversations", fmt.Errorf("lower: %w", tenant.ErrNoTenantInContext))
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("%q hides the missing tenant", err)
	}
}

func TestInvalidWithoutIntakeText(t *testing.T) {
	err := invalid(errors.New("something else"))
	if err.Error() != dashboard.ErrInvalidRequest.Error() || !errors.Is(err, dashboard.ErrInvalidRequest) {
		t.Errorf("invalid(other) = %q, want the dashboard sentinel alone", err)
	}
}
