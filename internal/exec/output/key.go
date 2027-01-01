package output

import (
	"errors"
	"fmt"
	"path/filepath"
)

// ErrInvalidKey reports a Key component that cannot be a path element.
var ErrInvalidKey = errors.New("output: invalid key")

const maxComponent = 128

// Key names one output stream of one command.
type Key struct {
	Tenant, Command, Stream string
}

func validComponent(s string) bool {
	if len(s) < 1 || len(s) > maxComponent || s == "." || s == ".." {
		return false
	}
	for i := range len(s) {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '.', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
}

func (k Key) validate() error {
	for _, c := range []struct{ name, value string }{
		{"tenant", k.Tenant}, {"command", k.Command}, {"stream", k.Stream},
	} {
		if !validComponent(c.value) {
			return fmt.Errorf("%w: %s %q", ErrInvalidKey, c.name, c.value)
		}
	}
	return nil
}

// rel returns <tenant>/<command>/<stream>, the path of the stream file
// relative to the store root, after validating the key.
func (k Key) rel() (string, error) {
	if err := k.validate(); err != nil {
		return "", err
	}
	return filepath.Join(k.Tenant, k.Command, k.Stream), nil
}

// path returns <root>/<tenant>/<command>/<stream> after validating the key.
func (k Key) path(root string) (string, error) {
	rel, err := k.rel()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, rel), nil
}
