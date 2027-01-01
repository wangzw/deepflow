package port

import (
	"fmt"
	"slices"
)

func validEnum[T ~string](v T, values []T) bool {
	return slices.Contains(values, v)
}

func parseEnum[T ~string](what, s string, values []T) (T, error) {
	v := T(s)
	if !validEnum(v, values) {
		return "", fmt.Errorf("%w: unknown %s %q", ErrInvalid, what, s)
	}
	return v, nil
}
