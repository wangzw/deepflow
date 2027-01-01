package query

import (
	"errors"
	"fmt"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// Config is what New needs.
type Config struct {
	// Store reads train's tables; required.
	Store store.ReadRepository
}

// Queries has the query methods of train.Reader that read records only. Each
// runs its reads in the caller's tx, or in read-only transactions the store
// opens when tx is nil, and writes nothing. It holds no state besides its
// configuration and is safe for concurrent use.
type Queries struct {
	store store.ReadRepository
}

var errNilStore = errors.New("train query: Config.Store is nil")

// New returns the queries on c, or an error naming Config.Store when it is
// nil.
func New(c Config) (*Queries, error) {
	if c.Store == nil {
		return nil, errNilStore
	}
	return &Queries{store: c.Store}, nil
}

// checkFilter returns an error wrapping train.ErrInvalidRequest that names
// each malformed field of f.
func checkFilter(f train.Filter) error {
	var bad []string
	if _, err := ids.Parse[ids.ProjectID](string(f.Project)); err != nil {
		bad = append(bad, "Filter.Project is not a canonical identifier")
	}
	if !f.Since.IsZero() && !f.Until.IsZero() && f.Since.After(f.Until) {
		bad = append(bad, "Filter.Since is after Filter.Until")
	}
	if len(bad) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s", train.ErrInvalidRequest, strings.Join(bad, "; "))
}
