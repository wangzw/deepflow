package sqliteconn_test

import (
	"net/url"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/sqliteconn"
)

func TestOptionsCarryServiceSettings(t *testing.T) {
	if !strings.HasPrefix(sqliteconn.Options, "?") {
		t.Fatalf("Options must start with ?: %q", sqliteconn.Options)
	}
	q, err := url.ParseQuery(strings.TrimPrefix(sqliteconn.Options, "?"))
	if err != nil {
		t.Fatalf("Options is not a query string: %v", err)
	}
	pragmas := map[string]bool{}
	for _, p := range q["_pragma"] {
		pragmas[p] = true
	}
	for _, want := range []string{"busy_timeout(5000)", "journal_mode(WAL)", "foreign_keys(1)", "synchronous(FULL)"} {
		if !pragmas[want] {
			t.Errorf("pragma %s missing from %v", want, q["_pragma"])
		}
	}
	if got := q.Get("_txlock"); got != "immediate" {
		t.Errorf("_txlock = %q, want immediate", got)
	}
}
