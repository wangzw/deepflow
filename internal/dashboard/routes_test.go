package dashboard

import (
	"errors"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/http"
)

type routeIn struct{}

type routeOut struct{}

var okResponses = []http.Response{{Status: 200, Description: "ok"}}

func noop(*gin.Context) {}

func publicOp(id, method, path string) http.Declared {
	return http.NewOperation[routeIn, routeOut](id, method, path, "s", "d", nil, okResponses, http.Public())
}

func publicRoute(id, method, path string) Route {
	return Route{Operation: publicOp(id, method, path), Handler: noop}
}

func TestRoutesRefuseMisdeclared(t *testing.T) {
	tool := http.ExportTool(http.Tool{Servers: []string{"x"}})
	reply := http.NewReplyOperation[routeIn]("dashboard_reply", "GET", "/dashboard/reply", "s", "d", nil, okResponses, http.Public())
	cases := map[string]Route{
		"not public": {
			Operation: http.NewOperation[routeIn, routeOut]("dashboard_a", "GET", "/dashboard/a", "s", "d", nil, okResponses),
			Handler:   noop,
		},
		"exported as a tool": {
			Operation: http.NewOperation[routeIn, routeOut]("dashboard_a", "GET", "/dashboard/a", "s", "d", nil, okResponses, http.Public(), tool),
			Handler:   noop,
		},
		"no prefix":      publicRoute("stream", "GET", "/dashboard/a"),
		"dotted id":      publicRoute("dashboard_a.b", "GET", "/dashboard/a"),
		"upper case id":  publicRoute("dashboard_A", "GET", "/dashboard/a"),
		"path outside":   publicRoute("dashboard_a", "GET", "/ledger/a"),
		"near prefix":    publicRoute("dashboard_a", "GET", "/conversationsx"),
		"dashboard root": publicRoute("dashboard_a", "GET", "/dashboard"),
		"nil handler":    {Operation: publicOp("dashboard_a", "GET", "/dashboard/a")},
		"nil operation":  {Handler: noop},
		"reply not public": {
			Operation: http.NewReplyOperation[routeIn]("dashboard_a", "GET", "/dashboard/a", "s", "d", nil, okResponses),
			Handler:   noop,
		},
	}
	for name, route := range cases {
		var rs Routes
		err := rs.Add(route)
		if !errors.Is(err, ErrRouteRefused) {
			t.Errorf("%s: err = %v, want ErrRouteRefused", name, err)
		}
		if n := len(rs.All()); n != 0 {
			t.Errorf("%s: %d routes added", name, n)
		}
	}

	var rs Routes
	good := []Route{
		{Operation: reply, Handler: noop},
		publicRoute("dashboard_stream", "GET", "/dashboard/stream"),
		publicRoute("dashboard_conversation_create", "POST", "/conversations"),
		publicRoute("dashboard_conversation_say", "POST", "/conversations/:id/messages"),
	}
	if err := rs.Add(good...); err != nil {
		t.Fatalf("valid routes refused: %v", err)
	}
}

func TestRoutesRefuseDuplicates(t *testing.T) {
	var rs Routes
	if err := rs.Add(publicRoute("dashboard_a", "GET", "/dashboard/a")); err != nil {
		t.Fatal(err)
	}
	dups := map[string][]Route{
		"same ID earlier call":      {publicRoute("dashboard_a", "GET", "/dashboard/b")},
		"same endpoint earlier":     {publicRoute("dashboard_b", "GET", "/dashboard/a")},
		"same ID within call":       {publicRoute("dashboard_b", "GET", "/dashboard/b"), publicRoute("dashboard_b", "POST", "/dashboard/c")},
		"same endpoint within call": {publicRoute("dashboard_b", "GET", "/dashboard/b"), publicRoute("dashboard_c", "GET", "/dashboard/b")},
		"one bad route adds none": {
			publicRoute("dashboard_ok", "GET", "/dashboard/ok"),
			publicRoute("bad", "GET", "/dashboard/bad"),
		},
	}
	for name, batch := range dups {
		if err := rs.Add(batch...); !errors.Is(err, ErrRouteRefused) {
			t.Errorf("%s: err = %v, want ErrRouteRefused", name, err)
		}
		if n := len(rs.All()); n != 1 {
			t.Fatalf("%s: %d routes registered, want 1", name, n)
		}
	}
	if err := rs.Add(publicRoute("dashboard_a", "POST", "/dashboard/a")); !errors.Is(err, ErrRouteRefused) {
		t.Errorf("same ID, other method: err = %v", err)
	}
	if err := rs.Add(publicRoute("dashboard_b", "POST", "/dashboard/a")); err != nil {
		t.Errorf("same path, other method refused: %v", err)
	}
}

func TestRoutesAllSorted(t *testing.T) {
	var rs Routes
	if err := rs.Add(
		publicRoute("dashboard_c", "GET", "/dashboard/c"),
		publicRoute("dashboard_a", "GET", "/dashboard/a"),
	); err != nil {
		t.Fatal(err)
	}
	if err := rs.Add(publicRoute("dashboard_b", "GET", "/dashboard/b")); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range rs.All() {
		got = append(got, r.Operation.Descriptor().ID)
	}
	want := []string{"dashboard_a", "dashboard_b", "dashboard_c"}
	if len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("All = %v, want %v", got, want)
	}
}
