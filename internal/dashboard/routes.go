package dashboard

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/http"
)

// Where the dashboard routes live: the API root is "/"+APIPrefix+"/"+APIVersion.
const (
	APIPrefix  = "api"
	APIVersion = "v1"
)

// ErrRouteRefused is wrapped by the error Routes.Add returns for a route that
// breaks the registry's rules.
var ErrRouteRefused = errors.New("dashboard: route refused")

var routeIDPattern = regexp.MustCompile(`^dashboard_[a-z][a-z0-9_]*$`)

// Route is one operation of the dashboard with its handler.
type Route struct {
	Operation http.Declared
	Handler   gin.HandlerFunc
}

// Routes collects the routes of the dashboard's operations, so the module's
// assembly mounts them all without enumerating them. The zero value is usable and safe
// for concurrent use.
//
// Every route must be public: the browser listener has no gate and resolves
// each request to the single tenant, and a route is never exported as a tool.
type Routes struct {
	mu     sync.Mutex
	routes []Route
}

// Add registers the routes. A refused route makes the whole call add nothing;
// the error wraps ErrRouteRefused and names the route.
func (r *Routes) Add(rs ...Route) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	ids := make(map[string]bool, len(r.routes)+len(rs))
	endpoints := make(map[string]bool, len(r.routes)+len(rs))
	for _, have := range r.routes {
		d := have.Operation.Descriptor()
		ids[d.ID] = true
		endpoints[d.Method+" "+d.Path] = true
	}
	for i, route := range rs {
		d, err := checkRoute(i, route)
		if err != nil {
			return err
		}
		endpoint := d.Method + " " + d.Path
		if ids[d.ID] {
			return refuse(d.ID, "the ID is already registered")
		}
		if endpoints[endpoint] {
			return refuse(d.ID, "the method and path "+endpoint+" are already registered")
		}
		ids[d.ID] = true
		endpoints[endpoint] = true
	}
	r.routes = append(r.routes, rs...)
	return nil
}

// All returns the registered routes sorted by operation ID.
func (r *Routes) All() []Route {
	r.mu.Lock()
	out := slices.Clone(r.routes)
	r.mu.Unlock()
	slices.SortFunc(out, func(a, b Route) int {
		return strings.Compare(a.Operation.Descriptor().ID, b.Operation.Descriptor().ID)
	})
	return out
}

func refuse(name, reason string) error {
	return fmt.Errorf("%w: %s: %s", ErrRouteRefused, name, reason)
}

func checkRoute(i int, route Route) (d http.OperationDescriptor, err error) {
	name := fmt.Sprintf("route %d", i)
	if route.Operation == nil {
		return d, refuse(name, "no operation")
	}
	defer func() {
		if p := recover(); p != nil {
			err = refuse(name, fmt.Sprint("the operation does not describe itself: ", p))
		}
	}()
	d = route.Operation.Descriptor()
	name = d.ID
	switch {
	case route.Handler == nil:
		return d, refuse(name, "no handler")
	case !routeIDPattern.MatchString(d.ID):
		return d, refuse(name, "the ID does not match "+routeIDPattern.String())
	case d.Access != http.AccessPublic:
		return d, refuse(name, "the operation is not public")
	case d.Tool != nil:
		return d, refuse(name, "the operation is exported as a tool")
	case d.Path != "/conversations" &&
		!strings.HasPrefix(d.Path, "/conversations/") &&
		!strings.HasPrefix(d.Path, "/dashboard/"):
		return d, refuse(name, "the path "+d.Path+" is not under /dashboard/ or /conversations")
	}
	return d, nil
}
