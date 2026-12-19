package composition

import (
	"fmt"
	"net/http"
	"strings"

	"google.golang.org/grpc/metadata"
)

// App owns the router and the cross-cutting concerns that apply
// uniformly to every route in an HTTP server. Routes are registered with
// the verb methods ([App.Get], [App.Post], …), which take a URL pattern
// and return an [Endpoint] to chain unary gRPC calls on; App itself is an
// [http.Handler]:
//
//	app := composition.New(
//	    composition.WithMetadataForward("authorization"),
//	)
//	app.Get("/users/{id}").Call(users.GetUser,
//	    bind.PathString("id", func(req *pb.GetUserRequest, v string) { req.Id = v }),
//	)
//	http.ListenAndServe(":8080", app)
//
// The current cross-cutting concern is HTTP→gRPC metadata forwarding:
// copying selected HTTP request headers into the outgoing gRPC metadata
// so backend services see them. Such concerns live on App rather than
// per-route because they should apply uniformly across the service —
// endpoint-specific exceptions in this area usually indicate a bug, not
// a feature.
//
// To keep an existing router instead, register routes on it with the
// package-level [Call] and wrap it with [App.Handler].
type App struct {
	mux             *http.ServeMux
	metadataForward []string // canonical lowercase header names
	operations      []registeredOperation
}

// registeredOperation remembers a documented route, for [App.Operations].
type registeredOperation struct {
	method  string
	pattern string
	route   *Route
}

// AppOption configures an [App] at construction time.
type AppOption func(*App)

// New constructs an [App] with the given options.
func New(opts ...AppOption) *App {
	a := &App{mux: http.NewServeMux()}
	for _, opt := range opts {
		opt(a)
	}
	return a
}

// WithMetadataForward declares which HTTP request headers should be
// copied into outgoing gRPC metadata. Header names are matched
// case-insensitively. There is no wildcard — pass an explicit
// allowlist to avoid leaking unintended headers downstream.
//
// Multi-value headers preserve all values.
//
//	composition.New(
//	    composition.WithMetadataForward("authorization", "x-request-id"),
//	)
func WithMetadataForward(headers ...string) AppOption {
	return func(a *App) {
		for _, h := range headers {
			a.metadataForward = append(a.metadataForward, strings.ToLower(h))
		}
	}
}

// Get registers pattern for GET on the App's router and returns its
// [Endpoint]; the route's chain starts with [Endpoint.Call]:
//
//	app.Get("/users/{id}").Call(users.GetUser,
//	    bind.PathString("id", func(req *pb.GetUserRequest, v string) { req.Id = v }),
//	)
//
// pattern follows [http.ServeMux] syntax without the verb — it is
// prepended by the method. Registering the same verb and pattern twice
// panics, as it does with a plain [http.ServeMux].
func (a *App) Get(pattern string) *Endpoint { return a.endpoint(http.MethodGet, pattern) }

// Post registers pattern for POST. See [App.Get].
func (a *App) Post(pattern string) *Endpoint { return a.endpoint(http.MethodPost, pattern) }

// Put registers pattern for PUT. See [App.Get].
func (a *App) Put(pattern string) *Endpoint { return a.endpoint(http.MethodPut, pattern) }

// Patch registers pattern for PATCH. See [App.Get].
func (a *App) Patch(pattern string) *Endpoint { return a.endpoint(http.MethodPatch, pattern) }

// Delete registers pattern for DELETE. See [App.Get].
func (a *App) Delete(pattern string) *Endpoint { return a.endpoint(http.MethodDelete, pattern) }

// Endpoint is a verb and pattern registered on an [App], waiting for its
// chain: [Endpoint.Call] starts it, and every further Then / And / Map
// and route option extends the same route in place — there is no closing
// call to forget.
//
// An Endpoint left without a Call answers 500.
type Endpoint struct {
	app     *App
	verb    string
	pattern string
	route   *Route
}

func (a *App) endpoint(verb, pattern string) *Endpoint {
	e := &Endpoint{app: a, verb: verb, pattern: pattern}
	a.mux.Handle(verb+" "+pattern, e)
	return e
}

// Call starts the endpoint's chain with a unary gRPC client method. Req
// and Resp are inferred from the method value, exactly as with the
// package-level [Call]; the binders fill the request from the HTTP
// request. A single Call is a plain proxy route:
//
//	app.Get("/users/{id}").Call(users.GetUser,
//	    bind.PathString("id", func(req *pb.GetUserRequest, v string) { req.Id = v }),
//	).Map(func(ctx context.Context, u *pb.User) UserDTO { return toDTO(u) })
//
// A path binder naming a parameter absent from the pattern panics here —
// and in any later Then / And — rather than failing the first request.
// Calling Call twice on one Endpoint panics.
func (e *Endpoint) Call[Req, Resp any](method UnaryMethod[Req, Resp], binders ...Binder[Req]) *Chain1[*Resp] {
	if e.route != nil {
		panic(fmt.Sprintf("composition: route %q: Call was already used on this endpoint", e.verb+" "+e.pattern))
	}
	c := Call(method, binders...)
	e.route = c.Route
	e.app.register(e.verb, e.pattern, c.Route)
	return c
}

// ServeHTTP implements [http.Handler], so the pattern is taken on the
// router as soon as the Endpoint exists.
func (e *Endpoint) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if e.route == nil {
		writeError(w, http.StatusInternalServerError, ProblemDetails{
			Status: http.StatusInternalServerError,
			Title:  http.StatusText(http.StatusInternalServerError),
			Detail: "route " + e.verb + " " + e.pattern + " has no Call",
		})
		return
	}
	e.route.ServeHTTP(w, r)
}

// register validates a documented route's path binders against its
// pattern — for the calls it has and for those added later — and records
// it for [App.Operations].
func (a *App) register(verb, pattern string, rt *Route) {
	validatePathParams(verb, pattern, rt.spec().params)
	rt.onStep = func(s stepSpec) { validatePathParams(verb, pattern, s.params) }
	a.operations = append(a.operations, registeredOperation{method: verb, pattern: pattern, route: rt})
}

// validatePathParams panics at registration time when a path binder
// declares a parameter absent from the route pattern — a typo that would
// otherwise surface as a 400 on the first request, not at boot.
func validatePathParams(verb, pattern string, params []ParamSpec) {
	names := patternPathParams(pattern)
	for _, spec := range params {
		if spec.In != InPath {
			continue
		}
		if !names[spec.Name] {
			panic(fmt.Sprintf("composition: route %q: path binder %q has no matching {%s} segment in the pattern",
				verb+" "+pattern, spec.Name, spec.Name))
		}
	}
}

// patternPathParams extracts the {name} segments of a ServeMux pattern.
func patternPathParams(pattern string) map[string]bool {
	names := make(map[string]bool)
	for _, seg := range strings.Split(pattern, "/") {
		if len(seg) >= 2 && seg[0] == '{' && seg[len(seg)-1] == '}' {
			name := strings.TrimSuffix(seg[1:len(seg)-1], "...")
			if name != "" && name != "$" {
				names[name] = true
			}
		}
	}
	return names
}

// Operations returns a snapshot of the documented routes — chains started
// on an [Endpoint] and chains built with the package-level [Call] and
// registered via [App.Handle] — for documentation generators (see the
// openapi subpackage). [Aggregate] endpoints and arbitrary handlers are
// opaque and not included.
func (a *App) Operations() []OperationInfo {
	ops := make([]OperationInfo, 0, len(a.operations))
	for _, op := range a.operations {
		info := op.route.operationInfo()
		info.Method = op.method
		info.Pattern = op.pattern
		ops = append(ops, info)
	}
	return ops
}

// Handle registers an [http.Handler] on the App's router. Use it for
// [Aggregate] endpoints and anything else that is not a call chain;
// pattern carries the verb itself, as [http.ServeMux] expects.
//
//	app.Handle("GET /feed/{user_id}", composition.Aggregate(feed))
//
// A chain built with the package-level [Call] and registered with a verb
// gets the same boot-time path binder validation as the verb methods and
// appears in [App.Operations].
func (a *App) Handle(pattern string, h http.Handler) {
	if rt, ok := h.(routed); ok {
		if verb, path, ok := splitPattern(pattern); ok {
			a.register(verb, path, rt.route())
		}
	}
	a.mux.Handle(pattern, h)
}

// splitPattern splits a "VERB [HOST]/path" ServeMux pattern into the verb
// and the path. Patterns without a verb are not split.
func splitPattern(pattern string) (verb, path string, ok bool) {
	verb, rest, found := strings.Cut(strings.TrimSpace(pattern), " ")
	if !found {
		return "", "", false
	}
	rest = strings.TrimSpace(rest)
	i := strings.IndexByte(rest, '/')
	if i < 0 {
		return "", "", false
	}
	return verb, rest[i:], true
}

// ServeHTTP implements [http.Handler]: it applies the App's cross-cutting
// concerns and dispatches to the App's own router.
func (a *App) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mux.ServeHTTP(w, a.forwardMetadata(r))
}

// Handler wraps inner with the App's behavior. For each request it
// constructs an outgoing gRPC metadata context from the allowlisted
// headers, so any [Call] handler downstream sees them as outgoing
// metadata on its gRPC call.
//
// Use it to keep an existing router; routes registered on the App itself
// go through the same path via [App.ServeHTTP].
//
// If no metadata forwarding is configured, inner is returned unchanged.
//
//	r := http.NewServeMux()
//	r.Handle("GET /users/{id}", composition.Call(users.GetUser, ...))
//	http.ListenAndServe(":8080", app.Handler(r))
func (a *App) Handler(inner http.Handler) http.Handler {
	if len(a.metadataForward) == 0 {
		return inner
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inner.ServeHTTP(w, a.forwardMetadata(r))
	})
}

// forwardMetadata returns r with the allowlisted headers attached as
// outgoing gRPC metadata, or r unchanged when there is nothing to carry.
func (a *App) forwardMetadata(r *http.Request) *http.Request {
	if len(a.metadataForward) == 0 {
		return r
	}
	md := metadata.New(nil)
	for _, h := range a.metadataForward {
		for _, v := range r.Header.Values(h) {
			md.Append(h, v)
		}
	}
	if len(md) == 0 {
		return r
	}
	return r.WithContext(metadata.NewOutgoingContext(r.Context(), md))
}
