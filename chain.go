package composition

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"slices"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// Call chains.
//
// Every route is a chain of unary gRPC calls that starts with Call and
// grows one call at a time:
//
//	// one call: a plain proxy
//	app.Get("/users/{id}").Call(users.GetUser, bind.PathString("id", setUserID))
//
//	// Then: the next call is built from the results so far
//	app.Get("/orders/{id}/details").
//	    Call(orders.GetOrder, bind.PathString("id", setOrderID)).
//	    Then(users.GetUser, func(o *orderpb.Order, req *userpb.GetUserRequest) {
//	        req.Id = o.UserId
//	    })
//
//	// And: an independent call, run concurrently with the previous one
//	app.Get("/users/{id}/profile").
//	    Call(users.GetUser, bind.PathString("id", setUserID)).
//	    And(orders.ListOrders, bind.PathString("id", setOrdersUserID)).
//	    Map(func(ctx context.Context, u *userpb.User, l *orderpb.ListOrdersResponse) ProfileDTO {
//	        return toProfile(u, l)
//	    })
//
// Without Map the response is the result of the last call; Map assembles
// it from the typed results of all calls.
//
// Go has no variadic type parameters, so the growing list of result types
// lives in the chain types [Chain1]…[Chain4] rather than in function
// names; a chain holds at most four calls. For anything else there is
// [Aggregate].
//
// Every HTTP binder of every call runs before the first gRPC call, so a
// malformed request is rejected with 400 without touching any backend.

// step is one unary gRPC call of a chain, with its types erased.
type step struct {
	// prepare runs the HTTP binders and returns the call itself. prev
	// holds the results of all earlier stages, in declaration order.
	prepare  func(r *http.Request) (func(ctx context.Context, prev []any) (any, error), error)
	spec     stepSpec
	optional *optionalPolicy
	zero     any          // typed nil response, the result of a skipped optional call
	out      reflect.Type // *Resp
}

func newStep[Req, Resp any](method UnaryMethod[Req, Resp], from func(prev []any, req *Req), binders []Binder[Req]) *step {
	binders = arrangeBinders(binders)
	return &step{
		prepare: func(r *http.Request) (func(context.Context, []any) (any, error), error) {
			req := new(Req)
			if err := applyBinders(r, req, binders); err != nil {
				return nil, err
			}
			return func(ctx context.Context, prev []any) (any, error) {
				if from != nil {
					from(prev, req)
				}
				resp, err := method(ctx, req)
				if err != nil {
					return nil, err
				}
				return resp, nil
			}, nil
		},
		spec: specOf(binders),
		zero: (*Resp)(nil),
		out:  reflect.TypeFor[*Resp](),
	}
}

// optionalPolicy decides which call errors an Optional call swallows.
// A nil policy tolerates nothing; an empty code list tolerates any error.
type optionalPolicy struct {
	codes []codes.Code
}

func (p *optionalPolicy) tolerates(err error) bool {
	if p == nil {
		return false
	}
	if len(p.codes) == 0 {
		return true
	}
	return slices.Contains(p.codes, status.Code(err))
}

// bindError marks a binder failure, so routes answer it with 400/413
// instead of passing it to the error mapper.
type bindError struct{ err error }

func (e *bindError) Error() string { return e.err.Error() }
func (e *bindError) Unwrap() error { return e.err }

func applyBinders[Req any](r *http.Request, req *Req, binders []Binder[Req]) error {
	for _, b := range binders {
		if err := b.Bind(r, req); err != nil {
			return &bindError{err: err}
		}
	}
	return nil
}

// stepSpec is the documentation metadata collected from a call's binders.
type stepSpec struct {
	params []ParamSpec
	body   *BodySpec
}

func specOf[Req any](binders []Binder[Req]) stepSpec {
	var s stepSpec
	for _, b := range binders {
		if pd, ok := b.(ParamDocumenter); ok {
			s.params = append(s.params, pd.ParamSpec())
		}
	}
	s.body = bodySpecOf(binders)
	return s
}

// mergeSpecs unions the calls' parameters. A parameter read by several
// calls (the usual {id} path segment) is listed once, required if any
// call requires it; the first documented body wins.
func mergeSpecs(specs ...stepSpec) stepSpec {
	var out stepSpec
	index := make(map[[2]string]int)
	for _, s := range specs {
		for _, p := range s.params {
			key := [2]string{string(p.In), p.Name}
			if i, ok := index[key]; ok {
				out.params[i].Required = out.params[i].Required || p.Required
				continue
			}
			index[key] = len(out.params)
			out.params = append(out.params, p)
		}
		if out.body == nil && s.body != nil {
			out.body = s.body
		}
	}
	return out
}

// ===== Route =====

// Route is the [http.Handler] behind every chain: it binds the HTTP
// request into the calls' protobuf requests, invokes the calls, and
// serializes the result — the last call's response, or what Map made of
// all of them. gRPC errors go through the route's error mapper
// ([DefaultErrorMapper] by default).
//
// A Route is built by a chain ([Call], [Endpoint.Call]) and configured
// with its option methods, which close the chain: OnSuccess,
// WithErrorMapper, WithMarshalOptions and Doc return the Route itself, so
// they go after the last Then / And / Map.
type Route struct {
	// stages run one after another; the calls of one stage run
	// concurrently.
	stages [][]*step
	steps  []*step // all calls, in declaration order
	// checks[i] run after stage i, before the next one; see RejectIf.
	checks [][]func(r *http.Request, results []any) error

	finish func(ctx context.Context, results []any) any // nil → the last call's result
	mapOut reflect.Type                                 // result type of Map, nil without one

	successStatus int
	errorMapper   ErrorMapper               // nil → package-level DefaultErrorMapper
	marshal       *protojson.MarshalOptions // nil → package-level default
	doc           Doc

	// onStep, when set, sees the spec of every call added from then on —
	// the App validates path binders against the route pattern with it.
	onStep func(stepSpec)
}

func newRoute(first *step) *Route {
	rt := &Route{successStatus: http.StatusOK}
	rt.then(first)
	return rt
}

// then adds s as a new stage, run after everything declared so far.
func (rt *Route) then(s *step) {
	rt.stages = append(rt.stages, []*step{s})
	rt.checks = append(rt.checks, nil)
	rt.added(s)
}

// and adds s to the current stage, next to the previously declared call.
func (rt *Route) and(s *step) {
	last := len(rt.stages) - 1
	rt.stages[last] = append(rt.stages[last], s)
	rt.added(s)
}

func (rt *Route) added(s *step) {
	rt.steps = append(rt.steps, s)
	if rt.onStep != nil {
		rt.onStep(s.spec)
	}
}

// rejectIf adds a check that runs once every call declared so far is done.
func (rt *Route) rejectIf(check func(r *http.Request, results []any) error) {
	last := len(rt.stages) - 1
	rt.checks[last] = append(rt.checks[last], check)
}

func (rt *Route) setOptional(cs []codes.Code) {
	rt.steps[len(rt.steps)-1].optional = &optionalPolicy{codes: cs}
}

func (rt *Route) setMap(out reflect.Type, finish func(ctx context.Context, results []any) any) *Route {
	rt.mapOut = out
	rt.finish = finish
	return rt
}

// OnSuccess overrides the HTTP status code written on success. The
// default is 200 OK. Useful for POST endpoints that should return
// 201 Created.
func (rt *Route) OnSuccess(status int) *Route {
	rt.successStatus = status
	return rt
}

// WithErrorMapper overrides the package-level [DefaultErrorMapper] for
// this route only. Useful when one endpoint has special-case error
// formatting (e.g. a legacy API contract) while the rest of the service
// follows the default RFC 7807 shape.
//
// Body is the error-body type returned by fn, inferred from the callback,
// so a mapper with a concrete body type needs no any in its signature:
//
//	route.WithErrorMapper(func(err error) (int, LegacyError) {
//	    return 500, LegacyError{Code: "X-LEGACY"}
//	})
//
// An [ErrorMapper] value (Body = any) is accepted as well.
func (rt *Route) WithErrorMapper[Body any](fn func(error) (int, Body)) *Route {
	rt.errorMapper = toErrorMapper(fn)
	return rt
}

// WithMarshalOptions overrides the package-level protojson marshal
// options (see [SetDefaultMarshalOptions]) for this route only. It
// affects results that implement [proto.Message].
func (rt *Route) WithMarshalOptions(o protojson.MarshalOptions) *Route {
	rt.marshal = &o
	return rt
}

// Doc attaches human-facing documentation to the route — operation id,
// summary, tags — surfaced in generated OpenAPI documents. Purely
// declarative: runtime behavior does not change.
//
//	app.Get("/services").Call(svc.ListServices, binders...).
//	    Doc(composition.Doc{OperationID: "list-services", Tags: []string{"services"}})
func (rt *Route) Doc(d Doc) *Route {
	rt.doc = d
	return rt
}

func (rt *Route) marshalOptions() protojson.MarshalOptions {
	if rt.marshal != nil {
		return *rt.marshal
	}
	return defaultMarshalOptions
}

// routed is implemented by *Route and the chain types embedding it, so
// [App.Handle] can recognize a documented route behind an [http.Handler].
type routed interface {
	route() *Route
}

func (rt *Route) route() *Route { return rt }

func (rt *Route) spec() stepSpec {
	specs := make([]stepSpec, len(rt.steps))
	for i, s := range rt.steps {
		specs[i] = s.spec
	}
	return mergeSpecs(specs...)
}

func (rt *Route) operationInfo() OperationInfo {
	spec := rt.spec()
	info := OperationInfo{
		Doc:           rt.doc,
		SuccessStatus: rt.successStatus,
		Marshal:       rt.marshalOptions(),
		Params:        spec.params,
		Body:          spec.body,
	}
	out := rt.mapOut
	if out == nil {
		out = rt.steps[len(rt.steps)-1].out
	}
	if out.Kind() == reflect.Pointer {
		if pm, ok := reflect.New(out.Elem()).Interface().(proto.Message); ok {
			info.ResponseProto = pm
			return info
		}
	}
	if rt.mapOut != nil {
		info.ResponseDTO = out
	}
	return info
}

// run binds every call, then executes the stages in order.
func (rt *Route) run(ctx context.Context, r *http.Request) (any, error) {
	calls := make([]func(context.Context, []any) (any, error), len(rt.steps))
	for i, s := range rt.steps {
		call, err := s.prepare(r)
		if err != nil {
			return nil, err
		}
		calls[i] = call
	}

	results := make([]any, len(rt.steps))
	exec := func(ctx context.Context, i int, prev []any) error {
		s := rt.steps[i]
		out, err := calls[i](ctx, prev)
		if err != nil {
			if !s.optional.tolerates(err) {
				return err
			}
			out = s.zero
		}
		results[i] = out
		return nil
	}

	done := 0
	for i, stage := range rt.stages {
		prev := results[:done:done]
		if len(stage) == 1 {
			if err := exec(ctx, done, prev); err != nil {
				return nil, err
			}
		} else {
			g, gctx := errgroup.WithContext(ctx)
			for j := range stage {
				g.Go(func() error { return exec(gctx, done+j, prev) })
			}
			if err := g.Wait(); err != nil {
				return nil, err
			}
		}
		done += len(stage)
		for _, check := range rt.checks[i] {
			if err := check(r, results[:done:done]); err != nil {
				return nil, &bindError{err: rejection(err)}
			}
		}
	}

	if rt.finish != nil {
		return rt.finish(ctx, results), nil
	}
	return results[len(results)-1], nil
}

// ServeHTTP implements [http.Handler].
func (rt *Route) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := rt.run(r.Context(), r)
	if err != nil {
		var be *bindError
		if errors.As(err, &be) {
			code, problem := bindProblem(be.err)
			writeError(w, code, problem)
			return
		}
		mapper := rt.errorMapper
		if mapper == nil {
			mapper = DefaultErrorMapper
		}
		status, mappedBody := mapper(err)
		writeError(w, status, mappedBody)
		return
	}
	writeResponse(w, rt.successStatus, body, rt.marshalOptions())
}

// ===== Chains =====

// Chain1 is a chain of one call — a plain proxy route — started with
// [Call] or [Endpoint.Call]. A is the call's response type (*Resp).
//
// Grow it with Then or And, shape the response with Map, or leave it as
// is: a chain is a complete [http.Handler] at every point. The option
// methods of the embedded [Route] close the chain.
type Chain1[A any] struct{ *Route }

// Chain2 is a chain of two calls. See [Chain1].
type Chain2[A, B any] struct{ *Route }

// Chain3 is a chain of three calls. See [Chain1].
type Chain3[A, B, C any] struct{ *Route }

// Chain4 is a chain of four calls, the longest one. See [Chain1].
type Chain4[A, B, C, D any] struct{ *Route }

// Call starts a chain with a unary gRPC client method: the returned
// handler constructs a *Req via the binders (body binders first — see
// [FieldSetter]), invokes the method with r.Context(), and serializes the
// response with protojson. Req and Resp are inferred from the method
// value; no explicit type parameters are needed at the call site.
//
// Routes of an [App] start with [Endpoint.Call] instead (app.Get(pattern)
// and friends). The package-level Call builds a handler for a router of
// your own:
//
//	r.Handle("GET /users/{id}", composition.Call(users.GetUser, binders...))
func Call[Req, Resp any](method UnaryMethod[Req, Resp], binders ...Binder[Req]) *Chain1[*Resp] {
	return &Chain1[*Resp]{newRoute(newStep(method, nil, binders))}
}

// Then adds a call that runs after everything declared so far. from fills
// its request from the earlier results; the optional binders fill the
// rest of it from the HTTP request (they run first, before any gRPC call
// of the chain).
//
//	composition.Call(orders.GetOrder, bind.PathString("id", setOrderID)).
//	    Then(users.GetUser, func(o *orderpb.Order, req *userpb.GetUserRequest) {
//	        req.Id = o.UserId
//	    })
//
// The first failure stops the chain. If an earlier call is Optional and
// was skipped, from receives its zero value (a nil pointer).
func (c *Chain1[A]) Then[Req, Resp any](method UnaryMethod[Req, Resp], from func(a A, req *Req), binders ...Binder[Req]) *Chain2[A, *Resp] {
	c.then(newStep(method, func(prev []any, req *Req) {
		from(prev[0].(A), req)
	}, binders))
	return &Chain2[A, *Resp]{c.Route}
}

// Then adds a call built from the results of the two earlier ones. See
// [Chain1.Then].
func (c *Chain2[A, B]) Then[Req, Resp any](method UnaryMethod[Req, Resp], from func(a A, b B, req *Req), binders ...Binder[Req]) *Chain3[A, B, *Resp] {
	c.then(newStep(method, func(prev []any, req *Req) {
		from(prev[0].(A), prev[1].(B), req)
	}, binders))
	return &Chain3[A, B, *Resp]{c.Route}
}

// Then adds a call built from the results of the three earlier ones. See
// [Chain1.Then].
func (c *Chain3[A, B, C]) Then[Req, Resp any](method UnaryMethod[Req, Resp], from func(a A, b B, c C, req *Req), binders ...Binder[Req]) *Chain4[A, B, C, *Resp] {
	c.then(newStep(method, func(prev []any, req *Req) {
		from(prev[0].(A), prev[1].(B), prev[2].(C), req)
	}, binders))
	return &Chain4[A, B, C, *Resp]{c.Route}
}

// And adds an independent call that runs concurrently with the previous
// one (and with every call joined to it by And). The first failure fails
// the chain and cancels the sibling calls' context.
//
//	composition.Call(users.GetUser, bind.PathString("id", setUserID)).
//	    And(orders.ListOrders, bind.PathString("id", setOrdersUserID))
//
// And after Then joins the call started by that Then: the two run
// together once the earlier calls are done.
func (c *Chain1[A]) And[Req, Resp any](method UnaryMethod[Req, Resp], binders ...Binder[Req]) *Chain2[A, *Resp] {
	c.and(newStep(method, nil, binders))
	return &Chain2[A, *Resp]{c.Route}
}

// And adds an independent call run concurrently with the previous one.
// See [Chain1.And].
func (c *Chain2[A, B]) And[Req, Resp any](method UnaryMethod[Req, Resp], binders ...Binder[Req]) *Chain3[A, B, *Resp] {
	c.and(newStep(method, nil, binders))
	return &Chain3[A, B, *Resp]{c.Route}
}

// And adds an independent call run concurrently with the previous one.
// See [Chain1.And].
func (c *Chain3[A, B, C]) And[Req, Resp any](method UnaryMethod[Req, Resp], binders ...Binder[Req]) *Chain4[A, B, C, *Resp] {
	c.and(newStep(method, nil, binders))
	return &Chain4[A, B, C, *Resp]{c.Route}
}

// rejection keeps a [StatusError] as is and turns any other error of a
// RejectIf check into a 400 with the error text as the detail.
func rejection(err error) error {
	var rejected *StatusError
	if errors.As(err, &rejected) {
		return err
	}
	return Reject(http.StatusBadRequest, err.Error())
}

// RejectIf adds a check between calls: check sees the HTTP request and
// the result of the call made so far, and a non-nil error stops the chain
// before the next call. Return [Reject] to choose the status and detail;
// any other error answers 400 with its text.
//
//	app.Put("/environments/{name}/server").
//	    Call(envs.ListEnvironments).
//	    RejectIf(func(r *http.Request, list *pb.ListEnvironmentsResponse) error {
//	        if !has(list, r.PathValue("name")) {
//	            return composition.Reject(http.StatusNotFound, "no such environment")
//	        }
//	        return nil
//	    }).
//	    Then(servers.Assign, fromEnvironment, ...)
//
// The check runs after every call declared before it — including calls
// joined with And — so place it right before the Then it guards. A call
// that was Optional and skipped arrives as its zero value (a nil
// pointer). The rejection is the route's own answer, like a binder's: it
// does not go through the error mapper. RejectIf adds no call, so it does
// not count towards the chain's length.
func (c *Chain1[A]) RejectIf(check func(r *http.Request, a A) error) *Chain1[A] {
	c.rejectIf(func(r *http.Request, rs []any) error { return check(r, rs[0].(A)) })
	return c
}

// RejectIf adds a check over the results of both calls. See
// [Chain1.RejectIf].
func (c *Chain2[A, B]) RejectIf(check func(r *http.Request, a A, b B) error) *Chain2[A, B] {
	c.rejectIf(func(r *http.Request, rs []any) error { return check(r, rs[0].(A), rs[1].(B)) })
	return c
}

// RejectIf adds a check over the results of all three calls. See
// [Chain1.RejectIf].
func (c *Chain3[A, B, C]) RejectIf(check func(r *http.Request, a A, b B, c C) error) *Chain3[A, B, C] {
	c.rejectIf(func(r *http.Request, rs []any) error { return check(r, rs[0].(A), rs[1].(B), rs[2].(C)) })
	return c
}

// RejectIf adds a check over the results of all four calls: with no call
// left to guard, it decides whether the response is served at all. See
// [Chain1.RejectIf].
func (c *Chain4[A, B, C, D]) RejectIf(check func(r *http.Request, a A, b B, c C, d D) error) *Chain4[A, B, C, D] {
	c.rejectIf(func(r *http.Request, rs []any) error {
		return check(r, rs[0].(A), rs[1].(B), rs[2].(C), rs[3].(D))
	})
	return c
}

// Optional makes a failure of the call just added non-fatal: instead of
// failing the chain, the call yields its zero value (a nil response) and
// the chain carries on. With no arguments any gRPC error is tolerated;
// with codes, only errors with one of those status codes are — others
// still fail the chain:
//
//	.And(prefs.GetPrefs, ...).Optional()                    // any error
//	.Then(users.GetUser, fromOrder).Optional(codes.NotFound) // only NotFound
//
// Binding errors (malformed HTTP input) are never tolerated.
func (c *Chain1[A]) Optional(cs ...codes.Code) *Chain1[A] {
	c.setOptional(cs)
	return c
}

// Optional makes a failure of the call just added non-fatal. See
// [Chain1.Optional].
func (c *Chain2[A, B]) Optional(cs ...codes.Code) *Chain2[A, B] {
	c.setOptional(cs)
	return c
}

// Optional makes a failure of the call just added non-fatal. See
// [Chain1.Optional].
func (c *Chain3[A, B, C]) Optional(cs ...codes.Code) *Chain3[A, B, C] {
	c.setOptional(cs)
	return c
}

// Optional makes a failure of the call just added non-fatal. See
// [Chain1.Optional].
func (c *Chain4[A, B, C, D]) Optional(cs ...codes.Code) *Chain4[A, B, C, D] {
	c.setOptional(cs)
	return c
}

// Map installs a response transformer applied between the gRPC call and
// serialization. Use it when the REST API should expose a different shape
// than the protobuf response (intentional differentiation).
//
// Out is inferred from fn, so the transformer keeps its natural
// signature instead of being widened to any:
//
//	app.Get("/users/{id}").Call(users.GetUser, ...).
//	    Map(func(ctx context.Context, u *pb.User) UserDTO {
//	        return UserDTO{ID: u.Id, DisplayName: u.Name}
//	    })
//
// A [proto.Message] result is serialized with protojson, anything else
// with encoding/json. Map closes the chain.
func (c *Chain1[A]) Map[Out any](fn func(ctx context.Context, a A) Out) *Route {
	return c.setMap(reflect.TypeFor[Out](), func(ctx context.Context, rs []any) any {
		return fn(ctx, rs[0].(A))
	})
}

// Map assembles the response from the typed results of both calls once
// they have succeeded (or were skipped as optional). See [Chain1.Map].
func (c *Chain2[A, B]) Map[Out any](fn func(ctx context.Context, a A, b B) Out) *Route {
	return c.setMap(reflect.TypeFor[Out](), func(ctx context.Context, rs []any) any {
		return fn(ctx, rs[0].(A), rs[1].(B))
	})
}

// Map assembles the response from the typed results of all three calls.
// See [Chain2.Map].
func (c *Chain3[A, B, C]) Map[Out any](fn func(ctx context.Context, a A, b B, c C) Out) *Route {
	return c.setMap(reflect.TypeFor[Out](), func(ctx context.Context, rs []any) any {
		return fn(ctx, rs[0].(A), rs[1].(B), rs[2].(C))
	})
}

// Map assembles the response from the typed results of all four calls.
// See [Chain2.Map].
func (c *Chain4[A, B, C, D]) Map[Out any](fn func(ctx context.Context, a A, b B, c C, d D) Out) *Route {
	return c.setMap(reflect.TypeFor[Out](), func(ctx context.Context, rs []any) any {
		return fn(ctx, rs[0].(A), rs[1].(B), rs[2].(C), rs[3].(D))
	})
}
