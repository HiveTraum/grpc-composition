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

// Typed composition groups.
//
// A group combines several unary gRPC calls behind one HTTP endpoint and
// hands their typed results to a single Map callback:
//
//	app.Handle("GET /users/{id}/profile", composition.Parallel2(
//	    composition.Call(users.GetUser, bind.PathString("id", setUserID)),
//	    composition.Call(orders.ListOrders, bind.PathString("id", setOrdersUserID)),
//	).Map(func(ctx context.Context, u *userpb.User, l *orderpb.ListOrdersResponse) ProfileDTO {
//	    return toProfile(u, l)
//	}))
//
// Go has no variadic type parameters, so the arity is part of the name:
// Parallel2…Parallel4 and Sequence2…Sequence4.
//
// Every HTTP binder of every step runs before the first gRPC call, so a
// malformed request is rejected with 400 without touching any backend.

// Step is one unary gRPC call inside a group, constructed with [Call].
// Out is the call's response type (*Resp). A Step runs with the request
// context of the group (for [Parallel2] and friends — a context that is
// cancelled as soon as a sibling call fails).
type Step[Out any] struct {
	prepare  func(r *http.Request) (func(ctx context.Context) (Out, error), error)
	spec     stepSpec
	optional *optionalPolicy
}

// Next is a dependent step inside a [Sequence2] (and friends), constructed
// with [Then]: its request is built from the result of the previous step.
type Next[In, Out any] struct {
	prepare  func(r *http.Request) (func(ctx context.Context, in In) (Out, error), error)
	spec     stepSpec
	optional *optionalPolicy
}

// Call turns a unary gRPC client method plus HTTP binders into a group
// [Step]. Req and Resp are inferred from the method value, exactly as
// with [Proxy]; the binders fill the request from the HTTP request.
func Call[Req, Resp any](method UnaryMethod[Req, Resp], binders ...Binder[Req]) Step[*Resp] {
	binders = arrangeBinders(binders)
	return Step[*Resp]{
		prepare: func(r *http.Request) (func(context.Context) (*Resp, error), error) {
			req := new(Req)
			if err := applyBinders(r, req, binders); err != nil {
				return nil, err
			}
			return func(ctx context.Context) (*Resp, error) {
				return method(ctx, req)
			}, nil
		},
		spec: specOf(binders),
	}
}

// Then turns a unary gRPC client method into a dependent [Next] step of a
// sequence. from fills the request from the previous step's result; the
// optional binders fill the rest of it from the HTTP request (they run
// first, before any gRPC call of the sequence).
//
//	composition.Sequence2(
//	    composition.Call(orders.GetOrder, bind.PathString("id", setOrderID)),
//	    composition.Then(users.GetUser, func(o *orderpb.Order, req *userpb.GetUserRequest) {
//	        req.Id = o.UserId
//	    }),
//	)
//
// If the previous step is [Next.Optional] / [Step.Optional] and was
// skipped, from receives its zero value (a nil pointer).
func Then[In, Req, Resp any](method UnaryMethod[Req, Resp], from func(in In, req *Req), binders ...Binder[Req]) Next[In, *Resp] {
	binders = arrangeBinders(binders)
	return Next[In, *Resp]{
		prepare: func(r *http.Request) (func(context.Context, In) (*Resp, error), error) {
			base := new(Req)
			if err := applyBinders(r, base, binders); err != nil {
				return nil, err
			}
			return func(ctx context.Context, in In) (*Resp, error) {
				req := base
				from(in, req)
				return method(ctx, req)
			}, nil
		},
		spec: specOf(binders),
	}
}

// Optional makes a failed call non-fatal: instead of failing the group,
// the step yields its zero value (a nil response) and the group carries
// on. With no arguments any gRPC error is tolerated; with codes, only
// errors with one of those status codes are — others still fail the
// group:
//
//	composition.Call(prefs.GetPrefs, ...).Optional()              // any error
//	composition.Call(users.GetUser, ...).Optional(codes.NotFound) // only NotFound
//
// Binding errors (malformed HTTP input) are never tolerated.
func (s Step[Out]) Optional(cs ...codes.Code) Step[Out] {
	s.optional = &optionalPolicy{codes: cs}
	return s
}

// Optional makes a failed dependent call non-fatal. See [Step.Optional].
func (s Next[In, Out]) Optional(cs ...codes.Code) Next[In, Out] {
	s.optional = &optionalPolicy{codes: cs}
	return s
}

func (s Step[Out]) bind(r *http.Request) (func(context.Context) (Out, error), error) {
	call, err := s.prepare(r)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context) (Out, error) {
		out, err := call(ctx)
		if err != nil && s.optional.tolerates(err) {
			var zero Out
			return zero, nil
		}
		return out, err
	}, nil
}

func (s Next[In, Out]) bind(r *http.Request) (func(context.Context, In) (Out, error), error) {
	call, err := s.prepare(r)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, in In) (Out, error) {
		out, err := call(ctx, in)
		if err != nil && s.optional.tolerates(err) {
			var zero Out
			return zero, nil
		}
		return out, err
	}, nil
}

// optionalPolicy decides which call errors an Optional step swallows.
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

// bindError marks a binder failure, so group routes answer it with
// 400/413 instead of passing it to the error mapper.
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

// stepSpec is the documentation metadata collected from a step's binders.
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

// mergeSpecs unions the steps' parameters. A parameter read by several
// steps (the usual {id} path segment) is listed once, required if any
// step requires it; the first documented body wins.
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

// ===== Groups =====

// Group2 is a typed group of two calls, constructed with [Parallel2] or
// [Sequence2]. Finish it with [Group2.Map] to get an [http.Handler].
type Group2[A, B any] struct {
	run  func(ctx context.Context, r *http.Request) (A, B, error)
	spec stepSpec
}

// Group3 is a typed group of three calls. See [Group2].
type Group3[A, B, C any] struct {
	run  func(ctx context.Context, r *http.Request) (A, B, C, error)
	spec stepSpec
}

// Group4 is a typed group of four calls. See [Group2].
type Group4[A, B, C, D any] struct {
	run  func(ctx context.Context, r *http.Request) (A, B, C, D, error)
	spec stepSpec
}

// Parallel2 runs two independent calls concurrently. The first failure
// fails the group and cancels the sibling call's context; its error goes
// through the route's error mapper ([DefaultErrorMapper] by default).
func Parallel2[A, B any](a Step[A], b Step[B]) *Group2[A, B] {
	return &Group2[A, B]{
		spec: mergeSpecs(a.spec, b.spec),
		run: func(ctx context.Context, r *http.Request) (ra A, rb B, err error) {
			ca, err := a.bind(r)
			if err != nil {
				return ra, rb, err
			}
			cb, err := b.bind(r)
			if err != nil {
				return ra, rb, err
			}
			g, gctx := errgroup.WithContext(ctx)
			g.Go(func() (err error) { ra, err = ca(gctx); return err })
			g.Go(func() (err error) { rb, err = cb(gctx); return err })
			err = g.Wait()
			return ra, rb, err
		},
	}
}

// Parallel3 runs three independent calls concurrently. See [Parallel2].
func Parallel3[A, B, C any](a Step[A], b Step[B], c Step[C]) *Group3[A, B, C] {
	return &Group3[A, B, C]{
		spec: mergeSpecs(a.spec, b.spec, c.spec),
		run: func(ctx context.Context, r *http.Request) (ra A, rb B, rc C, err error) {
			ca, err := a.bind(r)
			if err != nil {
				return ra, rb, rc, err
			}
			cb, err := b.bind(r)
			if err != nil {
				return ra, rb, rc, err
			}
			cc, err := c.bind(r)
			if err != nil {
				return ra, rb, rc, err
			}
			g, gctx := errgroup.WithContext(ctx)
			g.Go(func() (err error) { ra, err = ca(gctx); return err })
			g.Go(func() (err error) { rb, err = cb(gctx); return err })
			g.Go(func() (err error) { rc, err = cc(gctx); return err })
			err = g.Wait()
			return ra, rb, rc, err
		},
	}
}

// Parallel4 runs four independent calls concurrently. See [Parallel2].
func Parallel4[A, B, C, D any](a Step[A], b Step[B], c Step[C], d Step[D]) *Group4[A, B, C, D] {
	return &Group4[A, B, C, D]{
		spec: mergeSpecs(a.spec, b.spec, c.spec, d.spec),
		run: func(ctx context.Context, r *http.Request) (ra A, rb B, rc C, rd D, err error) {
			ca, err := a.bind(r)
			if err != nil {
				return ra, rb, rc, rd, err
			}
			cb, err := b.bind(r)
			if err != nil {
				return ra, rb, rc, rd, err
			}
			cc, err := c.bind(r)
			if err != nil {
				return ra, rb, rc, rd, err
			}
			cd, err := d.bind(r)
			if err != nil {
				return ra, rb, rc, rd, err
			}
			g, gctx := errgroup.WithContext(ctx)
			g.Go(func() (err error) { ra, err = ca(gctx); return err })
			g.Go(func() (err error) { rb, err = cb(gctx); return err })
			g.Go(func() (err error) { rc, err = cc(gctx); return err })
			g.Go(func() (err error) { rd, err = cd(gctx); return err })
			err = g.Wait()
			return ra, rb, rc, rd, err
		},
	}
}

// Sequence2 runs two calls one after another: b's request is built from
// a's result (see [Then]). The first failure stops the sequence.
func Sequence2[A, B any](a Step[A], b Next[A, B]) *Group2[A, B] {
	return &Group2[A, B]{
		spec: mergeSpecs(a.spec, b.spec),
		run: func(ctx context.Context, r *http.Request) (ra A, rb B, err error) {
			ca, err := a.bind(r)
			if err != nil {
				return ra, rb, err
			}
			cb, err := b.bind(r)
			if err != nil {
				return ra, rb, err
			}
			if ra, err = ca(ctx); err != nil {
				return ra, rb, err
			}
			rb, err = cb(ctx, ra)
			return ra, rb, err
		},
	}
}

// Sequence3 runs three calls one after another, each built from the
// previous one's result. See [Sequence2].
func Sequence3[A, B, C any](a Step[A], b Next[A, B], c Next[B, C]) *Group3[A, B, C] {
	return &Group3[A, B, C]{
		spec: mergeSpecs(a.spec, b.spec, c.spec),
		run: func(ctx context.Context, r *http.Request) (ra A, rb B, rc C, err error) {
			ca, err := a.bind(r)
			if err != nil {
				return ra, rb, rc, err
			}
			cb, err := b.bind(r)
			if err != nil {
				return ra, rb, rc, err
			}
			cc, err := c.bind(r)
			if err != nil {
				return ra, rb, rc, err
			}
			if ra, err = ca(ctx); err != nil {
				return ra, rb, rc, err
			}
			if rb, err = cb(ctx, ra); err != nil {
				return ra, rb, rc, err
			}
			rc, err = cc(ctx, rb)
			return ra, rb, rc, err
		},
	}
}

// Sequence4 runs four calls one after another, each built from the
// previous one's result. See [Sequence2].
func Sequence4[A, B, C, D any](a Step[A], b Next[A, B], c Next[B, C], d Next[C, D]) *Group4[A, B, C, D] {
	return &Group4[A, B, C, D]{
		spec: mergeSpecs(a.spec, b.spec, c.spec, d.spec),
		run: func(ctx context.Context, r *http.Request) (ra A, rb B, rc C, rd D, err error) {
			ca, err := a.bind(r)
			if err != nil {
				return ra, rb, rc, rd, err
			}
			cb, err := b.bind(r)
			if err != nil {
				return ra, rb, rc, rd, err
			}
			cc, err := c.bind(r)
			if err != nil {
				return ra, rb, rc, rd, err
			}
			cd, err := d.bind(r)
			if err != nil {
				return ra, rb, rc, rd, err
			}
			if ra, err = ca(ctx); err != nil {
				return ra, rb, rc, rd, err
			}
			if rb, err = cb(ctx, ra); err != nil {
				return ra, rb, rc, rd, err
			}
			if rc, err = cc(ctx, rb); err != nil {
				return ra, rb, rc, rd, err
			}
			rd, err = cd(ctx, rc)
			return ra, rb, rc, rd, err
		},
	}
}

// Map finishes the group: fn assembles the response from the typed
// results once every call has succeeded (or was skipped as optional).
// Out is inferred from fn; a [proto.Message] result is serialized with
// protojson, anything else with encoding/json.
func (g *Group2[A, B]) Map[Out any](fn func(ctx context.Context, a A, b B) Out) *GroupRoute {
	return newGroupRoute[Out](g.spec, func(ctx context.Context, r *http.Request) (any, error) {
		a, b, err := g.run(ctx, r)
		if err != nil {
			return nil, err
		}
		return fn(ctx, a, b), nil
	})
}

// Map finishes the group. See [Group2.Map].
func (g *Group3[A, B, C]) Map[Out any](fn func(ctx context.Context, a A, b B, c C) Out) *GroupRoute {
	return newGroupRoute[Out](g.spec, func(ctx context.Context, r *http.Request) (any, error) {
		a, b, c, err := g.run(ctx, r)
		if err != nil {
			return nil, err
		}
		return fn(ctx, a, b, c), nil
	})
}

// Map finishes the group. See [Group2.Map].
func (g *Group4[A, B, C, D]) Map[Out any](fn func(ctx context.Context, a A, b B, c C, d D) Out) *GroupRoute {
	return newGroupRoute[Out](g.spec, func(ctx context.Context, r *http.Request) (any, error) {
		a, b, c, d, err := g.run(ctx, r)
		if err != nil {
			return nil, err
		}
		return fn(ctx, a, b, c, d), nil
	})
}

// ===== GroupRoute =====

// GroupRoute is the [http.Handler] produced by a group's Map. It applies
// the same error mapping and serialization as [Proxy], and — registered
// via [App.Handle] — is documented in [App.Operations] like a proxy route:
// the union of the steps' parameters plus the Map result type.
type GroupRoute struct {
	run           func(ctx context.Context, r *http.Request) (any, error)
	spec          stepSpec
	out           reflect.Type
	successStatus int
	errorMapper   ErrorMapper               // nil → package-level DefaultErrorMapper
	marshal       *protojson.MarshalOptions // nil → package-level default
	doc           Doc
}

func newGroupRoute[Out any](spec stepSpec, run func(context.Context, *http.Request) (any, error)) *GroupRoute {
	return &GroupRoute{
		run:           run,
		spec:          spec,
		out:           reflect.TypeFor[Out](),
		successStatus: http.StatusOK,
	}
}

// OnSuccess overrides the HTTP status code written on success. The
// default is 200 OK.
func (rt *GroupRoute) OnSuccess(status int) *GroupRoute {
	rt.successStatus = status
	return rt
}

// WithErrorMapper overrides the package-level [DefaultErrorMapper] for
// this route only. Mirrors [Route.WithErrorMapper].
func (rt *GroupRoute) WithErrorMapper[Body any](fn func(error) (int, Body)) *GroupRoute {
	rt.errorMapper = toErrorMapper(fn)
	return rt
}

// WithMarshalOptions overrides the package-level protojson marshal
// options for this route only. It affects Map results that implement
// [proto.Message].
func (rt *GroupRoute) WithMarshalOptions(o protojson.MarshalOptions) *GroupRoute {
	rt.marshal = &o
	return rt
}

// Doc attaches human-facing documentation surfaced in generated OpenAPI
// documents. See [Route.Doc].
func (rt *GroupRoute) Doc(d Doc) *GroupRoute {
	rt.doc = d
	return rt
}

func (rt *GroupRoute) marshalOptions() protojson.MarshalOptions {
	if rt.marshal != nil {
		return *rt.marshal
	}
	return defaultMarshalOptions
}

func (rt *GroupRoute) operationInfo() OperationInfo {
	info := OperationInfo{
		Doc:           rt.doc,
		SuccessStatus: rt.successStatus,
		Marshal:       rt.marshalOptions(),
		Params:        slices.Clone(rt.spec.params),
		Body:          rt.spec.body,
	}
	if rt.out.Kind() == reflect.Pointer {
		if pm, ok := reflect.New(rt.out.Elem()).Interface().(proto.Message); ok {
			info.ResponseProto = pm
			return info
		}
	}
	info.ResponseDTO = rt.out
	return info
}

// ServeHTTP implements [http.Handler].
func (rt *GroupRoute) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := rt.run(r.Context(), r)
	if err != nil {
		var be *bindError
		if errors.As(err, &be) {
			code := bindErrorStatus(be.err)
			writeError(w, code, ProblemDetails{
				Status: code,
				Title:  http.StatusText(code),
				Detail: "bind: " + be.err.Error(),
			})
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
