// Package composition provides a thin HTTP-to-gRPC proxy layer with
// type-safe request binding via Go generics.
//
// The primary entry point is a call chain — [Endpoint.Call] on an [App]
// route, or the package-level [Call] — which constructs an [http.Handler]
// that binds an incoming request into a protobuf message, invokes a unary
// gRPC method, and serializes the response. Then and And grow the chain
// into a composition of several calls.
//
// See README.md for product vision, scope and roadmap.
package composition

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Binder populates a typed request value from an [*http.Request].
//
// Binder constructors live in the bind/ subpackage; a hand-written binder
// wraps a plain function in [BinderFunc]. Binders that additionally
// implement [ParamDocumenter] or [BodyDocumenter] (all bind/ constructors
// do) contribute their metadata to generated OpenAPI documents — see
// [App.Operations] and the openapi subpackage.
type Binder[Req any] interface {
	Bind(r *http.Request, req *Req) error
}

// BinderFunc adapts a plain function to the [Binder] interface, mirroring
// [http.HandlerFunc]. A BinderFunc carries no metadata, so it never
// appears in generated OpenAPI documents.
type BinderFunc[Req any] func(r *http.Request, req *Req) error

// Bind implements [Binder].
func (f BinderFunc[Req]) Bind(r *http.Request, req *Req) error {
	return f(r, req)
}

// UnaryMethod is the canonical signature of any gRPC-generated unary client
// method. [Call] accepts method values of this shape and infers Req/Resp
// from them.
type UnaryMethod[Req, Resp any] func(ctx context.Context, req *Req, opts ...grpc.CallOption) (*Resp, error)

// PathExtractor reads a single named URL path parameter from a request.
//
// The framework calls the [PathExtractor] configured via
// [SetDefaultPathExtractor]; the default uses [http.Request.PathValue]
// (Go 1.22+). Routers that store path parameters elsewhere (e.g. chi) can
// be supported by registering their own extractor at program start:
//
//	composition.SetDefaultPathExtractor(chi.URLParam)
type PathExtractor func(r *http.Request, name string) string

var stdlibPathExtractor PathExtractor = func(r *http.Request, name string) string {
	return r.PathValue(name)
}

var defaultPathExtractor = stdlibPathExtractor

// SetDefaultPathExtractor replaces the [PathExtractor] used by bind.Path.
// Pass nil to restore the standard-library default.
//
// Intended to be called once at program startup; not safe for concurrent
// writes during request handling.
func SetDefaultPathExtractor(e PathExtractor) {
	if e == nil {
		defaultPathExtractor = stdlibPathExtractor
		return
	}
	defaultPathExtractor = e
}

// PathParam returns the named URL path parameter via the configured
// [PathExtractor]. Binder constructors in bind/ use this; user code
// normally does not call it directly.
func PathParam(r *http.Request, name string) string {
	return defaultPathExtractor(r, name)
}

var defaultMarshalOptions protojson.MarshalOptions

// SetDefaultMarshalOptions replaces the [protojson.MarshalOptions] used to
// serialize [proto.Message] responses. The zero value (the default) matches
// plain protojson.Marshal, where proto3 zero values are omitted from the
// output — REST APIs that promise stable field presence usually want
// EmitUnpopulated:
//
//	composition.SetDefaultMarshalOptions(protojson.MarshalOptions{
//	    EmitUnpopulated: true,
//	})
//
// The options apply to every response that implements [proto.Message] —
// a call's own response, a Map result, an [Aggregate] result; values
// serialized via encoding/json (DTOs) are unaffected. Per-route
// override: [Route.WithMarshalOptions] / [AggregateRoute.WithMarshalOptions].
//
// Intended to be called once at program startup; not safe for concurrent
// writes during request handling.
func SetDefaultMarshalOptions(o protojson.MarshalOptions) {
	defaultMarshalOptions = o
}

// bodySpecOf returns the spec of the body binder among binders — nil
// without one — with ServerSet widened to every field the other binders
// fill.
func bodySpecOf[Req any](binders []Binder[Req]) *BodySpec {
	var body *BodySpec
	var fields []string
	for _, b := range binders {
		if bd, ok := b.(BodyDocumenter); ok {
			spec := bd.BodySpec()
			body = &spec
		}
		if fs, ok := b.(FieldSetter); ok {
			fields = append(fields, fs.RequestFields()...)
		}
	}
	if body == nil {
		return nil
	}
	for _, f := range fields {
		if !slices.Contains(body.ServerSet, f) {
			body.ServerSet = append(body.ServerSet, f)
		}
	}
	return body
}

// arrangeBinders makes the result independent of the order binders were
// listed in: body binders run first, then the server-set fields are
// cleared from whatever the body carried, then the remaining binders fill
// them. The path, the query and the request context therefore always win
// over the body.
func arrangeBinders[Req any](binders []Binder[Req]) []Binder[Req] {
	body := bodySpecOf(binders)
	if body == nil {
		return binders
	}
	ordered := make([]Binder[Req], 0, len(binders)+1)
	var rest []Binder[Req]
	for _, b := range binders {
		if _, ok := b.(BodyDocumenter); ok {
			ordered = append(ordered, b)
		} else {
			rest = append(rest, b)
		}
	}
	if guard := serverSetGuard[Req](body.ServerSet); guard != nil {
		ordered = append(ordered, guard)
	}
	return append(ordered, rest...)
}

// serverSetGuard returns a binder clearing the named fields of a proto
// request, or nil when there is nothing to clear.
func serverSetGuard[Req any](names []string) Binder[Req] {
	prototype, ok := any(new(Req)).(proto.Message)
	if !ok || len(names) == 0 {
		return nil
	}
	fields := prototype.ProtoReflect().Descriptor().Fields()
	var guarded []protoreflect.FieldDescriptor
	for _, name := range names {
		if fd := fields.ByName(protoreflect.Name(name)); fd != nil {
			guarded = append(guarded, fd)
		}
	}
	if len(guarded) == 0 {
		return nil
	}
	return BinderFunc[Req](func(_ *http.Request, req *Req) error {
		m := any(req).(proto.Message).ProtoReflect()
		for _, fd := range guarded {
			m.Clear(fd)
		}
		return nil
	})
}

// StatusError is a binder failure that carries its own HTTP status, for
// binders that reject a request for a reason other than malformed input —
// typically an authorization rule evaluated on the request (403), or a
// precondition (409, 428). Create one with [Reject].
type StatusError struct {
	Status int
	Detail string
}

func (e *StatusError) Error() string { return e.Detail }

// Reject returns a binder error answered with the given HTTP status
// instead of the default 400. The detail is written as-is to the RFC 7807
// detail member, so it must be safe to show to the caller:
//
//	composition.BinderFunc[pb.DeleteUserRequest](func(r *http.Request, _ *pb.DeleteUserRequest) error {
//	    if !isAdmin(r.Context()) {
//	        return composition.Reject(http.StatusForbidden, "admins only")
//	    }
//	    return nil
//	})
//
// Wrapping the error (fmt.Errorf with %w) keeps the status.
func Reject(status int, detail string) error {
	return &StatusError{Status: status, Detail: detail}
}

// bindProblem builds the response for a binder failure: 400 for malformed
// input, 413 for an oversized request body ([http.MaxBytesError], produced
// by the bind.Body* size limit or an upstream [http.MaxBytesReader]), and
// the declared status for a [StatusError].
func bindProblem(err error) (int, ProblemDetails) {
	var rejected *StatusError
	if errors.As(err, &rejected) {
		return rejected.Status, ProblemDetails{
			Status: rejected.Status,
			Title:  http.StatusText(rejected.Status),
			Detail: rejected.Detail,
		}
	}
	code := http.StatusBadRequest
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		code = http.StatusRequestEntityTooLarge
	}
	return code, ProblemDetails{
		Status: code,
		Title:  http.StatusText(code),
		Detail: "bind: " + err.Error(),
	}
}

// writeError writes an error response. If the body is a [ProblemDetails],
// Content-Type is set to application/problem+json (RFC 7807); otherwise
// to application/json so custom mappers can return arbitrary shapes.
func writeError(w http.ResponseWriter, status int, body any) {
	if _, ok := body.(ProblemDetails); ok {
		w.Header().Set("Content-Type", "application/problem+json")
	} else {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// writeResponse writes resp as protojson when it is a [proto.Message]; this
// is the expected path for any gRPC-generated response type. For non-proto
// values (e.g. mock responses in tests) it falls back to [encoding/json].
func writeResponse(w http.ResponseWriter, status int, resp any, marshal protojson.MarshalOptions) {
	if !bodyAllowed(status) {
		w.WriteHeader(status)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if pm, ok := resp.(proto.Message); ok {
		data, err := marshal.Marshal(pm)
		if err == nil {
			w.WriteHeader(status)
			_, _ = w.Write(data)
			return
		}
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(resp)
}

// bodyAllowed reports whether a response with this status carries a body:
// 204 and 304 do not, so nothing is serialized for them.
func bodyAllowed(status int) bool {
	return status != http.StatusNoContent && status != http.StatusNotModified
}
