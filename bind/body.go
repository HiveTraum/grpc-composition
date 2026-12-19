package bind

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"reflect"

	"github.com/HiveTraum/grpc-composition"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// protoPtr constrains PReq to be a pointer to Req that also satisfies
// [proto.Message]. The constraint is satisfied automatically by any
// pointer to a protoc-generated message type.
type protoPtr[Req any] interface {
	*Req
	proto.Message
}

// maxBodyBytes caps how many bytes the Body* binders read from a request
// body. See [SetDefaultMaxBodyBytes].
var maxBodyBytes int64 = 10 << 20 // 10 MiB

// SetDefaultMaxBodyBytes replaces the request-body size limit enforced by
// the Body* binders (default 10 MiB). n <= 0 disables the limit.
//
// An oversized body fails binding with [http.MaxBytesError], which the
// framework maps to HTTP 413 instead of the generic bind 400.
//
// Intended to be called once at program startup; not safe for concurrent
// writes during request handling.
func SetDefaultMaxBodyBytes(n int64) {
	maxBodyBytes = n
}

// readBody reads the request body honoring the configured size limit.
func readBody(r *http.Request) ([]byte, error) {
	if maxBodyBytes <= 0 {
		return io.ReadAll(r.Body)
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBodyBytes {
		return nil, &http.MaxBytesError{Limit: maxBodyBytes}
	}
	return data, nil
}

// BodyOption tunes [BodyJSON].
type BodyOption func(*bodyOptions)

type bodyOptions struct {
	serverSet []string
}

// ServerSet declares top-level fields of the request message (by proto
// field name) that the server fills itself, so the client must not supply
// them in the body.
//
// It is rarely needed. The binders of this package already report the
// field their setter fills — [PathString], [QueryInt32], [Ctx] and the
// rest probe the setter once, at construction, with a throwaway value on
// an empty message — so in
//
//	app.Patch("/orgs/current/products/{id}").Call(products.Rename,
//	    bind.BodyJSON[pb.RenameProductRequest](),
//	    bind.PathString("id", func(req *pb.RenameProductRequest, v string) { req.ProductId = v }),
//	    bind.Ctx(organizationID, func(req *pb.RenameProductRequest, v string) { req.OrganizationId = v }),
//	)
//
// product_id and organization_id are server-set without being named.
// Declare a field explicitly when probing cannot see it: a hand-written
// [composition.BinderFunc], a setter taking a type the probe cannot
// construct (a struct, a pointer — e.g. [PathAs] parsing into one), a
// setter that assigns only under a condition the probe value fails, or a
// message-typed field.
//
// Server-set fields are cleared from the decoded body, whatever the
// client sent, before the other binders run, and are left out of the body
// schema in generated documents (OpenAPI, MCP tools). A name that is not
// a field of the message panics when the binder is constructed.
func ServerSet(fields ...string) BodyOption {
	return func(o *bodyOptions) {
		o.serverSet = append(o.serverSet, fields...)
	}
}

// BodyJSON parses the HTTP request body as protojson directly into the
// protobuf request message. Use when the REST body shape matches the
// proto shape one-to-one — most common case.
//
// Req must be a generated protobuf message type. PReq is inferred from
// Req and does not need to be specified at the call site.
//
// Example:
//
//	bind.BodyJSON[pb.CreateUserRequest]()
//
// protojson is used (not encoding/json) so well-known types (Timestamp,
// Duration, FieldMask), oneof variants and presence semantics are
// handled correctly.
//
// Fields that other binders of the route fill are cleared from the
// decoded body; see [ServerSet].
func BodyJSON[Req any, PReq protoPtr[Req]](opts ...BodyOption) composition.Binder[Req] {
	var o bodyOptions
	for _, opt := range opts {
		opt(&o)
	}
	desc := PReq(new(Req)).ProtoReflect().Descriptor()
	for _, name := range o.serverSet {
		if desc.Fields().ByName(protoreflect.Name(name)) == nil {
			panic(fmt.Sprintf("bind: ServerSet(%q): %s has no such field", name, desc.FullName()))
		}
	}
	return bodyBinder[Req]{
		fn: func(r *http.Request, req *Req) error {
			body, err := readBody(r)
			if err != nil {
				return err
			}
			// Clearing the server-set fields is the route's job: it knows
			// the fields the other binders fill as well.
			return protojson.Unmarshal(body, PReq(req))
		},
		spec: composition.BodySpec{Proto: PReq(new(Req)), ServerSet: o.serverSet},
	}
}

// BodyJSONInto decodes the HTTP request body as JSON into a user-defined
// DTO and then invokes apply to map the DTO into the protobuf request.
// Use when the REST body shape differs from the proto shape and the
// mapping can fail (parsing typed fields, validation, lookups).
//
// Errors returned by apply surface as HTTP 400.
//
// Example:
//
//	type CreateUserDTO struct {
//	    FullName string `json:"full_name"`
//	    Email    string `json:"email"`
//	}
//
//	bind.BodyJSONInto(func(dto CreateUserDTO, req *pb.CreateUserRequest) error {
//	    parts := strings.SplitN(dto.FullName, " ", 2)
//	    if len(parts) < 2 {
//	        return fmt.Errorf("full_name must contain first and last name")
//	    }
//	    req.GivenName, req.FamilyName = parts[0], parts[1]
//	    req.Email = dto.Email
//	    return nil
//	})
func BodyJSONInto[Req any, DTO any](apply func(DTO, *Req) error) composition.Binder[Req] {
	return bodyBinder[Req]{
		fn: func(r *http.Request, req *Req) error {
			data, err := readBody(r)
			if err != nil {
				return err
			}
			var dto DTO
			if err := json.Unmarshal(data, &dto); err != nil {
				return err
			}
			return apply(dto, req)
		},
		spec: composition.BodySpec{DTO: reflect.TypeFor[DTO]()},
	}
}

// BodyJSONMap is the infallible variant of [BodyJSONInto]: apply is a
// pure field-copy function with no error return. Use when the mapping is
// just moving fields between two structs, possibly with renames or
// trivial transforms.
//
// Example:
//
//	bind.BodyJSONMap(func(dto CreateUserDTO, req *pb.CreateUserRequest) {
//	    req.Name = dto.FullName
//	    req.Email = dto.Email
//	})
//
// For mappings that can fail, use [BodyJSONInto] instead.
func BodyJSONMap[Req any, DTO any](apply func(DTO, *Req)) composition.Binder[Req] {
	return bodyBinder[Req]{
		fn: func(r *http.Request, req *Req) error {
			data, err := readBody(r)
			if err != nil {
				return err
			}
			var dto DTO
			if err := json.Unmarshal(data, &dto); err != nil {
				return err
			}
			apply(dto, req)
			return nil
		},
		spec: composition.BodySpec{DTO: reflect.TypeFor[DTO]()},
	}
}

// Body reads the raw HTTP request body and hands it to a user-supplied
// parse function. Use for non-JSON formats (YAML, raw protobuf wire,
// form-encoded data, etc.) where none of the Body* helpers fit.
//
// Example (raw protobuf wire format):
//
//	bind.Body(func(data []byte, req *pb.Req) error {
//	    return proto.Unmarshal(data, req)
//	})
//
// Example (YAML, using gopkg.in/yaml.v3):
//
//	bind.Body(func(data []byte, req *pb.Req) error {
//	    return yaml.Unmarshal(data, req)
//	})
func Body[Req any](parse func([]byte, *Req) error) composition.Binder[Req] {
	return bodyBinder[Req]{
		fn: func(r *http.Request, req *Req) error {
			data, err := readBody(r)
			if err != nil {
				return err
			}
			return parse(data, req)
		},
		// The parse function is opaque — the body is consumed but its
		// schema is unknown.
		spec: composition.BodySpec{},
	}
}
