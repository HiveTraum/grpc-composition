package bind

import (
	"net/http"
	"reflect"

	"github.com/HiveTraum/grpc-composition"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// paramBinder is the concrete [composition.Binder] behind every
// parameter-consuming constructor in this package: the binding closure
// plus the metadata exposed via [composition.ParamDocumenter] for
// documentation generation.
type paramBinder[Req any] struct {
	fn     func(*http.Request, *Req) error
	spec   composition.ParamSpec
	fields []string
}

// RequestFields implements [composition.FieldSetter].
func (b paramBinder[Req]) RequestFields() []string {
	return b.fields
}

// contextBinder is the [composition.Binder] behind [Ctx].
type contextBinder[Req any] struct {
	fn     func(*http.Request, *Req) error
	fields []string
}

func (b contextBinder[Req]) Bind(r *http.Request, req *Req) error {
	return b.fn(r, req)
}

// RequestFields implements [composition.FieldSetter].
func (b contextBinder[Req]) RequestFields() []string {
	return b.fields
}

// probeFields learns which request fields a setter fills by running it
// once on an empty message and reporting the fields that became
// populated. Only scalar fields are reported: a setter that builds a
// nested message may fill just part of it, and claiming the whole field
// would discard the rest from the body.
//
// Returns nil when Req is not a proto message or the setter panics on the
// probe value.
func probeFields[Req any](apply func(*Req)) (fields []string) {
	req := new(Req)
	m, ok := any(req).(proto.Message)
	if !ok {
		return nil
	}
	defer func() {
		if recover() != nil {
			fields = nil
		}
	}()
	apply(req)
	m.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		if fd.Message() == nil && !fd.IsList() {
			fields = append(fields, string(fd.Name()))
		}
		return true
	})
	return fields
}

// probeTyped is [probeFields] for a typed setter, fed a non-zero T.
func probeTyped[Req any, T any](setter func(*Req, T)) []string {
	v, ok := nonZero[T]()
	if !ok {
		return nil
	}
	return probeFields(func(req *Req) { setter(req, v) })
}

// nonZero builds a non-zero value of T for the kinds a setter can copy
// straight into a scalar proto field; ok is false for the rest.
func nonZero[T any]() (v T, ok bool) {
	return v, fillNonZero(reflect.ValueOf(&v).Elem())
}

func fillNonZero(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.String:
		v.SetString("1")
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		v.SetInt(1)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		v.SetUint(1)
	case reflect.Float32, reflect.Float64:
		v.SetFloat(1)
	case reflect.Array:
		return v.Len() > 0 && fillNonZero(v.Index(0))
	default:
		return false
	}
	return true
}

func (b paramBinder[Req]) Bind(r *http.Request, req *Req) error {
	return b.fn(r, req)
}

func (b paramBinder[Req]) ParamSpec() composition.ParamSpec {
	return b.spec
}

// bodyBinder is the concrete [composition.Binder] behind the Body*
// constructors, exposing the body schema via [composition.BodyDocumenter].
type bodyBinder[Req any] struct {
	fn   func(*http.Request, *Req) error
	spec composition.BodySpec
}

func (b bodyBinder[Req]) Bind(r *http.Request, req *Req) error {
	return b.fn(r, req)
}

func (b bodyBinder[Req]) BodySpec() composition.BodySpec {
	return b.spec
}

func pathSpec(name, typ, format string) composition.ParamSpec {
	return composition.ParamSpec{In: composition.InPath, Name: name, Type: typ, Format: format, Required: true}
}

func querySpec(name, typ, format string) composition.ParamSpec {
	return composition.ParamSpec{In: composition.InQuery, Name: name, Type: typ, Format: format}
}

func headerSpec(name, typ, format string) composition.ParamSpec {
	return composition.ParamSpec{In: composition.InHeader, Name: name, Type: typ, Format: format}
}

// enumValueNames lists the canonical proto names of an enum, for the
// parameter spec of the *Enum binders.
func enumValueNames(desc protoreflect.EnumDescriptor) []string {
	vals := desc.Values()
	names := make([]string, vals.Len())
	for i := range names {
		names[i] = string(vals.Get(i).Name())
	}
	return names
}
