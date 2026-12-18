// Package mcp exposes the documented routes of a [composition.App] as
// Model Context Protocol tools: one tool per operation, with the name,
// description and input schema derived from the same binder metadata that
// drives OpenAPI generation.
//
//	server := sdk.NewServer(&sdk.Implementation{Name: "users", Version: "1.0.0"}, nil)
//	mcp.AddTools(server, app, app)
//
//	http.Handle("/mcp", sdk.NewStreamableHTTPHandler(
//	    func(*http.Request) *sdk.Server { return server }, nil))
//
// A tool call is replayed as an in-process HTTP request against the
// upstream handler, so it runs through the same binders, error mapping and
// serialization as a REST call — and through the same middleware when
// upstream is the middleware-wrapped handler rather than the bare App.
//
// The server and its transport stay with the caller; this package only
// registers tools. It is the only package of the module that imports the
// MCP SDK.
package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HiveTraum/grpc-composition"
	"github.com/HiveTraum/grpc-composition/openapi"
)

// BodyArgument is the tool argument that carries the JSON request body.
// The body is not flattened into the arguments: its field names could
// collide with path and query parameters.
const BodyArgument = "body"

// Source is the route inventory tools are built from;
// *[composition.App] implements it.
type Source interface {
	Operations() []composition.OperationInfo
}

// RequestFunc adjusts the HTTP request built for a tool call before it is
// served — typically to carry the caller's identity. Returning an error
// fails the call without reaching the upstream handler.
type RequestFunc func(ctx context.Context, call *sdk.CallToolRequest, r *http.Request) error

// Option configures [AddTools].
type Option func(*options)

type options struct {
	exclude   map[string]bool
	requests  []RequestFunc
	arguments []argument
}

type argument struct {
	name   string
	schema *openapi.Schema
	apply  ArgumentFunc
}

// ArgumentFunc applies the value of a tool argument declared with
// [Argument] to the replayed HTTP request.
type ArgumentFunc func(r *http.Request, value json.RawMessage) error

// Argument adds an optional argument to every tool that no route declares
// — typically a cross-cutting choice the HTTP API takes from a header,
// such as the tenant to act in. The argument is advertised in the input
// schema of each tool; when a call provides it, apply receives the raw
// JSON value and adjusts the replayed request. An absent or null argument
// does not call apply.
//
//	mcp.Argument("organization_id",
//	    &openapi.Schema{Type: "string", Format: "uuid", Description: "Organization to act in"},
//	    func(r *http.Request, value json.RawMessage) error {
//	        var id string
//	        if err := json.Unmarshal(value, &id); err != nil {
//	            return err
//	        }
//	        r.Header.Set("X-Organization-Id", id)
//	        return nil
//	    })
//
// A tool whose operation already has a path or query parameter with this
// name, or whose name is [BodyArgument], keeps its own: the extra argument
// is not added there and apply is not called. Arguments are applied in
// registration order, after [ForwardHeaders] and [WithRequest] functions.
func Argument(name string, schema *openapi.Schema, apply ArgumentFunc) Option {
	if name == "" || schema == nil || apply == nil {
		panic("mcp: Argument needs a name, a schema and an apply function")
	}
	return func(o *options) {
		o.arguments = append(o.arguments, argument{name: name, schema: schema, apply: apply})
	}
}

// Exclude keeps the named operations (by tool name) from becoming tools —
// e.g. operations that return secrets an agent must not see.
func Exclude(names ...string) Option {
	return func(o *options) {
		for _, n := range names {
			o.exclude[n] = true
		}
	}
}

// WithRequest installs a [RequestFunc]; several run in registration order.
func WithRequest(fn RequestFunc) Option {
	return func(o *options) {
		o.requests = append(o.requests, fn)
	}
}

// ForwardHeaders copies the named headers of the incoming MCP HTTP request
// onto the replayed request, so header-based middleware in front of
// upstream (authentication, tenant selection) sees the same caller. There
// is no wildcard, as with [composition.WithMetadataForward].
func ForwardHeaders(names ...string) Option {
	return WithRequest(func(_ context.Context, call *sdk.CallToolRequest, r *http.Request) error {
		if call.Extra == nil {
			return nil
		}
		for _, name := range names {
			if values := call.Extra.Header.Values(name); len(values) > 0 {
				r.Header[http.CanonicalHeaderKey(name)] = slices.Clone(values)
			}
		}
		return nil
	})
}

// AddTools registers one tool per documented operation of src on server.
// Tool calls are served by upstream — the App itself or the handler that
// wraps it with middleware.
//
// The tool name is the operation's OperationID ([composition.Doc]); an
// operation without one gets a name derived from its verb and pattern
// ("get_users_id"). Two operations resolving to the same name panic, as
// duplicate routes do. Path and query parameters become top-level
// arguments, the JSON body the [BodyArgument] argument; header parameters
// are not exposed — see [ForwardHeaders]. Fields declared with
// bind.ServerSet are absent from the body schema.
//
// GET operations are annotated read-only, DELETE destructive, and GET /
// PUT / DELETE idempotent. A response with status 400 or above becomes a
// tool error carrying the response body.
//
// Call it after all routes are registered.
func AddTools(server *sdk.Server, src Source, upstream http.Handler, opts ...Option) {
	o := options{exclude: make(map[string]bool)}
	for _, opt := range opts {
		opt(&o)
	}
	seen := make(map[string]string)
	for _, info := range src.Operations() {
		op := newOperation(info)
		if o.exclude[op.name] {
			continue
		}
		route := info.Method + " " + info.Pattern
		if prev, dup := seen[op.name]; dup {
			panic(fmt.Sprintf("mcp: tool %q is produced by both %q and %q; set distinct OperationIDs", op.name, prev, route))
		}
		seen[op.name] = route
		op.extra = op.free(o.arguments)
		server.AddTool(op.tool(), op.handler(upstream, o.requests))
	}
}

type operation struct {
	name string
	info composition.OperationInfo
	// spec is the OpenAPI rendering of this single operation: the source
	// of parameter and body schemas, so tools and the OpenAPI document
	// never disagree.
	spec    *openapi.Operation
	schemas map[string]*openapi.Schema
	// extra are the [Argument] options whose names the operation leaves free.
	extra []argument
}

func (o operation) free(arguments []argument) []argument {
	taken := map[string]bool{BodyArgument: true}
	for _, p := range o.info.Params {
		if p.In == composition.InPath || p.In == composition.InQuery {
			taken[p.Name] = true
		}
	}
	var out []argument
	for _, a := range arguments {
		if !taken[a.name] {
			taken[a.name] = true
			out = append(out, a)
		}
	}
	return out
}

type single composition.OperationInfo

func (s single) Operations() []composition.OperationInfo {
	return []composition.OperationInfo{composition.OperationInfo(s)}
}

func newOperation(info composition.OperationInfo) operation {
	doc := openapi.Generate(single(info), openapi.Info{})
	op := operation{name: toolName(info), info: info}
	for _, item := range doc.Paths {
		for _, candidate := range []*openapi.Operation{item.Get, item.Post, item.Put, item.Patch, item.Delete} {
			if candidate != nil {
				op.spec = candidate
			}
		}
	}
	if op.spec == nil {
		// A verb outside the OpenAPI set: still callable, just undocumented.
		op.spec = &openapi.Operation{}
	}
	if doc.Components != nil {
		op.schemas = doc.Components.Schemas
	}
	return op
}

var nonToolChars = regexp.MustCompile(`[^a-zA-Z0-9]+`)

func toolName(info composition.OperationInfo) string {
	if info.Doc.OperationID != "" {
		return info.Doc.OperationID
	}
	path := strings.Trim(nonToolChars.ReplaceAllString(info.Pattern, "_"), "_")
	return strings.ToLower(info.Method) + "_" + path
}

func (o operation) tool() *sdk.Tool {
	description := o.info.Doc.Summary
	if o.info.Doc.Description != "" {
		if description != "" {
			description += "\n\n"
		}
		description += o.info.Doc.Description
	}
	if description != "" {
		description += "\n\n"
	}
	description += "HTTP: " + o.info.Method + " " + o.info.Pattern

	destructive := o.info.Method == http.MethodDelete
	return &sdk.Tool{
		Name:        o.name,
		Description: description,
		InputSchema: o.inputSchema(),
		Annotations: &sdk.ToolAnnotations{
			Title:           o.info.Doc.Summary,
			ReadOnlyHint:    o.info.Method == http.MethodGet,
			DestructiveHint: &destructive,
			IdempotentHint: o.info.Method == http.MethodGet ||
				o.info.Method == http.MethodPut || o.info.Method == http.MethodDelete,
		},
	}
}

const componentPrefix = "#/components/schemas/"

// inputSchema is an object of the path/query parameters plus the body;
// component schemas the body refers to move into $defs so the tool schema
// is self-contained.
func (o operation) inputSchema() json.RawMessage {
	properties := map[string]any{}
	var required []string
	for _, p := range o.spec.Parameters {
		if p.In != string(composition.InPath) && p.In != string(composition.InQuery) {
			continue
		}
		properties[p.Name] = p.Schema
		if p.Required {
			required = append(required, p.Name)
		}
	}
	if body := o.bodySchema(); body != nil {
		properties[BodyArgument] = body
		required = append(required, BodyArgument)
	}
	for _, a := range o.extra {
		properties[a.name] = a.schema
	}

	schema := map[string]any{"type": "object", "properties": properties}
	if len(required) > 0 {
		schema["required"] = required
	}
	raw := mustMarshal(schema)
	if defs := o.definitions(raw); len(defs) > 0 {
		schema["$defs"] = defs
		raw = mustMarshal(schema)
	}
	return bytes.ReplaceAll(raw, []byte(componentPrefix), []byte("#/$defs/"))
}

func (o operation) bodySchema() *openapi.Schema {
	if o.spec.RequestBody == nil {
		return nil
	}
	media := o.spec.RequestBody.Content["application/json"]
	if media == nil {
		return nil
	}
	return media.Schema
}

var componentRef = regexp.MustCompile(regexp.QuoteMeta(componentPrefix) + `([^"]+)`)

// definitions collects the transitive closure of component schemas
// referenced from raw.
func (o operation) definitions(raw []byte) map[string]*openapi.Schema {
	defs := map[string]*openapi.Schema{}
	pending := refNames(raw)
	for len(pending) > 0 {
		name := pending[0]
		pending = pending[1:]
		if _, done := defs[name]; done {
			continue
		}
		schema := o.schemas[name]
		if schema == nil {
			continue
		}
		defs[name] = schema
		pending = append(pending, refNames(mustMarshal(schema))...)
	}
	return defs
}

func refNames(raw []byte) []string {
	var names []string
	for _, m := range componentRef.FindAllSubmatch(raw, -1) {
		names = append(names, string(m[1]))
	}
	return names
}

func mustMarshal(v any) []byte {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return raw
}

func (o operation) handler(upstream http.Handler, adjust []RequestFunc) sdk.ToolHandler {
	return func(ctx context.Context, call *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		args := map[string]json.RawMessage{}
		if len(call.Params.Arguments) > 0 {
			if err := json.Unmarshal(call.Params.Arguments, &args); err != nil {
				return errorResult("arguments must be a JSON object: " + err.Error()), nil
			}
		}
		r, err := o.request(ctx, args)
		if err != nil {
			return errorResult(err.Error()), nil
		}
		for _, fn := range adjust {
			if err := fn(ctx, call, r); err != nil {
				return errorResult(err.Error()), nil
			}
		}
		for _, a := range o.extra {
			value, ok := args[a.name]
			if !ok || string(value) == "null" {
				continue
			}
			if err := a.apply(r, value); err != nil {
				return errorResult(fmt.Sprintf("argument %q: %v", a.name, err)), nil
			}
		}

		rec := &recorder{header: http.Header{}, status: http.StatusOK}
		upstream.ServeHTTP(rec, r)

		text := rec.body.String()
		if text == "" {
			text = http.StatusText(rec.status)
		}
		return &sdk.CallToolResult{
			Content: []sdk.Content{&sdk.TextContent{Text: text}},
			IsError: rec.status >= http.StatusBadRequest,
		}, nil
	}
}

func errorResult(message string) *sdk.CallToolResult {
	return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: message}}, IsError: true}
}

// request builds the HTTP request of the operation from tool arguments.
func (o operation) request(ctx context.Context, args map[string]json.RawMessage) (*http.Request, error) {
	path := strings.TrimSuffix(o.info.Pattern, "{$}")
	query := url.Values{}
	for _, p := range o.info.Params {
		if p.In != composition.InPath && p.In != composition.InQuery {
			continue
		}
		raw, ok := args[p.Name]
		if !ok || string(raw) == "null" {
			if p.Required {
				return nil, fmt.Errorf("missing required argument %q", p.Name)
			}
			continue
		}
		values, err := paramValues(raw)
		if err != nil {
			return nil, fmt.Errorf("argument %q: %w", p.Name, err)
		}
		if p.In == composition.InQuery {
			for _, v := range values {
				query.Add(p.Name, v)
			}
			continue
		}
		if len(values) != 1 {
			return nil, fmt.Errorf("argument %q: a path parameter takes a single value", p.Name)
		}
		path = strings.ReplaceAll(path, "{"+p.Name+"}", url.PathEscape(values[0]))
		path = strings.ReplaceAll(path, "{"+p.Name+"...}", values[0])
	}

	var body []byte
	if o.info.Body != nil {
		body = args[BodyArgument]
		if len(body) == 0 || string(body) == "null" {
			return nil, fmt.Errorf("missing required argument %q", BodyArgument)
		}
	}

	target := path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	r, err := http.NewRequestWithContext(ctx, o.info.Method, target, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if len(body) > 0 {
		r.Header.Set("Content-Type", "application/json")
	}
	r.Header.Set("Accept", "application/json")
	return r, nil
}

// paramValues turns a JSON argument into parameter strings: a scalar is
// one value, an array is a repeated parameter.
func paramValues(raw json.RawMessage) ([]string, error) {
	var list []json.RawMessage
	if err := json.Unmarshal(raw, &list); err == nil {
		values := make([]string, 0, len(list))
		for _, item := range list {
			v, err := scalar(item)
			if err != nil {
				return nil, err
			}
			values = append(values, v)
		}
		return values, nil
	}
	v, err := scalar(raw)
	if err != nil {
		return nil, err
	}
	return []string{v}, nil
}

func scalar(raw json.RawMessage) (string, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s, nil
	}
	text := strings.TrimSpace(string(raw))
	if strings.HasPrefix(text, "{") || strings.HasPrefix(text, "[") {
		return "", fmt.Errorf("must be a string, number or boolean")
	}
	return text, nil
}

// recorder buffers the upstream response of a replayed request.
type recorder struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (r *recorder) Header() http.Header { return r.header }

func (r *recorder) WriteHeader(status int) { r.status = status }

func (r *recorder) Write(p []byte) (int, error) { return r.body.Write(p) }
