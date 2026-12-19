package mcp_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/apipb"

	"github.com/HiveTraum/grpc-composition"
	"github.com/HiveTraum/grpc-composition/bind"
	"github.com/HiveTraum/grpc-composition/mcp"
	"github.com/HiveTraum/grpc-composition/openapi"
)

// apiClient is a mock unary client over apipb.Api — a real proto3 message
// with scalar, enum and nested message fields, so no local codegen is
// needed.
type apiClient struct {
	got *apipb.Api
	err error
}

func (c *apiClient) Call(_ context.Context, req *apipb.Api, _ ...grpc.CallOption) (*apipb.Api, error) {
	c.got = req
	if c.err != nil {
		return nil, c.err
	}
	return req, nil
}

type tenantKey struct{}

func newApp(c *apiClient) *composition.App {
	app := composition.New()
	app.Get("/apis/{name}").Call(c.Call,
		bind.PathString("name", func(req *apipb.Api, v string) { req.Name = v }),
		bind.QueryString("version", func(req *apipb.Api, v string) { req.Version = v }),
	).Doc(composition.Doc{OperationID: "get-api", Summary: "Get an API", Description: "Looks it up by name."})
	app.Put("/apis/{name}").Call(c.Call,
		bind.BodyJSON[apipb.Api](),
		bind.PathString("name", func(req *apipb.Api, v string) { req.Name = v }),
		bind.Ctx(func(ctx context.Context) (string, error) {
			tenant, _ := ctx.Value(tenantKey{}).(string)
			return tenant, nil
		}, func(req *apipb.Api, v string) { req.Edition = v }),
	).Doc(composition.Doc{OperationID: "put-api"})
	app.Delete("/apis/{name}").Call(c.Call,
		bind.PathString("name", func(req *apipb.Api, v string) { req.Name = v }),
	)
	return app
}

func connect(t *testing.T, register func(*sdk.Server)) *sdk.ClientSession {
	t.Helper()
	server := sdk.NewServer(&sdk.Implementation{Name: "test", Version: "0.0.1"}, nil)
	register(server)

	serverTransport, clientTransport := sdk.NewInMemoryTransports()
	serverSession, err := server.Connect(t.Context(), serverTransport, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = serverSession.Close() })

	session, err := sdk.NewClient(&sdk.Implementation{Name: "client", Version: "0.0.1"}, nil).
		Connect(t.Context(), clientTransport, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func tools(t *testing.T, session *sdk.ClientSession) map[string]*sdk.Tool {
	t.Helper()
	list, err := session.ListTools(t.Context(), nil)
	require.NoError(t, err)
	byName := make(map[string]*sdk.Tool, len(list.Tools))
	for _, tool := range list.Tools {
		byName[tool.Name] = tool
	}
	return byName
}

func text(t *testing.T, res *sdk.CallToolResult) string {
	t.Helper()
	require.Len(t, res.Content, 1)
	content, ok := res.Content[0].(*sdk.TextContent)
	require.True(t, ok)
	return content.Text
}

func schemaOf(t *testing.T, tool *sdk.Tool) map[string]any {
	t.Helper()
	raw, err := json.Marshal(tool.InputSchema)
	require.NoError(t, err)
	var schema map[string]any
	require.NoError(t, json.Unmarshal(raw, &schema))
	return schema
}

func TestAddTools_OneToolPerOperation(t *testing.T) {
	app := newApp(&apiClient{})
	byName := tools(t, connect(t, func(s *sdk.Server) { mcp.AddTools(s, app, app) }))

	require.Len(t, byName, 3)

	get := byName["get-api"]
	require.NotNil(t, get)
	assert.Equal(t, "Get an API\n\nLooks it up by name.\n\nHTTP: GET /apis/{name}", get.Description)
	assert.True(t, get.Annotations.ReadOnlyHint)
	assert.True(t, get.Annotations.IdempotentHint)
	assert.False(t, *get.Annotations.DestructiveHint)

	// No OperationID: the name comes from the verb and the pattern.
	del := byName["delete_apis_name"]
	require.NotNil(t, del)
	assert.True(t, *del.Annotations.DestructiveHint)
	assert.False(t, del.Annotations.ReadOnlyHint)
}

func TestAddTools_InputSchema(t *testing.T) {
	app := newApp(&apiClient{})
	byName := tools(t, connect(t, func(s *sdk.Server) { mcp.AddTools(s, app, app) }))

	get := schemaOf(t, byName["get-api"])
	assert.Equal(t, "object", get["type"])
	assert.Equal(t, []any{"name"}, get["required"])
	props := get["properties"].(map[string]any)
	assert.Equal(t, map[string]any{"type": "string"}, props["name"])
	assert.Contains(t, props, "version")
	assert.NotContains(t, props, mcp.BodyArgument)

	put := schemaOf(t, byName["put-api"])
	assert.ElementsMatch(t, []any{"name", mcp.BodyArgument}, put["required"])
	body := put["properties"].(map[string]any)[mcp.BodyArgument].(map[string]any)
	bodyProps := body["properties"].(map[string]any)
	assert.Contains(t, bodyProps, "version")
	// Fields filled from the path and the context are the server's: the
	// agent must not see them.
	assert.NotContains(t, bodyProps, "name")
	assert.NotContains(t, bodyProps, "edition")

	// Nested messages are referenced from $defs, transitively, and no
	// OpenAPI component reference leaks into the tool schema.
	defs := put["$defs"].(map[string]any)
	assert.Contains(t, defs, "google.protobuf.Method")
	assert.Contains(t, defs, "google.protobuf.Option")
	raw, _ := json.Marshal(put)
	assert.NotContains(t, string(raw), "#/components/schemas/")
	assert.Contains(t, string(raw), `"#/$defs/google.protobuf.Method"`)
}

func TestCall_PathAndQueryArguments(t *testing.T) {
	client := &apiClient{}
	app := newApp(client)
	session := connect(t, func(s *sdk.Server) { mcp.AddTools(s, app, app) })

	res, err := session.CallTool(t.Context(), &sdk.CallToolParams{
		Name:      "get-api",
		Arguments: map[string]any{"name": "billing/v1 beta", "version": "v2"},
	})

	require.NoError(t, err)
	require.False(t, res.IsError, text(t, res))
	assert.Equal(t, "billing/v1 beta", client.got.Name)
	assert.Equal(t, "v2", client.got.Version)
	assert.JSONEq(t, `{"name":"billing/v1 beta","version":"v2"}`, text(t, res))
}

func TestCall_BodyGoesThroughBinders(t *testing.T) {
	client := &apiClient{}
	app := newApp(client)
	session := connect(t, func(s *sdk.Server) { mcp.AddTools(s, app, app) })

	res, err := session.CallTool(t.Context(), &sdk.CallToolParams{
		Name: "put-api",
		Arguments: map[string]any{
			"name": "billing",
			"body": map[string]any{"name": "spoofed", "edition": "spoofed", "version": "v3", "methods": []any{map[string]any{"name": "Charge"}}},
		},
	})

	require.NoError(t, err)
	require.False(t, res.IsError, text(t, res))
	assert.Equal(t, "billing", client.got.Name)
	assert.Equal(t, "v3", client.got.Version)
	assert.Empty(t, client.got.Edition)
	require.Len(t, client.got.Methods, 1)
	assert.Equal(t, "Charge", client.got.Methods[0].Name)
}

func TestCall_MissingArguments(t *testing.T) {
	client := &apiClient{}
	app := newApp(client)
	session := connect(t, func(s *sdk.Server) { mcp.AddTools(s, app, app) })

	res, err := session.CallTool(t.Context(), &sdk.CallToolParams{Name: "get-api", Arguments: map[string]any{}})
	require.NoError(t, err)
	assert.True(t, res.IsError)
	assert.Contains(t, text(t, res), `"name"`)

	res, err = session.CallTool(t.Context(), &sdk.CallToolParams{Name: "put-api", Arguments: map[string]any{"name": "x"}})
	require.NoError(t, err)
	assert.True(t, res.IsError)
	assert.Contains(t, text(t, res), `"body"`)

	assert.Nil(t, client.got, "upstream must not be called")
}

func TestCall_UpstreamErrorBecomesToolError(t *testing.T) {
	app := newApp(&apiClient{err: status.Error(codes.NotFound, "no such api")})
	session := connect(t, func(s *sdk.Server) { mcp.AddTools(s, app, app) })

	res, err := session.CallTool(t.Context(), &sdk.CallToolParams{Name: "get-api", Arguments: map[string]any{"name": "x"}})

	require.NoError(t, err)
	assert.True(t, res.IsError)
	var problem composition.ProblemDetails
	require.NoError(t, json.Unmarshal([]byte(text(t, res)), &problem))
	assert.Equal(t, http.StatusNotFound, problem.Status)
	assert.Equal(t, "no such api", problem.Detail)
}

func TestExclude(t *testing.T) {
	app := newApp(&apiClient{})
	byName := tools(t, connect(t, func(s *sdk.Server) {
		mcp.AddTools(s, app, app, mcp.Exclude("put-api", "delete_apis_name"))
	}))

	assert.Len(t, byName, 1)
	assert.Contains(t, byName, "get-api")
}

// The replayed request runs through whatever wraps the App, and
// WithRequest decides what identity it carries.
func TestWithRequest_FeedsUpstreamMiddleware(t *testing.T) {
	client := &apiClient{}
	app := newApp(client)
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenant := r.Header.Get("X-Tenant")
		if tenant == "" {
			http.Error(w, "no tenant", http.StatusUnauthorized)
			return
		}
		app.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), tenantKey{}, tenant)))
	})

	call := func(tenant string) *sdk.CallToolResult {
		session := connect(t, func(s *sdk.Server) {
			mcp.AddTools(s, app, upstream, mcp.WithRequest(func(_ context.Context, _ *sdk.CallToolRequest, r *http.Request) error {
				if tenant == "denied" {
					return errors.New("tenant is not allowed")
				}
				r.Header.Set("X-Tenant", tenant)
				return nil
			}))
		})
		res, err := session.CallTool(t.Context(), &sdk.CallToolParams{
			Name:      "put-api",
			Arguments: map[string]any{"name": "billing", "body": map[string]any{}},
		})
		require.NoError(t, err)
		return res
	}

	res := call("acme")
	require.False(t, res.IsError, text(t, res))
	assert.Equal(t, "acme", client.got.Edition)

	res = call("")
	assert.True(t, res.IsError)
	assert.Equal(t, "no tenant", strings.TrimSpace(text(t, res)))

	client.got = nil
	res = call("denied")
	assert.True(t, res.IsError)
	assert.Equal(t, "tenant is not allowed", text(t, res))
	assert.Nil(t, client.got)
}

func TestAddTools_DuplicateNamePanics(t *testing.T) {
	var c apiClient
	app := composition.New()
	app.Get("/a").Call(c.Call).Doc(composition.Doc{OperationID: "same"})
	app.Get("/b").Call(c.Call).Doc(composition.Doc{OperationID: "same"})

	server := sdk.NewServer(&sdk.Implementation{Name: "test", Version: "0.0.1"}, nil)
	assert.PanicsWithValue(t,
		`mcp: tool "same" is produced by both "GET /a" and "GET /b"; set distinct OperationIDs`,
		func() { mcp.AddTools(server, app, app) })
}

type headerTransport map[string]string

func (h headerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	for k, v := range h {
		r.Header.Set(k, v)
	}
	return http.DefaultTransport.RoundTrip(r)
}

// Over the HTTP transport the headers of the MCP request are available to
// the call, and only the allowlisted ones are replayed.
func TestForwardHeaders(t *testing.T) {
	var seen http.Header
	app := newApp(&apiClient{})
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r.Header.Clone()
		app.ServeHTTP(w, r)
	})
	server := sdk.NewServer(&sdk.Implementation{Name: "test", Version: "0.0.1"}, nil)
	mcp.AddTools(server, app, upstream, mcp.ForwardHeaders("authorization", "X-Tenant"))
	httpServer := httptest.NewServer(sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return server }, nil))
	t.Cleanup(httpServer.Close)

	session, err := sdk.NewClient(&sdk.Implementation{Name: "client", Version: "0.0.1"}, nil).Connect(t.Context(),
		&sdk.StreamableClientTransport{
			Endpoint: httpServer.URL,
			HTTPClient: &http.Client{Transport: headerTransport{
				"Authorization": "Bearer t0ken", "X-Tenant": "acme", "X-Secret": "do-not-forward",
			}},
		}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })

	res, err := session.CallTool(t.Context(), &sdk.CallToolParams{Name: "get-api", Arguments: map[string]any{"name": "x"}})

	require.NoError(t, err)
	require.False(t, res.IsError, text(t, res))
	assert.Equal(t, "Bearer t0ken", seen.Get("Authorization"))
	assert.Equal(t, "acme", seen.Get("X-Tenant"))
	assert.Empty(t, seen.Get("X-Secret"))
}

func TestArgument_AdvertisedAndApplied(t *testing.T) {
	client := &apiClient{}
	app := newApp(client)
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		app.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), tenantKey{}, r.Header.Get("X-Tenant"))))
	})
	applied := 0
	session := connect(t, func(s *sdk.Server) {
		mcp.AddTools(s, app, upstream,
			mcp.Argument("tenant", &openapi.Schema{Type: "string", Description: "Tenant to act in"},
				func(r *http.Request, value json.RawMessage) error {
					applied++
					var tenant string
					if err := json.Unmarshal(value, &tenant); err != nil {
						return errors.New("must be a string")
					}
					r.Header.Set("X-Tenant", tenant)
					return nil
				}),
			// The operation's own "version" query parameter wins.
			mcp.Argument("version", &openapi.Schema{Type: "integer"},
				func(*http.Request, json.RawMessage) error { return errors.New("must not be called") }),
		)
	})

	byName := tools(t, session)
	for _, name := range []string{"get-api", "put-api"} {
		properties := schemaOf(t, byName[name])["properties"].(map[string]any)
		assert.Equal(t, map[string]any{"type": "string", "description": "Tenant to act in"}, properties["tenant"], name)
		assert.NotContains(t, schemaOf(t, byName[name])["required"], "tenant", name)
	}
	version := schemaOf(t, byName["get-api"])["properties"].(map[string]any)["version"].(map[string]any)
	assert.Equal(t, "string", version["type"])

	res, err := session.CallTool(t.Context(), &sdk.CallToolParams{
		Name:      "put-api",
		Arguments: map[string]any{"name": "billing", "body": map[string]any{}, "tenant": "acme"},
	})
	require.NoError(t, err)
	require.False(t, res.IsError, text(t, res))
	assert.Equal(t, "acme", client.got.Edition)

	res, err = session.CallTool(t.Context(), &sdk.CallToolParams{
		Name:      "get-api",
		Arguments: map[string]any{"name": "billing", "version": "v2"},
	})
	require.NoError(t, err)
	require.False(t, res.IsError, text(t, res))
	assert.Equal(t, "v2", client.got.Version)
	assert.Equal(t, 1, applied, "an absent argument is not applied")

	client.got = nil
	res, err = session.CallTool(t.Context(), &sdk.CallToolParams{
		Name:      "get-api",
		Arguments: map[string]any{"name": "billing", "tenant": 7},
	})
	require.NoError(t, err)
	assert.True(t, res.IsError)
	assert.Equal(t, `argument "tenant": must be a string`, text(t, res))
	assert.Nil(t, client.got)
}
