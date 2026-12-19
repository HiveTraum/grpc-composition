// End-to-end tests for the multiservice example. Both gRPC backends run
// for real (in-process, over bufconn); for failure scenarios one of them
// is replaced by a fake while the other stays real — the pattern for
// testing "what does the BFF do when backend X is down".
package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/HiveTraum/grpc-composition/examples/multiservice/orderpb"
	"github.com/HiveTraum/grpc-composition/examples/multiservice/userpb"
)

// newTestServer wires the app over both real backends.
func newTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	users, orders, cleanup := newBackends()
	return serve(t, newApp(users, orders), cleanup)
}

func serve(t *testing.T, h http.Handler, cleanup func()) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(func() {
		srv.Close()
		cleanup()
	})
	return srv
}

func get(t *testing.T, url string) *http.Response {
	t.Helper()
	resp, err := http.Get(url)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func decodeJSON(t *testing.T, body io.Reader, v any) {
	t.Helper()
	require.NoError(t, json.NewDecoder(body).Decode(v))
}

func decodeProto(t *testing.T, body io.Reader, msg proto.Message) {
	t.Helper()
	buf, err := io.ReadAll(body)
	require.NoError(t, err)
	require.NoError(t, protojson.Unmarshal(buf, msg), "protojson decode: %s", buf)
}

// ===== Straight proxies: one route, one backend =====

func TestProxy_UserService(t *testing.T) {
	srv := newTestServer(t)

	resp := get(t, srv.URL+"/users/1")
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var u userpb.User
	decodeProto(t, resp.Body, &u)
	require.Equal(t, "Alice", u.Name)
}

func TestProxy_OrderService_PathAndEnumQuery(t *testing.T) {
	srv := newTestServer(t)

	resp := get(t, srv.URL+"/users/1/orders?status=ORDER_STATUS_SHIPPED")
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var list orderpb.ListOrdersResponse
	decodeProto(t, resp.Body, &list)
	require.Len(t, list.Orders, 1)
	require.Equal(t, "o-2", list.Orders[0].Id)
}

// ===== Parallel fan-out =====

func TestProfile_CombinesBothServices(t *testing.T) {
	srv := newTestServer(t)

	resp := get(t, srv.URL+"/users/1/profile")
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var p ProfileDTO
	decodeJSON(t, resp.Body, &p)
	require.Equal(t, UserDTO{ID: "1", Name: "Alice", Email: "alice@example.com"}, p.User)
	require.Len(t, p.Orders, 2)
	require.Equal(t, "ORDER_STATUS_DELIVERED", p.Orders[0].Status)
	require.Equal(t, int64(4200+1999), p.TotalSpentCents)
}

func TestProfile_UnknownUser_IsNotFound(t *testing.T) {
	srv := newTestServer(t)

	// OrderService happily returns an empty list for user 42; the
	// UserService NotFound decides the outcome.
	resp := get(t, srv.URL+"/users/42/profile")
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	require.Equal(t, "application/problem+json", resp.Header.Get("Content-Type"))
}

// downOrders is an OrderService that is unavailable. Embedding the
// interface means only the methods the test exercises need a body.
type downOrders struct{ orderpb.OrderServiceClient }

func (downOrders) ListOrders(context.Context, *orderpb.ListOrdersRequest, ...grpc.CallOption) (*orderpb.ListOrdersResponse, error) {
	return nil, status.Error(codes.Unavailable, "orders db is on fire")
}

func TestProfile_OrderServiceDown_IsUnavailable(t *testing.T) {
	users, _, cleanup := newBackends()
	srv := serve(t, newApp(users, downOrders{}), cleanup)

	resp := get(t, srv.URL+"/users/1/profile")
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)

	// 5xx details are redacted: the upstream message must not leak.
	var prob map[string]any
	decodeJSON(t, resp.Body, &prob)
	require.Equal(t, "internal error", prob["detail"])
}

// ===== Sequential composition =====

func TestOrderDetails_ResolvesCustomer(t *testing.T) {
	srv := newTestServer(t)

	resp := get(t, srv.URL+"/orders/o-3/details")
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var d OrderDetailsDTO
	decodeJSON(t, resp.Body, &d)
	require.Equal(t, "o-3", d.Order.ID)
	require.NotNil(t, d.Customer)
	require.Equal(t, "Bob", d.Customer.Name)
}

func TestOrderDetails_DeletedCustomer_IsPartialResponse(t *testing.T) {
	srv := newTestServer(t)

	resp := get(t, srv.URL+"/orders/o-9/details")
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var raw map[string]json.RawMessage
	decodeJSON(t, resp.Body, &raw)
	require.JSONEq(t, "null", string(raw["customer"]))
	require.Contains(t, string(raw["order"]), `"o-9"`)
}

func TestOrderDetails_UnknownOrder_IsNotFound(t *testing.T) {
	srv := newTestServer(t)

	resp := get(t, srv.URL+"/orders/nope/details")
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
}

// ===== Cross-cutting: metadata reaches both backends =====

// recordingUsers / recordingOrders capture the incoming x-request-id as
// seen by the outgoing call — the value the real gRPC server would get.
type recordingUsers struct {
	userpb.UserServiceClient
	seen *[]string
}

func (c recordingUsers) GetUser(ctx context.Context, req *userpb.GetUserRequest, opts ...grpc.CallOption) (*userpb.User, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	*c.seen = append(*c.seen, "users:"+first(md.Get("x-request-id")))
	return c.UserServiceClient.GetUser(ctx, req, opts...)
}

type recordingOrders struct {
	orderpb.OrderServiceClient
	seen *[]string
}

func (c recordingOrders) GetOrder(ctx context.Context, req *orderpb.GetOrderRequest, opts ...grpc.CallOption) (*orderpb.Order, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	*c.seen = append(*c.seen, "orders:"+first(md.Get("x-request-id")))
	return c.OrderServiceClient.GetOrder(ctx, req, opts...)
}

func first(v []string) string {
	if len(v) == 0 {
		return ""
	}
	return v[0]
}

func TestMetadataForward_ReachesBothBackends(t *testing.T) {
	users, orders, cleanup := newBackends()
	var seen []string // sequential endpoint → no concurrent appends
	srv := serve(t, newApp(recordingUsers{users, &seen}, recordingOrders{orders, &seen}), cleanup)

	req, err := http.NewRequest(http.MethodGet, srv.URL+"/orders/o-1/details", nil)
	require.NoError(t, err)
	req.Header.Set("X-Request-ID", "req-123")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, http.StatusOK, resp.StatusCode)

	require.Equal(t, []string{"orders:req-123", "users:req-123"}, seen)
}

// ===== OpenAPI =====

func TestOpenAPI_HasSchemasFromBothServices(t *testing.T) {
	srv := newTestServer(t)

	resp := get(t, srv.URL+"/openapi.json")
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var doc struct {
		Paths      map[string]any `json:"paths"`
		Components struct {
			Schemas map[string]any `json:"schemas"`
		} `json:"components"`
	}
	decodeJSON(t, resp.Body, &doc)
	require.Contains(t, doc.Paths, "/users/{id}")
	require.Contains(t, doc.Paths, "/users/{id}/orders")
	// Composed endpoints are documented too.
	require.Contains(t, doc.Paths, "/users/{id}/profile")
	require.Contains(t, doc.Paths, "/orders/{id}/details")
	require.Contains(t, doc.Components.Schemas, "multiservice.userpb.User")
	require.Contains(t, doc.Components.Schemas, "multiservice.orderpb.Order")
}

func TestDocsUI(t *testing.T) {
	srv := newTestServer(t)

	resp := get(t, srv.URL+"/docs")
	require.Equal(t, http.StatusOK, resp.StatusCode)
	page, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Contains(t, string(page), `url: "/openapi.json"`)
}
