package composition_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/apipb"
	"google.golang.org/protobuf/types/known/sourcecontextpb"
	"google.golang.org/protobuf/types/known/typepb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/HiveTraum/grpc-composition"
	"github.com/HiveTraum/grpc-composition/bind"
)

// ===== Mock gRPC client (stand-in for protoc-gen-go-grpc output). =====

type GetUserRequest struct {
	Id string
}

type GetUserResponse struct {
	Id   string
	Name string
}

type ListUsersRequest struct {
	Limit int32
}

type ListUsersResponse struct {
	Count int32
}

type SearchRequest struct {
	Page      int32
	Big       int64
	Published bool
}

type SearchResponse struct {
	Page      int32
	Big       int64
	Published bool
}

type mockClient struct {
	getUserErr error
}

func (c *mockClient) GetUser(_ context.Context, req *GetUserRequest, _ ...grpc.CallOption) (*GetUserResponse, error) {
	if c.getUserErr != nil {
		return nil, c.getUserErr
	}
	return &GetUserResponse{Id: req.Id, Name: "User-" + req.Id}, nil
}

func (c *mockClient) ListUsers(_ context.Context, req *ListUsersRequest, _ ...grpc.CallOption) (*ListUsersResponse, error) {
	return &ListUsersResponse{Count: req.Limit}, nil
}

func (c *mockClient) Search(_ context.Context, req *SearchRequest, _ ...grpc.CallOption) (*SearchResponse, error) {
	return &SearchResponse{Page: req.Page, Big: req.Big, Published: req.Published}, nil
}

// ===== Tests =====

func TestProxy_PathBinding(t *testing.T) {
	client := &mockClient{}

	mux := http.NewServeMux()
	mux.Handle("GET /users/{id}", composition.Call(client.GetUser,
		bind.Path("id", func(req *GetUserRequest, v string) error { req.Id = v; return nil }),
	))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/users/42")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status: got %d want 200", resp.StatusCode)
	}

	var body GetUserResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Id != "42" || body.Name != "User-42" {
		t.Fatalf("body: %+v", body)
	}
}

func TestProxy_QueryBinding(t *testing.T) {
	client := &mockClient{}

	mux := http.NewServeMux()
	mux.Handle("GET /users", composition.Call(client.ListUsers,
		bind.Query("limit", func(req *ListUsersRequest, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return err
			}
			req.Limit = int32(n)
			return nil
		}),
	))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/users?limit=10")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	var body ListUsersResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Count != 10 {
		t.Fatalf("count: got %d want 10", body.Count)
	}
}

func TestProxy_GRPCErrorMapping(t *testing.T) {
	cases := []struct {
		name       string
		code       codes.Code
		msg        string
		wantStatus int
		wantMsg    string
	}{
		{"NotFound", codes.NotFound, "no user", http.StatusNotFound, "no user"},
		{"InvalidArgument", codes.InvalidArgument, "bad id", http.StatusBadRequest, "bad id"},
		{"PermissionDenied", codes.PermissionDenied, "nope", http.StatusForbidden, "nope"},
		{"Unauthenticated", codes.Unauthenticated, "who", http.StatusUnauthorized, "who"},
		{"AlreadyExists", codes.AlreadyExists, "dup", http.StatusConflict, "dup"},
		{"FailedPrecondition", codes.FailedPrecondition, "precond", http.StatusUnprocessableEntity, "precond"},
		{"ResourceExhausted", codes.ResourceExhausted, "rate", http.StatusTooManyRequests, "rate"},
		{"Aborted", codes.Aborted, "abort", http.StatusConflict, "abort"},
		{"Unavailable", codes.Unavailable, "leak this!", http.StatusServiceUnavailable, "internal error"},
		{"Internal", codes.Internal, "leak this!", http.StatusInternalServerError, "internal error"},
		{"Unknown", codes.Unknown, "leak this!", http.StatusInternalServerError, "internal error"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &mockClient{getUserErr: status.Error(tc.code, tc.msg)}

			mux := http.NewServeMux()
			mux.Handle("GET /users/{id}", composition.Call(client.GetUser,
				bind.Path("id", func(req *GetUserRequest, v string) error { req.Id = v; return nil }),
			))

			srv := httptest.NewServer(mux)
			defer srv.Close()

			resp, err := http.Get(srv.URL + "/users/42")
			if err != nil {
				t.Fatalf("http: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("status: got %d want %d", resp.StatusCode, tc.wantStatus)
			}

			var body composition.ProblemDetails
			if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if body.Detail != tc.wantMsg {
				t.Fatalf("detail: got %q want %q", body.Detail, tc.wantMsg)
			}
			if body.Status != tc.wantStatus {
				t.Fatalf("body.status: got %d want %d", body.Status, tc.wantStatus)
			}
		})
	}
}

// ===== protojson serialization path =====

type wrapperClient struct{}

func (c *wrapperClient) Echo(_ context.Context, req *wrapperspb.StringValue, _ ...grpc.CallOption) (*wrapperspb.StringValue, error) {
	return &wrapperspb.StringValue{Value: "echo:" + req.Value}, nil
}

func TestProxy_ProtoJSONOutput(t *testing.T) {
	client := &wrapperClient{}

	mux := http.NewServeMux()
	mux.Handle("GET /echo/{v}", composition.Call(client.Echo,
		bind.Path("v", func(req *wrapperspb.StringValue, v string) error { req.Value = v; return nil }),
	))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/echo/hello")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	buf, _ := io.ReadAll(resp.Body)
	got := strings.TrimSpace(string(buf))
	// protojson serializes wrapperspb.StringValue as a bare JSON string,
	// not as an object. This proves we are using protojson, not encoding/json.
	want := `"echo:hello"`
	if got != want {
		t.Fatalf("body: got %s want %s", got, want)
	}
}

// ===== Body binders (BodyJSON / BodyJSONInto / BodyJSONMap / Body) =====

type EchoDTO struct {
	Text string `json:"text"`
}

func TestBodyJSONInto(t *testing.T) {
	client := &wrapperClient{}
	mux := http.NewServeMux()
	mux.Handle("POST /echo", composition.Call(client.Echo,
		bind.BodyJSONInto(func(dto EchoDTO, req *wrapperspb.StringValue) error {
			if dto.Text == "" {
				return fmt.Errorf("text required")
			}
			req.Value = strings.ToUpper(dto.Text)
			return nil
		}),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	t.Run("ok", func(t *testing.T) {
		resp := doPost(t, srv.URL+"/echo", "application/json",
			strings.NewReader(`{"text":"hello"}`))
		buf, _ := io.ReadAll(resp.Body)
		got := strings.TrimSpace(string(buf))
		if got != `"echo:HELLO"` {
			t.Fatalf("body: got %s", got)
		}
	})

	t.Run("apply error → 400", func(t *testing.T) {
		resp := doPost(t, srv.URL+"/echo", "application/json",
			strings.NewReader(`{"text":""}`))
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status: got %d want 400", resp.StatusCode)
		}
		var body composition.ProblemDetails
		decodeJSON(t, resp, &body)
		if !strings.Contains(body.Detail, "text required") {
			t.Fatalf("detail: got %q", body.Detail)
		}
	})
}

func TestBodyJSONMap(t *testing.T) {
	client := &wrapperClient{}
	mux := http.NewServeMux()
	mux.Handle("POST /echo", composition.Call(client.Echo,
		bind.BodyJSONMap(func(dto EchoDTO, req *wrapperspb.StringValue) {
			req.Value = strings.ToUpper(dto.Text)
		}),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doPost(t, srv.URL+"/echo", "application/json",
		strings.NewReader(`{"text":"hello"}`))
	buf, _ := io.ReadAll(resp.Body)
	got := strings.TrimSpace(string(buf))
	if got != `"echo:HELLO"` {
		t.Fatalf("body: got %s", got)
	}
}

func TestBody_CustomParse(t *testing.T) {
	client := &wrapperClient{}
	mux := http.NewServeMux()
	mux.Handle("POST /raw", composition.Call(client.Echo,
		// Treat raw body as the string value directly — demonstrates
		// the generic escape hatch for non-JSON formats.
		bind.Body(func(data []byte, req *wrapperspb.StringValue) error {
			req.Value = string(data)
			return nil
		}),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doPost(t, srv.URL+"/raw", "text/plain",
		strings.NewReader("plain text body"))
	buf, _ := io.ReadAll(resp.Body)
	got := strings.TrimSpace(string(buf))
	if got != `"echo:plain text body"` {
		t.Fatalf("body: got %s", got)
	}
}

// ===== BodyJSON (proto-direct via protojson) =====

func TestBodyJSON(t *testing.T) {
	client := &wrapperClient{}

	mux := http.NewServeMux()
	mux.Handle("POST /echo", composition.Call(client.Echo,
		bind.BodyJSON[wrapperspb.StringValue](),
	))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	// protojson encodes StringValue as a bare JSON string literal.
	resp, err := http.Post(srv.URL+"/echo", "application/json", strings.NewReader(`"world"`))
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status: got %d want 200", resp.StatusCode)
	}

	buf, _ := io.ReadAll(resp.Body)
	got := strings.TrimSpace(string(buf))
	want := `"echo:world"`
	if got != want {
		t.Fatalf("body: got %s want %s", got, want)
	}
}

// ===== Map (response transformation) =====

type UserDTO struct {
	ID          string `json:"id"`
	DisplayName string `json:"display_name"`
}

func TestProxy_Map(t *testing.T) {
	client := &mockClient{}

	mux := http.NewServeMux()
	mux.Handle("GET /users/{id}", composition.Call(client.GetUser,
		bind.Path("id", func(req *GetUserRequest, v string) error { req.Id = v; return nil }),
	).Map(func(_ context.Context, resp *GetUserResponse) any {
		return UserDTO{ID: resp.Id, DisplayName: "Mr. " + resp.Name}
	}))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/users/42")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	var body UserDTO
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.ID != "42" || body.DisplayName != "Mr. User-42" {
		t.Fatalf("body: %+v", body)
	}
}

// ===== OnSuccess (custom HTTP status) =====

func TestProxy_OnSuccess(t *testing.T) {
	client := &mockClient{}

	mux := http.NewServeMux()
	mux.Handle("GET /users/{id}", composition.Call(client.GetUser,
		bind.Path("id", func(req *GetUserRequest, v string) error { req.Id = v; return nil }),
	).OnSuccess(http.StatusCreated))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/users/42")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status: got %d want 201", resp.StatusCode)
	}
}

// ===== Typed sugar helpers (PathString/QueryString, PathInt32/64, PathBool, QueryInt32/64, QueryBool, PathAs, QueryAs) =====

func TestPathString(t *testing.T) {
	client := &mockClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /users/{id}", composition.Call(client.GetUser,
		bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v }),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/users/abc-42")
	var body GetUserResponse
	decodeJSON(t, resp, &body)
	if body.Id != "abc-42" {
		t.Fatalf("id: got %q want %q", body.Id, "abc-42")
	}
}

func TestQueryString(t *testing.T) {
	type NameReq struct{ Name string }
	type NameResp struct{ Name string }
	echo := func(_ context.Context, req *NameReq, _ ...grpc.CallOption) (*NameResp, error) {
		return &NameResp{Name: req.Name}, nil
	}

	mux := http.NewServeMux()
	mux.Handle("GET /search", composition.Call(echo,
		bind.QueryString("q", func(req *NameReq, v string) { req.Name = v }),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	t.Run("present", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/search?q=alice")
		var body NameResp
		decodeJSON(t, resp, &body)
		if body.Name != "alice" {
			t.Fatalf("name: got %q want %q", body.Name, "alice")
		}
	})

	t.Run("absent → empty string", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/search")
		var body NameResp
		decodeJSON(t, resp, &body)
		if body.Name != "" {
			t.Fatalf("name: got %q want empty", body.Name)
		}
	})
}

func TestQueryInt32(t *testing.T) {
	client := &mockClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /search", composition.Call(client.Search,
		bind.QueryInt32("page", func(req *SearchRequest, v int32) { req.Page = v }),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	t.Run("ok", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/search?page=7")
		var body SearchResponse
		decodeJSON(t, resp, &body)
		if body.Page != 7 {
			t.Fatalf("page: got %d want 7", body.Page)
		}
	})

	t.Run("empty leaves zero", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/search")
		var body SearchResponse
		decodeJSON(t, resp, &body)
		if body.Page != 0 {
			t.Fatalf("page: got %d want 0 (default)", body.Page)
		}
	})

	t.Run("bad input → 400 with prefix", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/search?page=oops")
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status: got %d want 400", resp.StatusCode)
		}
		var body composition.ProblemDetails
		decodeJSON(t, resp, &body)
		if !strings.Contains(body.Detail, "page") {
			t.Fatalf("detail: %q does not contain %q", body.Detail, "page")
		}
	})
}

func TestPathInt64_Bool(t *testing.T) {
	client := &mockClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /search/{big}/{pub}", composition.Call(client.Search,
		bind.PathInt64("big", func(req *SearchRequest, v int64) { req.Big = v }),
		bind.PathBool("pub", func(req *SearchRequest, v bool) { req.Published = v }),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	t.Run("ok", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/search/9999999999/true")
		var body SearchResponse
		decodeJSON(t, resp, &body)
		if body.Big != 9999999999 || body.Published != true {
			t.Fatalf("body: %+v", body)
		}
	})

	t.Run("bad bool → 400", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/search/1/maybe")
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status: got %d want 400", resp.StatusCode)
		}
	})
}

// ===== Enum binders =====

// LabelReq / LabelResp use descriptorpb.FieldDescriptorProto_Label as a real
// generated protobuf enum (values: LABEL_OPTIONAL=1, LABEL_REQUIRED=2,
// LABEL_REPEATED=3) so we can exercise PathEnum / QueryEnum without
// shipping our own test-only .proto.
type LabelReq struct {
	L descriptorpb.FieldDescriptorProto_Label
}
type LabelResp struct {
	L descriptorpb.FieldDescriptorProto_Label
}

type labelClient struct{}

func (c *labelClient) Echo(_ context.Context, req *LabelReq, _ ...grpc.CallOption) (*LabelResp, error) {
	return &LabelResp{L: req.L}, nil
}

func TestPathEnum(t *testing.T) {
	client := &labelClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /labels/{l}", composition.Call(client.Echo,
		bind.PathEnum("l", func(req *LabelReq, v descriptorpb.FieldDescriptorProto_Label) { req.L = v }),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	t.Run("by name", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/labels/LABEL_REQUIRED")
		var body LabelResp
		decodeJSON(t, resp, &body)
		if body.L != descriptorpb.FieldDescriptorProto_LABEL_REQUIRED {
			t.Fatalf("got %v want LABEL_REQUIRED", body.L)
		}
	})

	t.Run("by number", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/labels/3") // LABEL_REPEATED
		var body LabelResp
		decodeJSON(t, resp, &body)
		if body.L != descriptorpb.FieldDescriptorProto_LABEL_REPEATED {
			t.Fatalf("got %v want LABEL_REPEATED", body.L)
		}
	})

	t.Run("unknown name → 400", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/labels/NOPE")
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status: got %d want 400", resp.StatusCode)
		}
	})

	t.Run("unknown number → 400", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/labels/99")
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status: got %d want 400", resp.StatusCode)
		}
	})

	t.Run("case-sensitive: lowercase rejected", func(t *testing.T) {
		// Verifies strict matching: "label_required" is not a valid proto name.
		resp := doGet(t, srv.URL+"/labels/label_required")
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status: got %d want 400 (case-sensitive matching)", resp.StatusCode)
		}
	})
}

func TestQueryEnum(t *testing.T) {
	client := &labelClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /labels", composition.Call(client.Echo,
		bind.QueryEnum("l", func(req *LabelReq, v descriptorpb.FieldDescriptorProto_Label) { req.L = v }),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	t.Run("present by name", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/labels?l=LABEL_OPTIONAL")
		var body LabelResp
		decodeJSON(t, resp, &body)
		if body.L != descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL {
			t.Fatalf("got %v want LABEL_OPTIONAL", body.L)
		}
	})

	t.Run("absent → zero value", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/labels")
		var body LabelResp
		decodeJSON(t, resp, &body)
		// Zero of the type — there is no enum value with number 0 in this
		// enum, but the int32 zero value is what we expect with empty query.
		if int32(body.L) != 0 {
			t.Fatalf("got %v want zero", body.L)
		}
	})

	t.Run("bad value → 400", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/labels?l=NOPE")
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status: got %d want 400", resp.StatusCode)
		}
	})
}

func TestPathAs_CustomParser(t *testing.T) {
	client := &mockClient{}
	parseHex := func(s string) (int32, error) {
		n, err := strconv.ParseInt(s, 16, 32)
		return int32(n), err
	}
	mux := http.NewServeMux()
	mux.Handle("GET /hex/{v}", composition.Call(client.Search,
		bind.PathAs("v", parseHex, func(req *SearchRequest, v int32) { req.Page = v }),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/hex/ff")
	var body SearchResponse
	decodeJSON(t, resp, &body)
	if body.Page != 255 {
		t.Fatalf("page: got %d want 255", body.Page)
	}
}

// ===== Binder error propagation =====

// When a setter returns an error (e.g. parse failure), the framework must
// short-circuit, skip the gRPC call, and return HTTP 400 with the message.
func TestProxy_BinderError(t *testing.T) {
	client := &mockClient{}

	mux := http.NewServeMux()
	mux.Handle("GET /users", composition.Call(client.ListUsers,
		bind.Query("limit", func(req *ListUsersRequest, v string) error {
			n, err := strconv.Atoi(v)
			if err != nil {
				return fmt.Errorf("limit: %w", err)
			}
			req.Limit = int32(n)
			return nil
		}),
	))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/users?limit=notanumber")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status: got %d want 400", resp.StatusCode)
	}

	var body composition.ProblemDetails
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !strings.Contains(body.Detail, "limit") {
		t.Fatalf("detail: got %q want one containing %q", body.Detail, "limit")
	}
}

// ===== Custom path extractor (chi compatibility hook) =====

func TestSetDefaultPathExtractor(t *testing.T) {
	// Replace the extractor so it ignores the actual URL and returns a
	// fixed value. This proves bind.Path goes through PathExtractor, not
	// directly through r.PathValue.
	composition.SetDefaultPathExtractor(func(_ *http.Request, name string) string {
		return "extracted-" + name
	})
	defer composition.SetDefaultPathExtractor(nil) // restore stdlib

	client := &mockClient{}

	mux := http.NewServeMux()
	mux.Handle("GET /users/{id}", composition.Call(client.GetUser,
		bind.Path("id", func(req *GetUserRequest, v string) error { req.Id = v; return nil }),
	))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/users/ignored")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	var body GetUserResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	// Despite the URL containing "ignored", the bound Id reflects the
	// custom extractor's output: "extracted-id".
	if body.Id != "extracted-id" {
		t.Fatalf("id: got %q want %q", body.Id, "extracted-id")
	}
}

// ===== RFC 7807 error details + WithErrorMapper =====

func TestRFC7807_BadRequest(t *testing.T) {
	// Server returns InvalidArgument with two field violations,
	// the way protovalidate or a hand-rolled interceptor would.
	st, err := status.New(codes.InvalidArgument, "validation failed").WithDetails(
		&errdetails.BadRequest{
			FieldViolations: []*errdetails.BadRequest_FieldViolation{
				{Field: "user.email", Description: "must be a valid email"},
				{Field: "user.age", Description: "must be >= 18"},
			},
		},
	)
	if err != nil {
		t.Fatalf("withDetails: %v", err)
	}
	client := &mockClient{getUserErr: st.Err()}

	mux := http.NewServeMux()
	mux.Handle("GET /users/{id}", composition.Call(client.GetUser,
		bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v }),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/users/42")

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status: got %d want 400", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("content-type: got %q want application/problem+json", ct)
	}

	var body composition.ProblemDetails
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Status != 400 || body.Title != "Bad Request" || body.Detail != "validation failed" {
		t.Fatalf("envelope: %+v", body)
	}
	if len(body.Errors) != 2 {
		t.Fatalf("errors: got %d want 2 — %+v", len(body.Errors), body.Errors)
	}
	if body.Errors[0].Field != "user.email" || body.Errors[1].Field != "user.age" {
		t.Fatalf("field violations: %+v", body.Errors)
	}
}

func TestRFC7807_ErrorInfo(t *testing.T) {
	st, err := status.New(codes.ResourceExhausted, "too many requests").WithDetails(
		&errdetails.ErrorInfo{
			Reason:   "RATE_LIMIT_EXCEEDED",
			Domain:   "billing.example.com",
			Metadata: map[string]string{"retry_after": "60"},
		},
	)
	if err != nil {
		t.Fatalf("withDetails: %v", err)
	}
	client := &mockClient{getUserErr: st.Err()}

	mux := http.NewServeMux()
	mux.Handle("GET /users/{id}", composition.Call(client.GetUser,
		bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v }),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/users/42")

	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status: got %d want 429", resp.StatusCode)
	}

	var body composition.ProblemDetails
	decodeJSON(t, resp, &body)
	if body.Reason != "RATE_LIMIT_EXCEEDED" {
		t.Fatalf("reason: got %q", body.Reason)
	}
	if body.Type != "billing.example.com/RATE_LIMIT_EXCEEDED" {
		t.Fatalf("type: got %q", body.Type)
	}
	if body.Metadata["retry_after"] != "60" {
		t.Fatalf("metadata: %+v", body.Metadata)
	}
}

func TestRFC7807_5xx_RedactsDetails(t *testing.T) {
	// Server returns Internal with details — both message AND details
	// must be redacted, never reaching the client.
	st, err := status.New(codes.Internal, "sql: password rejected by host db-master-3").WithDetails(
		&errdetails.ErrorInfo{Reason: "DB_PASSWORD_INVALID", Domain: "internal"},
	)
	if err != nil {
		t.Fatalf("withDetails: %v", err)
	}
	client := &mockClient{getUserErr: st.Err()}

	mux := http.NewServeMux()
	mux.Handle("GET /users/{id}", composition.Call(client.GetUser,
		bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v }),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/users/42")

	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status: got %d want 500", resp.StatusCode)
	}

	var body composition.ProblemDetails
	decodeJSON(t, resp, &body)
	if body.Detail != "internal error" {
		t.Fatalf("detail must be redacted: got %q", body.Detail)
	}
	if body.Reason != "" || body.Type != "" {
		t.Fatalf("details must be redacted: %+v", body)
	}
	if strings.Contains(body.Detail, "password") || strings.Contains(body.Detail, "db-master-3") {
		t.Fatalf("upstream secrets leaked into 5xx body: %q", body.Detail)
	}
}

func TestWithErrorMapper_PerRoute(t *testing.T) {
	client := &mockClient{getUserErr: status.Error(codes.NotFound, "no user")}

	// Per-route mapper that produces a totally different shape (e.g. legacy API).
	legacy := func(err error) (int, any) {
		return 418, map[string]string{"legacy_code": "TEAPOT", "msg": err.Error()}
	}

	mux := http.NewServeMux()
	mux.Handle("GET /users/{id}", composition.Call(client.GetUser,
		bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v }),
	).WithErrorMapper(legacy))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/users/42")

	if resp.StatusCode != http.StatusTeapot {
		t.Fatalf("status: got %d want 418 (per-route mapper)", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content-type: got %q want application/json (non-Problem body)", ct)
	}

	var body map[string]string
	decodeJSON(t, resp, &body)
	if body["legacy_code"] != "TEAPOT" {
		t.Fatalf("body: %+v", body)
	}
}

func TestSetDefaultErrorMapper(t *testing.T) {
	composition.SetDefaultErrorMapper(func(err error) (int, any) {
		return 599, map[string]string{"custom": "yes", "msg": err.Error()}
	})
	defer composition.SetDefaultErrorMapper(nil) // restore RFC 7807 default

	client := &mockClient{getUserErr: status.Error(codes.NotFound, "x")}
	mux := http.NewServeMux()
	mux.Handle("GET /users/{id}", composition.Call(client.GetUser,
		bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v }),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/users/42")
	if resp.StatusCode != 599 {
		t.Fatalf("status: got %d want 599 (custom default)", resp.StatusCode)
	}
	var body map[string]string
	decodeJSON(t, resp, &body)
	if body["custom"] != "yes" {
		t.Fatalf("body: %+v", body)
	}
}

// ===== App + metadata forwarding =====

// captureClient stores the outgoing gRPC metadata seen at invocation
// time, so tests can assert which headers got forwarded.
type captureClient struct {
	captured metadata.MD
}

func (c *captureClient) Echo(ctx context.Context, req *wrapperspb.StringValue, _ ...grpc.CallOption) (*wrapperspb.StringValue, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	c.captured = md.Copy()
	return &wrapperspb.StringValue{Value: req.Value}, nil
}

func TestApp_MetadataForward(t *testing.T) {
	app := composition.New(
		composition.WithMetadataForward("Authorization", "X-Request-ID"),
	)

	client := &captureClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /echo/{v}", composition.Call(client.Echo,
		bind.PathString("v", func(req *wrapperspb.StringValue, v string) { req.Value = v }),
	))
	srv := httptest.NewServer(app.Handler(mux))
	defer srv.Close()

	req, _ := http.NewRequest("GET", srv.URL+"/echo/hi", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	req.Header.Set("X-Request-ID", "req-42")
	req.Header.Set("X-Not-Forwarded", "should-not-leak")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	if got := client.captured.Get("authorization"); len(got) != 1 || got[0] != "Bearer secret-token" {
		t.Fatalf("authorization: %v", got)
	}
	if got := client.captured.Get("x-request-id"); len(got) != 1 || got[0] != "req-42" {
		t.Fatalf("x-request-id: %v", got)
	}
	if got := client.captured.Get("x-not-forwarded"); len(got) != 0 {
		t.Fatalf("x-not-forwarded must NOT be forwarded: %v", got)
	}
}

func TestApp_NoForwarding_PassThrough(t *testing.T) {
	// App with no forwarding should return inner handler unchanged
	// and not add any outgoing metadata.
	app := composition.New()

	client := &captureClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /echo/{v}", composition.Call(client.Echo,
		bind.PathString("v", func(req *wrapperspb.StringValue, v string) { req.Value = v }),
	))
	srv := httptest.NewServer(app.Handler(mux))
	defer srv.Close()

	req, _ := http.NewRequest("GET", srv.URL+"/echo/hi", nil)
	req.Header.Set("Authorization", "Bearer x")
	doReq(t, req)

	if len(client.captured) != 0 {
		t.Fatalf("expected empty outgoing md, got %v", client.captured)
	}
}

func TestApp_MetadataForward_MultipleValues(t *testing.T) {
	// Multi-value headers (Accept-Language: en, ru) preserve all values.
	app := composition.New(composition.WithMetadataForward("Accept-Language"))

	client := &captureClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /echo/{v}", composition.Call(client.Echo,
		bind.PathString("v", func(req *wrapperspb.StringValue, v string) { req.Value = v }),
	))
	srv := httptest.NewServer(app.Handler(mux))
	defer srv.Close()

	req, _ := http.NewRequest("GET", srv.URL+"/echo/hi", nil)
	req.Header.Add("Accept-Language", "en")
	req.Header.Add("Accept-Language", "ru")
	doReq(t, req)

	if got := client.captured.Get("accept-language"); len(got) != 2 || got[0] != "en" || got[1] != "ru" {
		t.Fatalf("accept-language: %v", got)
	}
}

// ===== Header binders =====

type HeaderReq struct {
	TenantID string
	Limit    int32
	Strict   bool
	Ratio    float64
}
type HeaderResp struct {
	TenantID string
	Limit    int32
	Strict   bool
	Ratio    float64
}

type headerClient struct{}

func (c *headerClient) Echo(_ context.Context, req *HeaderReq, _ ...grpc.CallOption) (*HeaderResp, error) {
	return &HeaderResp{TenantID: req.TenantID, Limit: req.Limit, Strict: req.Strict, Ratio: req.Ratio}, nil
}

func TestHeaderString(t *testing.T) {
	client := &headerClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /h", composition.Call(client.Echo,
		bind.HeaderString("X-Tenant-ID", func(req *HeaderReq, v string) { req.TenantID = v }),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	req, _ := http.NewRequest("GET", srv.URL+"/h", nil)
	req.Header.Set("X-Tenant-ID", "acme-co")
	resp := doReq(t, req)

	var body HeaderResp
	decodeJSON(t, resp, &body)
	if body.TenantID != "acme-co" {
		t.Fatalf("tenant_id: %q", body.TenantID)
	}
}

func TestHeader_RequiredMissing(t *testing.T) {
	client := &headerClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /h", composition.Call(client.Echo,
		bind.Header("X-Tenant-ID", func(req *HeaderReq, v string) error {
			if v == "" {
				return fmt.Errorf("X-Tenant-ID is required")
			}
			req.TenantID = v
			return nil
		}),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/h")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status: got %d want 400", resp.StatusCode)
	}
	var body composition.ProblemDetails
	decodeJSON(t, resp, &body)
	if !strings.Contains(body.Detail, "X-Tenant-ID") {
		t.Fatalf("detail: %q", body.Detail)
	}
}

func TestHeaderInt32(t *testing.T) {
	client := &headerClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /h", composition.Call(client.Echo,
		bind.HeaderInt32("X-Rate-Limit", func(req *HeaderReq, v int32) { req.Limit = v }),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	t.Run("present", func(t *testing.T) {
		req, _ := http.NewRequest("GET", srv.URL+"/h", nil)
		req.Header.Set("X-Rate-Limit", "100")
		resp := doReq(t, req)
		var body HeaderResp
		decodeJSON(t, resp, &body)
		if body.Limit != 100 {
			t.Fatalf("limit: %d", body.Limit)
		}
	})

	t.Run("absent → zero", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/h")
		var body HeaderResp
		decodeJSON(t, resp, &body)
		if body.Limit != 0 {
			t.Fatalf("limit: got %d want 0", body.Limit)
		}
	})

	t.Run("bad value → 400", func(t *testing.T) {
		req, _ := http.NewRequest("GET", srv.URL+"/h", nil)
		req.Header.Set("X-Rate-Limit", "oops")
		resp := doReq(t, req)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status: got %d want 400", resp.StatusCode)
		}
	})
}

func TestPathFloat64_QueryFloat64(t *testing.T) {
	client := &headerClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /scale/{ratio}", composition.Call(client.Echo,
		bind.PathFloat64("ratio", func(req *HeaderReq, v float64) { req.Ratio = v }),
	))
	mux.Handle("GET /q", composition.Call(client.Echo,
		bind.QueryFloat64("ratio", func(req *HeaderReq, v float64) { req.Ratio = v }),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	t.Run("PathFloat64 ok", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/scale/0.5")
		var body HeaderResp
		decodeJSON(t, resp, &body)
		if body.Ratio != 0.5 {
			t.Fatalf("ratio: %v", body.Ratio)
		}
	})

	t.Run("PathFloat64 bad → 400", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/scale/oops")
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status: got %d", resp.StatusCode)
		}
	})

	t.Run("QueryFloat64 absent", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/q")
		var body HeaderResp
		decodeJSON(t, resp, &body)
		if body.Ratio != 0 {
			t.Fatalf("ratio: %v want 0", body.Ratio)
		}
	})

	t.Run("QueryFloat64 present", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/q?ratio=3.14")
		var body HeaderResp
		decodeJSON(t, resp, &body)
		if body.Ratio != 3.14 {
			t.Fatalf("ratio: %v", body.Ratio)
		}
	})
}

// ===== Aggregate handler =====

func TestAggregate_ReturnsProtoMessage(t *testing.T) {
	// Aggregator that returns a proto message — should serialize via
	// protojson and 200 by default.
	mux := http.NewServeMux()
	mux.Handle("GET /agg", composition.Aggregate(
		func(ctx context.Context, r *http.Request) (any, error) {
			return &wrapperspb.StringValue{Value: "from-aggregate"}, nil
		},
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/agg")

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status: got %d want 200", resp.StatusCode)
	}
	buf, _ := io.ReadAll(resp.Body)
	got := strings.TrimSpace(string(buf))
	// protojson encodes StringValue as a bare JSON string literal.
	if got != `"from-aggregate"` {
		t.Fatalf("body: got %s", got)
	}
}

func TestAggregate_ReturnsCustomStruct(t *testing.T) {
	type FeedResponse struct {
		User  string   `json:"user"`
		Posts []string `json:"posts"`
	}

	mux := http.NewServeMux()
	mux.Handle("GET /feed", composition.Aggregate(
		func(ctx context.Context, r *http.Request) (any, error) {
			return FeedResponse{User: "alice", Posts: []string{"p1", "p2"}}, nil
		},
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/feed")
	buf, _ := io.ReadAll(resp.Body)
	got := strings.TrimSpace(string(buf))
	const want = `{"user":"alice","posts":["p1","p2"]}`
	if got != want {
		t.Fatalf("body: got %s want %s", got, want)
	}
}

func TestAggregate_OnSuccess(t *testing.T) {
	mux := http.NewServeMux()
	mux.Handle("POST /resources", composition.Aggregate(
		func(ctx context.Context, r *http.Request) (any, error) {
			return map[string]string{"id": "42"}, nil
		},
	).OnSuccess(http.StatusCreated))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doPost(t, srv.URL+"/resources", "application/json", nil)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("status: got %d want 201", resp.StatusCode)
	}
}

func TestAggregate_GRPCError(t *testing.T) {
	// Aggregator returns a gRPC error — should hit DefaultErrorMapper
	// (RFC 7807) and produce application/problem+json.
	mux := http.NewServeMux()
	mux.Handle("GET /agg", composition.Aggregate(
		func(ctx context.Context, r *http.Request) (any, error) {
			return nil, status.Error(codes.NotFound, "thing missing")
		},
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/agg")

	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status: got %d want 404", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("content-type: %q", ct)
	}
	var prob composition.ProblemDetails
	decodeJSON(t, resp, &prob)
	if prob.Detail != "thing missing" {
		t.Fatalf("detail: %q", prob.Detail)
	}
}

func TestAggregate_NonGRPCErrorMappedToInternal(t *testing.T) {
	mux := http.NewServeMux()
	mux.Handle("GET /agg", composition.Aggregate(
		func(ctx context.Context, r *http.Request) (any, error) {
			return nil, fmt.Errorf("something bad happened with credentials") // plain error
		},
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/agg")

	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status: got %d want 500", resp.StatusCode)
	}
	var prob composition.ProblemDetails
	decodeJSON(t, resp, &prob)
	// 5xx redacts upstream detail — plain error message must NOT leak.
	if strings.Contains(prob.Detail, "credentials") {
		t.Fatalf("upstream detail leaked into 5xx: %q", prob.Detail)
	}
}

func TestAggregate_WithErrorMapper(t *testing.T) {
	legacy := func(err error) (int, any) {
		return 418, map[string]string{"legacy": "yes"}
	}
	mux := http.NewServeMux()
	mux.Handle("GET /agg", composition.Aggregate(
		func(ctx context.Context, r *http.Request) (any, error) {
			return nil, status.Error(codes.NotFound, "x")
		},
	).WithErrorMapper(legacy))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/agg")
	if resp.StatusCode != http.StatusTeapot {
		t.Fatalf("status: got %d want 418", resp.StatusCode)
	}
}

// ===== HeaderEnum =====

func TestHeaderEnum(t *testing.T) {
	type RoleReq struct {
		R descriptorpb.FieldDescriptorProto_Label
	}
	type RoleResp struct {
		R descriptorpb.FieldDescriptorProto_Label
	}
	echo := func(_ context.Context, req *RoleReq, _ ...grpc.CallOption) (*RoleResp, error) {
		return &RoleResp{R: req.R}, nil
	}

	mux := http.NewServeMux()
	mux.Handle("GET /e", composition.Call(echo,
		bind.HeaderEnum("X-Label", func(req *RoleReq, v descriptorpb.FieldDescriptorProto_Label) { req.R = v }),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	t.Run("present by name", func(t *testing.T) {
		req, _ := http.NewRequest("GET", srv.URL+"/e", nil)
		req.Header.Set("X-Label", "LABEL_REPEATED")
		resp := doReq(t, req)
		var body RoleResp
		decodeJSON(t, resp, &body)
		if body.R != descriptorpb.FieldDescriptorProto_LABEL_REPEATED {
			t.Fatalf("label: got %v", body.R)
		}
	})

	t.Run("present by number", func(t *testing.T) {
		req, _ := http.NewRequest("GET", srv.URL+"/e", nil)
		req.Header.Set("X-Label", "2") // LABEL_REQUIRED
		resp := doReq(t, req)
		var body RoleResp
		decodeJSON(t, resp, &body)
		if body.R != descriptorpb.FieldDescriptorProto_LABEL_REQUIRED {
			t.Fatalf("label: got %v", body.R)
		}
	})

	t.Run("absent → zero", func(t *testing.T) {
		resp := doGet(t, srv.URL+"/e")
		var body RoleResp
		decodeJSON(t, resp, &body)
		if int32(body.R) != 0 {
			t.Fatalf("label: got %v want zero", body.R)
		}
	})

	t.Run("invalid → 400", func(t *testing.T) {
		req, _ := http.NewRequest("GET", srv.URL+"/e", nil)
		req.Header.Set("X-Label", "label_required") // lowercase rejected
		resp := doReq(t, req)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status: got %d want 400", resp.StatusCode)
		}
	})
}

// ===== App as router (generic methods on a non-generic type) =====

func TestApp_VerbMethods(t *testing.T) {
	client := &mockClient{}

	app := composition.New()
	app.Get("/users/{id}").Call(client.GetUser,
		bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v }),
	)
	app.Post("/users").Call(client.ListUsers,
		bind.BodyJSONMap(func(dto struct {
			Limit int32 `json:"limit"`
		}, req *ListUsersRequest) {
			req.Limit = dto.Limit
		}),
	).OnSuccess(http.StatusCreated)
	app.Delete("/users/{id}").Call(client.GetUser,
		bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v }),
	)

	srv := httptest.NewServer(app)
	defer srv.Close()

	t.Run("get", func(t *testing.T) {
		resp, err := http.Get(srv.URL + "/users/42")
		if err != nil {
			t.Fatalf("http: %v", err)
		}
		defer resp.Body.Close()
		var body GetUserResponse
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if body.Id != "42" || body.Name != "User-42" {
			t.Fatalf("body: %+v", body)
		}
	})

	t.Run("post honours OnSuccess", func(t *testing.T) {
		resp, err := http.Post(srv.URL+"/users", "application/json",
			strings.NewReader(`{"limit":7}`))
		if err != nil {
			t.Fatalf("http: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("status: got %d want 201", resp.StatusCode)
		}
		var body ListUsersResponse
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if body.Count != 7 {
			t.Fatalf("body: %+v", body)
		}
	})

	t.Run("verb is part of the pattern", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodPut, srv.URL+"/users/42", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("http: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("status: got %d want 405 (PUT not registered)", resp.StatusCode)
		}
	})
}

func TestApp_HandleAggregate(t *testing.T) {
	app := composition.New()
	app.Handle("GET /feed", composition.Aggregate(
		func(_ context.Context, _ *http.Request) (any, error) {
			return map[string]int{"items": 2}, nil
		},
	))

	srv := httptest.NewServer(app)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/feed")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()
	var body map[string]int
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body["items"] != 2 {
		t.Fatalf("body: %+v", body)
	}
}

func TestApp_ServeHTTP_ForwardsMetadata(t *testing.T) {
	client := &captureClient{}

	app := composition.New(composition.WithMetadataForward("Authorization"))
	app.Get("/echo/{v}").Call(client.Echo,
		bind.PathString("v", func(req *wrapperspb.StringValue, v string) { req.Value = v }),
	)

	srv := httptest.NewServer(app)
	defer srv.Close()

	req, _ := http.NewRequest("GET", srv.URL+"/echo/hi", nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	req.Header.Set("X-Not-Forwarded", "should-not-leak")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	if got := client.captured.Get("authorization"); len(got) != 1 || got[0] != "Bearer secret-token" {
		t.Fatalf("authorization: %v", got)
	}
	if got := client.captured.Get("x-not-forwarded"); len(got) != 0 {
		t.Fatalf("x-not-forwarded must NOT be forwarded: %v", got)
	}
}

// ===== Typed callbacks enabled by generic methods =====

func TestProxy_Map_TypedDTO(t *testing.T) {
	client := &mockClient{}

	app := composition.New()
	// The transformer returns UserDTO, not any: Out is inferred from it.
	app.Get("/users/{id}").Call(client.GetUser,
		bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v }),
	).Map(func(_ context.Context, resp *GetUserResponse) UserDTO {
		return UserDTO{ID: resp.Id, DisplayName: "Mr. " + resp.Name}
	})

	srv := httptest.NewServer(app)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/users/42")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	var body UserDTO
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.ID != "42" || body.DisplayName != "Mr. User-42" {
		t.Fatalf("body: %+v", body)
	}
}

func TestWithErrorMapper_TypedBody(t *testing.T) {
	type LegacyError struct {
		LegacyCode string `json:"legacy_code"`
		Msg        string `json:"msg"`
	}

	client := &mockClient{getUserErr: status.Error(codes.NotFound, "no user")}

	app := composition.New()
	// Body is inferred as LegacyError — the mapper needs no any.
	app.Get("/users/{id}").Call(client.GetUser,
		bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v }),
	).WithErrorMapper(func(err error) (int, LegacyError) {
		return http.StatusTeapot, LegacyError{LegacyCode: "TEAPOT", Msg: err.Error()}
	})

	srv := httptest.NewServer(app)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/users/42")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusTeapot {
		t.Fatalf("status: got %d want 418", resp.StatusCode)
	}
	var body LegacyError
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.LegacyCode != "TEAPOT" {
		t.Fatalf("body: %+v", body)
	}
}

// An ErrorMapper value still satisfies the generic mapper methods
// (Body = any), so pre-existing mappers keep compiling.
func TestWithErrorMapper_AcceptsErrorMapperValue(t *testing.T) {
	var mapper composition.ErrorMapper = func(error) (int, any) {
		return http.StatusTeapot, map[string]string{"legacy_code": "TEAPOT"}
	}

	client := &mockClient{getUserErr: status.Error(codes.NotFound, "no user")}

	app := composition.New()
	app.Get("/users/{id}").Call(client.GetUser,
		bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v }),
	).WithErrorMapper(mapper)
	app.Handle("GET /feed", composition.Aggregate(
		func(_ context.Context, _ *http.Request) (any, error) {
			return nil, status.Error(codes.NotFound, "no feed")
		},
	).WithErrorMapper(mapper))

	srv := httptest.NewServer(app)
	defer srv.Close()

	for _, path := range []string{"/users/42", "/feed"} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("http %s: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusTeapot {
			t.Fatalf("%s status: got %d want 418", path, resp.StatusCode)
		}
	}
}

// ===== protojson marshal options =====

// apiClient returns an empty proto3 message (apipb.Api), so the difference
// between default marshaling ({}) and EmitUnpopulated (zero-value fields
// present) is observable without codegen.
type apiClient struct{}

func (c *apiClient) Get(_ context.Context, _ *GetUserRequest, _ ...grpc.CallOption) (*apipb.Api, error) {
	return &apipb.Api{}, nil
}

// doGet, doPost and doReq perform an HTTP request, fail the test on a
// transport error and close the response body on test cleanup.
func doGet(t *testing.T, url string) *http.Response {
	t.Helper()
	return mustResponse(t)(http.Get(url))
}

func doPost(t *testing.T, url, contentType string, body io.Reader) *http.Response {
	t.Helper()
	return mustResponse(t)(http.Post(url, contentType, body))
}

func doReq(t *testing.T, req *http.Request) *http.Response {
	t.Helper()
	return mustResponse(t)(http.DefaultClient.Do(req))
}

func mustResponse(t *testing.T) func(*http.Response, error) *http.Response {
	t.Helper()
	return func(resp *http.Response, err error) *http.Response {
		t.Helper()
		if err != nil {
			t.Fatalf("http: %v", err)
		}
		t.Cleanup(func() { resp.Body.Close() })
		return resp
	}
}

// decodeJSON decodes the response body into v, failing the test on error.
func decodeJSON(t *testing.T, resp *http.Response, v any) {
	t.Helper()
	if err := json.NewDecoder(resp.Body).Decode(v); err != nil {
		t.Fatalf("decode: %v", err)
	}
}

func fetchJSONObject(t *testing.T, url string) map[string]any {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status: got %d want 200", resp.StatusCode)
	}
	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return body
}

func TestSetDefaultMarshalOptions_EmitUnpopulated(t *testing.T) {
	t.Cleanup(func() { composition.SetDefaultMarshalOptions(protojson.MarshalOptions{}) })

	client := &apiClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /api", composition.Call(client.Get))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	if body := fetchJSONObject(t, srv.URL+"/api"); len(body) != 0 {
		t.Fatalf("default marshal: want empty object, got %v", body)
	}

	composition.SetDefaultMarshalOptions(protojson.MarshalOptions{EmitUnpopulated: true})

	body := fetchJSONObject(t, srv.URL+"/api")
	if _, ok := body["name"]; !ok {
		t.Fatalf("EmitUnpopulated: want zero-value fields present, got %v", body)
	}
}

func TestWithMarshalOptions_PerRoute(t *testing.T) {
	client := &apiClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /default", composition.Call(client.Get))
	mux.Handle("GET /emit", composition.Call(client.Get).
		WithMarshalOptions(protojson.MarshalOptions{EmitUnpopulated: true}))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	if body := fetchJSONObject(t, srv.URL+"/default"); len(body) != 0 {
		t.Fatalf("default route: want empty object, got %v", body)
	}
	if body := fetchJSONObject(t, srv.URL+"/emit"); len(body) == 0 {
		t.Fatal("per-route EmitUnpopulated: want zero-value fields present, got empty object")
	}
}

// ===== MapReasons =====

func reasonServer(t *testing.T, callErr error, table map[string]composition.ReasonMapping) *httptest.Server {
	t.Helper()
	client := &mockClient{getUserErr: callErr}
	mux := http.NewServeMux()
	mux.Handle("GET /users/{id}", composition.Call(client.GetUser,
		bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v }),
	).WithErrorMapper(composition.MapReasons(table, nil)))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestMapReasons_MatchedReason(t *testing.T) {
	st, err := status.New(codes.FailedPrecondition, "upstream message").WithDetails(
		&errdetails.ErrorInfo{Reason: "NAME_TAKEN", Domain: "example.com"},
	)
	if err != nil {
		t.Fatalf("WithDetails: %v", err)
	}
	srv := reasonServer(t, st.Err(), map[string]composition.ReasonMapping{
		"NAME_TAKEN": {Status: http.StatusConflict, Detail: "name already taken"},
	})

	resp, err := http.Get(srv.URL + "/users/1")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("status: got %d want 409", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("content-type: got %q", ct)
	}
	var prob composition.ProblemDetails
	if err := json.NewDecoder(resp.Body).Decode(&prob); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if prob.Detail != "name already taken" {
		t.Fatalf("detail: got %q", prob.Detail)
	}
	if prob.Reason != "NAME_TAKEN" || prob.Type != "example.com/NAME_TAKEN" {
		t.Fatalf("reason/type: got %q / %q", prob.Reason, prob.Type)
	}
}

func TestMapReasons_UpstreamDetailWhenEmpty(t *testing.T) {
	st, err := status.New(codes.FailedPrecondition, "upstream message").WithDetails(
		&errdetails.ErrorInfo{Reason: "REPO_HOST_DOWN", Domain: "example.com"},
	)
	if err != nil {
		t.Fatalf("WithDetails: %v", err)
	}
	srv := reasonServer(t, st.Err(), map[string]composition.ReasonMapping{
		"REPO_HOST_DOWN": {Status: http.StatusServiceUnavailable},
	})

	resp, err := http.Get(srv.URL + "/users/1")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status: got %d want 503", resp.StatusCode)
	}
	var prob composition.ProblemDetails
	if err := json.NewDecoder(resp.Body).Decode(&prob); err != nil {
		t.Fatalf("decode: %v", err)
	}
	// 5xx with no declared detail: free text redacted, structured members kept.
	if prob.Detail != "internal error" {
		t.Fatalf("detail: got %q want redacted", prob.Detail)
	}
	if prob.Reason != "REPO_HOST_DOWN" {
		t.Fatalf("reason: got %q", prob.Reason)
	}
}

func TestMapReasons_FallbackOnUnknownReason(t *testing.T) {
	st, err := status.New(codes.FailedPrecondition, "upstream message").WithDetails(
		&errdetails.ErrorInfo{Reason: "SOMETHING_ELSE", Domain: "example.com"},
	)
	if err != nil {
		t.Fatalf("WithDetails: %v", err)
	}
	srv := reasonServer(t, st.Err(), map[string]composition.ReasonMapping{
		"NAME_TAKEN": {Status: http.StatusConflict},
	})

	resp, err := http.Get(srv.URL + "/users/1")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	// Falls through to the default mapper: FailedPrecondition → 422.
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("status: got %d want 422", resp.StatusCode)
	}
	var prob composition.ProblemDetails
	if err := json.NewDecoder(resp.Body).Decode(&prob); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if prob.Detail != "upstream message" {
		t.Fatalf("detail: got %q", prob.Detail)
	}
}

func TestMapReasons_FallbackOnPlainError(t *testing.T) {
	srv := reasonServer(t, fmt.Errorf("boom"), map[string]composition.ReasonMapping{
		"NAME_TAKEN": {Status: http.StatusConflict},
	})

	resp, err := http.Get(srv.URL + "/users/1")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status: got %d want 500", resp.StatusCode)
	}
}

// ===== bind.Ctx =====

type identityKey struct{}

func TestBindCtx(t *testing.T) {
	client := &mockClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /me", composition.Call(client.GetUser,
		bind.Ctx(
			func(ctx context.Context) (string, error) {
				v, ok := ctx.Value(identityKey{}).(string)
				if !ok {
					return "", fmt.Errorf("no identity")
				}
				return v, nil
			},
			func(req *GetUserRequest, v string) { req.Id = v },
		),
	))

	// Simulated auth middleware: puts the identity into the context.
	withIdentity := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if id := r.Header.Get("X-Test-Identity"); id != "" {
			r = r.WithContext(context.WithValue(r.Context(), identityKey{}, id))
		}
		mux.ServeHTTP(w, r)
	})

	srv := httptest.NewServer(withIdentity)
	defer srv.Close()

	req, err := http.NewRequest(http.MethodGet, srv.URL+"/me", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("X-Test-Identity", "org-7")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status: got %d want 200", resp.StatusCode)
	}
	var body GetUserResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Id != "org-7" {
		t.Fatalf("body: %+v", body)
	}
}

func TestBindCtx_GetError(t *testing.T) {
	client := &mockClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /me", composition.Call(client.GetUser,
		bind.Ctx(
			func(_ context.Context) (string, error) { return "", fmt.Errorf("no identity") },
			func(req *GetUserRequest, v string) { req.Id = v },
		),
	))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/me")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status: got %d want 400", resp.StatusCode)
	}
	var prob composition.ProblemDetails
	if err := json.NewDecoder(resp.Body).Decode(&prob); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if prob.Detail != "bind: context: no identity" {
		t.Fatalf("detail: got %q", prob.Detail)
	}
}

// ===== Body size limit =====

func TestBodyLimit(t *testing.T) {
	bind.SetDefaultMaxBodyBytes(16)
	t.Cleanup(func() { bind.SetDefaultMaxBodyBytes(10 << 20) })

	client := &mockClient{}
	mux := http.NewServeMux()
	mux.Handle("POST /echo", composition.Call(client.GetUser,
		bind.Body(func(data []byte, req *GetUserRequest) error {
			req.Id = string(data)
			return nil
		}),
	))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Post(srv.URL+"/echo", "text/plain", strings.NewReader("short"))
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("small body status: got %d want 200", resp.StatusCode)
	}

	resp, err = http.Post(srv.URL+"/echo", "text/plain", strings.NewReader(strings.Repeat("x", 64)))
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body status: got %d want 413", resp.StatusCode)
	}
	var prob composition.ProblemDetails
	if err := json.NewDecoder(resp.Body).Decode(&prob); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if prob.Status != http.StatusRequestEntityTooLarge {
		t.Fatalf("problem status: got %d", prob.Status)
	}
}

func TestBodyLimit_Disabled(t *testing.T) {
	bind.SetDefaultMaxBodyBytes(0)
	t.Cleanup(func() { bind.SetDefaultMaxBodyBytes(10 << 20) })

	client := &mockClient{}
	mux := http.NewServeMux()
	mux.Handle("POST /echo", composition.Call(client.GetUser,
		bind.Body(func(data []byte, req *GetUserRequest) error {
			req.Id = string(data)
			return nil
		}),
	))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Post(srv.URL+"/echo", "text/plain", strings.NewReader(strings.Repeat("x", 1<<20)))
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status with disabled limit: got %d want 200", resp.StatusCode)
	}
}

// ===== Binder interface / App registration =====

func TestBinderFunc_CustomBinder(t *testing.T) {
	client := &mockClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /custom", composition.Call(client.GetUser,
		composition.BinderFunc[GetUserRequest](func(_ *http.Request, req *GetUserRequest) error {
			req.Id = "custom"
			return nil
		}),
	))

	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/custom")
	if err != nil {
		t.Fatalf("http: %v", err)
	}
	defer resp.Body.Close()

	var body GetUserResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Id != "custom" {
		t.Fatalf("body: %+v", body)
	}
}

func TestApp_PathBinderMismatch_PanicsAtRegistration(t *testing.T) {
	client := &mockClient{}
	app := composition.New()

	defer func() {
		if recover() == nil {
			t.Fatal("expected panic: path binder name absent from the pattern")
		}
	}()
	app.Get("/users/{id}").Call(client.GetUser,
		bind.PathString("nope", func(req *GetUserRequest, v string) { req.Id = v }),
	)
}

func TestApp_Operations(t *testing.T) {
	client := &mockClient{}
	app := composition.New()
	app.Get("/users/{id}").Call(client.GetUser,
		bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v }),
	).Doc(composition.Doc{OperationID: "get-user"})
	app.Handle("GET /opaque", http.NotFoundHandler()) // not a proxy — excluded

	ops := app.Operations()
	if len(ops) != 1 {
		t.Fatalf("operations: %+v", ops)
	}
	op := ops[0]
	if op.Method != http.MethodGet || op.Pattern != "/users/{id}" || op.Doc.OperationID != "get-user" {
		t.Fatalf("operation: %+v", op)
	}
	if len(op.Params) != 1 || op.Params[0].In != composition.InPath || op.Params[0].Name != "id" || !op.Params[0].Required {
		t.Fatalf("params: %+v", op.Params)
	}
}

// ===== Call chains (And / Then) =====

type Order struct {
	Id     string
	UserId string
}

type GetOrderRequest struct {
	Id string
}

type ListOrdersRequest struct {
	UserId string
	Limit  int32
}

type ListOrdersResponse struct {
	Orders []*Order
}

// orderClient is a second backend for the chain tests; calls counts every
// gRPC invocation so tests can assert no call was made.
type orderClient struct {
	err   error
	calls atomic.Int32
}

func (c *orderClient) GetOrder(_ context.Context, req *GetOrderRequest, _ ...grpc.CallOption) (*Order, error) {
	c.calls.Add(1)
	if c.err != nil {
		return nil, c.err
	}
	return &Order{Id: req.Id, UserId: "u-" + req.Id}, nil
}

func (c *orderClient) ListOrders(_ context.Context, req *ListOrdersRequest, _ ...grpc.CallOption) (*ListOrdersResponse, error) {
	c.calls.Add(1)
	if c.err != nil {
		return nil, c.err
	}
	out := &ListOrdersResponse{}
	for i := range req.Limit {
		out.Orders = append(out.Orders, &Order{Id: fmt.Sprintf("o%d", i), UserId: req.UserId})
	}
	return out, nil
}

type ProfileDTO struct {
	Name   string `json:"name"`
	Orders int    `json:"orders"`
}

func profileGroup(users *mockClient, orders *orderClient) *composition.Route {
	return composition.Call(users.GetUser,
		bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v }),
	).And(orders.ListOrders,
		bind.PathString("id", func(req *ListOrdersRequest, v string) { req.UserId = v }),
		bind.QueryInt32("limit", func(req *ListOrdersRequest, v int32) { req.Limit = v }),
	).Map(func(_ context.Context, u *GetUserResponse, l *ListOrdersResponse) ProfileDTO {
		return ProfileDTO{Name: u.Name, Orders: len(l.Orders)}
	})
}

func TestAnd_Map(t *testing.T) {
	app := composition.New()
	app.Handle("GET /users/{id}/profile", profileGroup(&mockClient{}, &orderClient{}))
	srv := httptest.NewServer(app)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/users/7/profile?limit=3")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status: got %d want 200", resp.StatusCode)
	}
	var body ProfileDTO
	decodeJSON(t, resp, &body)
	if body.Name != "User-7" || body.Orders != 3 {
		t.Fatalf("body: %+v", body)
	}
}

func TestAnd_FailureMapped(t *testing.T) {
	orders := &orderClient{err: status.Error(codes.Unavailable, "orders down")}
	app := composition.New()
	app.Handle("GET /users/{id}/profile", profileGroup(&mockClient{}, orders))
	srv := httptest.NewServer(app)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/users/7/profile")
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status: got %d want 503", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("content-type: %q", ct)
	}
}

func TestAnd_BindErrorBeforeAnyCall(t *testing.T) {
	orders := &orderClient{}
	app := composition.New()
	app.Handle("GET /users/{id}/profile", profileGroup(&mockClient{}, orders))
	srv := httptest.NewServer(app)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/users/7/profile?limit=abc")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status: got %d want 400", resp.StatusCode)
	}
	var prob composition.ProblemDetails
	decodeJSON(t, resp, &prob)
	if !strings.Contains(prob.Detail, "limit") {
		t.Fatalf("detail: %q", prob.Detail)
	}
	if n := orders.calls.Load(); n != 0 {
		t.Fatalf("backend called %d times on a malformed request", n)
	}
}

func TestAnd3_ProtoResult(t *testing.T) {
	users := &mockClient{}
	orders := &orderClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /x/{id}", composition.
		Call(users.GetUser, bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v })).
		And(orders.GetOrder, bind.PathString("id", func(req *GetOrderRequest, v string) { req.Id = v })).
		And(users.ListUsers).
		Map(func(_ context.Context, u *GetUserResponse, o *Order, _ *ListUsersResponse) *wrapperspb.StringValue {
			return wrapperspb.String(u.Name + "/" + o.UserId)
		}))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/x/5")
	buf, _ := io.ReadAll(resp.Body)
	if got := strings.TrimSpace(string(buf)); got != `"User-5/u-5"` {
		t.Fatalf("body: %s", got)
	}
}

type OrderDetailsDTO struct {
	Order    string  `json:"order"`
	Customer *string `json:"customer"`
}

func detailsGroup(users *mockClient, orders *orderClient) *composition.Route {
	return composition.Call(orders.GetOrder,
		bind.PathString("id", func(req *GetOrderRequest, v string) { req.Id = v }),
	).Then(users.GetUser, func(o *Order, req *GetUserRequest) {
		req.Id = o.UserId
	}).Optional(codes.NotFound).Map(func(_ context.Context, o *Order, u *GetUserResponse) OrderDetailsDTO {
		dto := OrderDetailsDTO{Order: o.Id}
		if u != nil {
			dto.Customer = &u.Name
		}
		return dto
	}).OnSuccess(http.StatusAccepted)
}

func TestThen_PassesPreviousResult(t *testing.T) {
	app := composition.New()
	app.Handle("GET /orders/{id}/details", detailsGroup(&mockClient{}, &orderClient{}))
	srv := httptest.NewServer(app)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/orders/9/details")
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status: got %d want 202", resp.StatusCode)
	}
	var body OrderDetailsDTO
	decodeJSON(t, resp, &body)
	if body.Order != "9" || body.Customer == nil || *body.Customer != "User-u-9" {
		t.Fatalf("body: %+v", body)
	}
}

func TestThen_OptionalStepTolerated(t *testing.T) {
	users := &mockClient{getUserErr: status.Error(codes.NotFound, "gone")}
	app := composition.New()
	app.Handle("GET /orders/{id}/details", detailsGroup(users, &orderClient{}))
	srv := httptest.NewServer(app)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/orders/9/details")
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status: got %d want 202", resp.StatusCode)
	}
	var body OrderDetailsDTO
	decodeJSON(t, resp, &body)
	if body.Customer != nil {
		t.Fatalf("customer should be null: %+v", body)
	}
}

func TestThen_OptionalOnlyListedCodes(t *testing.T) {
	users := &mockClient{getUserErr: status.Error(codes.Unavailable, "down")}
	app := composition.New()
	app.Handle("GET /orders/{id}/details", detailsGroup(users, &orderClient{}))
	srv := httptest.NewServer(app)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/orders/9/details")
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status: got %d want 503", resp.StatusCode)
	}
}

func TestThen_FirstFailureStops(t *testing.T) {
	orders := &orderClient{err: status.Error(codes.NotFound, "no order")}
	users := &mockClient{getUserErr: status.Error(codes.Internal, "must not be called")}
	app := composition.New()
	app.Handle("GET /orders/{id}/details", detailsGroup(users, orders))
	srv := httptest.NewServer(app)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/orders/9/details")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status: got %d want 404", resp.StatusCode)
	}
}

func TestAnd_OptionalAnyError(t *testing.T) {
	users := &mockClient{}
	orders := &orderClient{err: status.Error(codes.Internal, "boom")}
	mux := http.NewServeMux()
	mux.Handle("GET /u/{id}", composition.
		Call(users.GetUser, bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v })).
		And(orders.ListOrders).Optional().
		Map(func(_ context.Context, u *GetUserResponse, l *ListOrdersResponse) ProfileDTO {
			if l != nil {
				t.Errorf("optional step should yield nil, got %+v", l)
			}
			return ProfileDTO{Name: u.Name}
		}))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/u/1")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status: got %d want 200", resp.StatusCode)
	}
}

func TestChain_WithErrorMapper(t *testing.T) {
	orders := &orderClient{err: status.Error(codes.NotFound, "x")}
	mux := http.NewServeMux()
	mux.Handle("GET /users/{id}/profile", profileGroup(&mockClient{}, orders).
		WithErrorMapper(func(error) (int, map[string]string) {
			return http.StatusTeapot, map[string]string{"code": "custom"}
		}))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/users/1/profile")
	if resp.StatusCode != http.StatusTeapot {
		t.Fatalf("status: got %d want 418", resp.StatusCode)
	}
}

func TestApp_ChainOperations(t *testing.T) {
	app := composition.New()
	app.Handle("GET /users/{id}/profile", profileGroup(&mockClient{}, &orderClient{}).
		Doc(composition.Doc{OperationID: "get-profile"}))

	ops := app.Operations()
	if len(ops) != 1 {
		t.Fatalf("operations: %+v", ops)
	}
	op := ops[0]
	if op.Method != http.MethodGet || op.Pattern != "/users/{id}/profile" || op.Doc.OperationID != "get-profile" {
		t.Fatalf("operation: %+v", op)
	}
	// {id} is read by both steps but listed once.
	if len(op.Params) != 2 || op.Params[0].Name != "id" || op.Params[1].Name != "limit" {
		t.Fatalf("params: %+v", op.Params)
	}
	if op.ResponseDTO != reflect.TypeFor[ProfileDTO]() || op.ResponseProto != nil {
		t.Fatalf("response: dto=%v proto=%v", op.ResponseDTO, op.ResponseProto)
	}
}

func TestApp_ChainPathBinderMismatch_Panics(t *testing.T) {
	app := composition.New()
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic: path binder name absent from the pattern")
		}
	}()
	app.Handle("GET /people/{pid}/profile", profileGroup(&mockClient{}, &orderClient{}))
}

type apiEchoClient struct{}

func (apiEchoClient) Echo(_ context.Context, req *apipb.Api, _ ...grpc.CallOption) (*apipb.Api, error) {
	return req, nil
}

func putAPI(t *testing.T, h http.Handler, body string) map[string]any {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle("PUT /apis/{name}", h)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	req, err := http.NewRequest(http.MethodPut, srv.URL+"/apis/billing?syntax=SYNTAX_PROTO3", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp := doReq(t, req)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status: %d", resp.StatusCode)
	}
	var got map[string]any
	decodeJSON(t, resp, &got)
	return got
}

type tenantCtxKey struct{}

func tenantFromCtx(ctx context.Context) (string, error) {
	tenant, _ := ctx.Value(tenantCtxKey{}).(string)
	return tenant, nil
}

// Fields filled from the path and the request context never come from the
// body, and the order the binders are listed in does not matter: here the
// body binder is last, which used to wipe what the others had set.
func TestBodyJSON_FieldsOfOtherBindersWinOverBody(t *testing.T) {
	var c apiEchoClient
	got := putAPI(t, composition.Call(c.Echo,
		bind.PathString("name", func(req *apipb.Api, v string) { req.Name = v }),
		bind.Ctx(tenantFromCtx, func(req *apipb.Api, v string) { req.Version = v }),
		bind.BodyJSON[apipb.Api](),
	), `{"name":"spoofed","version":"spoofed","edition":"2023"}`)

	// No tenant in the context: the field stays empty rather than taking
	// the client's value.
	want := map[string]any{"name": "billing", "edition": "2023"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// An optional query binder that finds no value leaves its field empty —
// the body still cannot supply it.
func TestBodyJSON_QueryBoundFieldNotTakenFromBody(t *testing.T) {
	var c apiEchoClient
	got := putAPI(t, composition.Call(c.Echo,
		bind.BodyJSON[apipb.Api](),
		bind.QueryString("edition", func(req *apipb.Api, v string) { req.Edition = v }),
		bind.QueryEnum("syntax", func(req *apipb.Api, v typepb.Syntax) { req.Syntax = v }),
	), `{"edition":"spoofed","syntax":"SYNTAX_EDITIONS","version":"v1"}`)

	want := map[string]any{"syntax": "SYNTAX_PROTO3", "version": "v1"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// bind.ServerSet names the fields probing cannot see — here one filled by
// a hand-written binder.
func TestBodyJSON_ServerSetForHandWrittenBinder(t *testing.T) {
	var c apiEchoClient
	got := putAPI(t, composition.Call(c.Echo,
		bind.BodyJSON[apipb.Api](bind.ServerSet("name")),
		composition.BinderFunc[apipb.Api](func(r *http.Request, req *apipb.Api) error {
			if r.PathValue("name") != "billing" {
				req.Name = r.PathValue("name")
			}
			return nil
		}),
	), `{"name":"spoofed","version":"v1"}`)

	want := map[string]any{"version": "v1"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// A setter that builds a nested message claims nothing: it may fill only
// part of it, and the rest still comes from the body.
func TestBodyJSON_MessageFieldsAreNotClaimed(t *testing.T) {
	var c apiEchoClient
	got := putAPI(t, composition.Call(c.Echo,
		bind.BodyJSON[apipb.Api](),
		bind.PathString("name", func(req *apipb.Api, v string) {
			if req.SourceContext == nil {
				req.SourceContext = &sourcecontextpb.SourceContext{}
			}
			req.SourceContext.FileName = v
		}),
	), `{"name":"kept","sourceContext":{"fileName":"from-body"}}`)

	want := map[string]any{"name": "kept", "sourceContext": map[string]any{"fileName": "billing"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// Every call of a chain gets the same treatment as a single one.
func TestChain_FieldsOfOtherBindersWinOverBody(t *testing.T) {
	var c apiEchoClient
	got := putAPI(t, composition.Call(c.Echo,
		bind.PathString("name", func(req *apipb.Api, v string) { req.Name = v }),
		bind.BodyJSON[apipb.Api](),
	).And(c.Echo, bind.PathString("name", func(req *apipb.Api, v string) { req.Name = v })).Map(func(_ context.Context, a, _ *apipb.Api) *apipb.Api { return a }),
		`{"name":"spoofed","version":"v1"}`)

	want := map[string]any{"name": "billing", "version": "v1"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestServerSet_UnknownFieldPanics(t *testing.T) {
	defer func() {
		want := `bind: ServerSet("nmae"): google.protobuf.Api has no such field`
		if got := recover(); got != want {
			t.Fatalf("panic: %v, want %q", got, want)
		}
	}()
	bind.BodyJSON[apipb.Api](bind.ServerSet("nmae"))
}

// ===== Binder rejections with their own status =====

func TestBind_RejectStatus(t *testing.T) {
	client := &mockClient{}
	admins := composition.BinderFunc[GetUserRequest](func(r *http.Request, _ *GetUserRequest) error {
		if r.Header.Get("X-Role") != "admin" {
			return composition.Reject(http.StatusForbidden, "admins only")
		}
		return nil
	})

	mux := http.NewServeMux()
	mux.Handle("GET /users/{id}", composition.Call(client.GetUser,
		bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v }),
		admins,
	))
	// A rejection wrapped by another binder keeps its status.
	mux.Handle("GET /me", composition.Call(client.GetUser,
		bind.Ctx(
			func(context.Context) (string, error) {
				return "", composition.Reject(http.StatusUnauthorized, "sign in first")
			},
			func(req *GetUserRequest, v string) { req.Id = v },
		),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	for _, tc := range []struct {
		path   string
		status int
		detail string
	}{
		{"/users/42", http.StatusForbidden, "admins only"},
		{"/me", http.StatusUnauthorized, "sign in first"},
	} {
		resp := doGet(t, srv.URL+tc.path)
		if resp.StatusCode != tc.status {
			t.Fatalf("%s status: got %d want %d", tc.path, resp.StatusCode, tc.status)
		}
		if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" {
			t.Fatalf("%s content type: %q", tc.path, ct)
		}
		var prob composition.ProblemDetails
		decodeJSON(t, resp, &prob)
		if prob.Status != tc.status || prob.Detail != tc.detail || prob.Title != http.StatusText(tc.status) {
			t.Fatalf("%s problem: %+v", tc.path, prob)
		}
	}
}

func TestChain_RejectStatus(t *testing.T) {
	client := &mockClient{}
	route := composition.Call(client.GetUser, composition.BinderFunc[GetUserRequest](func(*http.Request, *GetUserRequest) error {
		return composition.Reject(http.StatusForbidden, "admins only")
	})).And(client.GetUser, bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v })).Map(func(_ context.Context, a, _ *GetUserResponse) *GetUserResponse { return a })

	mux := http.NewServeMux()
	mux.Handle("GET /users/{id}", route)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/users/42")
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("status: got %d want 403", resp.StatusCode)
	}
	var prob composition.ProblemDetails
	decodeJSON(t, resp, &prob)
	if prob.Detail != "admins only" {
		t.Fatalf("detail: %q", prob.Detail)
	}
}

// ===== Bodiless success statuses =====

func TestProxy_NoContentHasNoBody(t *testing.T) {
	client := &wrapperClient{}
	mux := http.NewServeMux()
	mux.Handle("DELETE /echo/{v}", composition.Call(client.Echo,
		bind.PathString("v", func(req *wrapperspb.StringValue, v string) { req.Value = v }),
	).OnSuccess(http.StatusNoContent))
	mux.Handle("DELETE /dto/{v}", composition.Call(client.Echo,
		bind.PathString("v", func(req *wrapperspb.StringValue, v string) { req.Value = v }),
	).Map(func(_ context.Context, v *wrapperspb.StringValue) map[string]string {
		return map[string]string{"v": v.Value}
	}).
		OnSuccess(http.StatusNoContent))

	for _, path := range []string{"/echo/x", "/dto/x"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, path, nil))
		if rec.Code != http.StatusNoContent {
			t.Fatalf("%s status: got %d want 204", path, rec.Code)
		}
		if rec.Body.Len() != 0 {
			t.Fatalf("%s body must be empty, got %q", path, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); ct != "" {
			t.Fatalf("%s content type must be unset, got %q", path, ct)
		}
	}
}

// ===== Chains on an App endpoint =====

// Without Map the response is the result of the last call.
func TestThen_DefaultsToLastResult(t *testing.T) {
	app := composition.New()
	app.Get("/orders/{id}/customer").
		Call((&orderClient{}).GetOrder, bind.PathString("id", func(req *GetOrderRequest, v string) { req.Id = v })).
		Then((&mockClient{}).GetUser, func(o *Order, req *GetUserRequest) { req.Id = o.UserId })
	srv := httptest.NewServer(app)
	defer srv.Close()

	var body GetUserResponse
	decodeJSON(t, doGet(t, srv.URL+"/orders/9/customer"), &body)
	if body.Name != "User-u-9" {
		t.Fatalf("body: %+v", body)
	}

	ops := app.Operations()
	if len(ops) != 1 || ops[0].Pattern != "/orders/{id}/customer" || len(ops[0].Params) != 1 {
		t.Fatalf("operations: %+v", ops)
	}
}

// A later Then sees every earlier result, not only the previous one, and
// And after Then runs next to the call that Then started.
func TestThen_SeesAllEarlierResults(t *testing.T) {
	users := &mockClient{}
	orders := &orderClient{}
	app := composition.New()
	app.Get("/orders/{id}/trail").
		Call(orders.GetOrder, bind.PathString("id", func(req *GetOrderRequest, v string) { req.Id = v })).
		Then(users.GetUser, func(o *Order, req *GetUserRequest) { req.Id = o.UserId }).
		Then(orders.GetOrder, func(o *Order, u *GetUserResponse, req *GetOrderRequest) {
			req.Id = o.Id + "+" + u.Name
		}).
		And(users.ListUsers).
		Map(func(_ context.Context, _ *Order, _ *GetUserResponse, last *Order, l *ListUsersResponse) map[string]any {
			return map[string]any{"last": last.Id, "listed": l != nil}
		})
	srv := httptest.NewServer(app)
	defer srv.Close()

	var body map[string]any
	decodeJSON(t, doGet(t, srv.URL+"/orders/9/trail"), &body)
	if body["last"] != "9+User-u-9" || body["listed"] != true {
		t.Fatalf("body: %+v", body)
	}
}

func TestEndpoint_ThenPathBinderMismatch_Panics(t *testing.T) {
	app := composition.New()
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic: path binder of a later call absent from the pattern")
		}
	}()
	app.Get("/orders/{id}").
		Call((&orderClient{}).GetOrder, bind.PathString("id", func(req *GetOrderRequest, v string) { req.Id = v })).
		Then((&mockClient{}).GetUser, func(*Order, *GetUserRequest) {},
			bind.PathString("uid", func(req *GetUserRequest, v string) { req.Id = v }))
}

func TestEndpoint_CallTwice_Panics(t *testing.T) {
	app := composition.New()
	e := app.Get("/users")
	e.Call((&mockClient{}).ListUsers)
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic: second Call on one endpoint")
		}
	}()
	e.Call((&mockClient{}).ListUsers)
}

func TestEndpoint_WithoutCall(t *testing.T) {
	app := composition.New()
	app.Get("/nothing")

	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/nothing", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status: got %d want 500", rec.Code)
	}
	if len(app.Operations()) != 0 {
		t.Fatalf("an endpoint without a call must not be documented: %+v", app.Operations())
	}
}

// Calls joined by And form one stage; the Then after them sees both.
func TestAnd_ThenSeesBothResults(t *testing.T) {
	users := &mockClient{}
	orders := &orderClient{}
	mux := http.NewServeMux()
	mux.Handle("GET /users/{id}/latest", composition.
		Call(users.GetUser, bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v })).
		And(orders.ListOrders,
			bind.PathString("id", func(req *ListOrdersRequest, v string) { req.UserId = v }),
			bind.QueryInt32("limit", func(req *ListOrdersRequest, v int32) { req.Limit = v }),
		).
		Then(orders.GetOrder, func(u *GetUserResponse, l *ListOrdersResponse, req *GetOrderRequest) {
			req.Id = fmt.Sprintf("%s:%d", u.Name, len(l.Orders))
		}))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	var body Order
	decodeJSON(t, doGet(t, srv.URL+"/users/7/latest?limit=2"), &body)
	if body.Id != "User-7:2" {
		t.Fatalf("body: %+v", body)
	}
}

// ===== RejectIf =====

func TestRejectIf_StopsBeforeNextCall(t *testing.T) {
	users := &mockClient{}
	orders := &orderClient{}
	app := composition.New()
	app.Get("/users/{id}/orders/{order}").
		Call(users.GetUser, bind.PathString("id", func(req *GetUserRequest, v string) { req.Id = v })).
		RejectIf(func(r *http.Request, u *GetUserResponse) error {
			if r.PathValue("order") != "of-"+u.Id {
				return composition.Reject(http.StatusNotFound, "order does not belong to "+u.Name)
			}
			return nil
		}).
		Then(orders.GetOrder, func(_ *GetUserResponse, _ *GetOrderRequest) {},
			bind.PathString("order", func(req *GetOrderRequest, v string) { req.Id = v }))
	srv := httptest.NewServer(app)
	defer srv.Close()

	resp := doGet(t, srv.URL+"/users/7/orders/other")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status: got %d want 404", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" {
		t.Fatalf("content type: %q", ct)
	}
	var prob composition.ProblemDetails
	decodeJSON(t, resp, &prob)
	if prob.Detail != "order does not belong to User-7" {
		t.Fatalf("detail: %q", prob.Detail)
	}
	if n := orders.calls.Load(); n != 0 {
		t.Fatalf("the guarded call was made %d times", n)
	}

	var order Order
	decodeJSON(t, doGet(t, srv.URL+"/users/7/orders/of-7"), &order)
	if order.Id != "of-7" || orders.calls.Load() != 1 {
		t.Fatalf("order: %+v, calls: %d", &order, orders.calls.Load())
	}
}

func TestRejectIf_PlainErrorIsBadRequest(t *testing.T) {
	users := &mockClient{}
	route := composition.Call(users.GetUser).
		RejectIf(func(*http.Request, *GetUserResponse) error { return fmt.Errorf("not today") })
	srv := httptest.NewServer(route)
	defer srv.Close()

	resp := doGet(t, srv.URL)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status: got %d want 400", resp.StatusCode)
	}
	var prob composition.ProblemDetails
	decodeJSON(t, resp, &prob)
	if prob.Detail != "not today" {
		t.Fatalf("detail: %q", prob.Detail)
	}
}

// The check waits for the whole stage: after And it sees both results,
// and its rejection does not go through the error mapper.
func TestRejectIf_AfterAndSeesBothResults(t *testing.T) {
	users := &mockClient{}
	orders := &orderClient{}
	var seen string
	route := composition.Call(users.GetUser, bind.QueryString("id", func(req *GetUserRequest, v string) { req.Id = v })).
		And(orders.GetOrder, bind.QueryString("id", func(req *GetOrderRequest, v string) { req.Id = v })).
		RejectIf(func(_ *http.Request, u *GetUserResponse, o *Order) error {
			seen = u.Name + "/" + o.UserId
			return composition.Reject(http.StatusConflict, "busy")
		}).
		Then(users.ListUsers, func(*GetUserResponse, *Order, *ListUsersRequest) {}).
		WithErrorMapper(func(error) (int, map[string]string) {
			return http.StatusTeapot, map[string]string{"mapped": "yes"}
		})
	srv := httptest.NewServer(route)
	defer srv.Close()

	resp := doGet(t, srv.URL+"?id=3")
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("status: got %d want 409", resp.StatusCode)
	}
	if seen != "User-3/u-3" {
		t.Fatalf("seen: %q", seen)
	}
}

// A skipped optional call reaches the check as a nil result.
func TestRejectIf_SkippedOptionalIsNil(t *testing.T) {
	users := &mockClient{getUserErr: status.Error(codes.NotFound, "gone")}
	route := composition.Call(users.GetUser).Optional(codes.NotFound).
		RejectIf(func(_ *http.Request, u *GetUserResponse) error {
			if u == nil {
				return composition.Reject(http.StatusGone, "user is gone")
			}
			return nil
		})
	srv := httptest.NewServer(route)
	defer srv.Close()

	if resp := doGet(t, srv.URL); resp.StatusCode != http.StatusGone {
		t.Fatalf("status: got %d want 410", resp.StatusCode)
	}
}
