# grpc-composition

[![CI](https://github.com/HiveTraum/grpc-composition/actions/workflows/ci.yml/badge.svg)](https://github.com/HiveTraum/grpc-composition/actions/workflows/ci.yml)

Lightweight Go framework for building an API Composition / BFF layer on top of unary gRPC services.

This repository contains both the framework code and its product vision. For the current state of the implementation see the [Implementation Status](#implementation-status) section.

---

## Position

A thin, opinionated Go layer between HTTP and unary gRPC that:

- cuts boilerplate from proxy endpoints through **generics + typed callbacks** (no runtime reflection, no magic strings)
- stays non-invasive: does not own DI, config, connection lifecycle, or auth
- splits concerns: compatibility is caught by `buf`, observability comes from standard OTel middlewares, the framework only handles HTTP↔gRPC

**Tagline:** *Composition owns routing and binding. Protobuf owns the wire. `buf` owns the compatibility. OTel middlewares own the tracing.*

**Requires Go 1.27+**: route registration (`app.Get`, `app.Post`, …) and typed chain steps and callbacks (`Call`, `Then`, `And`, `Map`, `WithErrorMapper`) are generic methods, which the language gained in 1.27.

---

## Problem

A microservice architecture commonly ends up with this layer:

```
Clients
   ↓
REST / BFF / API Composition
   ↓
Internal gRPC services
```

Existing approaches:

**grpc-gateway**
- requires REST annotations in `.proto`
- HTTP concerns leak into internal contracts
- hard to evolve the REST API independently
- aggregation / composition is awkward

**Hand-rolled composition layer**
- enormous amounts of boilerplate
- repetitive handlers / binding / error handling
- hard to keep consistent

**The goal of grpc-composition** is to provide a thin layer that removes the boilerplate without dragging in proto annotations or heavyweight framework infrastructure.

---

## Quick example

A flights BFF that fronts a single `Statistics` gRPC service — four straight proxies (path params, multi-param routes, enums) plus one aggregation that fans out two parallel gRPC calls into a single response:

```go
conn, err := grpc.NewClient("localhost:8002",
    grpc.WithTransportCredentials(insecure.NewCredentials()),
)
if err != nil {
    log.Fatal(err)
}
defer conn.Close()

statsClient := v1.NewStatisticsClient(conn)

app := composition.New()

// Simple proxy: single path param → request field.
app.Get("/flights/cheap/{start_city_code}").Call(statsClient.GetCheap,
    bind.PathString("start_city_code", func(req *v1.GetCheapRequest, v string) { req.StartCityCode = v }),
)

app.Get("/flights/popular/{start_city_code}").Call(statsClient.GetPopular,
    bind.PathString("start_city_code", func(req *v1.GetPopularRequest, v string) { req.StartCityCode = v }),
)

app.Get("/flights/cheap_by_airline/{airline_code}").Call(statsClient.GetCheapByAirline,
    bind.PathString("airline_code", func(req *v1.GetCheapByAirlineRequest, v string) { req.AirlineCode = v }),
)

// Multiple path params + an enum — one binder per field, in any order.
app.Get("/flights/calendar/{start_city_code}/{end_city_code}/{from_date}/{to_date}/{service_class}").Call(
    statsClient.GetCalendar,
    bind.PathString("start_city_code", func(req *v1.GetCalendarRequest, v string) { req.StartCityCode = v }),
    bind.PathString("end_city_code",   func(req *v1.GetCalendarRequest, v string) { req.EndCityCode = v }),
    bind.PathString("from_date",       func(req *v1.GetCalendarRequest, v string) { req.FromDate = v }),
    bind.PathString("to_date",         func(req *v1.GetCalendarRequest, v string) { req.ToDate = v }),
    bind.PathEnum  ("service_class",   func(req *v1.GetCalendarRequest, v v1.ServiceClass) { req.ServiceClass = v }),
)

// Composition: two parallel gRPC calls assembled into one HTTP response.
// Results arrive typed; the DTO type is inferred from the Map callback.
app.Get("/flights/cheap_and_popular/{start_city_code}").
    Call(statsClient.GetCheap,
        bind.PathString("start_city_code", func(req *v1.GetCheapRequest, v string) { req.StartCityCode = v }),
    ).
    And(statsClient.GetPopular,
        bind.PathString("start_city_code", func(req *v1.GetPopularRequest, v string) { req.StartCityCode = v }),
    ).
    Map(func(ctx context.Context, cheap *v1.GetCheapResponse, popular *v1.GetPopularResponse) CheapAndPopular {
        return CheapAndPopular{Cheap: cheap, Popular: popular}
    })

log.Println("listening on :8080")
log.Fatal(http.ListenAndServe(":8080", app))
```

Every gRPC error from `statsClient.*` flows through `DefaultErrorMapper` — `NotFound` → 404, `InvalidArgument` → 400, etc.; 5xx bodies are redacted (see [Error mapping](#error-mapping)). For parallel, sequential and optional calls, see [Composition patterns](#composition-patterns).

---

## Base assumptions

1. **gRPC contract compatibility is an external concern.** Use `buf breaking` / `protolock` / equivalent. The framework does not police proto compatibility.
2. **The wire format is `protojson`.** It handles `oneof`, well-known types (`Timestamp`, `Duration`, `FieldMask`), and presence semantics correctly.
3. **Connection lifecycle is yours.** `*grpc.ClientConn` is created outside and passed into the generated clients. The framework does not wrap them.
4. **Distributed tracing comes from standard middlewares.** `otelhttp.NewHandler(...)` on the outside + `otelgrpc.UnaryClientInterceptor()` on the gRPC client. The framework only propagates `r.Context()` into the gRPC invocation — span propagation works on its own.

---

## Core Principles

1. **Code-first, not config-first.** Fluent Go API, not a YAML DSL.
2. **Type safety over conciseness.** Magic strings → setter callbacks. Renaming a proto field becomes a compile error in the route.
3. **No per-request reflection.** Binding resolves through generics and closures at startup; the runtime hot path has no descriptor walking.
4. **Proto-by-default.** The REST shape matches the proto shape unless you explicitly opt out via `Map` / custom binders. `Map` is for *intentional* API differentiation, not safety.
5. **Incremental adoption.** Endpoint-by-endpoint migration on top of an existing router.

---

## Core API

### Simple proxy

```go
app.Get("/users/{id}").Call(userClient.GetUser,
    bind.PathString("id", func(req *pb.GetUserRequest, v string) { req.Id = v }),
)
```

`App` owns the router: `Get` / `Post` / `Put` / `Patch` / `Delete` take a URL pattern and return an endpoint; `.Call` starts its chain with a generated gRPC client method and the binders. `Req` / `Resp` are inferred from the method value. The route is registered as soon as the pattern is given and every further link (`Then`, `And`, `Map`, `OnSuccess`, `WithErrorMapper`, `Doc`) extends it in place, so there is no closing call to forget. An endpoint left without a `Call` answers 500.

To keep an existing router instead, build the handler with the package-level `composition.Call(method, binders...)` and register it yourself — see [Application setup](#application-setup).

For string fields, `PathString` / `QueryString` are infallible: assigning a string can't fail, so the setter doesn't need to return `error`. Use the generic `bind.Path` / `bind.Query` (with `func(*Req, string) error`) when you need to validate the value or parse it into a non-string field — parse errors automatically surface as HTTP 400.

### Query params with typed parsing

```go
app.Get("/users").Call(userClient.ListUsers,
    bind.QueryInt32("limit",  func(req *pb.ListUsersRequest, v int32) { req.Limit = v }),
    bind.QueryInt32("offset", func(req *pb.ListUsersRequest, v int32) { req.Offset = v }),
)
```

For types outside the typed-sugar set, use generic `bind.PathAs` / `bind.QueryAs` with your own parser:

```go
bind.PathAs("user_id", uuid.Parse, func(req *pb.Req, v uuid.UUID) {
    req.UserId = v.String()
})
```

Parse errors automatically bubble up as HTTP 400 with the parameter name as a prefix, e.g. `{"error":"bind: limit: strconv.ParseInt: parsing \"oops\": invalid syntax"}`.

**Semantic difference:** `Path*` treats the parameter as required (an empty value yields a 400); `Query*` is optional (an empty value leaves the field at zero, no error).

Available helpers:

- **Path**: `PathString`, `PathInt32`, `PathInt64`, `PathFloat64`, `PathBool`, `PathEnum`, `PathAs`
- **Query**: `QueryString`, `QueryInt32`, `QueryInt64`, `QueryFloat64`, `QueryBool`, `QueryEnum`, `QueryAs`
- **Header**: `HeaderString`, `HeaderInt32`, `HeaderInt64`, `HeaderFloat64`, `HeaderBool`, `HeaderEnum`, `HeaderAs` (plus generic `Header` with error)
- **Context**: `Ctx` — value derived from `r.Context()` (see [Context values](#context-values-identity-from-middleware))

UUID / time — through `*As` with a user-supplied parser.

All binders implement the `Binder` interface (`Bind(r, req) error`) and carry metadata for [OpenAPI generation](#openapi-generation). A hand-written binder wraps a plain function in `composition.BinderFunc`, mirroring `http.HandlerFunc`. (Breaking in v0.6: `Binder` used to be a func type.)

### Protobuf enums

```go
app.Get("/users").Call(userClient.ListUsers,
    bind.QueryEnum("role", func(req *pb.ListUsersRequest, v pb.Role) { req.Role = v }),
)
```

`PathEnum` / `QueryEnum` accept the canonical proto name (`ROLE_ADMIN`) or its numeric value (`2`). Matching is **strict and case-sensitive** to keep typo detection sharp and behavior aligned with `protojson`; `?role=admin` returns 400. For looser semantics, build a custom parser with `PathAs` / `QueryAs`.

For enum fields in a JSON request body, no extra helper is needed — `protojson.Unmarshal` (used by `bind.BodyJSON`) already accepts both names and numbers.

### Request body

The `Body*` family covers everything from "REST body matches the proto shape" (most common) to "REST body has a different shape than the proto" (intentional DTO layer) to "non-JSON formats" (escape hatch).

```go
// REST body matches the proto shape — direct protojson:
bind.BodyJSON[pb.AddMemberRequest]()

// REST shape differs and mapping can fail (parsing, validation):
bind.BodyJSONInto(func(dto CreateUserDTO, req *pb.CreateUserRequest) error {
    parts := strings.SplitN(dto.FullName, " ", 2)
    if len(parts) < 2 {
        return fmt.Errorf("full_name must contain first and last name")
    }
    req.GivenName, req.FamilyName, req.Email = parts[0], parts[1], dto.Email
    return nil
})

// REST shape differs but mapping is a pure field-copy (no failure mode):
bind.BodyJSONMap(func(dto CreateUserDTO, req *pb.CreateUserRequest) {
    req.Name = dto.FullName
    req.Email = dto.Email
})

// Non-JSON formats (YAML, raw protobuf wire, form-encoded, ...):
bind.Body(func(data []byte, req *pb.Req) error {
    return yaml.Unmarshal(data, req)
})
```

| Helper | When |
|---|---|
| `bind.BodyJSON[Req]()` | REST body shape matches proto shape; uses `protojson` (handles `oneof`, well-known types, presence correctly) |
| `bind.BodyJSONInto[Req, DTO](apply ... error)` | REST shape differs; mapping can fail |
| `bind.BodyJSONMap[Req, DTO](apply)` | REST shape differs; mapping is infallible field-copy |
| `bind.Body[Req](parse)` | Not JSON; user-supplied parser handles everything |

Combine with other binders in one route — body binders run first, the rest in the order listed:

```go
app.Post("/orgs/{org_id}/members").Call(orgClient.AddMember,
    bind.BodyJSON[pb.AddMemberRequest](),
    bind.PathString("org_id", func(req *pb.AddMemberRequest, v string) { req.OrgId = v }),
)
```

If any binder returns an error, the gRPC call does not happen and the client receives HTTP 400 with the message.

**Fields the server fills itself.** With `bind.BodyJSON` the body *is* the proto request, so it also carries the fields you fill from the path, the query or the request context. The framework treats those as the server's, without being told:

```go
app.Patch("/orgs/current/products/{id}").Call(products.Rename,
    bind.BodyJSON[pb.RenameProductRequest](),
    bind.PathString("id", func(req *pb.RenameProductRequest, v string) { req.ProductId = v }),
    bind.Ctx(organizationID, func(req *pb.RenameProductRequest, v string) { req.OrganizationId = v }),
)
```

- `product_id` and `organization_id` are **cleared from the decoded body**, whatever the client sent — a client cannot smuggle another tenant's id through the body;
- they are **left out of the body schema** in the generated OpenAPI document and MCP tools: the documented body is `{ name }`;
- the **order of binders does not matter**: body binders always run first, then the other binders fill their fields.

How it knows: each `bind` constructor runs its setter once, at construction, with a throwaway value on an empty message and notes which scalar field became populated. Setters are expected to be plain field assignments — keep side effects out of them.

Probing cannot see everything: a hand-written `BinderFunc`, a setter taking a type it cannot construct (a struct or pointer, e.g. from `PathAs`), a setter that assigns only under some condition, or a message-typed field. Name those explicitly (proto field names; a typo panics at startup):

```go
bind.BodyJSON[pb.RenameProductRequest](bind.ServerSet("organization_id"))
```

`Body*` binders read at most **10 MiB** by default. Tune or disable via `bind.SetDefaultMaxBodyBytes(n)` at program start (`n <= 0` disables). An oversized body fails binding with `http.MaxBytesError` and surfaces as **HTTP 413**, not 400 — the same mapping applies if an upstream `http.MaxBytesReader` trips first.

### Context values (identity from middleware)

`bind.Ctx` fills a request field from a value derived from `r.Context()` — typically identity established by auth middleware in front of the router (user id, tenant / organization id):

```go
app.Get("/services").Call(servicesClient.ListServices,
    bind.Ctx(
        func(ctx context.Context) (string, error) {
            org, ok := authn.OrganizationID(ctx)
            if !ok {
                return "", errors.New("no organization in context")
            }
            return org, nil
        },
        func(req *pb.ListServicesRequest, v string) { req.OrganizationId = v },
    ),
)
```

An error from the getter surfaces as HTTP 400 like any binder error. In practice a failing getter means the middleware that should have populated (or rejected) the request did not run — prefer rejecting unauthenticated requests in middleware and treating `Ctx` as infallible plumbing.

### Rejecting a request from a binder

A binder error is answered with HTTP 400 — it means malformed input. A binder that refuses a request for another reason returns `composition.Reject(status, detail)` and the response carries that status instead:

```go
adminsOnly := composition.BinderFunc[pb.DeleteUserRequest](func(r *http.Request, _ *pb.DeleteUserRequest) error {
    if !authn.IsAdmin(r.Context()) {
        return composition.Reject(http.StatusForbidden, "admins only")
    }
    return nil
})

app.Delete("/users/{id}").Call(userClient.DeleteUser, bindDelete..., adminsOnly)
```

The detail is written to the RFC 7807 `detail` member as given (no `bind:` prefix), so keep it safe to show. A rejection wrapped by another binder — e.g. returned from a `bind.Ctx` getter — keeps its status. Use it for rules that depend on the route (who may call *this* operation, on *this* resource); authentication itself still belongs in middleware.

### Response mapping (intentional differentiation)

```go
app.Get("/users/{id}").Call(userClient.GetUser, bindGetUser...).
    Map(func(ctx context.Context, resp *pb.GetUserResponse) UserDTO {
        return UserDTO{ID: resp.User.Id, DisplayName: resp.User.FullName}
    })
```

`Map` is a generic method: the DTO type is inferred from the transformer, so the callback keeps its natural signature instead of being widened to `any`. A transformer returning `any` still works. A result that is itself a `proto.Message` is serialized with `protojson`, anything else with `encoding/json`.

Without `Map` — straight `protojson` (proto-by-default). With `Map` — your shape, your responsibility.

### HTTP status code

```go
app.Post("/users").Call(userClient.CreateUser, bindCreate...).
    OnSuccess(http.StatusCreated)
```

With `OnSuccess(http.StatusNoContent)` (or 304) the response is written without a body and without `Content-Type`, and the generated OpenAPI response declares no content.

### Response serialization options

Proto responses are serialized with `protojson`. The default options omit proto3 zero values (`0`, `""`, `false`) from the output; REST contracts that promise stable field presence usually want them emitted:

```go
// Global (program start):
composition.SetDefaultMarshalOptions(protojson.MarshalOptions{EmitUnpopulated: true})

// Per route / per aggregate:
route.WithMarshalOptions(protojson.MarshalOptions{UseProtoNames: true})
```

Values serialized via `encoding/json` — non-proto `Map` and `Aggregate` results — are unaffected.

### Chains — composing several gRPC calls

A route is a chain of calls. One `Call` is a proxy; `And` and `Then` grow it into a composition of several gRPC services behind one endpoint:

```go
// And: independent calls, run concurrently
app.Get("/users/{id}/profile").
    Call(users.GetUser,
        bind.PathString("id", func(req *userpb.GetUserRequest, v string) { req.Id = v }),
    ).
    And(orders.ListOrders,
        bind.PathString("id", func(req *orderpb.ListOrdersRequest, v string) { req.UserId = v }),
    ).
    Map(func(ctx context.Context, u *userpb.User, l *orderpb.ListOrdersResponse) ProfileDTO {
        return toProfile(u, l)
    })

// Then: the next call is built from the results so far
app.Get("/orders/{id}/customer").
    Call(orders.GetOrder,
        bind.PathString("id", func(req *orderpb.GetOrderRequest, v string) { req.Id = v }),
    ).
    Then(users.GetUser, func(o *orderpb.Order, req *userpb.GetUserRequest) { req.Id = o.UserId })
```

- `.Call(method, binders...)` starts the chain: `Req`/`Resp` are inferred from the client method, binders fill the request from HTTP.
- `.And(method, binders...)` adds an independent call that runs concurrently with the previous one. The first failure fails the chain and cancels the sibling calls' context.
- `.Then(method, from, binders...)` adds a call that runs after everything declared so far; `from` fills its request from **all earlier results** (`func(a A, req *Req)`, then `func(a A, b B, req *Req)`, …). `And` right after a `Then` runs next to the call that `Then` started.
- `.RejectIf(check)` between calls stops the chain before the next call: `check` gets the `*http.Request` and the results so far and returns an error — `composition.Reject(status, detail)` to choose the answer, any other error for a 400. It adds no call and does not go through the error mapper:

  ```go
  app.Put("/environments/{name}/server").
      Call(envs.ListEnvironments).
      RejectIf(func(r *http.Request, list *pb.ListEnvironmentsResponse) error {
          if !has(list, r.PathValue("name")) {
              return composition.Reject(http.StatusNotFound, "no such environment")
          }
          return nil
      }).
      Then(servers.Assign, fromEnvironment, bind.BodyJSON[pb.AssignRequest]())
  ```
- `.Optional()` right after a call makes its failure non-fatal: the call yields `nil` and the chain carries on. `.Optional(codes.NotFound)` tolerates only the listed status codes. Binding errors are never tolerated.
- `.Map(fn)` assembles the response from the typed results of all calls; the response type is inferred from `fn` (`proto.Message` → protojson, anything else → encoding/json). **Without `Map` the response is the result of the last call.**
- `OnSuccess` / `WithErrorMapper` / `WithMarshalOptions` / `Doc` configure the route and close the chain, so they go after the last `Then` / `And` / `Map`.

Go has no variadic type parameters, so the growing list of result types lives in the chain's type (`Chain1[A]` … `Chain4[A, B, C, D]`) rather than in function names; a chain holds at most four calls. All HTTP binders of all calls run **before** the first gRPC call: a malformed request gets a 400 without touching any backend. Every call's path binders are validated against the pattern at registration, and the route is documented in the generated OpenAPI (union of the calls' parameters, the last call's response or the `Map` result as the response schema).

### Aggregate — custom handlers with framework error mapping

For shapes that chains don't cover — more than four calls, fan-out over a list, branching on intermediate results — `Aggregate` wraps a hand-written handler with the same RFC 7807 error mapping and response serialization that chains use:

```go
app.Handle("GET /feed/{user_id}", composition.Aggregate(
    func(ctx context.Context, r *http.Request) (any, error) {
        uid := r.PathValue("user_id")

        g, gctx := errgroup.WithContext(ctx)
        var user *pb.User
        var posts *pb.ListPostsResponse
        g.Go(func() error {
            u, err := users.GetUser(gctx, &pb.GetUserRequest{Id: uid})
            if err != nil { return err }
            user = u
            return nil
        })
        g.Go(func() error {
            p, err := postClient.ListPosts(gctx, &pb.ListPostsRequest{UserId: uid})
            if err != nil { return err }
            posts = p
            return nil
        })
        if err := g.Wait(); err != nil {
            return nil, err
        }

        return FeedResponse{User: user, Posts: posts.Posts}, nil
    },
).OnSuccess(http.StatusOK))
```

The handler's error path flows through `DefaultErrorMapper` — same RFC 7807 / 5xx redaction / per-route override (`.WithErrorMapper(fn)`) story as a chain. On success, the returned value is serialized with `protojson` if it implements `proto.Message`, otherwise `encoding/json`.

Inside `Aggregate`, use whichever concurrency primitive fits your codebase: `errgroup`, [`sourcegraph/conc`](https://github.com/sourcegraph/conc), [`samber/ro`](https://github.com/samber/ro). `Aggregate` endpoints are opaque to OpenAPI generation.

### Application setup

```go
// App owns the router and the cross-cutting concerns (currently HTTP→gRPC
// metadata forwarding), and is itself an http.Handler.
app := composition.New(
    composition.WithMetadataForward("authorization", "x-request-id", "accept-language"),
)

// Optional: customize the package-level error mapper (defaults to RFC 7807).
// Per-route override is also available: route.WithErrorMapper(fn).
composition.SetDefaultErrorMapper(myMapper)

userConn, _ := grpc.NewClient(addr,
    grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
)
userClient := pb.NewUserServiceClient(userConn)

app.Get("/users/{id}").Call(userClient.GetUser,
    bind.PathString("id", func(req *pb.GetUserRequest, v string) { req.Id = v }),
)

// Combine with otelhttp on the outside for tracing.
http.ListenAndServe(":8080", otelhttp.NewMiddleware("api")(app))
```

**Bringing your own router.** Incremental adoption does not require handing routing over to `App`: register `composition.Call(...)` handlers (chains included: `composition.Call(...).Then(...)`) on any router (chi, gorilla, a plain `http.ServeMux`) and wrap it with `app.Handler` so the App-level concerns still apply.

```go
r := http.NewServeMux()
r.Handle("GET /users/{id}", composition.Call(userClient.GetUser,
    bind.PathString("id", func(req *pb.GetUserRequest, v string) { req.Id = v }),
))
http.ListenAndServe(":8080", app.Handler(r))
```

### HTTP → gRPC metadata forwarding

`composition.WithMetadataForward(headers...)` declares an **explicit allowlist** of HTTP request headers to forward into outgoing gRPC metadata. There is no wildcard — listing what flows downstream is the safe default.

```go
app := composition.New(
    composition.WithMetadataForward("Authorization", "X-Request-ID"),
)
```

Header names are matched case-insensitively. Multi-value headers preserve all values. The forwarded headers reach any gRPC method called by a chain because the framework hands `r.Context()` to the gRPC client, and the App injected outgoing metadata into that context — whether the request came through the App's own router or through `app.Handler(yourRouter)`.

Use this for auth tokens, request-id correlation, locale (`Accept-Language`), tenant ids, etc.

---

## OpenAPI generation

The binders already know the HTTP surface — parameter names, locations, types, enum values, body shapes — so the OpenAPI 3.1 document is generated from them instead of being written by hand:

```go
app := composition.New()
app.Get("/users/{id}").Call(users.GetUser,
    bind.PathString("id", func(req *pb.GetUserRequest, v string) { req.Id = v }),
).Doc(composition.Doc{OperationID: "get-user", Summary: "Get a user by id", Tags: []string{"users"}})

doc := openapi.Generate(app, openapi.Info{Title: "users", Version: "1.0.0"})
app.Handle("GET /openapi.json", openapi.Handler(doc)) // the document as JSON
app.Handle("GET /docs", openapi.UI(openapi.UIConfig{})) // Swagger UI for it
```

What goes into the document:

- **Operations** — every chain started on an App endpoint, plus chains built with `composition.Call` and registered via `app.Handle`. `Route.Doc(composition.Doc{...})` adds operationId / summary / description / tags / deprecated; all optional.
- **Parameters** — from binder metadata: path parameters are required, query and header optional; typed sugar carries its schema (`integer`/`int32` for `QueryInt32`, `enum` value lists for the `*Enum` binders). `bind.Ctx` and hand-written `BinderFunc` binders consume no HTTP-visible input and are correctly absent.
- **Request bodies** — `bind.BodyJSON` derives the schema from the proto descriptor, `bind.BodyJSONInto` / `bind.BodyJSONMap` from the DTO type via reflection, `bind.Body` documents an untyped body.
- **Responses** — the success schema comes from the proto response descriptor following protojson rules (lowerCamel field names, 64-bit integers as strings, enums as name strings, well-known types like `Timestamp` as `date-time` strings; the route's marshal options are respected — `UseProtoNames`, `UseEnumNumbers`), or from the `Map` DTO type following encoding/json rules. Every operation also carries a `default` error response with the RFC 7807 `ProblemDetails` schema.
- **Components** — message schemas are shared via `$ref`, keyed by the proto full name (`userpb.User`) or the Go type name for DTOs; recursive messages are handled.

The document is plain data — post-process it (servers, security schemes, merging with an existing contract) before handing it to `openapi.Handler`, which serializes it once.

**Interactive docs.** `openapi.UI` serves a single static HTML page with [Swagger UI](https://swagger.io/tools/swagger-ui/) pointed at the document. Nothing is embedded in the binary and no dependency is added: the browser loads the pinned `swagger-ui-dist` release (`openapi.SwaggerUIVersion`) from unpkg.com, guarded by Subresource Integrity hashes.

```go
openapi.UI(openapi.UIConfig{
    SpecURL:   "/openapi.json",   // default; where the browser fetches the document
    Title:     "Users API",       // page title
    AssetsURL: "/static/swagger", // optional: self-hosted swagger-ui-dist (air-gapped, strict CSP)
})
```

Both handlers are plain `http.Handler`s, so they mount on any router and can sit behind your own auth middleware — the page exposes the whole API surface, keep it off the public internet if the contract is not public.

**Boot-time pattern validation.** Since binders declare their parameters, registration can validate them: a path binder whose parameter has no matching `{name}` segment in the route pattern now panics at startup instead of yielding a 400 on the first request.

Known limitations:

- Only routes registered on the `App` are documented; `Aggregate` endpoints and handlers mounted on a foreign router are opaque.
- A message schema lands in components once, using the marshal options of the first route that references it — routes disagreeing on `UseProtoNames` for the same message are not representable.
- Field-level required/presence semantics are not emitted.

---

## MCP tools

The same metadata that produces the OpenAPI document produces [Model Context Protocol](https://modelcontextprotocol.io) tools — one per documented operation — so an agent can call the API without a second, hand-maintained operation list:

```go
import (
    sdk "github.com/modelcontextprotocol/go-sdk/mcp"
    "github.com/HiveTraum/grpc-composition/mcp"
)

server := sdk.NewServer(&sdk.Implementation{Name: "users", Version: "1.0.0"}, nil)
mcp.AddTools(server, app, app)

app.Handle("/mcp", sdk.NewStreamableHTTPHandler(
    func(*http.Request) *sdk.Server { return server }, nil))
```

`AddTools(server, src, upstream, opts...)` only registers tools; the server and its transport (streamable HTTP, stdio) stay yours.

- **Name and description** — `Doc.OperationID` is the tool name (without one: verb + pattern, `get_users_id`; a clash panics at registration), `Summary` / `Description` the tool description.
- **Arguments** — path and query parameters are top-level arguments with the binder's schema; the JSON body is the single `body` argument, its schema taken from the proto descriptor or DTO type with referenced messages inlined under `$defs`. Fields the server fills itself (see [Request body](#request-body)) are absent. Header parameters are not exposed.
- **Annotations** — `GET` is read-only, `DELETE` destructive, `GET` / `PUT` / `DELETE` idempotent.
- **Execution** — a call is replayed as an in-process HTTP request against `upstream`, so it goes through the same binders, error mapping and serialization as a REST call. A response with status ≥ 400 becomes a tool error carrying the response body (the RFC 7807 problem by default).

**Authentication stays in your middleware.** Pass the middleware-wrapped handler as `upstream` and say what identity the replayed request carries:

```go
mcp.AddTools(server, app, authMiddleware(app),
    mcp.ForwardHeaders("Authorization", "X-Tenant-Id"),     // copy from the incoming MCP request (allowlist)
    mcp.WithRequest(func(ctx context.Context, call *sdk.CallToolRequest, r *http.Request) error {
        // anything else: derive headers from the call, reject it, ...
        return nil
    }),
    mcp.Exclude("issue-token"),                             // operations an agent must not get
)
```

A choice the HTTP API takes from a header — the tenant to act in, say — can be offered to the agent as a tool argument. `mcp.Argument` adds it to the input schema of every tool and applies a provided value to the replayed request:

```go
mcp.Argument("tenant_id",
    &openapi.Schema{Type: "string", Format: "uuid", Description: "Tenant to act in; defaults to the caller's own"},
    func(r *http.Request, value json.RawMessage) error {
        var id string
        if err := json.Unmarshal(value, &id); err != nil {
            return errors.New("must be a string")
        }
        r.Header.Set("X-Tenant-Id", id)
        return nil
    })
```

The argument is optional; an operation that already has a path or query parameter of that name keeps its own.

The MCP SDK is imported by the `mcp` package only; applications that do not import it do not compile the SDK.

Known limitations: `Aggregate` endpoints and handlers on foreign routers are not tools (same boundary as OpenAPI); responses are returned as text content, without an output schema; streaming progress is out of scope.

---

## Error mapping

Default gRPC `Status` → HTTP:

```
NotFound           -> 404
InvalidArgument    -> 400
AlreadyExists      -> 409
PermissionDenied   -> 403
Unauthenticated    -> 401
FailedPrecondition -> 422
ResourceExhausted  -> 429
DeadlineExceeded   -> 504
Unavailable        -> 503
Aborted            -> 409
Canceled           -> 499
Internal/Unknown   -> 500
```

### RFC 7807 response shape

The default error body follows [RFC 7807](https://datatracker.ietf.org/doc/html/rfc7807) with two gRPC-aware extensions, and the response is served as `application/problem+json`:

```json
{
  "type": "billing.example.com/RATE_LIMIT_EXCEEDED",
  "title": "Too Many Requests",
  "status": 429,
  "detail": "too many requests",
  "reason": "RATE_LIMIT_EXCEEDED",
  "metadata": { "retry_after": "60" },
  "errors": [
    { "field": "user.email", "description": "must be a valid email" }
  ]
}
```

- `errors[]` is populated from `google.rpc.BadRequest.FieldViolations` attached to the gRPC status via `status.WithDetails`. This is what `protovalidate-go` produces — field-level validation failures appear here.
- `reason`, `type`, `metadata` are populated from `google.rpc.ErrorInfo`.

### 5xx redaction

5xx responses do **not** propagate the upstream gRPC status message or details — they return a generic `"detail": "internal error"` so server-side state never leaks to clients. Pair with a request-id middleware for log correlation.

### Customization

- Per route: `route.WithErrorMapper(fn)` overrides for one endpoint
- Globally: `composition.SetDefaultErrorMapper(fn)` replaces the default mapper at program start

A custom mapper can return any body shape; only `composition.ProblemDetails` triggers the `application/problem+json` Content-Type. Other shapes get `application/json`.

### Reason table

Internal services that distinguish domain errors by a machine-readable reason — `google.rpc.ErrorInfo` attached via `status.WithDetails`, with the vocabulary typically an enum in the service contract — let the composition layer declare its HTTP surface as a table instead of rebuilding the same `switch` in every custom mapper:

```go
vocab := composition.MapReasons(map[string]composition.ReasonMapping{
    "SERVICE_NAME_TAKEN":    {Status: http.StatusConflict, Detail: "service name already taken"},
    "REPO_HOST_UNAVAILABLE": {Status: http.StatusServiceUnavailable},
}, nil) // nil fallback → the built-in RFC 7807 mapper

composition.SetDefaultErrorMapper(vocab) // globally
route.WithErrorMapper(vocab)             // or per route
```

A matched reason produces the usual `ProblemDetails` with the declared status. Empty `Detail` falls back to the upstream status message (redacted to `"internal error"` on 5xx); the structured members (`reason`, `type`, `metadata`, `errors[]`) are always populated on a match — a declared reason is part of your API vocabulary, not a leak. Errors without a gRPC status, without an `ErrorInfo`, or with a reason absent from the table go to the fallback mapper unchanged.

---

## Composition patterns

Chains cover the common "call N gRPC services and assemble a response" scenarios with typed results and no hand-written concurrency. `Aggregate` remains the escape hatch for everything else.

### Parallel calls

```go
app.Get("/feed/{user_id}").
    Call(userClient.GetUser,
        bind.PathString("user_id", func(req *pb.GetUserRequest, v string) { req.Id = v }),
    ).
    And(postClient.ListPosts,
        bind.PathString("user_id", func(req *pb.ListPostsRequest, v string) { req.UserId = v }),
        bind.QueryInt32("limit", func(req *pb.ListPostsRequest, v int32) { req.Limit = v }),
    ).
    And(prefClient.GetPrefs,
        bind.PathString("user_id", func(req *pb.GetPrefsRequest, v string) { req.UserId = v }),
    ).Optional(). // prefs are nice-to-have: any error → nil
    Map(func(ctx context.Context, u *pb.User, p *pb.ListPostsResponse, prefs *pb.UserPrefs) FeedResponse {
        if prefs == nil {
            prefs = defaultPrefs()
        }
        return FeedResponse{User: toUserDTO(u), Posts: toPostsDTO(p.Posts), Prefs: toPrefsDTO(prefs)}
    })
```

Calls joined by `And` share an `errgroup`-style context: when a required call fails, the siblings see `context.Canceled` immediately and the error goes through the route's error mapper.

### Sequential calls

When a call needs the result of an earlier one, use `Then`. Its `from` callback builds the next request from the responses so far:

```go
app.Get("/orders/{id}/details").
    Call(orders.GetOrder,
        bind.PathString("id", func(req *orderpb.GetOrderRequest, v string) { req.Id = v }),
    ).
    Then(users.GetUser, func(o *orderpb.Order, req *userpb.GetUserRequest) {
        req.Id = o.UserId
    }).Optional(codes.NotFound). // deleted customer → partial response
    Map(func(ctx context.Context, o *orderpb.Order, u *userpb.User) OrderDetailsDTO {
        d := OrderDetailsDTO{Order: toOrderDTO(o)}
        if u != nil {
            c := toUserDTO(u)
            d.Customer = &c
        }
        return d
    })
```

`Then` also accepts HTTP binders after `from`, for request fields that come from the HTTP request rather than the earlier results. A third call sees both earlier results (`func(o *orderpb.Order, u *userpb.User, req *Req)`). If a call is optional and was skipped, `from` receives `nil` for it. Drop `Map` when the endpoint should simply return the last call's response.

### Mixing parallel and sequential

`And` and `Then` combine: calls joined by `And` form one stage, `Then` starts the next one.

```go
app.Get("/users/{id}/home").
    Call(users.GetUser, bindUserID).
    And(orders.ListOrders, bindOrdersUserID).              // stage 1: user ‖ orders
    Then(offers.ListOffers, func(u *userpb.User, l *orderpb.ListOrdersResponse, req *offerpb.ListOffersRequest) {
        req.Segment, req.OrderCount = u.Segment, int32(len(l.Orders))
    }).                                                    // stage 2: needs both
    Map(toHome)
```

A runnable version of both patterns over two separate gRPC servers — with tests that swap one backend for a failing fake — lives in [`examples/multiservice`](examples/multiservice/main.go).

### Beyond chains: `Aggregate`

Chains intentionally stay small: at most four calls, a fixed shape, one `Map`. For fan-out over a dynamic list or branching on intermediate results, write the handler yourself:

```go
app.Handle("GET /feed/{user_id}", composition.Aggregate(
    func(ctx context.Context, r *http.Request) (any, error) {
        uid := r.PathValue("user_id")

        g, gctx := errgroup.WithContext(ctx)
        var user *pb.User
        var posts *pb.ListPostsResponse
        g.Go(func() (err error) { user, err = userClient.GetUser(gctx, &pb.GetUserRequest{Id: uid}); return })
        g.Go(func() (err error) { posts, err = postClient.ListPosts(gctx, &pb.ListPostsRequest{UserId: uid}); return })
        if err := g.Wait(); err != nil {
            return nil, err
        }
        return FeedResponse{User: user, Posts: posts.Posts}, nil
    },
))
```

Pitfalls when writing `Aggregate` handlers by hand:

| Mistake | Symptom | Fix |
|---|---|---|
| Using `ctx` instead of `gctx` inside goroutines | Sibling gRPC calls don't cancel on first failure | Pass `gctx` everywhere inside `g.Go` |
| Sharing a map / slice without lock across goroutines | Race detected by `go test -race`; intermittent panics | One variable per call, or guard with `sync.Mutex` |
| Forgetting to check `g.Wait()` error | Aggregation may "succeed" with partial data | Always `if err := g.Wait(); err != nil { return nil, err }` first |

### Why chains are typed by arity

An earlier version of this README argued against `Parallel` / `Call` / `.Optional()` helpers, mainly because heterogeneous results would force either pointer-to-pointer destinations or `any`. Arity-typed chains (`Chain2[A, B]`) plus Go 1.27 generic methods (`Chain1[A].Then[Req, Resp]`, `Chain2[A, B].Map[Out]`) remove that trade-off: each link returns a chain type with one more result, results arrive as typed parameters of `from` and `Map`, the response type is inferred, and nothing is widened to `any` in user code. The arity lives in types the user never spells out, not in function names. The cost is a fixed upper arity, which is why `Aggregate` stays.

---

## Implementation Status

Legend: ✅ Done · 📋 Next · ⏳ Planned · ❌ Out of scope

### v0.1 — Core proxy ✅ Complete

| Functional Requirement | Status |
|---|---|
| `Proxy[Req, Resp]` via generics, type-safe binding | ✅ Done |
| `bind.Path` (via `r.PathValue`, stdlib 1.22+) | ✅ Done |
| `bind.Query` | ✅ Done |
| `bind.BodyJSON` (protojson + generic `proto.Message` constraint) — renamed from `bind.JSON` in v0.2 | ✅ Done |
| Response mapping `Map(func(*Resp) Out)` | ✅ Done |
| HTTP success status override `OnSuccess(int)` | ✅ Done |
| gRPC `Status` → HTTP code mapping + 5xx redaction | ✅ Done |
| `protojson` serialization for `proto.Message` responses | ✅ Done |
| chi compatibility via `SetDefaultPathExtractor` | ✅ Done |
| Runnable example in `examples/basic/` (real `.proto` + bufconn) | ✅ Done |
| Runnable multi-service example in `examples/multiservice/` (two gRPC servers composed behind one HTTP API) | ✅ Done |

### v0.2 — Production essentials

| Functional Requirement | Status |
|---|---|
| Typed sugar binders (`PathString`, `PathInt32`, `PathInt64`, `PathBool`, `PathEnum`, `PathAs`, `QueryString`, `QueryInt32`, `QueryInt64`, `QueryBool`, `QueryEnum`, `QueryAs`) | ✅ Done |
| Body family rename + DTO variants (`bind.BodyJSON`, `bind.BodyJSONInto`, `bind.BodyJSONMap`, `bind.Body`); renames `bind.JSON` → `bind.BodyJSON` (breaking) | ✅ Done |
| `bind.Header` family (`Header`, `HeaderString`, `HeaderInt32`, `HeaderInt64`, `HeaderFloat64`, `HeaderBool`, `HeaderAs`) | ✅ Done |
| Metadata forwarding (HTTP header → gRPC metadata, allowlist) via `App.Handler` | ✅ Done |
| RFC 7807 error details (BadRequest field violations, ErrorInfo) + `application/problem+json` | ✅ Done |
| `WithErrorMapper` per-route + `SetDefaultErrorMapper` package-level | ✅ Done |
| Additional typed sugar for `Float64` (Path/Query/Header) | ✅ Done |

> **Validation:** use [`protovalidate-go`](https://github.com/bufbuild/protovalidate-go) as a gRPC unary client interceptor. Violations arrive as `codes.InvalidArgument` with `status.WithDetails(*errdetails.BadRequest)` and surface as HTTP 400 field errors via RFC 7807 error details (see above). No framework-level hook is needed.

### v0.3 — Aggregation & header enums ✅ Complete

| Functional Requirement | Status |
|---|---|
| `Aggregate(func)` for custom handlers with framework error mapping & serialization | ✅ Done |
| `HeaderEnum` typed binder (promoted from v0.4+) | ✅ Done |

Notes:

- **Parallelism is deliberately not framework concern.** *(Superseded in v0.7 by typed groups, now call chains; `Aggregate` remains the escape hatch.)* `errgroup` (stdlib), [`sourcegraph/conc`](https://github.com/sourcegraph/conc), and [`samber/ro`](https://github.com/samber/ro) (ReactiveX `Future` + `CombineLatestN`) all cover that space well — they live one import away and the framework would only add boilerplate-shifted-elsewhere. See [Composition patterns](#composition-patterns).

### v0.4 — App-owned routing (Go 1.27) ✅ Complete

Generic methods (Go 1.27) let a method on a non-generic type declare its own type parameters. That unblocks the API the vision always described: routes registered on the `App` itself, and callbacks that keep their own types instead of being widened to `any`.

| Functional Requirement | Status |
|---|---|
| `App` owns the router: `Get` / `Post` / `Put` / `Patch` / `Delete` infer `Req`/`Resp` from the client method, `Handle` for `Aggregate` and friends, `App` implements `http.Handler` | ✅ Done |
| `Map[Out]` — response transformer keeps its DTO type | ✅ Done |
| `WithErrorMapper[Body]` (route + aggregate) — error mapper keeps its body type; an `ErrorMapper` value is still accepted | ✅ Done |
| Bring-your-own-router path preserved: package-level `Proxy` (now `Call`) + `App.Handler` | ✅ Done |

Notes:

- **Module now requires Go 1.27.** Generic methods have no pre-1.27 fallback; there is no build tag that keeps 1.26 working.
- The change was source-compatible for existing call sites at the time. (The registration signatures changed again with the builder API — see v0.8+.)

### v0.5 — Adopter essentials ✅ Complete

Driven by the first production adopter — an internal BFF fronting six gRPC services, with a committed OpenAPI contract and an `ErrorInfo.reason`-based error vocabulary.

| Functional Requirement | Status |
|---|---|
| `protojson` marshal options: `SetDefaultMarshalOptions` (global) + `WithMarshalOptions` (per route / per aggregate) — e.g. `EmitUnpopulated` so proto3 zero values stay in responses | ✅ Done |
| Declarative error vocabulary: `MapReasons` maps `google.rpc.ErrorInfo.reason` → (HTTP status, detail); composable globally via `SetDefaultErrorMapper` or per route via `WithErrorMapper` | ✅ Done |
| `bind.Ctx` — binder that fills request fields from `context.Context` values set by upstream middleware (auth identity, tenant id) | ✅ Done |
| Request body size limit in the `Body*` family: 10 MiB default, `bind.SetDefaultMaxBodyBytes`, oversized body → HTTP 413 (`http.MaxBytesError`) | ✅ Done |

### v0.6 — OpenAPI generation ✅ Complete

| Functional Requirement | Status |
|---|---|
| `Binder` becomes an interface (`Bind`) with the `BinderFunc` adapter; every bind/ constructor carries parameter/body metadata (`ParamSpec` / `BodySpec`). **Breaking:** hand-written binder closures must wrap in `composition.BinderFunc` | ✅ Done |
| OpenAPI 3.1 document generated from binder metadata — `openapi.Generate(app, openapi.Info{...})`; schemas from proto descriptors (protojson rules, route marshal options respected) and Map DTO reflection | ✅ Done |
| `Route.Doc(composition.Doc{...})` — operationId, summary, description, tags, deprecated | ✅ Done |
| Boot-time route validation: a path binder without a matching `{name}` segment panics at registration (subsumes the previously planned `Mount` helper) | ✅ Done |

### v0.7 — Typed composition groups ✅ Complete

*Superseded by call chains (see v0.8+): `ParallelN` became `Call(...).And(...)`, `SequenceN` became `Call(...).Then(...)`, `GroupRoute` merged into `Route`. The semantics below are unchanged.*

| Functional Requirement | Status |
|---|---|
| `Call` / `Then` steps with per-step binders; `Parallel2..4` (concurrent, first failure cancels siblings) and `Sequence2..4` (each step built from the previous result) | ✅ Done |
| `Group.Map[Out]` — typed results in, DTO type inferred; `GroupRoute` with `OnSuccess` / `WithErrorMapper` / `WithMarshalOptions` / `Doc` | ✅ Done |
| Per-step `.Optional(codes...)` partial-response semantics (resolves open question 3) | ✅ Done |
| All HTTP binders run before the first gRPC call (malformed request → 400, no backend traffic) | ✅ Done |
| Group routes registered via `App.Handle` are validated at boot and documented in OpenAPI (replaces the planned `Aggregate` annotation; hand-written `Aggregate` stays opaque) | ✅ Done |

### v0.8+ — Sugar & tooling

| Functional Requirement | Status |
|---|---|
| OpenAPI UI: `openapi.Handler(doc)` serves the document, `openapi.UI(openapi.UIConfig{...})` serves a Swagger UI page for it (CDN assets pinned with SRI, self-hosting via `AssetsURL`) | ✅ Done |
| Server-set fields: fields of a `BodyJSON` request filled by the route's other binders (path, query, header, `Ctx`) are detected by probing the setter, cleared from the decoded body and absent from generated body schemas; body binders always run first; `bind.ServerSet` names the fields probing cannot see | ✅ Done |
| MCP tools: `mcp.AddTools(server, app, upstream)` registers one tool per documented operation, replayed in-process through the same binders; `Exclude`, `ForwardHeaders`, `WithRequest` | ✅ Done |
| `composition.Reject(status, detail)` — a binder failure with its own HTTP status (403 for per-route authorization rules) instead of the default 400 | ✅ Done |
| `mcp.Argument(name, schema, apply)` — an extra optional tool argument advertised in every input schema and applied to the replayed request | ✅ Done |
| 204 / 304 success statuses are written without a body; OpenAPI declares no content for them | ✅ Done |
| Builder registration: `app.Get(pattern).Call(method, binders...)` with `.Then` / `.And` / `.Optional` / `.Map` links; one `Route` type for proxies and compositions; `Then` sees all earlier results; `And` and `Then` mix as stages; without `Map` the last call's response is served. **Breaking:** replaces `app.Get(pattern, method, binders...)`, `Proxy`, `Parallel2..4`, `Sequence2..4`, `Then(...)` steps and `GroupRoute`; `Map` callbacks always take `ctx` first | ✅ Done |
| `.RejectIf(check)` chain link: a check over the request and the results so far that stops the chain before the next call with a `Reject` status (400 for any other error) | ✅ Done |
| gin / echo adapters | ⏳ Planned |
| Optional codegen for setters (if ergonomics turn out to be a real pain point) | ⏳ Planned |
| Multipart / file upload (`bind.Multipart`) | ⏳ Planned |
| Typed sugar for `UUID`, `time.Time` (need external dep + format-choice decisions) | ⏳ Planned |

### Out of scope (explicit non-goals)

| Feature | Where to look instead |
|---|---|
| ❌ Streaming / SSE / WebSockets | Connect-Go or a hand-rolled handler |
| ❌ Retries | gRPC client interceptors |
| ❌ Circuit breakers | gRPC interceptors / sony/gobreaker |
| ❌ Auth framework | HTTP middleware in front of the App |
| ❌ Caching | HTTP middleware |
| ❌ Field-level REST exposure (guard against leaking new proto fields) | Separate lint tool, not core |

---

## Architecture

```
HTTP Request
    ↓
Binders (typed closures, generic over Req)
    ↓
gRPC unary invocation (with r.Context() — span propagation via otelgrpc)
    ↓
Error mapper (Status → HTTP code)  |  Response mapper (optional Map)
    ↓
protojson marshal
    ↓
HTTP Response
```

All decisions resolve at route construction time; the runtime hot path runs only closures and standard-library calls.

---

## Modules

```
/                // composition: App, call chains (Call / Then / And / Map), Route, Aggregate, error mapping
/bind            // binders: Path, Query, Header, Body*, Ctx + typed sugar
/openapi         // OpenAPI 3.1 document generation from binder metadata + handlers serving it (JSON, Swagger UI)
/mcp             // MCP tools from the same metadata; the only package importing the MCP SDK
/examples/basic         // runnable end-to-end demo (real .proto + bufconn)
/examples/multiservice  // two independent gRPC services behind one API: proxies, a parallel fan-out (And), a sequential composition (Then) with an optional call
```

---

## Success Criteria (v0.1)

1. **Simple proxy endpoint** — 4–6 lines, type-safe.
2. **Endpoint with response mapping** — 8–10 lines.
3. **Renaming a proto field** → compile error in the route, not at runtime.
4. **Tracing**: `otelhttp.NewMiddleware(...)` on the outside + `otelgrpc` on the client → working distributed tracing with no framework-specific config.
5. **Coverage**: CRUD on a single service (GET by id, list with query, POST, PUT, DELETE).
6. **Documentation**: no more than 20 minutes from first endpoint to a running proxy.

---

## Open Questions

1. **Setter verbosity** — if this turns out to be a real pain point in practice, consider optional codegen from the proto descriptor (not runtime reflection).
2. ~~**Query / header type conversion sugar**~~ — resolved in v0.2: shipped `PathInt32/64`, `PathBool`, `QueryInt32/64`, `QueryBool` plus generic `PathAs`/`QueryAs`. UUID / time / float — separate mini-increment.
3. ~~**Partial-response semantics in `Aggregate`**~~ — resolved in v0.7: per-call `.Optional(codes...)` on chain calls.
4. **Multipart / file upload** — direction: `bind.Multipart` streaming into a `bytes` field of the proto.
5. **Field-level REST exposure** (protection against accidentally leaking newly-added internal proto fields into a public REST API) — separate lint/test tool, not core. Is it needed at all?
6. **Response-driven response headers** — `Location` for `POST → 201`, `ETag` for conditional requests, `X-Total-Count` for pagination, etc. A generic helper that derives outgoing HTTP headers from the gRPC response (`func(*Resp) http.Header`) would cover all of these in one shot. Worth a dedicated builder, or leave it to `Map` + a custom outer handler?

---

## License

Apache License 2.0 — see [LICENSE](LICENSE).
