// Runnable example: one HTTP API composed from two independent gRPC services.
//
// UserService and OrderService run as two separate in-process gRPC servers
// (each on its own bufconn listener, each with its own *grpc.ClientConn) —
// the same topology as two real deployments, without network ports.
//
//	go run ./examples/multiservice
//
//	# Straight proxies, one per backend:
//	curl localhost:8080/users/1
//	curl 'localhost:8080/users/1/orders?status=ORDER_STATUS_SHIPPED'
//
//	# Parallel fan-out: user + orders in one response.
//	curl localhost:8080/users/1/profile
//
//	# Sequential composition: the order says which user to fetch.
//	curl localhost:8080/orders/o-1/details
//	curl localhost:8080/orders/o-9/details   # customer was deleted → "customer": null
package main

import (
	"context"
	"encoding/json"
	"log"
	"net"
	"net/http"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/HiveTraum/grpc-composition"
	"github.com/HiveTraum/grpc-composition/bind"
	"github.com/HiveTraum/grpc-composition/examples/multiservice/orderpb"
	"github.com/HiveTraum/grpc-composition/examples/multiservice/userpb"
	"github.com/HiveTraum/grpc-composition/openapi"
)

// ===== Backend 1: UserService =====

type userServer struct {
	userpb.UnimplementedUserServiceServer
	users map[string]*userpb.User
}

func newUserServer() *userServer {
	return &userServer{users: map[string]*userpb.User{
		"1": {Id: "1", Name: "Alice", Email: "alice@example.com"},
		"2": {Id: "2", Name: "Bob", Email: "bob@example.com"},
	}}
}

func (s *userServer) GetUser(_ context.Context, req *userpb.GetUserRequest) (*userpb.User, error) {
	if u, ok := s.users[req.Id]; ok {
		return u, nil
	}
	return nil, status.Errorf(codes.NotFound, "user %q not found", req.Id)
}

// ===== Backend 2: OrderService =====

type orderServer struct {
	orderpb.UnimplementedOrderServiceServer
	orders []*orderpb.Order
}

func newOrderServer() *orderServer {
	return &orderServer{orders: []*orderpb.Order{
		{Id: "o-1", UserId: "1", Status: orderpb.OrderStatus_ORDER_STATUS_DELIVERED, TotalCents: 4200, Items: []string{"keyboard"}},
		{Id: "o-2", UserId: "1", Status: orderpb.OrderStatus_ORDER_STATUS_SHIPPED, TotalCents: 1999, Items: []string{"mouse", "mousepad"}},
		{Id: "o-3", UserId: "2", Status: orderpb.OrderStatus_ORDER_STATUS_PENDING, TotalCents: 15000, Items: []string{"monitor"}},
		// Belongs to a user that no longer exists in UserService — the
		// two services are eventually consistent, the BFF has to cope.
		{Id: "o-9", UserId: "99", Status: orderpb.OrderStatus_ORDER_STATUS_DELIVERED, TotalCents: 500, Items: []string{"sticker"}},
	}}
}

func (s *orderServer) GetOrder(_ context.Context, req *orderpb.GetOrderRequest) (*orderpb.Order, error) {
	for _, o := range s.orders {
		if o.Id == req.Id {
			return o, nil
		}
	}
	return nil, status.Errorf(codes.NotFound, "order %q not found", req.Id)
}

func (s *orderServer) ListOrders(_ context.Context, req *orderpb.ListOrdersRequest) (*orderpb.ListOrdersResponse, error) {
	if req.UserId == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	var out []*orderpb.Order
	for _, o := range s.orders {
		if o.UserId != req.UserId {
			continue
		}
		if req.Status != orderpb.OrderStatus_ORDER_STATUS_UNSPECIFIED && o.Status != req.Status {
			continue
		}
		out = append(out, o)
	}
	return &orderpb.ListOrdersResponse{Orders: out}, nil
}

// ===== Wiring =====

// serveInProcess starts a gRPC server on its own bufconn listener and
// returns a dedicated client connection to it. Called once per backend:
// two servers, two connections — exactly like two separate deployments.
func serveInProcess(register func(*grpc.Server)) (*grpc.ClientConn, func()) {
	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	register(srv)
	go func() {
		if err := srv.Serve(lis); err != nil {
			log.Printf("grpc serve: %v", err)
		}
	}()

	conn, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		log.Fatalf("grpc dial: %v", err)
	}
	return conn, func() {
		_ = conn.Close()
		srv.Stop()
	}
}

// newBackends starts both gRPC services and returns their clients.
func newBackends() (userpb.UserServiceClient, orderpb.OrderServiceClient, func()) {
	userConn, stopUsers := serveInProcess(func(s *grpc.Server) {
		userpb.RegisterUserServiceServer(s, newUserServer())
	})
	orderConn, stopOrders := serveInProcess(func(s *grpc.Server) {
		orderpb.RegisterOrderServiceServer(s, newOrderServer())
	})
	return userpb.NewUserServiceClient(userConn), orderpb.NewOrderServiceClient(orderConn), func() {
		stopOrders()
		stopUsers()
	}
}

// newApp registers the HTTP surface over the two clients. It takes the
// clients as interfaces, so tests can swap one backend for a failing fake
// while the other stays real.
func newApp(users userpb.UserServiceClient, orders orderpb.OrderServiceClient) *composition.App {
	// The allowlisted headers reach *every* backend: metadata forwarding
	// lives on the App, not on a particular client.
	app := composition.New(composition.WithMetadataForward("x-request-id"))

	// --- Straight proxies: each route talks to exactly one backend. ---

	app.Get("/users/{id}", users.GetUser,
		bind.PathString("id", func(req *userpb.GetUserRequest, v string) { req.Id = v }),
	).Doc(composition.Doc{OperationID: "get-user", Tags: []string{"users"}})

	app.Get("/users/{id}/orders", orders.ListOrders,
		bind.PathString("id", func(req *orderpb.ListOrdersRequest, v string) { req.UserId = v }),
		bind.QueryEnum("status", func(req *orderpb.ListOrdersRequest, v orderpb.OrderStatus) { req.Status = v }),
	).Doc(composition.Doc{OperationID: "list-user-orders", Tags: []string{"orders"}})

	app.Get("/orders/{id}", orders.GetOrder,
		bind.PathString("id", func(req *orderpb.GetOrderRequest, v string) { req.Id = v }),
	).Doc(composition.Doc{OperationID: "get-order", Tags: []string{"orders"}})

	// --- Parallel fan-out: both calls are independent, run them together. ---
	//
	// Either failure fails the whole response: an unknown user surfaces as
	// the UserService's NotFound → 404, an OrderService outage as 503.
	// gctx cancels the sibling call as soon as one of them fails.
	app.Handle("GET /users/{id}/profile", composition.Aggregate(
		func(ctx context.Context, r *http.Request) (any, error) {
			uid := r.PathValue("id")

			g, gctx := errgroup.WithContext(ctx)
			var user *userpb.User
			var list *orderpb.ListOrdersResponse

			g.Go(func() error {
				u, err := users.GetUser(gctx, &userpb.GetUserRequest{Id: uid})
				if err != nil {
					return err
				}
				user = u
				return nil
			})
			g.Go(func() error {
				l, err := orders.ListOrders(gctx, &orderpb.ListOrdersRequest{UserId: uid})
				if err != nil {
					return err
				}
				list = l
				return nil
			})
			if err := g.Wait(); err != nil {
				return nil, err
			}

			profile := ProfileDTO{User: toUserDTO(user), Orders: []OrderDTO{}}
			for _, o := range list.Orders {
				profile.Orders = append(profile.Orders, toOrderDTO(o))
				profile.TotalSpentCents += o.TotalCents
			}
			return profile, nil
		},
	))

	// --- Sequential composition: the second call depends on the first. ---
	//
	// The order tells us which user to fetch, so the calls can't run in
	// parallel. The customer is optional: if UserService says NotFound
	// (the user was deleted after ordering), the order is still served
	// with "customer": null. Any other UserService error still fails.
	app.Handle("GET /orders/{id}/details", composition.Aggregate(
		func(ctx context.Context, r *http.Request) (any, error) {
			order, err := orders.GetOrder(ctx, &orderpb.GetOrderRequest{Id: r.PathValue("id")})
			if err != nil {
				return nil, err // NotFound from OrderService → 404
			}

			details := OrderDetailsDTO{Order: toOrderDTO(order)}

			user, err := users.GetUser(ctx, &userpb.GetUserRequest{Id: order.UserId})
			switch {
			case err == nil:
				dto := toUserDTO(user)
				details.Customer = &dto
			case status.Code(err) == codes.NotFound:
				// Partial response: leave Customer nil.
			default:
				return nil, err
			}
			return details, nil
		},
	))

	// GET /openapi.json — components carry schemas from both proto packages.
	// Aggregate endpoints are not documented yet (see README, OpenAPI
	// known limitations).
	doc := openapi.Generate(app, openapi.Info{Title: "multiservice example", Version: "0.1.0"})
	spec, err := json.Marshal(doc)
	if err != nil {
		log.Fatalf("openapi: %v", err)
	}
	app.Handle("GET /openapi.json", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(spec)
	}))

	return app
}

// ===== REST shapes of the aggregate endpoints =====
//
// Aggregate results that are not proto messages are serialized with
// encoding/json, which renders proto enums as numbers. Mapping into plain
// DTOs keeps the REST contract explicit (and enums as names).

type UserDTO struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Email string `json:"email"`
}

type OrderDTO struct {
	ID         string   `json:"id"`
	Status     string   `json:"status"`
	TotalCents int64    `json:"total_cents"`
	Items      []string `json:"items"`
}

type ProfileDTO struct {
	User            UserDTO    `json:"user"`
	Orders          []OrderDTO `json:"orders"`
	TotalSpentCents int64      `json:"total_spent_cents"`
}

type OrderDetailsDTO struct {
	Order    OrderDTO `json:"order"`
	Customer *UserDTO `json:"customer"` // null when the user no longer exists
}

func toUserDTO(u *userpb.User) UserDTO {
	return UserDTO{ID: u.Id, Name: u.Name, Email: u.Email}
}

func toOrderDTO(o *orderpb.Order) OrderDTO {
	return OrderDTO{ID: o.Id, Status: o.Status.String(), TotalCents: o.TotalCents, Items: o.Items}
}

func main() {
	users, orders, cleanup := newBackends()
	defer cleanup()

	log.Println("listening on :8080")
	if err := http.ListenAndServe(":8080", newApp(users, orders)); err != nil {
		log.Fatal(err)
	}
}
