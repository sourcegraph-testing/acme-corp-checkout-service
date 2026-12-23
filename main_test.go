package main

import (
	"bytes"
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/GoogleCloudPlatform/microservices-demo/src/checkoutservice/genproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

const customerEmail = "customer@example.invalid"

// Even fields normally used as identifiers and successful upstream response
// fields contain the email, to catch logging that assumes those fields are safe.
type checkoutUpstreams struct {
	pb.UnimplementedCartServiceServer
	pb.UnimplementedProductCatalogServiceServer
	pb.UnimplementedCurrencyServiceServer
	pb.UnimplementedShippingServiceServer
	pb.UnimplementedPaymentServiceServer
	pb.UnimplementedEmailServiceServer
	emptied       atomic.Int32
	confirmations chan *pb.SendOrderConfirmationRequest
}

func (*checkoutUpstreams) GetCart(context.Context, *pb.GetCartRequest) (*pb.Cart, error) {
	return &pb.Cart{Items: []*pb.CartItem{{ProductId: customerEmail, Quantity: 2}}}, nil
}
func (s *checkoutUpstreams) EmptyCart(context.Context, *pb.EmptyCartRequest) (*pb.Empty, error) {
	s.emptied.Add(1)
	return &pb.Empty{}, nil
}
func (*checkoutUpstreams) GetProduct(context.Context, *pb.GetProductRequest) (*pb.Product, error) {
	return &pb.Product{Id: customerEmail, PriceUsd: &pb.Money{CurrencyCode: "USD", Units: 5}}, nil
}
func (*checkoutUpstreams) Convert(_ context.Context, req *pb.CurrencyConversionRequest) (*pb.Money, error) {
	return &pb.Money{CurrencyCode: req.ToCode, Units: req.From.Units, Nanos: req.From.Nanos}, nil
}
func (*checkoutUpstreams) GetQuote(context.Context, *pb.GetQuoteRequest) (*pb.GetQuoteResponse, error) {
	return &pb.GetQuoteResponse{CostUsd: &pb.Money{CurrencyCode: "USD", Units: 3}}, nil
}
func (*checkoutUpstreams) ShipOrder(context.Context, *pb.ShipOrderRequest) (*pb.ShipOrderResponse, error) {
	return &pb.ShipOrderResponse{TrackingId: customerEmail}, nil
}
func (*checkoutUpstreams) Charge(context.Context, *pb.ChargeRequest) (*pb.ChargeResponse, error) {
	return &pb.ChargeResponse{TransactionId: customerEmail}, nil
}
func (s *checkoutUpstreams) SendOrderConfirmation(_ context.Context, req *pb.SendOrderConfirmationRequest) (*pb.Empty, error) {
	s.confirmations <- req
	return &pb.Empty{}, nil
}

func maliciousError(t *testing.T) error {
	t.Helper()
	s, err := status.New(codes.PermissionDenied, "upstream rejected "+customerEmail).WithDetails(
		&errdetails.DebugInfo{Detail: "request email: " + customerEmail})
	if err != nil {
		t.Fatal(err)
	}
	return s.Err()
}

func testCheckout(t *testing.T, failMethod string, failCall int) (*checkoutService, *checkoutUpstreams, *bytes.Buffer) {
	t.Helper()
	var logs bytes.Buffer
	oldOutput := log.Out
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(oldOutput) })

	upstreams := &checkoutUpstreams{confirmations: make(chan *pb.SendOrderConfirmationRequest, 1)}
	upstreamErr := maliciousError(t)
	var calls atomic.Int32
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		if strings.HasSuffix(info.FullMethod, "/"+failMethod) && int(calls.Add(1)) == failCall {
			return nil, upstreamErr
		}
		return handler(ctx, req)
	}))
	pb.RegisterCartServiceServer(server, upstreams)
	pb.RegisterProductCatalogServiceServer(server, upstreams)
	pb.RegisterCurrencyServiceServer(server, upstreams)
	pb.RegisterShippingServiceServer(server, upstreams)
	pb.RegisterPaymentServiceServer(server, upstreams)
	pb.RegisterEmailServiceServer(server, upstreams)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	conn, err := grpc.NewClient("passthrough:///checkout-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &checkoutService{cartSvcConn: conn, productCatalogSvcConn: conn, currencySvcConn: conn,
		shippingSvcConn: conn, paymentSvcConn: conn, emailSvcConn: conn}, upstreams, &logs
}

func assertPrivate(t *testing.T, err error, logs *bytes.Buffer) {
	t.Helper()
	if err != nil {
		if strings.Contains(err.Error(), customerEmail) || strings.Contains(err.Error(), "upstream rejected") {
			t.Errorf("error leaked customer email or upstream free text: %v", err)
		}
		if len(status.Convert(err).Details()) != 0 {
			t.Errorf("error retained upstream status details: %v", err)
		}
	}
	if strings.Contains(logs.String(), customerEmail) || strings.Contains(logs.String(), "upstream rejected") {
		t.Errorf("logs leaked customer email or upstream free text: %s", logs.String())
	}
}

func TestSendOrderConfirmationPrivacy(t *testing.T) {
	cs, _, logs := testCheckout(t, "SendOrderConfirmation", 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := cs.sendOrderConfirmation(ctx, customerEmail, &pb.OrderResult{OrderId: customerEmail})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("confirmation code = %v, want PermissionDenied", status.Code(err))
	}
	assertPrivate(t, err, logs)
	if status.Convert(err).Message() != "failed to send order confirmation" {
		t.Errorf("unexpected confirmation error: %v", err)
	}
}

func TestPlaceOrderPrivacyAndSemantics(t *testing.T) {
	for _, tc := range []struct {
		name, method string
		call         int
		code         codes.Code
	}{
		{"success", "", 0, codes.OK},
		{"cart", "GetCart", 1, codes.Internal},
		{"product", "GetProduct", 1, codes.Internal},
		{"product currency", "Convert", 1, codes.Internal},
		{"quote", "GetQuote", 1, codes.Internal},
		{"shipping currency", "Convert", 2, codes.Internal},
		{"payment", "Charge", 1, codes.Internal},
		{"shipping", "ShipOrder", 1, codes.Unavailable},
		{"empty cart best effort", "EmptyCart", 1, codes.OK},
		{"confirmation best effort", "SendOrderConfirmation", 1, codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cs, upstreams, logs := testCheckout(t, tc.method, tc.call)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			req := &pb.PlaceOrderRequest{UserId: customerEmail, UserCurrency: customerEmail,
				Email: customerEmail, Address: &pb.Address{StreetAddress: customerEmail},
				CreditCard: &pb.CreditCardInfo{CreditCardNumber: customerEmail}}
			resp, err := cs.PlaceOrder(ctx, req)
			assertPrivate(t, err, logs)
			if status.Code(err) != tc.code {
				t.Fatalf("code = %v, want %v (error: %v)", status.Code(err), tc.code, err)
			}
			if err != nil {
				if resp != nil {
					t.Error("failed checkout returned an order")
				}
				return
			}
			order := resp.GetOrder()
			if order.GetOrderId() == "" || order.GetShippingTrackingId() != customerEmail ||
				!proto.Equal(order.GetShippingAddress(), req.Address) ||
				order.GetShippingCost().GetUnits() != 3 || len(order.GetItems()) != 1 ||
				order.Items[0].GetCost().GetUnits() != 5 || order.Items[0].GetItem().GetQuantity() != 2 {
				t.Fatalf("successful order changed: %v", order)
			}
			if tc.method != "EmptyCart" && upstreams.emptied.Load() != 1 {
				t.Error("cart was not emptied")
			}
			if tc.method == "SendOrderConfirmation" {
				if !strings.Contains(logs.String(), "failed to send order confirmation") || !strings.Contains(logs.String(), "PermissionDenied") {
					t.Error("missing safe confirmation failure context")
				}
			} else {
				select {
				case confirmation := <-upstreams.confirmations:
					if confirmation.Email != req.Email || !proto.Equal(confirmation.Order, order) {
						t.Error("confirmation recipient or order changed")
					}
				default:
					t.Error("confirmation was not sent")
				}
			}
		})
	}
}

func TestUpstreamHelperErrorsArePrivate(t *testing.T) {
	for _, tc := range []struct {
		method string
		call   func(context.Context, *checkoutService) error
	}{
		{"GetCart", func(ctx context.Context, cs *checkoutService) error {
			_, err := cs.getUserCart(ctx, customerEmail)
			return err
		}},
		{"EmptyCart", func(ctx context.Context, cs *checkoutService) error { return cs.emptyUserCart(ctx, customerEmail) }},
		{"GetProduct", func(ctx context.Context, cs *checkoutService) error {
			_, err := cs.prepOrderItems(ctx, []*pb.CartItem{{ProductId: customerEmail}}, customerEmail)
			return err
		}},
		{"Convert", func(ctx context.Context, cs *checkoutService) error {
			_, err := cs.prepOrderItems(ctx, []*pb.CartItem{{ProductId: customerEmail}}, customerEmail)
			return err
		}},
		{"GetQuote", func(ctx context.Context, cs *checkoutService) error {
			_, err := cs.quoteShipping(ctx, &pb.Address{}, nil)
			return err
		}},
		{"Charge", func(ctx context.Context, cs *checkoutService) error {
			_, err := cs.chargeCard(ctx, &pb.Money{}, &pb.CreditCardInfo{})
			return err
		}},
		{"ShipOrder", func(ctx context.Context, cs *checkoutService) error {
			_, err := cs.shipOrder(ctx, &pb.Address{}, nil)
			return err
		}},
	} {
		t.Run(tc.method, func(t *testing.T) {
			cs, _, logs := testCheckout(t, tc.method, 1)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := tc.call(ctx, cs)
			if err == nil {
				t.Fatal("expected upstream failure")
			}
			assertPrivate(t, err, logs)
		})
	}
}
