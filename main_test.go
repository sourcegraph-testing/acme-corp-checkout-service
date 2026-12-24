package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/GoogleCloudPlatform/microservices-demo/src/checkoutservice/genproto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const sentinelEmail = "privacy-sentinel@example.invalid"

// Never include the inspected text (or the sentinel) in a test diagnostic.
func assertPrivate(t *testing.T, text string) {
	t.Helper()
	if strings.Contains(text, sentinelEmail) {
		t.Error("email address leaked in diagnostic output")
	}
}

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var out bytes.Buffer
	previous := log.Out
	log.SetOutput(&out)
	t.Cleanup(func() { log.SetOutput(previous) })
	return &out
}

// Exercise real generated clients without introducing mock dependencies. Both
// downstream errors and successful identifiers deliberately contain the sentinel.
type downstream struct {
	mu           sync.Mutex
	calls        map[string]int
	fail         string
	confirmation *pb.SendOrderConfirmationRequest
}

func (d *downstream) intercept(_ context.Context, req interface{}, info *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (interface{}, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	method := info.FullMethod[strings.LastIndex(info.FullMethod, "/")+1:]
	d.calls[method]++
	stage := method
	if method == "Convert" {
		if d.calls[method] == 1 {
			stage = "product_currency"
		} else {
			stage = "shipping_currency"
		}
	}
	if method == "SendOrderConfirmation" {
		d.confirmation = req.(*pb.SendOrderConfirmationRequest)
	}
	if d.fail == stage {
		return nil, status.Error(codes.InvalidArgument, "downstream failure: "+sentinelEmail)
	}
	switch method {
	case "GetCart":
		return &pb.Cart{UserId: sentinelEmail, Items: []*pb.CartItem{{ProductId: sentinelEmail, Quantity: 1}}}, nil
	case "GetProduct":
		return &pb.Product{Id: sentinelEmail, PriceUsd: &pb.Money{CurrencyCode: "USD", Units: 2}}, nil
	case "Convert":
		conversion := req.(*pb.CurrencyConversionRequest)
		return &pb.Money{CurrencyCode: conversion.ToCode, Units: conversion.From.Units}, nil
	case "GetQuote":
		return &pb.GetQuoteResponse{CostUsd: &pb.Money{CurrencyCode: "USD", Units: 1}}, nil
	case "Charge":
		return &pb.ChargeResponse{TransactionId: sentinelEmail}, nil
	case "ShipOrder":
		return &pb.ShipOrderResponse{TrackingId: sentinelEmail}, nil
	case "EmptyCart", "SendOrderConfirmation":
		return &pb.Empty{}, nil
	default:
		return nil, status.Error(codes.Unimplemented, "unexpected test method")
	}
}

func testCheckout(t *testing.T, fail string) (*checkoutService, *downstream) {
	t.Helper()
	d := &downstream{calls: make(map[string]int), fail: fail}
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer(grpc.UnaryInterceptor(d.intercept))
	pb.RegisterCartServiceServer(server, &pb.UnimplementedCartServiceServer{})
	pb.RegisterProductCatalogServiceServer(server, &pb.UnimplementedProductCatalogServiceServer{})
	pb.RegisterCurrencyServiceServer(server, &pb.UnimplementedCurrencyServiceServer{})
	pb.RegisterShippingServiceServer(server, &pb.UnimplementedShippingServiceServer{})
	pb.RegisterPaymentServiceServer(server, &pb.UnimplementedPaymentServiceServer{})
	pb.RegisterEmailServiceServer(server, &pb.UnimplementedEmailServiceServer{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); listener.Close() })
	conn, err := grpc.NewClient("passthrough:///test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatal("failed to create test client")
	}
	t.Cleanup(func() { conn.Close() })
	return &checkoutService{
		cartSvcConn: conn, productCatalogSvcConn: conn, currencySvcConn: conn,
		shippingSvcConn: conn, paymentSvcConn: conn, emailSvcConn: conn,
	}, d
}

func TestPlaceOrderPrivacy(t *testing.T) {
	for _, tc := range []struct {
		stage string
		code  codes.Code
	}{
		{"success", codes.OK},
		{"GetCart", codes.Internal},
		{"GetProduct", codes.Internal},
		{"product_currency", codes.Internal},
		{"GetQuote", codes.Internal},
		{"shipping_currency", codes.Internal},
		{"Charge", codes.Internal},
		{"ShipOrder", codes.Unavailable},
		{"EmptyCart", codes.OK},
		{"SendOrderConfirmation", codes.OK},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			logs := captureLogs(t)
			cs, downstream := testCheckout(t, tc.stage)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			response, err := cs.PlaceOrder(ctx, &pb.PlaceOrderRequest{
				UserId: sentinelEmail, UserCurrency: sentinelEmail, Email: sentinelEmail,
				Address: &pb.Address{StreetAddress: sentinelEmail},
				CreditCard: &pb.CreditCardInfo{CreditCardNumber: sentinelEmail},
			})
			if status.Code(err) != tc.code {
				t.Error("unexpected RPC status code")
			}
			if err != nil {
				assertPrivate(t, err.Error())
			}
			assertPrivate(t, logs.String())
			if tc.code == codes.OK {
				if response == nil || response.Order == nil || response.Order.ShippingTrackingId != sentinelEmail {
					t.Fatal("successful order response changed")
				}
				downstream.mu.Lock()
				defer downstream.mu.Unlock()
				if downstream.calls["EmptyCart"] != 1 || downstream.calls["SendOrderConfirmation"] != 1 {
					t.Error("checkout side effects changed")
				}
				confirmation := downstream.confirmation
				if confirmation == nil || confirmation.Email != sentinelEmail || confirmation.Order == nil || confirmation.Order.ShippingAddress == nil || confirmation.Order.ShippingAddress.StreetAddress != sentinelEmail {
					t.Error("confirmation payload changed")
				}
			}
		})
	}
}

func TestHelperErrorPrivacy(t *testing.T) {
	for _, stage := range []string{"GetCart", "GetProduct", "product_currency", "GetQuote", "Convert", "Charge", "ShipOrder", "EmptyCart", "SendOrderConfirmation"} {
		t.Run(stage, func(t *testing.T) {
			fail := stage
			if stage == "Convert" {
				fail = "product_currency"
			}
			cs, _ := testCheckout(t, fail)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var err error
			switch stage {
			case "GetCart":
				_, err = cs.getUserCart(ctx, sentinelEmail)
			case "GetProduct", "product_currency":
				_, err = cs.prepOrderItems(ctx, []*pb.CartItem{{ProductId: sentinelEmail, Quantity: 1}}, sentinelEmail)
			case "GetQuote":
				_, err = cs.quoteShipping(ctx, &pb.Address{StreetAddress: sentinelEmail}, nil)
			case "Convert":
				_, err = cs.convertCurrency(ctx, &pb.Money{CurrencyCode: sentinelEmail}, sentinelEmail)
			case "Charge":
				_, err = cs.chargeCard(ctx, &pb.Money{}, &pb.CreditCardInfo{CreditCardNumber: sentinelEmail})
			case "ShipOrder":
				_, err = cs.shipOrder(ctx, &pb.Address{StreetAddress: sentinelEmail}, nil)
			case "EmptyCart":
				err = cs.emptyUserCart(ctx, sentinelEmail)
			case "SendOrderConfirmation":
				err = cs.sendOrderConfirmation(ctx, sentinelEmail, &pb.OrderResult{OrderId: sentinelEmail})
			}
			if err == nil {
				t.Fatal("expected helper error")
			}
			assertPrivate(t, fmt.Sprintf("%+v", err))
		})
	}
}

func TestStartupPanicPrivacy(t *testing.T) {
	for _, operation := range []string{"environment", "connection"} {
		t.Run(operation, func(t *testing.T) {
			defer func() {
				recovered := recover()
				if recovered == nil {
					t.Error("expected startup panic")
					return
				}
				assertPrivate(t, fmt.Sprint(recovered))
			}()
			if operation == "environment" {
				t.Setenv(sentinelEmail, "")
				var value string
				mustMapEnv(&value, sentinelEmail)
			} else {
				var conn *grpc.ClientConn
				mustConnGRPC(context.Background(), &conn, "%"+sentinelEmail)
				if conn != nil {
					conn.Close()
				}
			}
		})
	}
}
