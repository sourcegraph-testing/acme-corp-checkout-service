package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	pb "github.com/GoogleCloudPlatform/microservices-demo/src/checkoutservice/genproto"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestRedactEmails(t *testing.T) {
	for _, tt := range []struct {
		name, input, want string
	}{
		{"empty", "", ""},
		{"no email", "order order-123 failed", "order order-123 failed"},
		{"plain", "alice@example.com", "[REDACTED_EMAIL]"},
		{"multiple", "alice@example.com and bob@example.org", "[REDACTED_EMAIL] and [REDACTED_EMAIL]"},
		{"plus and subdomain", "Customer.Name+orders@Mail.Example.co.uk", "[REDACTED_EMAIL]"},
		{"punctuation", `to <alice@example.com>, "bob@example.org".`, `to <[REDACTED_EMAIL]>, "[REDACTED_EMAIL]".`},
		{"local domain", "customer@mailhost", "[REDACTED_EMAIL]"},
		{"newlines", "alice@example.com\nbob@example.org", "[REDACTED_EMAIL]\n[REDACTED_EMAIL]"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := redactEmails(tt.input); got != tt.want {
				t.Errorf("redactEmails(%q) = %q, want %q", tt.input, got, tt.want)
			}
		})
	}
}

func TestLogRedactsEmails(t *testing.T) {
	var output bytes.Buffer
	originalOutput := log.Out
	log.SetOutput(&output)
	t.Cleanup(func() { log.SetOutput(originalOutput) })

	log.WithField("customer", "field@example.com").
		WithError(errors.New("rejected error@example.org")).
		Info("confirmation for message@example.net")

	for _, email := range []string{"field@example.com", "error@example.org", "message@example.net"} {
		if strings.Contains(output.String(), email) {
			t.Errorf("log output contains email %q: %s", email, output.String())
		}
	}
	var entry map[string]interface{}
	if err := json.Unmarshal(output.Bytes(), &entry); err != nil {
		t.Fatalf("log output is not valid JSON: %v", err)
	}
	for key, want := range map[string]string{
		"message":  "confirmation for [REDACTED_EMAIL]",
		"customer": "[REDACTED_EMAIL]",
		"error":    "rejected [REDACTED_EMAIL]",
		"severity": "info",
	} {
		if entry[key] != want {
			t.Errorf("log field %q = %v, want %q", key, entry[key], want)
		}
	}
	timestamp, ok := entry["timestamp"].(string)
	if !ok {
		t.Fatal("log output is missing timestamp")
	}
	if _, err := time.Parse(time.RFC3339Nano, timestamp); err != nil {
		t.Errorf("timestamp format changed: %v", err)
	}
}

type failingEmailService struct {
	pb.UnimplementedEmailServiceServer
	requests chan *pb.SendOrderConfirmationRequest
}

func (s *failingEmailService) SendOrderConfirmation(_ context.Context, req *pb.SendOrderConfirmationRequest) (*pb.Empty, error) {
	s.requests <- req
	return nil, status.Errorf(codes.Internal, "delivery rejected for %s; contact support@example.org", req.GetEmail())
}

func TestSendOrderConfirmationRedactsDownstreamError(t *testing.T) {
	listener := bufconn.Listen(1024 * 1024)
	t.Cleanup(func() { listener.Close() })
	server := grpc.NewServer()
	service := &failingEmailService{requests: make(chan *pb.SendOrderConfirmationRequest, 1)}
	pb.RegisterEmailServiceServer(server, service)
	t.Cleanup(server.Stop)
	go func() {
		if err := server.Serve(listener); err != nil {
			t.Errorf("serve email service: %v", err)
		}
	}()

	conn, err := grpc.NewClient("passthrough:///emailservice",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cs := &checkoutService{emailSvcConn: conn}
	order := &pb.OrderResult{
		OrderId:         "order-123",
		ShippingAddress: &pb.Address{StreetAddress: "private street"},
	}
	err = cs.sendOrderConfirmation(ctx, "customer@example.com", order)
	if err == nil {
		t.Fatal("expected downstream error")
	}
	for _, private := range []string{"customer@example.com", "support@example.org", "private street"} {
		if strings.Contains(err.Error(), private) {
			t.Errorf("error contains private data %q: %v", private, err)
		}
	}
	for _, want := range []string{"order-123", "delivery rejected", "[REDACTED_EMAIL]", "Internal"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error missing %q: %v", want, err)
		}
	}
	select {
	case req := <-service.requests:
		if req.GetEmail() != "customer@example.com" || req.GetOrder().GetOrderId() != order.GetOrderId() {
			t.Error("email service did not receive the original email and order")
		}
	default:
		t.Error("email service was not called")
	}
}

var _ logrus.Formatter = (*emailRedactingFormatter)(nil)
