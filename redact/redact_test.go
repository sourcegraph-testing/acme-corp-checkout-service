package redact

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestEmails(t *testing.T) {
	for _, tt := range []struct {
		name string
		in   string
		want string
	}{
		{"empty", "", ""},
		{"no email", "order confirmation email sent", "order confirmation email sent"},
		{"simple", "customer@example.com", "[REDACTED_EMAIL]"},
		{"surrounded", "send to <customer@example.com>.", "send to <[REDACTED_EMAIL]>."},
		{"multiple", "customer@example.com and other@example.org", "[REDACTED_EMAIL] and [REDACTED_EMAIL]"},
		{"plus and subdomain", "First.Last+orders@shop.example.co.uk", "[REDACTED_EMAIL]"},
		{"single label domain", "customer@localhost", "[REDACTED_EMAIL]"},
		{"unicode", "customer@例子.公司", "[REDACTED_EMAIL]"},
		{"punctuation", "failed: customer@example.com, retry.", "failed: [REDACTED_EMAIL], retry."},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := Emails(tt.in); got != tt.want {
				t.Errorf("Emails(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

func TestFormatter(t *testing.T) {
	logger := logrus.New()
	entry := logrus.NewEntry(logger)
	entry.Message = "confirmation for customer@example.com"
	entry.Data = logrus.Fields{"recipient": "other@example.org", "count": 2}
	formatter := &Formatter{Formatter: &logrus.JSONFormatter{DisableTimestamp: true}}

	output, err := formatter.Format(entry)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(output), "customer@example.com") || strings.Contains(string(output), "other@example.org") {
		t.Fatalf("email leaked in formatted output: %s", output)
	}
	var fields map[string]interface{}
	if err := json.Unmarshal(output, &fields); err != nil {
		t.Fatalf("formatted output is not valid JSON: %v", err)
	}
	if fields["msg"] != "confirmation for [REDACTED_EMAIL]" {
		t.Errorf("message = %v", fields["msg"])
	}
	if fields["recipient"] != "[REDACTED_EMAIL]" {
		t.Errorf("recipient = %v", fields["recipient"])
	}
	if fields["count"] != float64(2) {
		t.Errorf("unrelated field changed: %v", fields["count"])
	}
}

type failingFormatter struct{}

func (failingFormatter) Format(*logrus.Entry) ([]byte, error) {
	return nil, errors.New("format failed for customer@example.com")
}

func TestFormatterError(t *testing.T) {
	formatter := &Formatter{Formatter: failingFormatter{}}
	_, err := formatter.Format(logrus.NewEntry(logrus.New()))
	if err == nil || err.Error() != "format failed for [REDACTED_EMAIL]" {
		t.Fatalf("unexpected formatter error: %v", err)
	}
}

func TestUnaryServerInterceptor(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
		code codes.Code
		want string
	}{
		{"status", status.Error(codes.InvalidArgument, "invalid customer@example.com"), codes.InvalidArgument, "invalid [REDACTED_EMAIL]"},
		{"plain error", errors.New("failed for customer@example.com"), codes.Unknown, "failed for [REDACTED_EMAIL]"},
		{"unchanged", status.Error(codes.Unavailable, "try again"), codes.Unavailable, "try again"},
		{"success", nil, codes.OK, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.WithValue(context.Background(), struct{}{}, "context marker")
			request := new(int)
			response := new(int)
			called := false
			handler := func(gotCtx context.Context, gotReq interface{}) (interface{}, error) {
				called = true
				if gotCtx != ctx || gotReq != request {
					t.Error("handler received different context or request")
				}
				return response, tt.err
			}
			got, err := UnaryServerInterceptor(ctx, request, &grpc.UnaryServerInfo{}, handler)
			if !called || got != response {
				t.Fatal("handler was not called or its response was changed")
			}
			if status.Code(err) != tt.code {
				t.Errorf("code = %v, want %v", status.Code(err), tt.code)
			}
			message := ""
			if err != nil {
				message = status.Convert(err).Message()
			}
			if message != tt.want {
				t.Errorf("message = %q, want %q", message, tt.want)
			}
		})
	}
}
