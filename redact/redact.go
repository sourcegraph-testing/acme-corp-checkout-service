// Package redact removes email addresses at logging and RPC error boundaries.
package redact

import (
	"context"
	"errors"
	"regexp"

	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// Match email substrings, including plus tags, subdomains and single-label domains.
var emailPattern = regexp.MustCompile("[\\p{L}\\p{N}.!#$%&'*+/=?^_`{|}~-]+@[\\p{L}\\p{N}](?:[\\p{L}\\p{N}-]*[\\p{L}\\p{N}])?(?:\\.[\\p{L}\\p{N}](?:[\\p{L}\\p{N}-]*[\\p{L}\\p{N}])?)*")

// Emails replaces email-address substrings with a fixed placeholder.
func Emails(s string) string {
	return emailPattern.ReplaceAllString(s, "[REDACTED_EMAIL]")
}

// Formatter wraps a logrus formatter, redacting its final serialized output so
// both log messages and structured fields are covered.
type Formatter struct {
	Formatter logrus.Formatter
}

func (f *Formatter) Format(entry *logrus.Entry) ([]byte, error) {
	output, err := f.Formatter.Format(entry)
	if err != nil {
		// Logrus reports formatter errors directly, outside the formatter.
		return nil, errors.New(Emails(err.Error()))
	}
	return []byte(Emails(string(output))), nil
}

// UnaryServerInterceptor redacts returned error messages without changing their
// gRPC status codes or attached status details. Successful responses are untouched.
func UnaryServerInterceptor(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
	resp, err := handler(ctx, req)
	if err == nil {
		return resp, nil
	}
	st := status.Convert(err)
	message := Emails(st.Message())
	if message == st.Message() {
		return resp, err
	}
	p := st.Proto()
	p.Message = message
	return resp, status.FromProto(p).Err()
}
