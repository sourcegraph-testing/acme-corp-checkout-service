package main

import (
	"regexp"

	"github.com/sirupsen/logrus"
)

// Match email addresses conservatively, including plus tags and local domains.
var emailPattern = regexp.MustCompile("(?i)[a-z0-9.!#$%&'*+/=?^_`{|}~-]+@[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)*")

func redactEmails(s string) string {
	return emailPattern.ReplaceAllString(s, "[REDACTED_EMAIL]")
}

// Redact after formatting so messages, fields, and serialized errors are covered.
type emailRedactingFormatter struct {
	logrus.Formatter
}

func (f *emailRedactingFormatter) Format(entry *logrus.Entry) ([]byte, error) {
	formatted, err := f.Formatter.Format(entry)
	if err != nil {
		return nil, err
	}
	return []byte(redactEmails(string(formatted))), nil
}
