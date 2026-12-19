package worker

import (
	"math"
	"testing"
	"time"
)

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		in     string
		want   time.Duration
		wantOK bool
	}{
		{"120", 120 * time.Second, true},
		{"0", 0, true},
		{" 7 ", 7 * time.Second, true},
		{"99999999999", math.MaxInt64, true},                      // saturates instead of overflowing
		{"184467440737095516160", math.MaxInt64, true},            // beyond uint64
		{"Sat, 19 Dec 2026 12:00:30 GMT", 30 * time.Second, true}, // IMF-fixdate
		{"Saturday, 19-Dec-26 12:01:00 GMT", time.Minute, true},   // obsolete RFC 850
		{"Sat Dec 19 12:00:05 2026", 5 * time.Second, true},       // obsolete asctime
		{"Sat, 19 Dec 2026 11:00:00 GMT", 0, true},                // in the past: no wait
		{"", 0, false},
		{"-5", 0, false},
		{"1.5", 0, false},
		{"soon", 0, false},
		{"2026-12-19T12:00:30Z", 0, false}, // not an HTTP-date
	}
	for _, tt := range tests {
		got, ok := parseRetryAfter(tt.in, now)
		if ok != tt.wantOK || got != tt.want {
			t.Errorf("parseRetryAfter(%q) = %v, %v; want %v, %v", tt.in, got, ok, tt.want, tt.wantOK)
		}
	}
}

func TestHonorsRetryAfterOnlyOn429And503(t *testing.T) {
	for status, want := range map[int]bool{429: true, 503: true, 500: false, 502: false, 301: false, 200: false} {
		if got := honorsRetryAfter(status); got != want {
			t.Errorf("honorsRetryAfter(%d) = %v, want %v", status, got, want)
		}
	}
}
