package worker

import (
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// honorsRetryAfter reports whether a response status carries a Retry-After
// header hookshot respects: 429 Too Many Requests and 503 Service Unavailable
// (RFC 9110 section 10.2.3, RFC 6585 section 4). On other statuses the header
// is ignored and the normal backoff applies.
func honorsRetryAfter(status int) bool {
	return status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable
}

// parseRetryAfter parses a Retry-After value in either form RFC 9110 allows:
// delay-seconds ("120") or an HTTP-date ("Wed, 21 Oct 2015 07:28:00 GMT",
// plus the obsolete RFC 850 and asctime forms). A date in the past means no
// delay. It returns false for anything else, including negative or
// fractional seconds, so a malformed header falls back to the normal backoff.
// Absurdly large values saturate rather than overflow; callers clamp.
func parseRetryAfter(v string, now time.Time) (time.Duration, bool) {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, false
	}
	if strings.Trim(v, "0123456789") == "" {
		// All digits, so the only way ParseUint can fail is overflow.
		secs, err := strconv.ParseUint(v, 10, 64)
		if err != nil || secs > uint64(math.MaxInt64/int64(time.Second)) {
			return math.MaxInt64, true
		}
		return time.Duration(secs) * time.Second, true //nolint:gosec // bounds checked above
	}
	t, err := http.ParseTime(v)
	if err != nil {
		return 0, false
	}
	return max(t.Sub(now), 0), true
}
