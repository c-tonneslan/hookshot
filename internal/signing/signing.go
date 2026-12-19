// Package signing implements the webhook signature scheme.
//
// The header looks like:
//
//	Hookshot-Signature: t=1734567890,v1=5257a869e7...
//
// where v1 is hex(HMAC-SHA256(secret, "<t>.<body>")). Including the timestamp
// in the signed message means an attacker who captures a request can't replay
// it later: receivers reject signatures older than a tolerance window, and
// changing t breaks the MAC.
package signing

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

const Header = "Hookshot-Signature"

var (
	ErrMalformed = errors.New("malformed signature header")
	ErrExpired   = errors.New("signature timestamp outside tolerance")
	ErrMismatch  = errors.New("signature mismatch")
)

func mac(secret string, ts int64, body []byte) []byte {
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte(strconv.FormatInt(ts, 10)))
	h.Write([]byte("."))
	h.Write(body)
	return h.Sum(nil)
}

// Sign returns the header value for body signed at time now.
func Sign(secret string, now time.Time, body []byte) string {
	ts := now.Unix()
	return "t=" + strconv.FormatInt(ts, 10) + ",v1=" + hex.EncodeToString(mac(secret, ts, body))
}

// Verify checks a header produced by Sign. It rejects timestamps more than
// tolerance away from now in either direction.
func Verify(secret, header string, body []byte, now time.Time, tolerance time.Duration) error {
	var ts int64
	var sig []byte
	for part := range strings.SplitSeq(header, ",") {
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			return ErrMalformed
		}
		switch k {
		case "t":
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return ErrMalformed
			}
			ts = n
		case "v1":
			b, err := hex.DecodeString(v)
			if err != nil {
				return ErrMalformed
			}
			sig = b
		}
	}
	if ts == 0 || sig == nil {
		return ErrMalformed
	}
	if d := now.Sub(time.Unix(ts, 0)); d > tolerance || d < -tolerance {
		return ErrExpired
	}
	if !hmac.Equal(sig, mac(secret, ts, body)) {
		return ErrMismatch
	}
	return nil
}
