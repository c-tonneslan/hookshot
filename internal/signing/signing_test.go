package signing

import (
	"errors"
	"testing"
	"time"
)

func TestSignVerify(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	body := []byte(`{"order":42}`)
	h := Sign("s3cret", now, body)

	tests := []struct {
		name    string
		secret  string
		header  string
		body    []byte
		now     time.Time
		wantErr error
	}{
		{"valid", "s3cret", h, body, now, nil},
		{"valid within tolerance", "s3cret", h, body, now.Add(4 * time.Minute), nil},
		{"wrong secret", "other", h, body, now, ErrMismatch},
		{"tampered body", "s3cret", h, []byte(`{"order":43}`), now, ErrMismatch},
		{"replayed too late", "s3cret", h, body, now.Add(6 * time.Minute), ErrExpired},
		{"from the future", "s3cret", h, body, now.Add(-6 * time.Minute), ErrExpired},
		{"garbage", "s3cret", "nonsense", body, now, ErrMalformed},
		{"missing v1", "s3cret", "t=1700000000", body, now, ErrMalformed},
		{"bad hex", "s3cret", "t=1700000000,v1=zz", body, now, ErrMalformed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Verify(tt.secret, tt.header, tt.body, tt.now, 5*time.Minute)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Verify() = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestTimestampIsSigned(t *testing.T) {
	// Moving t forward to dodge the tolerance check must break the MAC.
	now := time.Unix(1_700_000_000, 0)
	body := []byte(`{}`)
	old := Sign("k", now, body)
	fresh := Sign("k", now.Add(time.Hour), body)
	forged := "t=" + fresh[2:12] + old[12:] // new timestamp, old MAC
	if err := Verify("k", forged, body, now.Add(time.Hour), time.Minute); !errors.Is(err, ErrMismatch) {
		t.Fatalf("forged timestamp: got %v, want ErrMismatch", err)
	}
}
