package store

import (
	"testing"
	"time"
)

func TestParseWakeupTranslatesDatabaseClock(t *testing.T) {
	recv := time.UnixMilli(1_000_000)
	tests := []struct {
		payload string
		want    time.Time
	}{
		{",999990", time.Time{}},                          // now
		{"", time.Time{}},                                 // now (no sent time)
		{"garbage,1", time.Time{}},                        // unrecognized: now
		{"1005000,1000000", time.UnixMilli(1_005_000)},    // clocks agree
		{"1005000,999950", time.UnixMilli(1_005_050)},     // database 50ms behind us: fire 50ms later locally
		{"1005000,1000200", time.UnixMilli(1_004_800)},    // database 200ms ahead: fire earlier locally
		{"1005000", time.UnixMilli(1_005_000)},            // no sent time: use as is
		{"1005000,notanumber", time.UnixMilli(1_005_000)}, // bad sent time: use as is
	}
	for _, tt := range tests {
		if got := parseWakeup(tt.payload, recv); !got.Equal(tt.want) {
			t.Errorf("parseWakeup(%q) = %v, want %v", tt.payload, got, tt.want)
		}
	}
}
