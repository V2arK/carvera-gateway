package proto

import "testing"

func TestIsPlayLine(t *testing.T) {
	for _, tc := range []struct {
		text string
		want bool
	}{
		{"play /sd/gcodes/a.nc", true},
		{"PLAY /sd/gcodes/a.nc", true},
		{"time 1\nplay /sd/gcodes/a.nc", true},
		{"playlist", false},
		{"echo play", false},
		{"G0 X1", false},
	} {
		if got := IsPlayLine(tc.text); got != tc.want {
			t.Errorf("IsPlayLine(%q) = %v, want %v", tc.text, got, tc.want)
		}
	}
}

func TestIsPlayingText(t *testing.T) {
	for _, tc := range []struct {
		payload string
		want    bool
	}{
		{"Playing /sd/gcodes/a.nc\r\n", true},
		{"Playing file resumed\n", false},
		{"  File size 100\r\n", false},
	} {
		if got := IsPlayingText([]byte(tc.payload)); got != tc.want {
			t.Errorf("IsPlayingText(%q) = %v, want %v", tc.payload, got, tc.want)
		}
	}
}
