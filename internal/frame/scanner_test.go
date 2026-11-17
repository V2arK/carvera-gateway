package frame

import (
	"bytes"
	"testing"
)

func TestScannerSplitAcrossFeeds(t *testing.T) {
	wire := Encode(Text("hello"))
	s := NewScanner(MaxClientLen, true)
	var items []Item
	for _, b := range wire {
		items = append(items, s.Feed([]byte{b})...)
	}
	if len(items) != 1 || items[0].Frame == nil {
		t.Fatalf("items = %+v", items)
	}
	if items[0].Frame.Type != TypeText || string(items[0].Frame.Payload) != "hello" {
		t.Fatalf("frame = %+v", items[0].Frame)
	}
	if !bytes.Equal(items[0].Wire, wire) {
		t.Fatalf("wire = % x want % x", items[0].Wire, wire)
	}
}

func TestScannerResyncsAfterJunk(t *testing.T) {
	wire := Encode(Frame{TypeCtrlSingle, []byte("?")})
	s := NewScanner(MaxClientLen, true)
	items := s.Feed(append([]byte("echo echo\n"), wire...))
	if len(items) != 2 {
		t.Fatalf("items = %+v", items)
	}
	if items[0].Frame != nil || string(items[0].Raw) != "echo echo\n" {
		t.Fatalf("first = %+v", items[0])
	}
	if items[1].Raw != nil || items[1].Frame == nil || !bytes.Equal(items[1].Wire, wire) {
		t.Fatalf("second = %+v", items[1])
	}
}

func TestScannerDropsBadCRCWhenVerifying(t *testing.T) {
	wire := Encode(Text("abc"))
	wire[len(wire)-3] ^= 0xFF
	frames := func(verify bool) int {
		n := 0
		for _, it := range NewScanner(MaxClientLen, verify).Feed(wire) {
			if it.Frame != nil {
				n++
			}
		}
		return n
	}
	if got := frames(true); got != 0 {
		t.Fatalf("verifying: %d frames", got)
	}
	if got := frames(false); got != 1 {
		t.Fatalf("not verifying: %d frames", got)
	}
}

func TestScannerRejectsOversizeLen(t *testing.T) {
	good := Encode(Frame{TypeCtrlSingle, []byte("?")})
	oversize := Encode(Frame{TypeText, bytes.Repeat([]byte("x"), 20)})
	s := NewScanner(len(oversize)-6-1, true)
	var frames []Item
	for _, it := range s.Feed(append(append([]byte{}, oversize...), good...)) {
		if it.Frame != nil {
			frames = append(frames, it)
		}
	}
	if len(frames) != 1 || !bytes.Equal(frames[0].Wire, good) {
		t.Fatalf("frames = %+v", frames)
	}
}

func TestScannerTwoFramesInOneFeed(t *testing.T) {
	a := Encode(Frame{TypeCtrlSingle, []byte("?")})
	b := Encode(Text("x"))
	items := NewScanner(MaxClientLen, true).Feed(append(append([]byte{}, a...), b...))
	if len(items) != 2 || items[0].Frame == nil || items[1].Frame == nil {
		t.Fatalf("items = %+v", items)
	}
	if !bytes.Equal(items[0].Wire, a) || !bytes.Equal(items[1].Wire, b) {
		t.Fatalf("wire mismatch")
	}
}
