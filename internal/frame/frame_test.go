package frame

import (
	"encoding/hex"
	"strings"
	"testing"
)

func spaced(b []byte) string {
	h := hex.EncodeToString(b)
	parts := make([]string, 0, len(h)/2)
	for i := 0; i < len(h); i += 2 {
		parts = append(parts, h[i:i+2])
	}
	return strings.Join(parts, " ")
}

func TestCRC16XmodemCheckValue(t *testing.T) {
	if got := CRC16([]byte("123456789")); got != 0x31C3 {
		t.Fatalf("%04x", got)
	}
}

func TestEncodeMatchesProtocolExamples(t *testing.T) {
	cases := map[string]Frame{
		"86 68 00 04 a1 3f 35 33 55 aa":                   {TypeCtrlSingle, []byte("?")},
		"86 68 00 0a a2 76 65 72 73 69 6f 6e cc a0 55 aa": {TypeCtrlMulti, []byte("version")},
		"86 68 00 04 a1 18 61 b6 55 aa":                   {TypeCtrlSingle, []byte{0x18}},
		"86 68 00 03 b5 a2 2d 55 aa":                      {TypeFileCancel, nil},
	}
	for want, f := range cases {
		if got := spaced(Encode(f)); got != want {
			t.Errorf("type %02x: got %s want %s", f.Type, got, want)
		}
	}
}

func TestTextEncodesAsTextFrame(t *testing.T) {
	want := "86 68 00 13 90 76 65 72 73 69 6f 6e 20 3d 20 31 2e 30 2e 38 0a cb 2e 55 aa"
	if got := spaced(Encode(Text("version = 1.0.8\n"))); got != want {
		t.Fatalf("got %s want %s", got, want)
	}
}
