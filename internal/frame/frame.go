// Package frame implements the Makera Carvera serial framing:
// 86 68 | LEN u16 BE | TYPE | PAYLOAD | CRC16 BE | 55 AA.
package frame

const (
	TypeCtrlSingle = 0xA1
	TypeCtrlMulti  = 0xA2
	TypeFileStart  = 0xB0
	TypeFileMD5    = 0xB1
	TypeFileView   = 0xB2
	TypeFileData   = 0xB3
	TypeFileEnd    = 0xB4
	TypeFileCancel = 0xB5
	TypeFileRetry  = 0xB6
	TypeStatus     = 0x81
	TypeDiag       = 0x82
	TypeLoadInfo   = 0x83
	TypeLoadFinish = 0x84
	TypeLoadError  = 0x85
	TypeText       = 0x90
)

const (
	// MaxCommandLen is the largest LEN the firmware command receiver accepts.
	MaxCommandLen = 513
	// MaxClientLen is the largest LEN the stock clients accept.
	MaxClientLen = 8200
)

const (
	headerHi, headerLo = 0x86, 0x68
	footerHi, footerLo = 0x55, 0xAA
	// overhead is the wire bytes outside LEN: header(2) + LEN(2) + footer(2).
	overhead = 6
	// minLen is TYPE plus the two CRC bytes, i.e. an empty payload.
	minLen = 3
)

// Frame is one decoded protocol frame.
type Frame struct {
	Type    byte
	Payload []byte
}

// CRC16 computes CRC-16/XMODEM (poly 0x1021, init 0, no reflection, no xorout).
func CRC16(b []byte) uint16 {
	var crc uint16
	for _, v := range b {
		crc ^= uint16(v) << 8
		for range 8 {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}

// Encode serialises f to its exact wire bytes.
func Encode(f Frame) []byte {
	n := len(f.Payload)
	length := 1 + n + 2
	out := make([]byte, 0, length+overhead)
	out = append(out, headerHi, headerLo, byte(length>>8), byte(length), f.Type)
	out = append(out, f.Payload...)
	crc := CRC16(out[2:])
	return append(out, byte(crc>>8), byte(crc), footerHi, footerLo)
}

// Text wraps s in a TypeText frame.
func Text(s string) Frame {
	return Frame{Type: TypeText, Payload: []byte(s)}
}
