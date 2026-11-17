package frame

// Item is one scanner output: either a decoded Frame (with its exact wire
// bytes) or a run of bytes that did not belong to any frame.
type Item struct {
	Frame *Frame
	Wire  []byte
	Raw   []byte
}

// Scanner extracts frames from a byte stream that may be split arbitrarily
// and may contain non-frame bytes (the machine echoes plain text too).
type Scanner struct {
	maxLen    int
	verifyCRC bool
	buf       []byte
}

// NewScanner returns a Scanner that drops frames whose LEN exceeds maxLen.
// CRC is only checked when verifyCRC is set: the firmware itself ignores it
// on the command path, so the machine-facing side must not reject on it.
func NewScanner(maxLen int, verifyCRC bool) *Scanner {
	return &Scanner{maxLen: maxLen, verifyCRC: verifyCRC}
}

// Feed appends p and returns every item that is now complete. Bytes that
// might still be the start of a frame are held back until more data arrives.
func (s *Scanner) Feed(p []byte) []Item {
	s.buf = append(s.buf, p...)
	var items []Item
	var junk []byte
	flushJunk := func() {
		if len(junk) != 0 {
			items = append(items, Item{Raw: junk})
			junk = nil
		}
	}

	pos := 0
	for pos < len(s.buf) {
		b := s.buf[pos]
		if b != headerHi {
			junk = append(junk, b)
			pos++
			continue
		}
		rest := s.buf[pos:]
		if len(rest) < 2 {
			break
		}
		if rest[1] != headerLo {
			junk = append(junk, b)
			pos++
			continue
		}
		if len(rest) < 4 {
			break
		}
		length := int(rest[2])<<8 | int(rest[3])
		if length < minLen || length > s.maxLen {
			junk = append(junk, b)
			pos++
			continue
		}
		total := length + overhead
		if len(rest) < total {
			break
		}
		wire := rest[:total]
		if wire[total-2] != footerHi || wire[total-1] != footerLo {
			junk = append(junk, b)
			pos++
			continue
		}
		if s.verifyCRC {
			got := uint16(wire[total-4])<<8 | uint16(wire[total-3])
			if CRC16(wire[2:total-4]) != got {
				junk = append(junk, b)
				pos++
				continue
			}
		}
		flushJunk()
		w := append([]byte(nil), wire...)
		items = append(items, Item{
			Frame: &Frame{Type: w[4], Payload: w[5 : total-4]},
			Wire:  w,
		})
		pos += total
	}
	flushJunk()
	s.buf = append(s.buf[:0], s.buf[pos:]...)
	return items
}
