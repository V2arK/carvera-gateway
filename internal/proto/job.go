package proto

import (
	"bytes"
	"iter"
	"strings"
)

const (
	playCommand = "play"
	// playingPrefix starts the firmware's reply to play, which carries the
	// absolute path (Player.cpp:375); `Playing file resumed` lacks the slash.
	playingPrefix = "Playing /"
)

// lineFields yields the fields of each non-blank line of a normalised A2:
// the firmware runs every `\n`-separated line, so a command anywhere in it
// counts.
func lineFields(text string) iter.Seq[[]string] {
	return func(yield func([]string) bool) {
		for line := range strings.SplitSeq(text, "\n") {
			fields := strings.Fields(line)
			if len(fields) != 0 && !yield(fields) {
				return
			}
		}
	}
}

// IsPlayLine reports whether any line of a normalised A2 starts a job.
func IsPlayLine(text string) bool {
	for fields := range lineFields(text) {
		if strings.ToLower(fields[0]) == playCommand {
			return true
		}
	}
	return false
}

// IsPlayingText reports whether a 90 payload is the firmware's announcement
// that a job started playing a file.
func IsPlayingText(payload []byte) bool {
	return bytes.HasPrefix(payload, []byte(playingPrefix))
}
