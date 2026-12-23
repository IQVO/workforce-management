package telemetry

import (
	"strings"
	"unicode"
)

// Names and ids that come from an event or from a table fed by events are
// external input: drop every control character (CR, LF, TAB, NUL, ESC...) before
// the value reaches a log attribute, so a crafted name can neither forge a line
// nor drive a terminal.

// sanitizeLog removes the control characters of s.
func sanitizeLog(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, s)
}
