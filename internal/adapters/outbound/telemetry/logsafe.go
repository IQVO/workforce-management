package telemetry

import "unicode"

// Names and ids that come from an event or from a table fed by events, and the
// text of an error that quotes them, are external input. Before one reaches a
// log attribute it loses its line breaks and every other control character (CR,
// LF, TAB, NUL, ESC, the C1 range, U+2028 and U+2029) and is cut to
// maxLoggedRunes, so a crafted value can neither forge a line, drive a terminal
// nor flood the log.
//
// The callers strip "\n" and "\r" with strings.ReplaceAll themselves, inline, in
// the function that logs: that is the shape the code scanner's Go model
// recognises as a log-injection barrier, and it does not follow a helper. This
// helper then removes the rest and applies the bound.

// maxLoggedRunes bounds any one value taken from an event, a table fed by
// events or an error text on its way to a log line.
const maxLoggedRunes = 256

// sanitizeLog removes the control characters and line separators of s and
// bounds its length. A value that was cut ends with an ellipsis.
func sanitizeLog(s string) string {
	kept := make([]rune, 0, len(s))
	for _, r := range s {
		if unicode.IsControl(r) || unicode.Is(unicode.Zl, r) || unicode.Is(unicode.Zp, r) {
			continue
		}
		kept = append(kept, r)
	}
	if len(kept) > maxLoggedRunes {
		kept = append(kept[:maxLoggedRunes-1], '\u2026')
	}
	return string(kept)
}
