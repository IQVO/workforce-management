package http

import (
	"testing"

	"pgregory.net/rapid"
)

// TestIdempotencyKeyShapeProp: 1..128 printable ASCII characters whose first and last are visible (ADR 0042,
// schema `^[!-~]([ -~]*[!-~])?$`) are valid; an empty key, one longer than 128, one that starts or ends with a
// space, or any key holding a control, DEL or non-ASCII character is not.
func TestIdempotencyKeyShapeProp(t *testing.T) {
	var printable []rune
	for c := rune(0x20); c <= 0x7e; c++ {
		printable = append(printable, c)
	}
	chars := rapid.RuneFrom(printable)
	visible := rapid.RuneFrom(printable[1:]) // 0x21-0x7e: the first and last character must not be a space
	rapid.Check(t, func(t *rapid.T) {
		inner := rapid.StringOfN(chars, 0, 126, -1).Draw(t, "inner")
		valid := string(visible.Draw(t, "first"))
		if inner != "" || rapid.Bool().Draw(t, "twoEnds") {
			valid += inner + string(visible.Draw(t, "last"))
		}
		if !validIdempotencyKey(valid) {
			t.Fatalf("%q must be valid", valid)
		}
		if k := valid + rapid.StringOfN(visible, 128, 133, -1).Draw(t, "tail"); validIdempotencyKey(k) {
			t.Fatalf("%d-byte key must be invalid", len(k))
		}
		if k := " " + valid; len(k) <= 128 && validIdempotencyKey(k) {
			t.Fatalf("%q starts with a space and must be invalid", k)
		}
		if k := valid + " "; len(k) <= 128 && validIdempotencyKey(k) {
			t.Fatalf("%q ends with a space and must be invalid", k)
		}
		bad := rapid.RuneFrom([]rune{0x00, 0x09, 0x0a, 0x1f, 0x7f, 0x80, 'é', '界'}).Draw(t, "bad")
		cut := rapid.IntRange(0, len(valid)).Draw(t, "cut")
		if k := valid[:cut] + string(bad) + valid[cut:]; len(k) <= 128 && validIdempotencyKey(k) {
			t.Fatalf("%q carries %U and must be invalid", k, bad)
		}
	})
	if validIdempotencyKey("") {
		t.Fatal("empty key must be invalid")
	}
}
