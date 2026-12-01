package envelope

import (
	"math"
	"strings"
	"testing"
)

// Java's Double.toString switches to E notation below 1e-3 and at 1e7; the
// Java driver writes positive exponents with "+" (seen in the goldens).
func TestJavaDouble(t *testing.T) {
	for in, want := range map[float64]string{
		1: "1.0", 1.5: "1.5", 100: "100.0", 123.456: "123.456", 9999999: "9999999.0",
		1e7: "1.0E+7", 12345678.5: "1.23456785E+7", 1e21: "1.0E+21",
		0.001: "0.001", 0.000999: "9.99E-4", 1e-4: "1.0E-4", -3.25e-7: "-3.25E-7",
		0: "0.0", math.Copysign(0, -1): "-0.0", -2: "-2.0",
		math.Inf(1): "Infinity", math.Inf(-1): "-Infinity", math.NaN(): "NaN",
	} {
		if got := javaDouble(in); got != want {
			t.Errorf("javaDouble(%v) = %s, want %s", in, got, want)
		}
	}
}

func TestJavaString(t *testing.T) {
	var b strings.Builder
	writeString(&b, "a\"b\\c\td e😀f g/\x7f")
	u := `\u` // backslash-u, written in pieces so no tool turns it into a character
	want := `"a\"b\\c\td` + u + `2028e` + u + `d83d` + u + `de00f` + "\u00a0" + `g/` + u + `007f"`
	if b.String() != want {
		t.Errorf("got  %s\nwant %s", b.String(), want)
	}
}
