package envelope

import (
	"encoding/base64"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf16"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// javaJSON writes BSON as the MongoDB Java driver's JsonWriter does, because
// Debezium's JSON strings come from it and consumers may compare them as
// text. Every rule here was checked against events captured from Debezium
// 3.7.1.Final (test/golden):
//
//   - strict (Extended JSON v1, Debezium's documents): int64 {"$numberLong"},
//     dates {"$date": <ms>}, binary {"$binary": b64,"$type": hh}, regex
//     {"$regex","$options"}, non-finite doubles bare (Infinity, NaN).
//   - relaxed (Extended JSON v2): int64 as a number, dates ISO-8601 in
//     1970..9999 else {"$date": {"$numberLong"}}, binary
//     {"$binary": {"base64","subType"}}, regex {"$regularExpression"},
//     non-finite doubles {"$numberDouble"}.
//   - sep separates members: "," in documents and keys, ", " in
//     updateDescription.updatedFields. Names are followed by ": ".
//   - doubles use Java's Double.toString digits with an explicit "E+".
//   - strings escape like Java: quotes, backslash, \b\f\n\r\t, and \uXXXX
//     (lowercase hex, UTF-16) for control, format, private-use, line and
//     paragraph separators, unassigned and supplementary characters.
type javaJSON struct {
	relaxed bool
	sep     string
}

var (
	docJSON     = javaJSON{relaxed: false, sep: ","} // before, after, lsid
	updatedJSON = javaJSON{relaxed: true, sep: ", "} // updateDescription.updatedFields
	keyJSON     = javaJSON{relaxed: true, sep: ","}  // the key's id
)

func (j javaJSON) document(d bson.Raw) (string, error) {
	var b strings.Builder
	if err := j.writeDoc(&b, d); err != nil {
		return "", err
	}
	return b.String(), nil
}

func (j javaJSON) value(v bson.RawValue) (string, error) {
	var b strings.Builder
	if err := j.write(&b, v); err != nil {
		return "", err
	}
	return b.String(), nil
}

func (j javaJSON) writeDoc(b *strings.Builder, d bson.Raw) error {
	elems, err := d.Elements()
	if err != nil {
		return err
	}
	b.WriteByte('{')
	for i, e := range elems {
		if i > 0 {
			b.WriteString(j.sep)
		}
		writeString(b, e.Key())
		b.WriteString(": ")
		if err := j.write(b, e.Value()); err != nil {
			return err
		}
	}
	b.WriteByte('}')
	return nil
}

func (j javaJSON) write(b *strings.Builder, v bson.RawValue) error {
	switch v.Type {
	case bson.TypeDouble:
		f := v.Double()
		if j.relaxed && (math.IsInf(f, 0) || math.IsNaN(f)) {
			fmt.Fprintf(b, `{"$numberDouble": "%s"}`, javaDouble(f))
		} else {
			b.WriteString(javaDouble(f))
		}
	case bson.TypeString:
		writeString(b, v.StringValue())
	case bson.TypeEmbeddedDocument:
		return j.writeDoc(b, v.Document())
	case bson.TypeArray:
		vals, err := v.Array().Values()
		if err != nil {
			return err
		}
		b.WriteByte('[')
		for i, x := range vals {
			if i > 0 {
				b.WriteString(j.sep)
			}
			if err := j.write(b, x); err != nil {
				return err
			}
		}
		b.WriteByte(']')
	case bson.TypeBinary:
		sub, data := v.Binary()
		if j.relaxed {
			fmt.Fprintf(b, `{"$binary": {"base64": "%s"%s"subType": "%02x"}}`, base64.StdEncoding.EncodeToString(data), j.sep, sub)
		} else {
			fmt.Fprintf(b, `{"$binary": "%s"%s"$type": "%02x"}`, base64.StdEncoding.EncodeToString(data), j.sep, sub)
		}
	case bson.TypeUndefined:
		b.WriteString(`{"$undefined": true}`)
	case bson.TypeObjectID:
		fmt.Fprintf(b, `{"$oid": "%s"}`, v.ObjectID().Hex())
	case bson.TypeBoolean:
		b.WriteString(strconv.FormatBool(v.Boolean()))
	case bson.TypeDateTime:
		ms := v.DateTime()
		switch {
		case !j.relaxed:
			fmt.Fprintf(b, `{"$date": %d}`, ms)
		case ms >= 0 && ms <= 253402300799999: // 1970 to the end of 9999
			fmt.Fprintf(b, `{"$date": "%s"}`, isoDate(ms))
		default:
			fmt.Fprintf(b, `{"$date": {"$numberLong": "%d"}}`, ms)
		}
	case bson.TypeNull:
		b.WriteString("null")
	case bson.TypeRegex:
		pattern, opts := v.Regex()
		if j.relaxed {
			b.WriteString(`{"$regularExpression": {"pattern": `)
			writeString(b, pattern)
			b.WriteString(j.sep + `"options": `)
			writeString(b, opts)
			b.WriteString("}}")
		} else {
			b.WriteString(`{"$regex": `)
			writeString(b, pattern)
			b.WriteString(j.sep + `"$options": `)
			writeString(b, opts)
			b.WriteString("}")
		}
	case bson.TypeDBPointer:
		ns, oid := v.DBPointer()
		b.WriteString(`{"$ref": `)
		writeString(b, ns)
		fmt.Fprintf(b, `%s"$id": {"$oid": "%s"}}`, j.sep, oid.Hex())
	case bson.TypeJavaScript:
		b.WriteString(`{"$code": `)
		writeString(b, v.JavaScript())
		b.WriteString("}")
	case bson.TypeSymbol:
		b.WriteString(`{"$symbol": `)
		writeString(b, v.Symbol())
		b.WriteString("}")
	case bson.TypeCodeWithScope:
		code, scope := v.CodeWithScope()
		b.WriteString(`{"$code": `)
		writeString(b, code)
		b.WriteString(j.sep + `"$scope": `)
		if err := j.writeDoc(b, scope); err != nil {
			return err
		}
		b.WriteString("}")
	case bson.TypeInt32:
		b.WriteString(strconv.FormatInt(int64(v.Int32()), 10))
	case bson.TypeTimestamp:
		t, i := v.Timestamp()
		fmt.Fprintf(b, `{"$timestamp": {"t": %d%s"i": %d}}`, t, j.sep, i)
	case bson.TypeInt64:
		if j.relaxed {
			b.WriteString(strconv.FormatInt(v.Int64(), 10))
		} else {
			fmt.Fprintf(b, `{"$numberLong": "%d"}`, v.Int64())
		}
	case bson.TypeDecimal128:
		fmt.Fprintf(b, `{"$numberDecimal": "%s"}`, v.Decimal128().String())
	case bson.TypeMinKey:
		b.WriteString(`{"$minKey": 1}`)
	case bson.TypeMaxKey:
		b.WriteString(`{"$maxKey": 1}`)
	default:
		return fmt.Errorf("unsupported BSON type %v", v.Type)
	}
	return nil
}

// isoDate formats milliseconds since the epoch like java.time's
// ISO_OFFSET_DATE_TIME in UTC: seconds always, the fraction only when not
// zero and without trailing zeros.
func isoDate(ms int64) string {
	t := time.UnixMilli(ms).UTC()
	s := t.Format("2006-01-02T15:04:05")
	if frac := ms % 1000; frac != 0 {
		s += strings.TrimRight(fmt.Sprintf(".%03d", frac), "0")
	}
	return s + "Z"
}

// javaDouble formats f like Java's Double.toString (shortest digits),
// ponytail: Java prints 2 digits for some tiny subnormals (4.9E-324 for the
// smallest double, where the shortest is 5E-324); those differ.
// except that positive exponents carry a "+", as the Java driver writes them.
func javaDouble(f float64) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	case f == 0:
		if math.Signbit(f) {
			return "-0.0"
		}
		return "0.0"
	}
	sign := ""
	if f < 0 {
		sign, f = "-", -f
	}
	// Shortest digits d.ddd and exponent e, so f = d.ddd x 10^e.
	sci := strconv.FormatFloat(f, 'e', -1, 64)
	mant, expStr, _ := strings.Cut(sci, "e")
	digits := strings.Replace(mant, ".", "", 1)
	exp, _ := strconv.Atoi(expStr)

	if f >= 1e-3 && f < 1e7 {
		if exp >= 0 {
			for len(digits) < exp+1 {
				digits += "0"
			}
			frac := digits[exp+1:]
			if frac == "" {
				frac = "0"
			}
			return sign + digits[:exp+1] + "." + frac
		}
		return sign + "0." + strings.Repeat("0", -exp-1) + digits
	}
	frac := digits[1:]
	if frac == "" {
		frac = "0"
	}
	e := strconv.Itoa(exp)
	if exp >= 0 {
		e = "+" + e
	}
	return sign + digits[:1] + "." + frac + "E" + e
}

// writeString writes s as a JSON string with the Java driver's escaping.
func writeString(b *strings.Builder, s string) {
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			switch {
			case r > 0xFFFF: // Java strings are UTF-16: a surrogate pair, each escaped
				r1, r2 := utf16.EncodeRune(r)
				fmt.Fprintf(b, `\u%04x\u%04x`, r1, r2)
			case unicode.In(r, unicode.Cc, unicode.Cf, unicode.Co, unicode.Zl, unicode.Zp) || !assigned(r):
				fmt.Fprintf(b, `\u%04x`, r)
			default:
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
}

// assigned reports whether r has a Unicode general category.
// ponytail: uses Go's Unicode tables; a character assigned in a newer
// Unicode version than Java's (or Go's) may be escaped differently.
func assigned(r rune) bool {
	return unicode.In(r, unicode.L, unicode.M, unicode.N, unicode.P, unicode.S, unicode.Z, unicode.C) && !unicode.Is(unicode.Cs, r)
}
