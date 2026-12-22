package connector

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"strconv"
	"strings"
)

// maxDecimalDigits is the most digits a decimal may have on the wire.
const maxDecimalDigits = 32

var decimalRE = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?$`)

// Decimal is an exact decimal number (money, prices, volumes), kept as its
// text: "1.0850" stays "1.0850". The zero value is 0. There is deliberately
// no conversion from or to float64.
type Decimal struct{ text string }

// exponentRE is a number as many brokers write a small one: 1e-05.
var exponentRE = regexp.MustCompile(`^(-?(?:0|[1-9][0-9]*)(?:\.([0-9]+))?)[eE]([+-]?[0-9]{1,2})$`)

// ParseDecimal reads a decimal like "-1.50", at most 32 digits, without
// leading zeros or a plus sign. An exponent as in "1e-05" is written out.
func ParseDecimal(s string) (Decimal, error) {
	m := exponentRE.FindStringSubmatch(s)
	if m == nil || len(s) > 64 {
		return strictDecimal(s)
	}
	exp, _ := strconv.Atoi(m[3])
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return Decimal{}, fmt.Errorf("%q is not a decimal", s)
	}
	return strictDecimal(r.FloatString(max(0, len(m[2])-exp)))
}

// strictDecimal reads the form of the channel, which has no exponent.
func strictDecimal(s string) (Decimal, error) {
	if !decimalRE.MatchString(s) {
		return Decimal{}, fmt.Errorf("%q is not a decimal like -1.50", clip(s, 64))
	}
	digits := len(s) - strings.Count(s, "-") - strings.Count(s, ".")
	if digits > maxDecimalDigits {
		return Decimal{}, errors.New("a decimal has at most 32 digits")
	}
	if strings.HasPrefix(s, "-") && strings.Trim(s, "-0.") == "" {
		s = s[1:] // no negative zero
	}
	return Decimal{text: s}, nil
}

// MustDecimal is [ParseDecimal] for constants; it panics on a bad text.
func MustDecimal(s string) Decimal {
	d, err := ParseDecimal(s)
	if err != nil {
		panic("connector: " + err.Error())
	}
	return d
}

// DecimalFromInt returns n as a Decimal.
func DecimalFromInt(n int64) Decimal { return Decimal{text: fmt.Sprintf("%d", n)} }

// String returns the exact text, "0" for the zero value.
func (d Decimal) String() string {
	if d.text == "" {
		return "0"
	}
	return d.text
}

// Rat returns the exact value for arithmetic with math/big.
func (d Decimal) Rat() *big.Rat {
	r, _ := new(big.Rat).SetString(d.String())
	return r
}

// DecimalFromRat rounds r half away from zero to places decimals (0 to 18).
func DecimalFromRat(r *big.Rat, places int) (Decimal, error) {
	if r == nil || places < 0 || places > 18 {
		return Decimal{}, errors.New("bad rational or places")
	}
	return ParseDecimal(r.FloatString(places))
}

// Cmp compares by value: "0.10" equals "0.1". It returns -1, 0 or 1.
func (d Decimal) Cmp(o Decimal) int { return d.Rat().Cmp(o.Rat()) }

// Equal reports whether both decimals have the same value.
func (d Decimal) Equal(o Decimal) bool { return d.Cmp(o) == 0 }

// Sign is -1, 0 or 1.
func (d Decimal) Sign() int { return d.Rat().Sign() }

// IsZero reports whether the value is 0.
func (d Decimal) IsZero() bool { return d.Sign() == 0 }

// Neg returns -d.
func (d Decimal) Neg() Decimal {
	s := d.String()
	if d.IsZero() {
		return Decimal{text: s}
	}
	if strings.HasPrefix(s, "-") {
		return Decimal{text: s[1:]}
	}
	return Decimal{text: "-" + s}
}

// MarshalJSON writes the decimal as a JSON string, as the channel carries it.
func (d Decimal) MarshalJSON() ([]byte, error) { return json.Marshal(d.String()) }

// UnmarshalJSON reads a decimal JSON string; a JSON number is refused.
func (d *Decimal) UnmarshalJSON(b []byte) error {
	var s string
	if len(b) == 0 || b[0] != '"' {
		return errors.New("a decimal is a string like \"-1.50\"")
	}
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := ParseDecimal(s)
	if err != nil {
		return err
	}
	*d = v
	return nil
}
