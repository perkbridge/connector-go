package connector

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Provisional locations of the credentials and parameters inside the
// connector image; both can be overridden for a local run with the
// environment variables PERKBRIDGE_CONNECTOR_CREDENTIALS and
// PERKBRIDGE_CONNECTOR_PROPERTIES.
const (
	defaultCredentialsPath = "/run/perkbridge/connector/credentials"
	defaultPropertiesPath  = "/etc/perkbridge/connector.properties"
	maxCredentialFields    = 32
	maxCanonicalBytes      = 4096
	maxCredentialFile      = 8192
	vaultSchema            = "connector.login/v1"
)

var vaultPieces = []string{"login_1", "login_2", "login_3", "login_4"}

// Secret is a credential value. Every way of printing it gives "***";
// [Secret.Reveal] gives the text for the call that needs it.
//
// The value is kept in a function: fmt does not call the methods of a Secret
// in an unexported field, and prints a function as an address only.
type Secret struct{ reveal func() string }

// NewSecret wraps a value, for tests.
func NewSecret(s string) Secret { return Secret{reveal: func() string { return s }} }

// Reveal returns the secret text.
func (s Secret) Reveal() string {
	if s.reveal == nil {
		return ""
	}
	return s.reveal()
}

// Bytes returns a copy of the secret bytes.
func (s Secret) Bytes() []byte { return []byte(s.Reveal()) }

// Empty reports whether the secret has no bytes.
func (s Secret) Empty() bool { return s.Reveal() == "" }

func (Secret) String() string   { return "***" }
func (Secret) GoString() string { return "***" }

// Format prints "***" for every verb.
func (Secret) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, "***") }

// LogValue prints "***" in structured logs.
func (Secret) LogValue() slog.Value { return slog.StringValue("***") }

// MarshalJSON refuses to put a secret into JSON.
func (Secret) MarshalJSON() ([]byte, error) { return nil, errors.New("a Secret is never marshalled") }

// MarshalText refuses to put a secret into text formats.
func (Secret) MarshalText() ([]byte, error) { return nil, errors.New("a Secret is never marshalled") }

// Credentials are the login fields of the account, by the names the manifest
// declares.
type Credentials struct {
	values map[string]Secret
	// VenueLogin is the account's public login (the manifest's identity
	// field), set when the vault delivered the login.
	VenueLogin string
}

// NewCredentials builds credentials from plain values, for tests and local runs.
func NewCredentials(values map[string]string) Credentials {
	c := Credentials{values: map[string]Secret{}}
	for k, v := range values {
		c.values[k] = NewSecret(v)
	}
	return c
}

// Get returns the field and whether it is present.
func (c Credentials) Get(name string) (Secret, bool) { s, ok := c.values[name]; return s, ok }

// Reveal returns the field's text, or "" when it is absent.
func (c Credentials) Reveal(name string) string { return c.values[name].Reveal() }

// Names returns the field names, sorted.
func (c Credentials) Names() []string {
	out := make([]string, 0, len(c.values))
	for k := range c.values {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (c Credentials) String() string {
	var b strings.Builder
	b.WriteString("Credentials(")
	for i, n := range c.Names() {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(n + "=***")
	}
	b.WriteString(")")
	return b.String()
}

// GoString prints the names only.
func (c Credentials) GoString() string { return c.String() }

// Format prints the names only, for every verb.
func (c Credentials) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, c.String()) }

// LogValue prints the names only.
func (c Credentials) LogValue() slog.Value { return slog.StringValue(c.String()) }

func (c Credentials) secretValues() []string {
	var out []string
	for _, s := range c.values {
		v := s.Reveal()
		if len(v) < 3 || !utf8.ValidString(v) {
			continue
		}
		out = append(out, v)
		// the forms net/http puts into the URL of its errors
		for _, esc := range []string{url.QueryEscape(v), url.PathEscape(v)} {
			if esc != v {
				out = append(out, esc)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if len(out[i]) != len(out[j]) {
			return len(out[i]) > len(out[j])
		}
		return out[i] < out[j]
	})
	return out
}

func redact(text string, secrets []string) string {
	for _, s := range secrets {
		text = strings.ReplaceAll(text, s, "***")
	}
	return text
}

// loadCredentials reads the credential file. A missing file is an empty set
// (a connector without a login).
func loadCredentials(path string) (Credentials, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return Credentials{values: map[string]Secret{}}, nil
	}
	if err != nil {
		return Credentials{}, err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxCredentialFile+1))
	if err != nil {
		return Credentials{}, err
	}
	if len(data) > maxCredentialFile {
		return Credentials{}, errors.New("the credential file is larger than 8 KiB")
	}
	return parseCredentials(data)
}

// parseCredentials reads the canonical login object or the document the
// vault writes for connector.login/v1.
func parseCredentials(data []byte) (Credentials, error) {
	if bytes.HasPrefix(data, []byte(`{"schema":"`+vaultSchema+`"`)) {
		values, login, err := parseVaultDocument(data)
		if err != nil {
			return Credentials{}, err
		}
		return Credentials{values: values, VenueLogin: login}, nil
	}
	values, err := parseCanonical(data)
	if err != nil {
		return Credentials{}, err
	}
	return Credentials{values: values}, nil
}

// parseCanonical parses the canonical login object (ADR-075 D7): one object
// of string values, keys sorted and unique, no whitespace, at most 32 fields
// and 4 KiB. It keeps every value as bytes and never goes through a generic
// JSON decoder, so an ambiguous document is refused instead of interpreted.
func parseCanonical(data []byte) (map[string]Secret, error) {
	if len(data) > maxCanonicalBytes {
		return nil, errors.New("the credential document is larger than 4 KiB")
	}
	p := &credParser{d: data}
	if err := p.expect('{'); err != nil {
		return nil, err
	}
	out := map[string]Secret{}
	last := ""
	first := true
	if p.peek() == '}' {
		p.i++
	} else {
		for {
			k, err := p.str()
			if err != nil {
				return nil, err
			}
			key := string(k)
			if !first && key <= last {
				return nil, p.fail("keys must be unique and sorted")
			}
			first, last = false, key
			if err := p.expect(':'); err != nil {
				return nil, err
			}
			v, err := p.str()
			if err != nil {
				return nil, err
			}
			out[key] = NewSecret(string(v))
			if len(out) > maxCredentialFields {
				return nil, p.fail("more than 32 fields")
			}
			c := p.next()
			if c == '}' {
				break
			}
			if c != ',' {
				return nil, p.fail("expected , or }")
			}
		}
	}
	if p.i != len(p.d) {
		return nil, p.fail("bytes after the object")
	}
	return out, nil
}

// parseVaultDocument reads the document nile-vault writes for
// connector.login/v1: login_1 to login_4 are base64 pieces of the canonical
// object (no gap), venue_login is the public identity.
func parseVaultDocument(data []byte) (map[string]Secret, string, error) {
	head := []byte(`{"schema":"` + vaultSchema + `","values":{`)
	if !bytes.HasPrefix(data, head) || !bytes.HasSuffix(data, []byte("}}")) {
		return nil, "", errors.New("credential document: not a connector.login/v1 document")
	}
	p := &credParser{d: data, i: len(head)}
	order := append(append([]string{}, vaultPieces...), "venue_login")
	pos := -1
	seen := map[string][]byte{}
	for {
		k, err := p.str()
		if err != nil {
			return nil, "", err
		}
		idx := indexOf(order, string(k))
		if idx < 0 || seen[string(k)] != nil {
			return nil, "", p.fail("unknown or repeated field")
		}
		if idx <= pos {
			return nil, "", p.fail("fields out of order")
		}
		pos = idx
		if err := p.expect(':'); err != nil {
			return nil, "", err
		}
		v, err := p.str()
		if err != nil {
			return nil, "", err
		}
		if v == nil {
			v = []byte{}
		}
		seen[string(k)] = v
		c := p.next()
		if c == '}' {
			break
		}
		if c != ',' {
			return nil, "", p.fail("expected , or }")
		}
	}
	if p.i != len(p.d)-1 || p.d[p.i] != '}' {
		return nil, "", p.fail("bytes after the document")
	}
	venue, ok := seen["venue_login"]
	if !ok || seen["login_1"] == nil {
		return nil, "", errors.New("credential document: login_1 and venue_login are required")
	}
	var joined []byte
	gap := false
	for _, name := range vaultPieces {
		enc, ok := seen[name]
		if !ok {
			gap = true
			continue
		}
		if gap {
			return nil, "", errors.New("credential document: the login pieces have a gap")
		}
		piece, err := base64.StdEncoding.Strict().DecodeString(string(enc))
		if err != nil || base64.StdEncoding.EncodeToString(piece) != string(enc) {
			return nil, "", fmt.Errorf("credential document: %s is not canonical base64", name)
		}
		if len(piece) == 0 || len(piece) > 1024 {
			return nil, "", fmt.Errorf("credential document: %s is empty or longer than 1024 bytes", name)
		}
		joined = append(joined, piece...)
	}
	if len(venue) < 1 || len(venue) > 128 || !printable(venue) {
		return nil, "", errors.New("credential document: venue_login is not 1 to 128 printable characters without spaces")
	}
	values, err := parseCanonical(joined)
	return values, string(venue), err
}

func indexOf(list []string, s string) int {
	for i, x := range list {
		if x == s {
			return i
		}
	}
	return -1
}

func printable(b []byte) bool {
	for _, c := range b {
		if c < 0x21 || c > 0x7e {
			return false
		}
	}
	return true
}

// credParser is a small strict parser for the credential documents.
type credParser struct {
	d []byte
	i int
}

func (p *credParser) fail(why string) error {
	return fmt.Errorf("credential document: %s at byte %d", why, p.i)
}

func (p *credParser) peek() byte {
	if p.i < len(p.d) {
		return p.d[p.i]
	}
	return 0
}

func (p *credParser) next() byte {
	c := p.peek()
	p.i++
	return c
}

func (p *credParser) expect(c byte) error {
	if p.i >= len(p.d) || p.d[p.i] != c {
		return p.fail("expected " + strconv.QuoteRune(rune(c)))
	}
	p.i++
	return nil
}

func (p *credParser) str() ([]byte, error) {
	if err := p.expect('"'); err != nil {
		return nil, err
	}
	var buf []byte
	for {
		if p.i >= len(p.d) {
			return nil, p.fail("unterminated string")
		}
		c := p.d[p.i]
		p.i++
		switch {
		case c == '"':
			if !utf8.Valid(buf) {
				return nil, p.fail("not valid UTF-8")
			}
			return buf, nil
		case c < 0x20:
			return nil, p.fail("control character in a string")
		case c != '\\':
			buf = append(buf, c)
		default:
			if p.i >= len(p.d) {
				return nil, p.fail("unterminated escape")
			}
			e := p.d[p.i]
			p.i++
			if i := strings.IndexByte(`"\/bfnrt`, e); i >= 0 {
				buf = append(buf, "\"\\/\b\f\n\r\t"[i])
				continue
			}
			if e != 'u' {
				return nil, p.fail("bad escape")
			}
			r, err := p.unicodeEscape()
			if err != nil {
				return nil, err
			}
			buf = utf8.AppendRune(buf, r)
		}
	}
}

func (p *credParser) hex4() (rune, error) {
	if p.i+4 > len(p.d) {
		return 0, p.fail("short \\u escape")
	}
	v, err := strconv.ParseUint(string(p.d[p.i:p.i+4]), 16, 16)
	if err != nil {
		return 0, p.fail("bad \\u escape")
	}
	p.i += 4
	return rune(v), nil
}

func (p *credParser) unicodeEscape() (rune, error) {
	v, err := p.hex4()
	if err != nil {
		return 0, err
	}
	switch {
	case v >= 0xd800 && v < 0xdc00:
		if p.i+2 > len(p.d) || p.d[p.i] != '\\' || p.d[p.i+1] != 'u' {
			return 0, p.fail("lone surrogate")
		}
		p.i += 2
		lo, err := p.hex4()
		if err != nil {
			return 0, err
		}
		if lo < 0xdc00 || lo >= 0xe000 {
			return 0, p.fail("lone surrogate")
		}
		return 0x10000 + (v-0xd800)<<10 + (lo - 0xdc00), nil
	case v >= 0xdc00 && v < 0xe000:
		return 0, p.fail("lone surrogate")
	}
	return v, nil
}

// Params are the account's parameters (not secret), by the names the manifest
// declares. Values are text; the typed readers convert them.
type Params struct{ values map[string]string }

// NewParams builds parameters from a map, for tests and local runs.
func NewParams(values map[string]string) Params {
	m := map[string]string{}
	for k, v := range values {
		m[k] = v
	}
	return Params{values: m}
}

// Lookup returns the value and whether the parameter is set.
func (p Params) Lookup(name string) (string, bool) { v, ok := p.values[name]; return v, ok }

// Get returns the value, or "" when it is not set.
func (p Params) Get(name string) string { return p.values[name] }

// Int reads an integer parameter.
func (p Params) Int(name string) (int64, error) {
	v, ok := p.values[name]
	if !ok {
		return 0, fmt.Errorf("parameter %s is not set", name)
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parameter %s is not an integer", name)
	}
	return n, nil
}

// Decimal reads a decimal parameter.
func (p Params) Decimal(name string) (Decimal, error) {
	v, ok := p.values[name]
	if !ok {
		return Decimal{}, fmt.Errorf("parameter %s is not set", name)
	}
	d, err := ParseDecimal(v)
	if err != nil {
		return Decimal{}, fmt.Errorf("parameter %s: %w", name, err)
	}
	return d, nil
}

// Bool reads a true/false parameter.
func (p Params) Bool(name string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(p.values[name])) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	return false, fmt.Errorf("parameter %s is not true or false", name)
}

// parseProperties reads connector.properties: name=value lines, UTF-8, #
// comments, no duplicates.
func parseProperties(text string) (Params, error) {
	values := map[string]string{}
	for n, line := range strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, value, ok := strings.Cut(line, "=")
		name = strings.TrimSpace(name)
		if !ok || name == "" {
			return Params{}, fmt.Errorf("connector.properties line %d: expected name=value", n+1)
		}
		if _, dup := values[name]; dup {
			return Params{}, fmt.Errorf("connector.properties line %d: duplicate %s", n+1, name)
		}
		values[name] = strings.TrimSpace(value)
	}
	return Params{values: values}, nil
}

func loadParams(path string) (Params, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return Params{values: map[string]string{}}, nil
	}
	if err != nil {
		return Params{}, err
	}
	if !utf8.Valid(b) {
		return Params{}, errors.New("connector.properties is not UTF-8")
	}
	return parseProperties(string(b))
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}
