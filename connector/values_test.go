package connector

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDecimal(t *testing.T) {
	for in, want := range map[string]string{"0": "0", "-1.50": "-1.50", "1.0850": "1.0850", "-0.00": "0.00", "-0": "0",
		"1e-05": "0.00001", "-1.50E+2": "-150", "2.5e-1": "0.25", "0e5": "0",
		strings.Repeat("9", 32): strings.Repeat("9", 32)} {
		if d, err := ParseDecimal(in); err != nil || d.String() != want {
			t.Errorf("%s: %s, %v", in, d, err)
		}
	}
	for _, bad := range []string{"", "+1", "01", ".5", "1.", "1e40", "1e-33", "1e", "1e100", "e5", "NaN", "Infinity", " 1", "1\n", "1,5", "--1", strings.Repeat("9", 33)} {
		if d, err := ParseDecimal(bad); err == nil {
			t.Errorf("%q parsed as %s", bad, d)
		}
	}
	a, b := MustDecimal("0.10"), MustDecimal("0.1")
	if !a.Equal(b) || a.Cmp(MustDecimal("0.11")) != -1 || a.Neg().String() != "-0.10" || a.Neg().Neg().String() != "0.10" {
		t.Error("compare or negate")
	}
	var zero Decimal
	if !zero.IsZero() || zero.String() != "0" || zero.Neg().String() != "0" || DecimalFromInt(-3).String() != "-3" {
		t.Error("zero or int")
	}
	if d, err := DecimalFromRat(big.NewRat(-2, 3), 4); err != nil || d.String() != "-0.6667" {
		t.Error(d, err)
	}
	if d, err := DecimalFromRat(big.NewRat(-1, 1000), 2); err != nil || d.String() != "0.00" {
		t.Error(d, err)
	}
	var j struct{ V Decimal }
	if json.Unmarshal([]byte(`{"V":1.5}`), &j) == nil || json.Unmarshal([]byte(`{"V":"1.5"}`), &j) != nil || j.V.String() != "1.5" {
		t.Error("JSON")
	}
}

func TestTimeOnTheWire(t *testing.T) {
	east := time.FixedZone("", 2*3600)
	for want, in := range map[string]time.Time{
		"2026-12-09T08:00:00Z":           time.Date(2026, 12, 9, 10, 0, 0, 0, east),
		"2026-12-09T10:00:00.25Z":        testTime.Add(250 * time.Millisecond),
		"2026-12-09T10:00:00.000000001Z": testTime.Add(1),
	} {
		got, err := formatTime(in)
		if err != nil || got != want {
			t.Errorf("%s, %v", got, err)
		}
		if back, err := parseTime(got); err != nil || !back.Equal(in) {
			t.Errorf("%s back: %v, %v", got, back, err)
		}
	}
	if _, err := formatTime(time.Time{}); err == nil {
		t.Error("the zero time is a time that was forgotten")
	}
	for _, bad := range []string{"", "2026-02-30T00:00:00Z", "2026-12-09T10:00:00+00:00", "2026-12-09 10:00:00Z", "2026-12-09T10:00:00,5Z"} {
		if _, err := parseTime(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

func TestASecretNeverPrints(t *testing.T) {
	c := NewCredentials(map[string]string{"password": "hunter2"})
	s, _ := c.Get("password")
	env := Env{Credentials: c}
	private := struct { // as a connector keeps them
		s Secret
		c Credentials
		e Env
		p *Secret
	}{s, c, env, &s}
	var logs strings.Builder
	l := slog.New(slog.NewJSONHandler(&logs, nil))
	l.Info("x", "s", s, "c", c, "p", &s, "env", env)
	slog.New(slog.NewTextHandler(&logs, nil)).Info("x", "s", s, "c", c, "p", &s, "env", env)
	all := logs.String()
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%d"} {
		all += fmt.Sprintf(strings.Repeat(verb+" ", 8), s, &s, c, &c, env, struct{ S Secret }{s}, private, &private)
	}
	for _, leak := range []string{"hunter2", "68756e74657232", "104 117 110", "0x68"} {
		if strings.Contains(all, leak) {
			t.Errorf("%q leaks in %s", leak, all)
		}
	}
	if _, err := json.Marshal(s); err == nil {
		t.Error("a secret was marshalled")
	}
	if s.Reveal() != "hunter2" || c.Reveal("none") != "" {
		t.Error("reveal")
	}
}

func vaultDoc(login string, sizes ...int) string {
	var parts []string
	for i, n := range sizes {
		parts = append(parts, fmt.Sprintf(`"login_%d":"%s"`, i+1, base64.StdEncoding.EncodeToString([]byte(login[:n]))))
		login = login[n:]
	}
	return `{"schema":"connector.login/v1","values":{` + strings.Join(parts, ",") + `,"venue_login":"me-1"}}`
}

func TestCredentialDocuments(t *testing.T) {
	canonical := `{"a":"x\"\\\/\n\u00e9\ud83d\ude00é","password":"p","user":""}`
	for name, doc := range map[string]string{
		"canonical": canonical, "one piece": vaultDoc(canonical, len(canonical)), "two pieces": vaultDoc(canonical, 5, len(canonical)-5)} {
		c, err := parseCredentials([]byte(doc))
		if err != nil || c.Reveal("a") != "x\"\\/\né😀é" || c.Reveal("password") != "p" || strings.Join(c.Names(), " ") != "a password user" {
			t.Errorf("%s: %v %v", name, c, err)
		}
		if (c.VenueLogin == "me-1") != (name != "canonical") {
			t.Errorf("%s: venue login %q", name, c.VenueLogin)
		}
	}
	if c, err := parseCredentials([]byte("{}")); err != nil || len(c.Names()) != 0 {
		t.Error("an empty object is an empty login")
	}
	many := make([]string, 33)
	for i := range many {
		many[i] = fmt.Sprintf(`"k%02d":"v"`, i)
	}
	for name, bad := range map[string]string{
		"empty": "", "space": `{"a": "b"}`, "unsorted": `{"b":"1","a":"2"}`, "repeated": `{"a":"1","a":"2"}`,
		"repeated empty key": `{"":"1","":"2"}`, "number": `{"a":1}`, "nested": `{"a":{}}`, "trailing": `{"a":"b"}x`, "newline": "{\"a\":\"b\"}\n",
		"trailing comma": `{"a":"b",}`, "open": `{"a":"b"`, "open string": `{"a":"b`, "control": "{\"a\":\"\x01\"}", "bad escape": `{"a":"\x"}`,
		"lone high": `{"a":"\ud800"}`, "lone low": `{"a":"\udc00"}`, "high high": `{"a":"\ud800\ud800"}`, "short escape": `{"a":"\u12"}`,
		"signed escape": `{"a":"\u+123"}`, "not UTF-8": "{\"a\":\"\xff\"}", "33 fields": "{" + strings.Join(many, ",") + "}",
		"4 KiB":              `{"a":"` + strings.Repeat("x", 4096) + `"}`,
		"vault other schema": strings.Replace(vaultDoc(canonical, len(canonical)), "login/v1", "login/v2", 1),
		"vault gap":          strings.Replace(vaultDoc(canonical, 5, len(canonical)-5), "login_2", "login_3", 1),
		"vault no login":     `{"schema":"connector.login/v1","values":{"venue_login":"me"}}`,
		"vault no identity":  `{"schema":"connector.login/v1","values":{"login_1":"e30="}}`,
		"vault order":        `{"schema":"connector.login/v1","values":{"venue_login":"me","login_1":"e30="}}`,
		"vault repeated":     `{"schema":"connector.login/v1","values":{"login_1":"e30=","login_1":"e30=","venue_login":"me"}}`,
		"vault base64":       `{"schema":"connector.login/v1","values":{"login_1":"e3 0","venue_login":"me"}}`,
		"vault base64 bits":  `{"schema":"connector.login/v1","values":{"login_1":"e31=","venue_login":"me"}}`,
		"vault base64 lines": `{"schema":"connector.login/v1","values":{"login_1":"e3\n0=","venue_login":"me"}}`,
		"vault empty piece":  `{"schema":"connector.login/v1","values":{"login_1":"","venue_login":"me"}}`,
		"vault identity":     `{"schema":"connector.login/v1","values":{"login_1":"e30=","venue_login":"m e"}}`,
		"vault trailing":     vaultDoc(canonical, len(canonical)) + "}}",
	} {
		if c, err := parseCredentials([]byte(bad)); err == nil {
			t.Errorf("%s was accepted: %v", name, c)
		}
	}
}

func TestLoadingFiles(t *testing.T) {
	dir := t.TempDir()
	if c, err := loadCredentials(filepath.Join(dir, "none")); err != nil || len(c.Names()) != 0 {
		t.Error("a missing login is an empty one")
	}
	if p, err := loadParams(filepath.Join(dir, "none")); err != nil || p.Get("x") != "" {
		t.Error("missing parameters are empty")
	}
	file := func(s string) string {
		p := filepath.Join(dir, "f")
		if err := os.WriteFile(p, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if _, err := loadCredentials(file(strings.Repeat("x", 8193))); err == nil || !strings.Contains(err.Error(), "8 KiB") {
		t.Error(err)
	}
	p, err := loadParams(file("# comment\n\nurl = https://x/?a=b\r\nlot=0.10\nn=42\non=true\n"))
	if err != nil {
		t.Fatal(err)
	}
	lot, e1 := p.Decimal("lot")
	n, e2 := p.Int("n")
	on, e3 := p.Bool("on")
	if p.Get("url") != "https://x/?a=b" || lot.String() != "0.10" || n != 42 || !on || e1 != nil || e2 != nil || e3 != nil {
		t.Error(p, e1, e2, e3)
	}
	if _, err := p.Int("lot"); err == nil {
		t.Error("0.10 is not an integer")
	}
	if _, err := p.Bool("none"); err == nil {
		t.Error("a missing parameter is not false")
	}
	for _, bad := range []string{"x", "=1", "a=1\na=2", "a=\xff"} {
		if _, err := loadParams(file(bad)); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func TestDecoderBounds(t *testing.T) {
	nest := func(n int) string { return strings.Repeat("[", n) + strings.Repeat("]", n) }
	for _, good := range []string{`{"a":1,"b":[true,null,"x"]}`, nest(17), `"\ud83d\ude00 \\ud800 \n"`, `-9223372036854775808`} {
		if _, err := decodeBody([]byte(good)); err != nil {
			t.Errorf("%s: %v", good, err)
		}
	}
	list := "[" + strings.TrimSuffix(strings.Repeat("1,", 10_001), ",") + "]"
	for _, bad := range []string{"", " ", "{", `{"a":1}x`, `{"a":1,"a":2}`, `{"a":1,"\u0061":2}`, "1.5", "1e3", "NaN", nest(18), list,
		"\xef\xbb\xbf{}", "\"\xff\"", `"\ud800"`, `"\ud800\n"`, `"\ud800\u0041"`, `"x\\\udc00"`, `9223372036854775808`,
		`"` + strings.Repeat("é", 513) + `"`, `{"` + strings.Repeat("k", 65) + `":1}`} {
		if v, err := decodeBody([]byte(bad)); err == nil {
			t.Errorf("%.40q decoded as %v", bad, v)
		}
	}
}

func FuzzDecodeRequest(f *testing.F) {
	for _, e := range loadGolden[[]struct{ Request json.RawMessage }](f, "exchanges.json") {
		f.Add([]byte(e.Request))
	}
	for _, e := range loadGolden[[]invalidFrame](f, "invalid-frames.json") {
		f.Add([]byte(e.Raw))
	}
	f.Add([]byte(`"\ud83d\ude00\ud800"`))
	f.Fuzz(func(t *testing.T, b []byte) {
		if v, err := decodeBody(b); err == nil {
			// what is accepted is what encoding/json reads, unchanged
			if _, err := encodeFrame(v); err != nil && len(b) < maxFrame/8 {
				t.Fatal(err)
			}
		}
		r, err := decodeRequest(b)
		if err != nil {
			return
		}
		if r.id < 1 || r.deadline < time.Second || r.deadline > 30*time.Second || r.args == nil {
			t.Fatalf("%+v", r)
		}
		w := newWorker(nil, &fullFake{}, Params{}, Credentials{})
		if isMutating(r.method) {
			_, _ = w.bindMutating(r)
		} else {
			_, _ = w.bindRead(r)
		}
	})
}

func FuzzParseCredentials(f *testing.F) {
	f.Add([]byte(`{"a":"b"}`))
	f.Add([]byte(vaultDoc(`{"a":"\ud83d\ude00"}`, 20)))
	f.Fuzz(func(t *testing.T, b []byte) {
		values, err := parseCanonical(b)
		if err == nil { // a login we accept is JSON that means the same
			var m map[string]string
			if err := json.Unmarshal(b, &m); err != nil || len(m) != len(values) {
				t.Fatalf("%q: %v", b, err)
			}
			for k, v := range m {
				if values[k].Reveal() != v {
					t.Fatalf("%q: %q", b, k)
				}
			}
		}
		_, _ = parseCredentials(b)
	})
}

// proxy answers one CONNECT with reply and then echoes.
func proxy(t *testing.T, reply string) (addr string, target chan string) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	target = make(chan string, 1)
	go func() {
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		br := bufio.NewReader(c)
		req, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		target <- req.Method + " " + req.Host
		_, _ = io.WriteString(c, reply)
		_, _ = io.Copy(c, br)
	}()
	return l.Addr().String(), target
}

func TestOpenConnection(t *testing.T) {
	ctx := context.Background()
	addr, target := proxy(t, "HTTP/1.1 200 OK\r\nX: y\r\n\r\nhello ")
	t.Setenv("HTTPS_PROXY", "http://"+addr)
	cctx, cancel := context.WithCancel(ctx)
	c, err := Net{}.OpenConnection(cctx, "fix.example", 4433)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	cancel() // the tunnel outlives the call that opened it
	_, _ = io.WriteString(c, "world")
	b := make([]byte, 11)
	if _, err := io.ReadFull(c, b); err != nil || string(b) != "hello world" || <-target != "CONNECT fix.example:4433" {
		t.Fatal(string(b), err)
	}
	for name, reply := range map[string]string{"refused": "HTTP/1.1 403 Forbidden\r\n\r\n", "garbage": "SSH-2.0\r\n\r\n",
		"too long": "HTTP/1.1 200 OK\r\nX: " + strings.Repeat("x", 9000)} {
		addr, _ := proxy(t, reply)
		t.Setenv("HTTPS_PROXY", "http://"+addr)
		if c, err := (Net{}).OpenConnection(ctx, "fix.example", 1); err == nil {
			_ = c.Close()
			t.Errorf("%s: connected", name)
		}
	}
	addr, _ = proxy(t, "HTTP/1.1 200") // never finishes
	t.Setenv("HTTPS_PROXY", "http://"+addr)
	short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	if _, err := (Net{}).OpenConnection(short, "fix.example", 1); err == nil {
		t.Error("a hung proxy connected")
	}
	for _, bad := range []string{"", "a b", "x\r\ny", "[::1]"} {
		if _, err := (Net{}).OpenConnection(ctx, bad, 1); err == nil || !strings.Contains(err.Error(), "bad host") {
			t.Errorf("%q: %v", bad, err)
		}
	}
	t.Setenv("https_proxy", "")
	for _, bad := range []string{"", "socks5://h:1", "http://h", "::"} {
		t.Setenv("HTTPS_PROXY", bad)
		if _, err := (Net{}).OpenConnection(ctx, "a.b", 1); err == nil {
			t.Errorf("proxy %q", bad)
		}
	}
}
