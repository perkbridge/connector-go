package connector

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// The goldens are copies of nile contracts/connector/rpc-v1, unchanged.
const goldenDir = "testdata/rpc-v1"

func loadGolden[T any](t testing.TB, name string) T {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(goldenDir, name))
	if err != nil {
		t.Fatal(err)
	}
	var v T
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestVendoredGoldensMatchTheirChecksums(t *testing.T) {
	f, err := os.Open(filepath.Join(goldenDir, "SHA256SUMS"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	n := 0
	for sc := bufio.NewScanner(f); sc.Scan(); n++ {
		sum, name, _ := strings.Cut(sc.Text(), "  ")
		b, err := os.ReadFile(filepath.Join(goldenDir, name))
		if err != nil {
			t.Fatal(err)
		}
		if got := sha256.Sum256(b); hex.EncodeToString(got[:]) != sum {
			t.Errorf("%s changed", name)
		}
	}
	if n != 3 {
		t.Fatalf("%d goldens", n)
	}
}

// fake is a connector made of functions; a method without one panics, which
// the tests treat as "reached the broker".
type fake struct {
	connect    func(context.Context, Env) (Session, error)
	session    func(context.Context) (Session, error)
	disconnect func(context.Context) error
	account    func(context.Context) (Account, error)
	symbols    func(context.Context) ([]SymbolSpec, error)
	quotes     func(context.Context, []string) ([]Quote, error)
	positions  func(context.Context) ([]Position, error)
	orders     func(context.Context) (Book, error)
	deals      func(context.Context, time.Time, string) (DealPage, error)
	find       func(context.Context, string, time.Time) (Found, error)
	place      func(context.Context, OrderRequest) Outcome
	cancel     func(context.Context, CancelRequest) Outcome
	close      func(context.Context, CloseRequest) Outcome
}

func (f *fake) Connect(c context.Context, e Env) (Session, error)     { return f.connect(c, e) }
func (f *fake) Session(c context.Context) (Session, error)            { return f.session(c) }
func (f *fake) Account(c context.Context) (Account, error)            { return f.account(c) }
func (f *fake) Symbols(c context.Context) ([]SymbolSpec, error)       { return f.symbols(c) }
func (f *fake) Quotes(c context.Context, s []string) ([]Quote, error) { return f.quotes(c, s) }
func (f *fake) Positions(c context.Context) ([]Position, error)       { return f.positions(c) }
func (f *fake) Orders(c context.Context) (Book, error)                { return f.orders(c) }
func (f *fake) Deals(c context.Context, t time.Time, s string) (DealPage, error) {
	return f.deals(c, t, s)
}
func (f *fake) Find(c context.Context, r string, t time.Time) (Found, error) { return f.find(c, r, t) }
func (f *fake) Place(c context.Context, r OrderRequest) Outcome              { return f.place(c, r) }
func (f *fake) Cancel(c context.Context, r CancelRequest) Outcome            { return f.cancel(c, r) }
func (f *fake) Close(c context.Context, r CloseRequest) Outcome              { return f.close(c, r) }
func (f *fake) Disconnect(c context.Context) error {
	if f.disconnect == nil {
		return nil
	}
	return f.disconnect(c)
}

// fullFake adds the optional methods.
type fullFake struct {
	fake
	bars       func(context.Context, string, Timeframe, time.Time, time.Time) ([]Bar, error)
	balanceOps func(context.Context, time.Time) (BalanceOps, error)
	schedule   func(context.Context, []string) ([]SymbolSchedule, error)
	modify     func(context.Context, ModifyRequest) Outcome
}

func (f *fullFake) Bars(c context.Context, s string, tf Timeframe, a, b time.Time) ([]Bar, error) {
	return f.bars(c, s, tf, a, b)
}
func (f *fullFake) BalanceOps(c context.Context, t time.Time) (BalanceOps, error) {
	return f.balanceOps(c, t)
}
func (f *fullFake) Schedule(c context.Context, s []string) ([]SymbolSchedule, error) {
	return f.schedule(c, s)
}
func (f *fullFake) Modify(c context.Context, r ModifyRequest) Outcome { return f.modify(c, r) }

// rig is a worker on one end of a pipe and the platform on the other.
type rig struct {
	t    testing.TB
	conn net.Conn
	done chan error
}

func newRig(t testing.TB, c Connector, creds Credentials, tune ...func(*worker)) *rig {
	t.Helper()
	ours, theirs := net.Pipe()
	w := newWorker(theirs, c, NewParams(nil), creds)
	for _, f := range tune {
		f(w)
	}
	r := &rig{t: t, conn: ours, done: make(chan error, 1)}
	go func() { r.done <- w.serve() }()
	t.Cleanup(func() { _ = ours.Close() })
	return r
}

func (r *rig) write(body []byte) {
	r.t.Helper()
	b := binary.BigEndian.AppendUint32(nil, uint32(len(body)))
	_ = r.conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := r.conn.Write(append(b, body...)); err != nil {
		r.t.Fatal(err)
	}
}

// next reads one answer, or reports that the worker closed the channel.
func (r *rig) next() (map[string]any, bool) {
	r.t.Helper()
	_ = r.conn.SetDeadline(time.Now().Add(10 * time.Second))
	body, err := readFrame(r.conn)
	if errors.Is(err, io.EOF) {
		return nil, false
	}
	if err != nil {
		r.t.Fatal(err)
	}
	return generic(r.t, body), true
}

func (r *rig) call(id int, method string, deadlineMS int, args string) map[string]any {
	r.t.Helper()
	r.send(id, method, deadlineMS, args)
	res, ok := r.next()
	if !ok {
		r.t.Fatal("the worker closed the channel")
	}
	return res
}

func (r *rig) send(id int, method string, deadlineMS int, args string) {
	r.t.Helper()
	b, err := json.Marshal(map[string]any{"id": id, "method": method, "deadline_ms": deadlineMS, "args": json.RawMessage(args)})
	if err != nil {
		r.t.Fatal(err)
	}
	r.write(b)
}

func (r *rig) wait() error {
	r.t.Helper()
	select {
	case err := <-r.done:
		return err
	case <-time.After(10 * time.Second):
		r.t.Fatal("the worker did not end")
		return nil
	}
}

func generic(t testing.TB, b []byte) map[string]any {
	t.Helper()
	var v map[string]any
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

// fromWire reads a golden result into an SDK type: without the underscores,
// the wire names match the Go field names.
func fromWire[T any](t testing.TB, raw json.RawMessage) T {
	t.Helper()
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(joinKeys(v))
	if err != nil {
		t.Fatal(err)
	}
	var out T
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

func joinKeys(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := map[string]any{}
		for k, e := range x {
			out[strings.ReplaceAll(k, "_", "")] = joinKeys(e)
		}
		return out
	case []any:
		for i := range x {
			x[i] = joinKeys(x[i])
		}
	}
	return v
}

type goldenResponse struct {
	Result json.RawMessage
	Error  *struct{ Code, Message string }
	Meta   *struct {
		RateLimited *struct {
			MS int64 `json:"retry_after_ms"`
		} `json:"rate_limited"`
	}
}

func goldenOutcome(t testing.TB, raw json.RawMessage) Outcome {
	o := fromWire[struct {
		Status, OrderID, PositionID, Message, Reason string
		Code                                         RejectCode
		Executions                                   []Execution
	}](t, raw)
	switch o.Status {
	case "filled":
		return Filled(o.OrderID, o.Executions, o.PositionID)
	case "partially_filled":
		return PartiallyFilled(o.OrderID, o.Executions, o.PositionID)
	case "rejected":
		return Rejected(o.Code, o.Message)
	}
	return Uncertain(o.Reason)
}

// scripted answers the golden's method with the golden's result, through the
// SDK types, and checks the request it was given.
func scripted(t testing.TB, method string, args map[string]any, resp goldenResponse) Connector {
	f := &fullFake{}
	// fail is what a read returns: the golden's error, with its rate limit
	fail := func(ctx context.Context) error {
		if resp.Meta != nil && resp.Meta.RateLimited != nil {
			NoteRateLimited(ctx, time.Duration(resp.Meta.RateLimited.MS)*time.Millisecond)
		}
		if resp.Error != nil {
			return NotConnected(resp.Error.Message)
		}
		return nil
	}
	items := func() json.RawMessage {
		if resp.Error != nil {
			return json.RawMessage("[]")
		}
		return fromWire[struct{ Items json.RawMessage }](t, resp.Result).Items
	}
	same := func(name string, got any) {
		want := args[name]
		if got == nil && want == nil {
			return
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %v, want %v", name, got, want)
		}
	}
	wire := func(tm time.Time) string { s, _ := formatTime(tm); return s }
	dec := func(d *Decimal) any {
		if d == nil {
			return nil
		}
		return d.String()
	}
	outcome := func(ctx context.Context) Outcome {
		_ = fail(ctx)
		return goldenOutcome(t, resp.Result)
	}
	switch method {
	case "connect":
		f.connect = func(_ context.Context, e Env) (Session, error) {
			same("rate_budget_per_second", float64(e.RateBudget))
			return fromWire[Session](t, resp.Result), nil
		}
	case "session":
		f.session = func(context.Context) (Session, error) { return fromWire[Session](t, resp.Result), nil }
	case "account":
		f.account = func(context.Context) (Account, error) { return fromWire[Account](t, resp.Result), nil }
	case "symbols":
		f.symbols = func(context.Context) ([]SymbolSpec, error) { return fromWire[[]SymbolSpec](t, items()), nil }
	case "quotes":
		f.quotes = func(_ context.Context, s []string) ([]Quote, error) {
			if len(s) != 1 || s[0] != "EURUSD" {
				t.Errorf("symbols %v", s)
			}
			return fromWire[[]Quote](t, items()), nil
		}
	case "bars":
		f.bars = func(_ context.Context, s string, tf Timeframe, a, b time.Time) ([]Bar, error) {
			same("symbol", s)
			same("timeframe", string(tf))
			same("start", wire(a))
			same("end", wire(b))
			return fromWire[[]Bar](t, items()), nil
		}
	case "positions":
		f.positions = func(ctx context.Context) ([]Position, error) { return fromWire[[]Position](t, items()), fail(ctx) }
	case "orders":
		f.orders = func(context.Context) (Book, error) { return fromWire[Book](t, resp.Result), nil }
	case "deals":
		f.deals = func(_ context.Context, since time.Time, cursor string) (DealPage, error) {
			same("since", wire(since))
			if want, _ := args["cursor"].(string); cursor != want {
				t.Errorf("cursor %q", cursor)
			}
			return fromWire[DealPage](t, resp.Result), nil
		}
	case "balance_ops":
		if resp.Error != nil { // an optional method the connector leaves out
			return &f.fake
		}
		f.balanceOps = func(_ context.Context, since time.Time) (BalanceOps, error) {
			same("since", wire(since))
			return fromWire[BalanceOps](t, resp.Result), nil
		}
	case "schedule":
		f.schedule = func(_ context.Context, names []string) ([]SymbolSchedule, error) {
			if len(names) != 3 || names[0] != "EURUSD" || names[2] != "DE40" {
				t.Errorf("symbols %v", names)
			}
			return fromWire[struct{ Items []SymbolSchedule }](t, resp.Result).Items, nil
		}
	case "find":
		f.find = func(_ context.Context, ref string, since time.Time) (Found, error) {
			same("reference", ref)
			same("since", wire(since))
			return fromWire[Found](t, resp.Result), nil
		}
	case "place":
		f.place = func(ctx context.Context, r OrderRequest) Outcome {
			same("reference", r.Reference)
			same("symbol", r.Symbol)
			same("side", string(r.Side))
			same("kind", string(r.Kind))
			same("volume", r.Volume.String())
			same("tif", string(r.TIF))
			same("sl", dec(r.SL))
			same("tp", dec(r.TP))
			same("price", dec(r.Price))
			same("stop_price", dec(r.StopPrice))
			return outcome(ctx)
		}
	case "modify":
		f.modify = func(ctx context.Context, r ModifyRequest) Outcome {
			same("reference", r.Reference)
			same("target", map[string]any{"kind": string(r.TargetKind), "id": r.TargetID})
			same("sl", dec(r.SL))
			if _, sent := args["tp"]; !sent || args["tp"] != nil || !r.ClearTP || r.TP != nil || r.ClearSL {
				t.Errorf("a null tp clears the stop, nothing else: %+v", r)
			}
			return outcome(ctx)
		}
	case "cancel":
		f.cancel = func(ctx context.Context, r CancelRequest) Outcome {
			same("reference", r.Reference)
			same("order_id", r.OrderID)
			return outcome(ctx)
		}
	case "close":
		f.close = func(ctx context.Context, r CloseRequest) Outcome {
			same("reference", r.Reference)
			same("symbol", r.Symbol)
			same("side", string(r.Side))
			same("volume", r.Volume.String())
			if want, _ := args["position_id"].(string); r.PositionID != want {
				t.Errorf("position_id %q", r.PositionID)
			}
			return outcome(ctx)
		}
	}
	return f
}

func TestGoldenExchanges(t *testing.T) {
	for _, e := range loadGolden[[]struct {
		Name, Method      string
		Request, Response json.RawMessage
	}](t, "exchanges.json") {
		t.Run(e.Name, func(t *testing.T) {
			args, _ := generic(t, e.Request)["args"].(map[string]any)
			var resp goldenResponse
			if err := json.Unmarshal(e.Response, &resp); err != nil {
				t.Fatal(err)
			}
			want := generic(t, e.Response)
			c := scripted(t, e.Method, args, resp)
			if e.Method == "describe" {
				if strings.Contains(e.Name, "go, optional methods left out") {
					c = &fake{}
				} else { // the Python SDK's answer: ours differs in the language only
					want["result"].(map[string]any)["sdk"].(map[string]any)["language"] = "go"
				}
			}
			r := newRig(t, c, Credentials{})
			r.write(e.Request)
			got, ok := r.next()
			if !ok {
				t.Fatal("the worker closed the channel")
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("got  %v\nwant %v", got, want)
			}
		})
	}
}

type invalidFrame struct {
	Reason, Kind, Raw string
	FrameHex          string `json:"frame_hex"`
}

func TestInvalidRequestsNeverReachTheConnector(t *testing.T) {
	n := 0
	for _, e := range loadGolden[[]invalidFrame](t, "invalid-frames.json") {
		if e.Kind != "request" {
			continue
		}
		n++
		t.Run(e.Reason, func(t *testing.T) {
			// every method but Disconnect panics, and so would name itself
			r := newRig(t, &fullFake{}, Credentials{})
			r.write([]byte(e.Raw))
			got, open := r.next()
			if !open {
				if err := r.wait(); !errors.Is(err, errFrame) {
					t.Fatalf("ended with %v", err)
				}
				return
			}
			if s, _ := json.Marshal(got); !strings.Contains(string(s), "bad arguments, nothing was sent") &&
				!strings.Contains(string(s), `"bad_arguments"`) {
				t.Fatalf("answered %s", s)
			}
		})
	}
	if n < 10 {
		t.Fatalf("only %d invalid requests", n)
	}
}

func TestInvalidFramesAreRefused(t *testing.T) {
	n := 0
	for _, e := range loadGolden[[]invalidFrame](t, "invalid-frames.json") {
		if e.Kind != "frame" {
			continue
		}
		n++
		raw, err := hex.DecodeString(e.FrameHex)
		if err != nil {
			t.Fatal(err)
		}
		body, err := readFrame(bytes.NewReader(raw))
		if err == nil {
			_, err = decodeBody(body)
		}
		if !errors.Is(err, errFrame) {
			t.Errorf("%s: %v", e.Reason, err)
		}
	}
	if n == 0 {
		t.Fatal("no invalid frames")
	}
}

func TestFramingBytes(t *testing.T) {
	for _, e := range loadGolden[[]struct {
		Name, Payload string
		FrameHex      string `json:"frame_hex"`
	}](t, "framing.json") {
		want, _ := hex.DecodeString(e.FrameHex)
		got, err := encodeFrame(json.RawMessage(e.Payload))
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("%s: %x, %v", e.Name, got, err)
		}
		if body, err := readFrame(bytes.NewReader(want)); err != nil || string(body) != e.Payload {
			t.Errorf("%s: read %q, %v", e.Name, body, err)
		}
	}
}
