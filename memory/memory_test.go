package memory

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/perkbridge/connector-go/connector"
)

var ctx = context.Background()

func d(s string) connector.Decimal { return connector.MustDecimal(s) }

func order(ref string, side connector.Side, volume string) connector.OrderRequest {
	return connector.OrderRequest{Reference: ref, Symbol: "EURUSD", Side: side, Kind: connector.Market, Volume: d(volume), TIF: connector.IOC}
}

func filled(t *testing.T, o connector.Outcome) {
	t.Helper()
	if o.Status() != "filled" {
		t.Fatalf("%s: %s", o.Status(), o.Text())
	}
}

func TestOpenPartCloseAndClose(t *testing.T) {
	v := NewVenue(Options{})
	c := New(v, Faults{})
	filled(t, c.Place(ctx, order("nile-1", connector.Buy, "0.30")))
	p := v.Positions()[0]
	if p.Price.String() != "1.08502" || p.Reference != "nile-1" {
		t.Fatalf("a buy fills at the ask: %+v", p)
	}
	closing := connector.CloseRequest{Reference: "nile-2", PositionID: p.ID, Symbol: "EURUSD", Side: connector.Buy, Volume: d("0.10")}
	filled(t, c.Close(ctx, closing))
	if left := v.Positions()[0].Volume; !left.Equal(d("0.20")) {
		t.Fatal(left)
	}
	for name, bad := range map[string]connector.CloseRequest{
		"too much":     {PositionID: p.ID, Symbol: "EURUSD", Side: connector.Buy, Volume: d("0.21")},
		"other side":   {PositionID: p.ID, Symbol: "EURUSD", Side: connector.Sell, Volume: d("0.10")},
		"not there":    {PositionID: "P-99", Symbol: "EURUSD", Side: connector.Buy, Volume: d("0.10")},
		"no id at all": {Symbol: "EURUSD", Side: connector.Buy, Volume: d("0.10")},
	} {
		if o := c.Close(ctx, bad); o.Status() != "rejected" {
			t.Errorf("%s: %s", name, o.Status())
		}
	}
	closing.Reference, closing.Volume = "nile-3", d("0.20")
	filled(t, c.Close(ctx, closing))
	if len(v.Positions()) != 0 {
		t.Fatal("still open")
	}
	page, err := c.Deals(ctx, time.Time{}, "")
	if err != nil || len(page.Deals) != 3 || page.HasMore {
		t.Fatalf("%+v, %v", page, err)
	}
	for i, want := range []connector.DealEntry{connector.EntryIn, connector.EntryOut, connector.EntryOut} {
		if x := page.Deals[i]; x.Entry != want || x.PositionID != p.ID || (i > 0) != (x.Side == connector.Sell) {
			t.Errorf("deal %d: %+v", i, x)
		}
	}
	if page, err = c.Deals(ctx, time.Time{}, page.NextCursor); err != nil || len(page.Deals) != 0 {
		t.Fatalf("the cursor does not go on: %+v, %v", page, err)
	}
	if _, err = c.Deals(ctx, time.Time{}, "99"); err == nil {
		t.Fatal("a cursor from elsewhere")
	}
}

func TestNetting(t *testing.T) {
	v := NewVenue(Options{Netting: true})
	c := New(v, Faults{})
	step := func(side connector.Side, volume string, wantSide connector.Side, want string, entry connector.DealEntry) {
		t.Helper()
		filled(t, c.Place(ctx, order("nile-1", side, volume)))
		ps, ds := v.Positions(), v.Deals()
		if len(ps) != 1 || ps[0].ID != "EURUSD" || ps[0].Side != wantSide || !ps[0].Volume.Equal(d(want)) || ds[len(ds)-1].Entry != entry {
			t.Fatalf("%+v %v", ps, ds[len(ds)-1].Entry)
		}
	}
	step(connector.Buy, "0.10", connector.Buy, "0.10", connector.EntryIn)
	v.SetQuote("EURUSD", d("1.08510"), d("1.08522"))
	step(connector.Buy, "0.10", connector.Buy, "0.20", connector.EntryIn)
	if p := v.Positions()[0].Price; !p.Equal(d("1.08512")) {
		t.Fatalf("average price %s", p)
	}
	step(connector.Sell, "0.05", connector.Buy, "0.15", connector.EntryOut)
	step(connector.Sell, "0.25", connector.Sell, "0.10", connector.EntryInOut)
	filled(t, c.Close(ctx, connector.CloseRequest{Reference: "nile-2", Symbol: "EURUSD", Side: connector.Sell, Volume: d("0.10")}))
	if len(v.Positions()) != 0 {
		t.Fatal("still open")
	}
}

func TestPendingOrdersAndStops(t *testing.T) {
	v := NewVenue(Options{})
	c := New(v, Faults{})
	limit := order("nile-1", connector.Buy, "0.10")
	limit.Kind, limit.Price, limit.TIF = connector.Limit, connector.PtrDecimal(d("1.05")), connector.GTC
	if o := c.Place(ctx, limit); o.Status() != "uncertain" {
		t.Fatalf("working is not filled: %s", o.Status())
	}
	b, _ := c.Orders(ctx)
	if len(b.Orders) != 1 || !b.Complete || b.Orders[0].Price.String() != "1.05" {
		t.Fatalf("%+v", b)
	}
	id := b.Orders[0].ID
	if o := c.Cancel(ctx, connector.CancelRequest{OrderID: id}); o.Status() != "uncertain" {
		t.Fatal(o.Status())
	}
	if o := c.Cancel(ctx, connector.CancelRequest{OrderID: id}); o.Status() != "rejected" {
		t.Fatal(o.Status())
	}
	if b, _ = c.Orders(ctx); len(b.Orders) != 0 {
		t.Fatal("still in the book")
	}
	if f, _ := c.Find(ctx, "nile-1", time.Time{}); len(f.Orders) != 1 || f.Orders[0].State != connector.StateCancelled || f.Orders[0].PositionIDs != nil {
		t.Fatalf("%+v", f)
	}

	with := order("nile-2", connector.Buy, "0.10")
	with.SL, with.TP = connector.PtrDecimal(d("1.07")), connector.PtrDecimal(d("1.10"))
	filled(t, c.Place(ctx, with))
	p := v.Positions()[0]
	c.Modify(ctx, connector.ModifyRequest{TargetKind: connector.TargetPosition, TargetID: p.ID, SL: connector.PtrDecimal(d("1.08")), ClearTP: true})
	if p = v.Positions()[0]; p.SL.String() != "1.08" || p.TP != nil {
		t.Fatalf("%+v", p)
	}
	for _, r := range []connector.ModifyRequest{{TargetKind: connector.TargetPosition, TargetID: "P-9"}, {TargetKind: connector.TargetOrder, TargetID: p.ID}} {
		if o := c.Modify(ctx, r); o.Status() != "rejected" {
			t.Errorf("%+v: %s", r, o.Status())
		}
	}
}

func TestRestingOrdersKeepEveryField(t *testing.T) {
	v := NewVenue(Options{})
	c := New(v, Faults{})
	r := order("nile-1", connector.Buy, "0.10")
	r.Kind, r.Price, r.StopPrice = connector.StopLimit, connector.PtrDecimal(d("1.10")), connector.PtrDecimal(d("1.09"))
	r.SL, r.TP, r.TIF, r.ExpiresAt = connector.PtrDecimal(d("1.05")), connector.PtrDecimal(d("1.20")), connector.GTD, time.Now().Add(time.Hour)
	c.Place(ctx, r)
	b, _ := c.Orders(ctx)
	if len(b.Orders) != 1 {
		t.Fatalf("%+v", b)
	}
	if o := b.Orders[0]; o.StopPrice.String() != "1.09" || o.SL.String() != "1.05" || o.TP.String() != "1.20" || o.TIF != connector.GTD || !o.ExpiresAt.Equal(r.ExpiresAt) {
		t.Fatalf("%+v", o)
	}

	for ref, change := range map[string]func(*connector.OrderRequest){
		"expired":   func(r *connector.OrderRequest) { r.ExpiresAt = time.Now().Add(-time.Second) },
		"cancelled": func(r *connector.OrderRequest) { r.TIF, r.ExpiresAt = connector.IOC, time.Time{} },
	} {
		again := r
		again.Reference = ref
		change(&again)
		if o := c.Place(ctx, again); o.Status() != "uncertain" {
			t.Errorf("%s: %s", ref, o.Status())
		}
		if f, _ := c.Find(ctx, ref, time.Time{}); len(f.Orders) != 1 || string(f.Orders[0].State) != ref {
			t.Errorf("%s: %+v", ref, f)
		}
	}
	if b, _ = c.Orders(ctx); len(b.Orders) != 1 {
		t.Fatalf("%+v", b)
	}
}

func TestARestingOrderChangesAndFills(t *testing.T) {
	v := NewVenue(Options{})
	c := New(v, Faults{})
	r := order("nile-1", connector.Buy, "0.10")
	r.Kind, r.Price, r.StopPrice, r.TIF = connector.StopLimit, connector.PtrDecimal(d("1.10")), connector.PtrDecimal(d("1.09")), connector.GTC
	r.SL = connector.PtrDecimal(d("1.05"))
	c.Place(ctx, r)
	id := v.Orders()[0].ID
	m := connector.ModifyRequest{TargetKind: connector.TargetOrder, TargetID: id, Price: connector.PtrDecimal(d("1.11")), ClearSL: true, TP: connector.PtrDecimal(d("1.20"))}
	if o := c.Modify(ctx, m); o.Status() != "uncertain" {
		t.Fatal(o.Status())
	}
	b, _ := c.Orders(ctx)
	if o := b.Orders[0]; o.Price.String() != "1.11" || o.StopPrice.String() != "1.09" || o.SL != nil || o.TP.String() != "1.20" {
		t.Fatalf("%+v", o)
	}
	if !v.FillOrder(id) || v.FillOrder(id) {
		t.Fatal("an order fills once")
	}
	if b, _ = c.Orders(ctx); len(b.Orders) != 0 {
		t.Fatalf("%+v", b)
	}
	p := v.Positions()
	if len(p) != 1 || p[0].Price.String() != "1.11" || p[0].SL != nil || p[0].TP.String() != "1.20" || p[0].Reference != "nile-1" {
		t.Fatalf("%+v", p)
	}
	if f, _ := c.Find(ctx, "nile-1", time.Time{}); f.Orders[0].State != connector.StateFilled || f.Orders[0].PositionIDs[0] != p[0].ID {
		t.Fatalf("%+v", f)
	}
	if o := c.Modify(ctx, m); o.Status() != "rejected" {
		t.Fatal(o.Status())
	}
}

func TestNettingStops(t *testing.T) {
	v := NewVenue(Options{Netting: true})
	c := New(v, Faults{})
	filled(t, c.Place(ctx, order("nile-1", connector.Buy, "0.10")))
	add := order("nile-2", connector.Buy, "0.10")
	add.SL = connector.PtrDecimal(d("1.07"))
	filled(t, c.Place(ctx, add))
	if p := v.Positions()[0]; p.SL == nil || p.SL.String() != "1.07" || p.Volume.Cmp(d("0.2")) != 0 {
		t.Fatalf("the stop of the added order was lost: %+v", p)
	}
	add.Reference, add.Side = "nile-3", connector.Sell
	if o := c.Place(ctx, add); o.Status() != "rejected" || len(v.Orders()) != 2 {
		t.Fatalf("a reducing order with a stop: %s, %d orders", o.Status(), len(v.Orders()))
	}
}

func TestRejectionsReachNoVenue(t *testing.T) {
	v := NewVenue(Options{})
	c := New(v, Faults{})
	unknown := order("nile-1", connector.Buy, "0.10")
	unknown.Symbol = "NOSUCH"
	for _, r := range []connector.OrderRequest{unknown, order("nile-1", connector.Buy, "0.001"), order("nile-1", connector.Buy, "101"), order("nile-1", connector.Buy, "0.015")} {
		if o := c.Place(ctx, r); o.Status() != "rejected" {
			t.Errorf("%+v: %s", r, o.Status())
		}
	}
	if len(v.Orders()) != 0 {
		t.Fatal("an order was made")
	}
}

func TestBars(t *testing.T) {
	c := New(NewVenue(Options{}), Faults{})
	end := time.Now().Add(time.Hour)
	bars, err := c.Bars(ctx, "EURUSD", connector.H1, end.Add(-6*time.Hour), end)
	if err != nil || len(bars) < 4 || len(bars) > 5 {
		t.Fatalf("%d bars, %v", len(bars), err)
	}
	for i, b := range bars {
		if b.Time.Truncate(time.Hour) != b.Time || b.Time.Add(time.Hour).After(time.Now()) || (i > 0 && !b.Time.After(bars[i-1].Time)) {
			t.Errorf("bar %d at %v", i, b.Time)
		}
	}
	if _, err := c.Bars(ctx, "NOSUCH", connector.H1, end, end); err == nil {
		t.Error("unknown symbol")
	}
}

// client is the platform's end of the channel.
type client struct {
	t    *testing.T
	conn net.Conn
	id   int
}

func serve(t *testing.T, c connector.Connector) *client {
	ours, theirs := net.Pipe()
	done := make(chan error, 1)
	go func() { done <- connector.ServeConn(theirs, c, connector.Params{}, connector.Credentials{}) }()
	t.Cleanup(func() {
		_ = ours.Close()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return &client{t: t, conn: ours}
}

func (c *client) call(method, args string) map[string]any {
	c.t.Helper()
	c.id++
	body, err := json.Marshal(map[string]any{"id": c.id, "method": method, "deadline_ms": 5000, "args": json.RawMessage(args)})
	if err != nil {
		c.t.Fatal(err)
	}
	_ = c.conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := c.conn.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(body))), body...)); err != nil {
		c.t.Fatal(err)
	}
	var head [4]byte
	if _, err := io.ReadFull(c.conn, head[:]); err != nil {
		c.t.Fatal(err)
	}
	body = make([]byte, binary.BigEndian.Uint32(head[:]))
	if _, err := io.ReadFull(c.conn, body); err != nil {
		c.t.Fatal(err)
	}
	var res struct {
		Result map[string]any
		Error  any
	}
	if err := json.Unmarshal(body, &res); err != nil || res.Error != nil {
		c.t.Fatalf("%s: %s", method, body)
	}
	return res.Result
}

// Every answer of the reference connector is one the channel accepts.
func TestEveryMethodOverTheChannel(t *testing.T) {
	c := serve(t, New(NewVenue(Options{}), Faults{}))
	place := `{"reference":"nile-1","symbol":"EURUSD","side":"buy","kind":"market","volume":"0.10","tif":"ioc","sl":"1.05"}`
	since := time.Now().Add(-3 * time.Hour).UTC().Format(time.RFC3339)
	id := ""
	for _, step := range []struct{ method, args, want string }{
		{"describe", "{}", `"modify"`},
		{"connect", `{"rate_budget_per_second":5}`, "connected"},
		{"session", "{}", "connected"},
		{"account", "{}", `"login":"100001"`},
		{"symbols", "{}", "GBPUSD"},
		{"quotes", `{"symbols":["EURUSD"]}`, "1.08502"},
		{"bars", `{"symbol":"EURUSD","timeframe":"H1","start":"` + since + `","end":"` + time.Now().UTC().Format(time.RFC3339) + `"}`, "open"},
		{"place", place, "filled"},
		{"positions", "{}", "nile-1"},
		{"place", strings.Replace(strings.Replace(place, "market", "limit", 1), `"ioc"`, `"gtc","price":"1.01"`, 1), "working"},
		{"orders", "{}", `"price":"1.01"`},
		{"modify", `{"reference":"nile-2","target":{"kind":"position","id":"$"},"sl":null}`, "modified"},
		{"close", `{"reference":"nile-3","symbol":"EURUSD","side":"buy","volume":"0.10","position_id":"$"}`, "filled"},
		{"deals", `{"since":"` + since + `"}`, `"entry":"out"`},
		{"balance_ops", `{"since":"` + since + `"}`, "terminal"},
		{"schedule", `{"symbols":["GBPUSD","NOPE"]}`, `"profit_currency":"USD"`},
		{"find", `{"reference":"nile-3","since":"` + since + `"}`, "position_ids"},
		{"disconnect", "{}", ""},
	} {
		res := c.call(step.method, strings.ReplaceAll(step.args, "$", id))
		b, _ := json.Marshal(res)
		if !strings.Contains(string(b), step.want) {
			t.Fatalf("%s: %s", step.method, b)
		}
		if step.method == "positions" {
			id = res["items"].([]any)[0].(map[string]any)["id"].(string)
		}
	}
}

func TestFaults(t *testing.T) {
	const place = `{"reference":"nile-1","symbol":"EURUSD","side":"buy","kind":"market","volume":"0.10","tif":"ioc"}`
	for name, tc := range map[string]struct {
		f      Faults
		status string
		found  int
	}{
		"honest":          {Faults{}, "filled", 1},
		"reject but live": {Faults{RejectButLive: true}, "rejected", 1},
		"wrong execution": {Faults{WrongExecution: true}, "filled", 1},
		"lose the answer": {Faults{LoseAnswer: true}, "uncertain", 1},
		"drop reference":  {Faults{DropReference: true}, "filled", 0},
		"slow":            {Faults{HangPlace: 10 * time.Millisecond}, "filled", 1},
	} {
		v := NewVenue(Options{})
		res := serve(t, New(v, tc.f)).call("place", place)
		f, _ := New(v, tc.f).Find(ctx, "nile-1", time.Time{})
		if res["status"] != tc.status || len(f.Orders) != tc.found || len(v.Orders()) != 1 {
			t.Errorf("%s: %v, found %d", name, res, len(f.Orders))
		}
		if name == "wrong execution" && res["executions"].([]any)[0].(map[string]any)["id"] == f.Orders[0].Executions[0].ID {
			t.Error("the execution is the venue's")
		}
	}
	shallow := time.Now().Add(-time.Minute)
	if f, _ := New(NewVenue(Options{}), Faults{ShallowFind: shallow}).Find(ctx, "x", time.Time{}); !f.CoveredFrom.Equal(shallow) {
		t.Error(f.CoveredFrom)
	}
}

func TestAQuoteKeepsTheTimeOfItsLastPriceChange(t *testing.T) {
	v := NewVenue(Options{})
	c := New(v, Faults{})
	read := func(s string) time.Time {
		qs, err := c.Quotes(context.Background(), []string{s})
		if err != nil || len(qs) != 1 {
			t.Fatal(qs, err)
		}
		return qs[0].Time
	}
	first := read("EURUSD")
	time.Sleep(20 * time.Millisecond)
	if again := read("EURUSD"); !again.Equal(first) {
		t.Fatalf("an unchanged price moved its time from %s to %s", first, again)
	}
	v.SetQuote("EURUSD", d("1.08490"), d("1.08502")) // the same price again is not a change
	if again := read("EURUSD"); !again.Equal(first) {
		t.Fatalf("the same price moved the time to %s", again)
	}
	v.SetQuote("EURUSD", d("1.08510"), d("1.08522"))
	if moved := read("EURUSD"); !moved.After(first) {
		t.Fatalf("a changed price kept the time %s", moved)
	}
	if other := read("GBPUSD"); !other.Equal(first) && other.After(first.Add(time.Second)) {
		t.Fatalf("another symbol's time moved: %s", other)
	}
}
