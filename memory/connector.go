package memory

import (
	"context"
	"errors"
	"math/big"
	"slices"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/perkbridge/connector-go/connector"
)

// Faults make a [Connector] wrong in the ways real connectors are.
type Faults struct {
	// RejectButLive maps a 5xx to Rejected although the order went through.
	RejectButLive bool
	// WrongExecution answers Filled with an execution the venue does not have.
	WrongExecution bool
	// HangPlace blocks Place this long and ignores its context.
	HangPlace time.Duration
	// LoseAnswer panics after the order went through, as a lost connection does.
	LoseAnswer bool
	// DropReference does not write the reference into the venue's field.
	DropReference bool
	// ShallowFind makes Find report that it only reaches back to this time.
	ShallowFind time.Time
}

// Connector is a complete connector over a [Venue]. A real one replaces the
// calls to the venue and keeps the structure.
type Connector struct {
	venue  *Venue
	faults Faults

	mu    sync.Mutex
	state connector.SessionState
}

var (
	_ connector.Connector          = (*Connector)(nil)
	_ connector.BarsProvider       = (*Connector)(nil)
	_ connector.BalanceOpsProvider = (*Connector)(nil)
	_ connector.ScheduleProvider   = (*Connector)(nil)
	_ connector.Modifier           = (*Connector)(nil)
)

// Login and Server of the account that every [Connector] reports.
const (
	Login  = "100001"
	Server = "memory.venue.example"
)

// New returns a connector over v; the zero Faults is an honest one.
func New(v *Venue, f Faults) *Connector {
	return &Connector{venue: v, faults: f, state: connector.Restarting}
}

func (c *Connector) set(s connector.SessionState) connector.Session {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state = s
	return connector.Session{State: s}
}

// Connect accepts every login.
func (c *Connector) Connect(context.Context, connector.Env) (connector.Session, error) {
	return c.set(connector.Connected), nil
}

// Session reports the state that Connect and Disconnect set.
func (c *Connector) Session(context.Context) (connector.Session, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return connector.Session{State: c.state}, nil
}

// Disconnect may be called at any time.
func (c *Connector) Disconnect(context.Context) error {
	c.set(connector.Restarting)
	return nil
}

// Account is a demo account.
func (c *Connector) Account(context.Context) (connector.Account, error) {
	return connector.Account{Login: Login, Server: Server, TradeMode: connector.Demo, Currency: "USD",
		Balance: c.venue.balance, Equity: c.venue.balance, TradingAllowed: true, ServerTime: time.Now()}, nil
}

var (
	minVolume    = connector.MustDecimal("0.01")
	maxVolume    = connector.MustDecimal("100")
	tickSize     = connector.MustDecimal("0.00001")
	contractSize = connector.MustDecimal("100000")
)

// Symbols lists every symbol that has a quote.
func (c *Connector) Symbols(context.Context) ([]connector.SymbolSpec, error) {
	c.venue.mu.Lock()
	defer c.venue.mu.Unlock()
	var out []connector.SymbolSpec
	for _, s := range c.venue.symbols {
		out = append(out, connector.SymbolSpec{Name: s, VolumeMin: minVolume, VolumeMax: maxVolume, VolumeStep: minVolume,
			TickSize: tickSize, Digits: 5, TradeDirections: connector.Both, ContractSize: &contractSize})
	}
	return out, nil
}

// Quotes fails on an unknown symbol. The time of a quote is the time of its
// last price change, never of this call: an unchanged price keeps its time.
// Over a real broker, pass on the broker's own time of the last tick, or when
// it gives none the moment you received the last update that changed bid or
// ask. A connector that stamps the time of the call can never look stale.
func (c *Connector) Quotes(_ context.Context, symbols []string) ([]connector.Quote, error) {
	c.venue.mu.Lock()
	defer c.venue.mu.Unlock()
	var out []connector.Quote
	for _, s := range symbols {
		q, known := c.venue.quotes[s]
		if !known {
			return nil, ErrUnknownSymbol
		}
		out = append(out, connector.Quote{Symbol: s, Bid: q.bid, Ask: q.ask, Time: q.at, DataQuality: connector.Fresh})
	}
	return out, nil
}

// Bars returns flat bars at the current bid, as the venue keeps no prices:
// every completed bar that opens in the window, at most the last 1000.
func (c *Connector) Bars(_ context.Context, symbol string, tf connector.Timeframe, start, end time.Time) ([]connector.Bar, error) {
	c.venue.mu.Lock()
	q, known := c.venue.quotes[symbol]
	c.venue.mu.Unlock()
	if !known {
		return nil, ErrUnknownSymbol
	}
	step, now := tf.Duration(), time.Now()
	last := end
	if now.Before(last) {
		last = now
	}
	var out []connector.Bar
	for t := last.UTC().Truncate(step); !t.Before(start) && len(out) < 1000; t = t.Add(-step) {
		if t.Before(end) && !t.Add(step).After(now) {
			out = append(out, connector.Bar{Time: t, Open: q.bid, High: q.bid, Low: q.bid, Close: q.bid, Volume: connector.DecimalFromInt(1)})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Time.Before(out[j].Time) })
	return out, nil
}

// Positions returns the open positions.
func (c *Connector) Positions(context.Context) ([]connector.Position, error) {
	return c.venue.Positions(), nil
}

// Orders returns the resting orders.
func (c *Connector) Orders(context.Context) (connector.Book, error) {
	b := connector.Book{Complete: true}
	for _, o := range c.venue.Orders() {
		if o.State != connector.StateWorking {
			continue
		}
		p := connector.PendingOrder{ID: o.ID, Symbol: o.Symbol, Side: o.Side, Kind: o.Kind, Volume: o.Volume,
			StopPrice: o.StopPrice, SL: o.SL, TP: o.TP, TIF: o.TIF, ExpiresAt: o.ExpiresAt, CreatedAt: o.Created, Reference: o.Reference}
		if o.Price != nil {
			p.Price = *o.Price
		}
		b.Orders = append(b.Orders, p)
	}
	return b, nil
}

// dealsPage is the most deals in one page.
const dealsPage = 500

// Deals uses the number of deals read so far as its cursor.
func (c *Connector) Deals(_ context.Context, since time.Time, cursor string) (connector.DealPage, error) {
	all, from := c.venue.Deals(), 0
	if cursor != "" {
		n, err := strconv.Atoi(cursor)
		if err != nil || n < 0 || n > len(all) {
			return connector.DealPage{}, errors.New("unknown cursor")
		}
		from = n
	}
	to := min(from+dealsPage, len(all))
	page := connector.DealPage{HasMore: to < len(all), NextCursor: strconv.Itoa(to), HistoryFrom: c.venue.started}
	for _, d := range all[from:to] {
		if !d.Time.Before(since) {
			page.Deals = append(page.Deals, d)
		}
	}
	return page, nil
}

// BalanceOps has nothing to report: the balance never moves.
func (c *Connector) BalanceOps(context.Context, time.Time) (connector.BalanceOps, error) {
	return connector.BalanceOps{Source: connector.SourceTerminal, Complete: true, CoveredFrom: c.venue.started}, nil
}

// Schedule answers forex hours for the symbols it has: Sunday to Friday
// 17:00 New York.
func (c *Connector) Schedule(_ context.Context, symbols []string) ([]connector.SymbolSchedule, error) {
	week, err := connector.WeekUTC(time.Now(), "America/New_York", connector.Hours{Opens: "sun 17:00", Closes: "fri 17:00"})
	if err != nil {
		return nil, err
	}
	specs, err := c.Symbols(context.Background())
	if err != nil {
		return nil, err
	}
	var out []connector.SymbolSchedule
	for _, s := range specs {
		if slices.Contains(symbols, s.Name) && len(s.Name) == 6 {
			out = append(out, connector.SymbolSchedule{Symbol: s.Name, BaseCurrency: s.Name[:3], ProfitCurrency: s.Name[3:], Sessions: &week})
		}
	}
	return out, nil
}

// Find searches by the client order id.
func (c *Connector) Find(_ context.Context, reference string, _ time.Time) (connector.Found, error) {
	f := connector.Found{CoveredFrom: c.venue.started}
	if !c.faults.ShallowFind.IsZero() {
		f.CoveredFrom = c.faults.ShallowFind
	}
	for _, o := range c.venue.Orders() {
		if o.Reference != reference {
			continue
		}
		found := connector.FoundOrder{ID: o.ID, Reference: reference, State: o.State, Executions: o.Executions}
		if len(o.Executions) > 0 {
			found.PositionIDs = []string{o.PositionID}
		}
		f.Orders = append(f.Orders, found)
	}
	return f, nil
}

// Place shows the outcomes: Rejected only when the broker surely has no
// order, Filled only from its executions, everything else Uncertain.
func (c *Connector) Place(_ context.Context, r connector.OrderRequest) connector.Outcome {
	time.Sleep(c.faults.HangPlace)
	if !validVolume(r.Volume) {
		return connector.Rejected(connector.InvalidVolume, "the volume must be 0.01 to 100 in steps of 0.01")
	}
	reference := r.Reference
	if c.faults.DropReference {
		reference = ""
	}
	o, err := c.venue.Submit(r, reference)
	switch {
	case errors.Is(err, ErrUnknownSymbol):
		return connector.Rejected(connector.SymbolDisabled, err.Error())
	case err != nil: // the venue refuses before it makes an order
		return connector.Rejected(connector.RejectOther, err.Error())
	case c.faults.RejectButLive:
		return connector.Rejected(connector.RejectOther, "HTTP 503 from the broker (mapped to rejected: wrong)")
	case c.faults.LoseAnswer:
		panic("connection dropped after the order was sent")
	case c.faults.WrongExecution:
		return connector.Filled(o.ID, []connector.Execution{{ID: "X-0", Volume: r.Volume, Price: connector.DecimalFromInt(1), Time: time.Now()}}, "P-0")
	case o.State == connector.StateFilled:
		return connector.Filled(o.ID, o.Executions, o.PositionID)
	}
	return connector.Uncertain("accepted, " + string(o.State))
}

// validVolume checks the limits that Symbols reports.
func validVolume(v connector.Decimal) bool {
	steps := new(big.Rat).Quo(v.Rat(), minVolume.Rat())
	return v.Cmp(minVolume) >= 0 && v.Cmp(maxVolume) <= 0 && steps.IsInt()
}

// Modify changes the stops of a position, or the prices and stops of a working
// order.
func (c *Connector) Modify(_ context.Context, r connector.ModifyRequest) connector.Outcome {
	if r.TargetKind == connector.TargetOrder {
		if c.venue.ChangeOrder(r) {
			return connector.Uncertain("modified; confirm by reading the book")
		}
		return connector.Rejected(connector.RejectOther, "no such working order")
	}
	for _, p := range c.venue.Positions() {
		if p.ID != r.TargetID {
			continue
		}
		sl, tp := change(p.SL, r.SL, r.ClearSL), change(p.TP, r.TP, r.ClearTP)
		if !c.venue.SetStops(p.ID, sl, tp) {
			break
		}
		return connector.Uncertain("modified; confirm by reading the position")
	}
	return connector.Rejected(connector.RejectOther, "no such position")
}

func change(old, to *connector.Decimal, clear bool) *connector.Decimal {
	switch {
	case clear:
		return nil
	case to != nil:
		return to
	}
	return old
}

// Cancel answers Uncertain for a cancelled order: there is no fill to report,
// and the platform reads the book itself.
func (c *Connector) Cancel(_ context.Context, r connector.CancelRequest) connector.Outcome {
	if c.venue.Cancel(r.OrderID) {
		return connector.Uncertain("cancelled; confirm by reading the book")
	}
	return connector.Rejected(connector.RejectOther, "no such working order")
}

// Close never opens or reverses a position.
func (c *Connector) Close(_ context.Context, r connector.CloseRequest) connector.Outcome {
	if !validVolume(r.Volume) {
		return connector.Rejected(connector.InvalidVolume, "the volume must be 0.01 to 100 in steps of 0.01")
	}
	o, err := c.venue.Close(r, r.Reference)
	if err != nil {
		return connector.Rejected(connector.InvalidVolume, err.Error())
	}
	return connector.Filled(o.ID, o.Executions, o.PositionID)
}
