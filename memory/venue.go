// Package memory is an in-memory broker, and a complete reference connector
// on top of it with fault modes. Both are for tests: [Venue] lets you try the
// interface without a broker, [Connector] shows the structure of a real one,
// and [Faults] makes it wrong on purpose, as PerkBridge does to prove that
// the platform never takes a connector's word alone.
package memory

import (
	"errors"
	"fmt"
	"math/big"
	"sync"
	"time"

	"github.com/perkbridge/connector-go/connector"
)

// Errors of the Venue.
var (
	ErrUnknownSymbol = errors.New("unknown symbol")
	ErrNoPosition    = errors.New("no such position, or the volume is too large")
	ErrStops         = errors.New("an order that only reduces a position takes no stops")
)

// Order is an order as the Venue keeps it.
type Order struct {
	ID         string
	Reference  string // the client order id, "" when none was given
	Symbol     string
	Side       connector.Side
	Kind       connector.OrderKind
	Volume     connector.Decimal
	Price      *connector.Decimal
	StopPrice  *connector.Decimal
	SL         *connector.Decimal
	TP         *connector.Decimal
	TIF        connector.TimeInForce
	ExpiresAt  time.Time // with GTD
	State      connector.OrderState
	Created    time.Time
	Executions []connector.Execution
	PositionID string // the position the execution changed
}

// Options of a Venue; the zero value is a hedging broker with a balance of
// 10000 that starts now.
type Options struct {
	Netting bool              // one position per symbol, whose id is the symbol
	Balance connector.Decimal // 10000 when zero
	Started time.Time         // the start of the venue's history
}

// Venue is a tiny broker: market orders fill at once, other orders rest until
// they are cancelled, they expire (Day after 24 hours) or you call FillOrder:
// quotes never fill them, so one with IOC or FOK is cancelled at once. It is safe for concurrent use.
type Venue struct {
	netting bool
	balance connector.Decimal
	started time.Time

	mu        sync.Mutex
	lastID    int
	symbols   []string // in the order they were added
	quotes    map[string]quote
	orders    []*Order
	positions []connector.Position
	deals     []connector.Deal
}

// quote is a price and the time it last changed (a quote's time is that of its
// last change, never of the call).
type quote struct {
	bid, ask connector.Decimal
	at       time.Time
}

// NewVenue returns a Venue that trades EURUSD and GBPUSD.
func NewVenue(o Options) *Venue {
	if o.Balance.IsZero() {
		o.Balance = connector.DecimalFromInt(10000)
	}
	if o.Started.IsZero() {
		o.Started = time.Now()
	}
	v := &Venue{netting: o.Netting, balance: o.Balance, started: o.Started, quotes: map[string]quote{}}
	v.SetQuote("EURUSD", connector.MustDecimal("1.08490"), connector.MustDecimal("1.08502"))
	v.SetQuote("GBPUSD", connector.MustDecimal("1.27010"), connector.MustDecimal("1.27025"))
	return v
}

// SetQuote sets a symbol's price, and adds the symbol when it is new.
func (v *Venue) SetQuote(symbol string, bid, ask connector.Decimal) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if _, known := v.quotes[symbol]; !known {
		v.symbols = append(v.symbols, symbol)
	}
	if old, known := v.quotes[symbol]; known && old.bid.Equal(bid) && old.ask.Equal(ask) {
		return // the same price again is not a change
	}
	v.quotes[symbol] = quote{bid, ask, time.Now()}
}

// Submit accepts an order and stores reference as its client order id.
func (v *Venue) Submit(r connector.OrderRequest, reference string) (Order, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	q, known := v.quotes[r.Symbol]
	if !known {
		return Order{}, fmt.Errorf("%w %s", ErrUnknownSymbol, r.Symbol)
	}
	if i := v.position(r.Symbol); v.netting && r.Kind == connector.Market && i >= 0 && v.positions[i].Side != r.Side &&
		r.Volume.Cmp(v.positions[i].Volume) <= 0 && (r.SL != nil || r.TP != nil) {
		return Order{}, ErrStops
	}
	o := v.newOrder(Order{Reference: reference, Symbol: r.Symbol, Side: r.Side, Kind: r.Kind, Volume: r.Volume,
		Price: r.Price, StopPrice: r.StopPrice, SL: r.SL, TP: r.TP, TIF: r.TIF, ExpiresAt: r.ExpiresAt})
	switch {
	case r.Kind == connector.Market:
		x := v.execute(o, q)
		o.PositionID = v.open(o, x, r.SL, r.TP)
	case r.TIF == connector.IOC || r.TIF == connector.FOK:
		o.State = connector.StateCancelled
	case r.TIF == connector.Day:
		o.ExpiresAt = o.Created.Add(24 * time.Hour)
	}
	return o.copy(), nil
}

// Close closes volume of a position; the order it makes goes the other way.
func (v *Venue) Close(r connector.CloseRequest, reference string) (Order, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	id := r.PositionID
	if id == "" {
		id = r.Symbol
	}
	i := v.position(id)
	if i < 0 || v.positions[i].Side != r.Side || r.Volume.Cmp(v.positions[i].Volume) > 0 {
		return Order{}, ErrNoPosition
	}
	p := v.positions[i]
	o := v.newOrder(Order{Reference: reference, Symbol: p.Symbol, Side: opposite(p.Side), Kind: connector.Market, Volume: r.Volume})
	x := v.execute(o, v.quotes[p.Symbol])
	o.PositionID = id
	v.reduce(i, r.Volume)
	v.deal(o, x, connector.EntryOut)
	return o.copy(), nil
}

// Cancel cancels a working order and reports whether there was one.
func (v *Venue) Cancel(orderID string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	o := v.working(orderID)
	if o == nil {
		return false
	}
	o.State = connector.StateCancelled
	return true
}

// FillOrder executes a working order at its own price, as if the market had
// reached it, and reports whether there was one.
func (v *Venue) FillOrder(orderID string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	o := v.working(orderID)
	if o == nil || o.Price == nil {
		return false
	}
	x := v.execute(o, quote{bid: *o.Price, ask: *o.Price})
	o.PositionID = v.open(o, x, o.SL, o.TP)
	return true
}

// ChangeOrder changes the prices and stops of a working order and reports
// whether there was one.
func (v *Venue) ChangeOrder(r connector.ModifyRequest) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	o := v.working(r.TargetID)
	if o == nil {
		return false
	}
	o.Price, o.StopPrice = change(o.Price, r.Price, false), change(o.StopPrice, r.StopPrice, false)
	o.SL, o.TP = change(o.SL, r.SL, r.ClearSL), change(o.TP, r.TP, r.ClearTP)
	return true
}

// SetStops changes a position's stops and reports whether there is one.
func (v *Venue) SetStops(positionID string, sl, tp *connector.Decimal) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	i := v.position(positionID)
	if i < 0 {
		return false
	}
	v.positions[i].SL, v.positions[i].TP = sl, tp
	return true
}

// Orders returns every order, also the finished ones, oldest first.
func (v *Venue) Orders() []Order {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.expire()
	out := make([]Order, len(v.orders))
	for i, o := range v.orders {
		out[i] = o.copy()
	}
	return out
}

// Positions returns the open positions, oldest first.
func (v *Venue) Positions() []connector.Position {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]connector.Position{}, v.positions...)
}

// Deals returns every deal, oldest first.
func (v *Venue) Deals() []connector.Deal {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]connector.Deal{}, v.deals...)
}

func (o *Order) copy() Order {
	c := *o
	c.Executions = append([]connector.Execution(nil), o.Executions...)
	return c
}

func opposite(s connector.Side) connector.Side {
	if s == connector.Buy {
		return connector.Sell
	}
	return connector.Buy
}

// The methods below need v.mu.

func (v *Venue) next(prefix string) string {
	v.lastID++
	return fmt.Sprintf("%s-%d", prefix, v.lastID)
}

func (v *Venue) position(id string) int {
	for i := range v.positions {
		if v.positions[i].ID == id {
			return i
		}
	}
	return -1
}

func (v *Venue) working(id string) *Order {
	v.expire()
	for _, o := range v.orders {
		if o.ID == id && o.State == connector.StateWorking {
			return o
		}
	}
	return nil
}

func (v *Venue) expire() {
	for _, o := range v.orders {
		if o.State == connector.StateWorking && !o.ExpiresAt.IsZero() && !time.Now().Before(o.ExpiresAt) {
			o.State = connector.StateExpired
		}
	}
}

func (v *Venue) newOrder(o Order) *Order {
	o.ID, o.State, o.Created = v.next("O"), connector.StateWorking, time.Now()
	v.orders = append(v.orders, &o)
	return &o
}

// execute fills the whole order at the price of its side.
func (v *Venue) execute(o *Order, q quote) connector.Execution {
	price := q.ask
	if o.Side == connector.Sell {
		price = q.bid
	}
	x := connector.Execution{ID: v.next("X"), Volume: o.Volume, Price: price, Time: time.Now()}
	o.Executions, o.State = []connector.Execution{x}, connector.StateFilled
	return x
}

// open books a filled order that is not a close and returns its position.
func (v *Venue) open(o *Order, x connector.Execution, sl, tp *connector.Decimal) string {
	zero := connector.Decimal{}
	p := connector.Position{Symbol: o.Symbol, Side: o.Side, Volume: x.Volume, Price: x.Price, SL: sl, TP: tp,
		OpenedAt: x.Time, Reference: o.Reference, Swap: &zero, Profit: &zero}
	if !v.netting {
		p.ID = v.next("P")
		v.positions = append(v.positions, p)
		o.PositionID = p.ID
		v.deal(o, x, connector.EntryIn)
		return p.ID
	}
	p.ID, o.PositionID = o.Symbol, o.Symbol
	i := v.position(p.ID)
	switch {
	case i < 0:
		v.positions = append(v.positions, p)
		v.deal(o, x, connector.EntryIn)
	case v.positions[i].Side == o.Side:
		old := &v.positions[i]
		total := new(big.Rat).Add(old.Volume.Rat(), x.Volume.Rat())
		cost := new(big.Rat).Add(new(big.Rat).Mul(old.Volume.Rat(), old.Price.Rat()), new(big.Rat).Mul(x.Volume.Rat(), x.Price.Rat()))
		old.Volume, old.Price = decimal(total), decimal(cost.Quo(cost, total))
		if sl != nil { // the order's stops replace the position's
			old.SL = sl
		}
		if tp != nil {
			old.TP = tp
		}
		v.deal(o, x, connector.EntryIn)
	case x.Volume.Cmp(v.positions[i].Volume) <= 0:
		v.reduce(i, x.Volume)
		v.deal(o, x, connector.EntryOut)
	default: // the rest opens the other way
		p.Volume = decimal(new(big.Rat).Sub(x.Volume.Rat(), v.positions[i].Volume.Rat()))
		v.positions[i] = p
		v.deal(o, x, connector.EntryInOut)
	}
	return p.ID
}

func (v *Venue) reduce(i int, volume connector.Decimal) {
	left := new(big.Rat).Sub(v.positions[i].Volume.Rat(), volume.Rat())
	if left.Sign() == 0 {
		v.positions = append(v.positions[:i:i], v.positions[i+1:]...)
		return
	}
	v.positions[i].Volume = decimal(left)
}

func (v *Venue) deal(o *Order, x connector.Execution, entry connector.DealEntry) {
	zero := connector.Decimal{}
	v.deals = append(v.deals, connector.Deal{ID: x.ID, OrderID: o.ID, PositionID: o.PositionID, Symbol: o.Symbol, Side: o.Side,
		Volume: x.Volume, Price: x.Price, Time: x.Time, Fee: connector.MustDecimal("-0.35"), Swap: &zero, Profit: &zero,
		Reference: o.Reference, Entry: entry})
}

// decimal rounds to 8 places, plenty for the prices and volumes here.
func decimal(r *big.Rat) connector.Decimal {
	d, err := connector.DecimalFromRat(r, 8)
	if err != nil {
		panic(err) // more than 24 digits before the point
	}
	return d
}
