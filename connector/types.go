package connector

import (
	"errors"
	"time"
)

// Side of an order, position or deal.
type Side string

// Sides.
const (
	Buy  Side = "buy"
	Sell Side = "sell"
)

// OrderKind is the kind of an order.
type OrderKind string

// Order kinds. A pending order is never Market.
const (
	Market    OrderKind = "market"
	Limit     OrderKind = "limit"
	Stop      OrderKind = "stop"
	StopLimit OrderKind = "stop_limit"
)

// TimeInForce of an order.
type TimeInForce string

// Times in force.
const (
	GTC TimeInForce = "gtc"
	IOC TimeInForce = "ioc"
	FOK TimeInForce = "fok"
	Day TimeInForce = "day"
	GTD TimeInForce = "gtd"
)

// Timeframe of bars.
type Timeframe string

// Timeframes.
const (
	M1  Timeframe = "M1"
	M5  Timeframe = "M5"
	M15 Timeframe = "M15"
	M30 Timeframe = "M30"
	H1  Timeframe = "H1"
	H4  Timeframe = "H4"
	D1  Timeframe = "D1"
)

// Duration is the length of one bar.
func (t Timeframe) Duration() time.Duration {
	switch t {
	case M1:
		return time.Minute
	case M5:
		return 5 * time.Minute
	case M15:
		return 15 * time.Minute
	case M30:
		return 30 * time.Minute
	case H1:
		return time.Hour
	case H4:
		return 4 * time.Hour
	case D1:
		return 24 * time.Hour
	}
	return 0
}

// SessionState is the state of the broker session.
type SessionState string

// Session states.
const (
	Connected    SessionState = "connected"
	Reconnecting SessionState = "reconnecting"
	// NeedsSignIn waits for a person.
	NeedsSignIn SessionState = "needs_sign_in"
	Restarting  SessionState = "restarting"
	// Locked needs a LockReason.
	Locked SessionState = "locked"
)

// LockReason says why a session is locked.
type LockReason string

// Lock reasons.
const (
	LoginRefused     LockReason = "login_refused"
	CompetingSession LockReason = "competing_session"
	LeaseExpired     LockReason = "lease_expired"
)

// CloseOnlyReason says why a login may only close what is open.
type CloseOnlyReason string

// Close-only reasons.
const (
	// KeyCanWithdraw: the key can take money out of the account.
	KeyCanWithdraw CloseOnlyReason = "key_can_withdraw"
	// AccountMode: the account uses a leverage, margin or position mode that
	// the connector does not support.
	AccountMode CloseOnlyReason = "account_mode"
)

// Session is the state of the broker session. Reason is set exactly when the
// state is Locked.
type Session struct {
	State  SessionState
	Reason LockReason
	// CloseOnly, only with Connected, says that this login may only close what
	// is open. Say in Detail what the person must change. A login that says so
	// before its first use is refused; on an account that has run, new orders
	// are refused and closing keeps working.
	CloseOnly CloseOnlyReason
	Detail    string // free text for people, optional
}

// TradeMode says whether the account trades real money.
type TradeMode string

// Trade modes.
const (
	Demo TradeMode = "demo"
	Live TradeMode = "live"
)

// Account is the broker's view of the account.
type Account struct {
	Login          string
	Server         string
	TradeMode      TradeMode
	Currency       string // 2 to 8 upper-case letters or digits
	Balance        Decimal
	Equity         Decimal
	Margin         Decimal
	TradingAllowed bool
	ServerTime     time.Time
}

// TradeDirections says what a symbol may be traded for.
type TradeDirections string

// Trade directions.
const (
	Both      TradeDirections = "both"
	LongOnly  TradeDirections = "long_only"
	ShortOnly TradeDirections = "short_only"
	CloseOnly TradeDirections = "close_only"
	Disabled  TradeDirections = "disabled"
)

// SymbolSpec describes one tradable symbol. An empty TradeDirections is
// refused: say Both explicitly.
type SymbolSpec struct {
	Name            string
	Description     string // optional
	VolumeMin       Decimal
	VolumeMax       Decimal
	VolumeStep      Decimal
	TickSize        Decimal
	Digits          int // 0 to 12
	TradeDirections TradeDirections
	ContractSize    *Decimal // optional
	TickValue       *Decimal // optional
	PipSize         *Decimal // optional
}

// TradingSession is one trading session of a weekday, in seconds after
// midnight UTC; To is at most 86400.
type TradingSession struct{ From, To int }

// Week holds the trading sessions of the seven weekdays in UTC, Sunday first
// (index with time.Weekday). WeekUTC builds one from local hours.
type Week [7][]TradingSession

// SymbolSchedule is the answer of a ScheduleProvider for one symbol. Leave
// Sessions nil when the hours are not known: an empty Week says "never
// trades". Leave BaseCurrency out for a share, an index and a coin.
type SymbolSchedule struct {
	Symbol         string
	BaseCurrency   string // optional; needs ProfitCurrency
	ProfitCurrency string // optional
	Sessions       *Week  // optional
}

// DataQuality of a quote.
type DataQuality string

// Data qualities.
const (
	Fresh   DataQuality = "fresh"
	Delayed DataQuality = "delayed"
	NoData  DataQuality = "none"
)

// Quote is the current price of a symbol. Time is the time of the last price
// change: the broker's timestamp of the last tick or, when it gives none, the
// moment you received the last update that changed Bid or Ask. Never the time
// of the call: PerkBridge calls a symbol stale when its price and time did not
// change for a while, so a quote that stamps "now" can never look stale. An
// empty DataQuality is refused: say Fresh only when it is.
type Quote struct {
	Symbol      string
	Bid         Decimal
	Ask         Decimal
	Time        time.Time
	DataQuality DataQuality
}

// Bar is one completed bar; Time is its open time.
type Bar struct {
	Time   time.Time
	Open   Decimal
	High   Decimal
	Low    Decimal
	Close  Decimal
	Volume Decimal
}

// Position is an open position. On a netting broker without position ids, ID
// is the symbol.
type Position struct {
	ID        string
	Symbol    string
	Side      Side
	Volume    Decimal
	Price     Decimal
	SL        *Decimal // optional
	TP        *Decimal // optional
	OpenedAt  time.Time
	Reference string   // optional
	Swap      *Decimal // optional
	Profit    *Decimal // optional
}

// PendingOrder is an order resting at the broker. Volume is the volume still
// open.
type PendingOrder struct {
	ID        string
	Symbol    string
	Side      Side
	Kind      OrderKind // Limit, Stop or StopLimit
	Volume    Decimal
	Price     Decimal
	StopPrice *Decimal    // optional
	SL        *Decimal    // optional
	TP        *Decimal    // optional
	TIF       TimeInForce // optional
	ExpiresAt time.Time   // optional: the zero time is absent
	CreatedAt time.Time
	Reference string // optional
}

// Book is the pending book. Complete is false when it could not all be read:
// the platform then refuses new exposure.
type Book struct {
	Complete bool
	Orders   []PendingOrder
}

// Execution is one fill of an order.
type Execution struct {
	ID     string
	Volume Decimal
	Price  Decimal
	Time   time.Time
}

// DealEntry says what a deal did to a position.
type DealEntry string

// Deal entries.
const (
	EntryIn    DealEntry = "in"     // opens
	EntryOut   DealEntry = "out"    // closes
	EntryInOut DealEntry = "inout"  // reverses
	EntryOutBy DealEntry = "out_by" // closed by an opposite position
)

// Deal is one execution in the account's history. Entry, Swap and Profit are
// optional on the wire but the platform never guesses them: a deal without
// one of them in the risk window makes the evidence query refuse, and the
// risk engine then cannot use the account. Set them whenever the broker
// tells you.
type Deal struct {
	ID         string
	OrderID    string
	PositionID string
	Symbol     string
	Side       Side
	Volume     Decimal
	Price      Decimal
	Time       time.Time
	Fee        Decimal
	Swap       *Decimal
	Profit     *Decimal
	Reference  string // optional
	Entry      DealEntry
}

// DealPage is a page of deals. NextCursor is always set; the platform keeps
// it between polls so that a poll reads only new deals.
type DealPage struct {
	Deals       []Deal
	NextCursor  string
	HasMore     bool
	HistoryFrom time.Time // the earliest time the history reaches; the zero time is absent
}

// BalanceOpKind is the kind of a balance operation.
type BalanceOpKind string

// Balance operation kinds.
const (
	Deposit    BalanceOpKind = "deposit"
	Withdrawal BalanceOpKind = "withdrawal"
	Fee        BalanceOpKind = "fee"
	Commission BalanceOpKind = "commission"
	Charge     BalanceOpKind = "charge"
	Credit     BalanceOpKind = "credit"
	Interest   BalanceOpKind = "interest"
	Adjustment BalanceOpKind = "adjustment"
)

// BalanceOp is money that moved without a trade.
type BalanceOp struct {
	ID       string
	Time     time.Time
	Kind     BalanceOpKind
	Amount   Decimal
	Currency string
	Comment  string // optional
}

// PendingBalanceOp is the sum a statement does not cover yet.
type PendingBalanceOp struct {
	Amount Decimal
	Time   time.Time
}

// BalanceSource says where balance operations come from.
type BalanceSource string

// Balance sources.
const (
	SourceTerminal  BalanceSource = "terminal"
	SourceStatement BalanceSource = "statement"
	SourceNone      BalanceSource = "none"
)

// BalanceOps are the balance operations since a time. CompleteUntil is set
// exactly when Source is SourceStatement; Pending only then.
type BalanceOps struct {
	Source        BalanceSource
	Complete      bool
	CoveredFrom   time.Time
	CompleteUntil time.Time
	Pending       *PendingBalanceOp
	Ops           []BalanceOp
}

// OrderState is the state of an order that Find found.
type OrderState string

// Order states.
const (
	StateWorking         OrderState = "working"
	StateFilled          OrderState = "filled"
	StatePartiallyFilled OrderState = "partially_filled"
	StateCancelled       OrderState = "cancelled"
	StateRejected        OrderState = "rejected"
	StateExpired         OrderState = "expired"
)

// FoundOrder is an order found by its reference. PositionIDs are the
// positions its executions opened or changed (netting without position ids:
// the symbol); they are required when there are executions.
type FoundOrder struct {
	ID          string
	Reference   string
	State       OrderState
	Executions  []Execution
	PositionIDs []string
	Message     string // optional
}

// Found is what a search by reference found. CoveredFrom is the earliest
// time the search really reached, never a wish: the platform trusts "not
// found" only after it.
type Found struct {
	CoveredFrom time.Time
	Orders      []FoundOrder
}

// OrderRequest asks for a new order. Reference MUST go into the broker's own
// client order id field.
type OrderRequest struct {
	Reference string
	Symbol    string
	Side      Side
	Kind      OrderKind
	Volume    Decimal
	Price     *Decimal // set for Limit, Stop and StopLimit
	StopPrice *Decimal // set for StopLimit
	SL        *Decimal
	TP        *Decimal
	TIF       TimeInForce
	ExpiresAt time.Time // set for GTD
}

// TargetKind says what a modify changes.
type TargetKind string

// Modify targets.
const (
	TargetPosition TargetKind = "position"
	TargetOrder    TargetKind = "order"
)

// ModifyRequest changes a position's stops or a pending order. A nil field is
// unchanged; ClearSL and ClearTP remove the stop.
type ModifyRequest struct {
	Reference  string
	TargetKind TargetKind
	TargetID   string
	Price      *Decimal
	StopPrice  *Decimal
	SL         *Decimal
	TP         *Decimal
	ClearSL    bool
	ClearTP    bool
}

// CancelRequest cancels a pending order.
type CancelRequest struct {
	Reference string
	OrderID   string
}

// CloseRequest closes Volume of a position. Side is the POSITION's own side,
// so the order that closes it goes the other way: closing a Buy position
// sells. PositionID is empty on a netting broker without position ids; Symbol
// then names the position. Never let a close open or reverse a position.
type CloseRequest struct {
	Reference  string
	PositionID string
	Symbol     string
	Side       Side
	Volume     Decimal
}

// RejectCode is why the broker rejected a request.
type RejectCode string

// Reject codes. Use RejectOther with the broker's own code and text in the
// message when none fits.
const (
	InvalidVolume   RejectCode = "invalid_volume"
	InvalidPrice    RejectCode = "invalid_price"
	NoMoney         RejectCode = "no_money"
	MarketClosed    RejectCode = "market_closed"
	SymbolDisabled  RejectCode = "symbol_disabled"
	TradingDisabled RejectCode = "trading_disabled"
	LimitReached    RejectCode = "limit_reached"
	RejectOther     RejectCode = "other"
)

// Outcome is the result of a mutating call. Build it with [Filled],
// [PartiallyFilled], [Rejected] or [Uncertain]; the zero Outcome counts as
// uncertain.
type Outcome struct {
	status     string
	orderID    string
	executions []Execution
	positionID string
	code       RejectCode
	text       string
}

const (
	statusFilled    = "filled"
	statusPartial   = "partially_filled"
	statusRejected  = "rejected"
	statusUncertain = "uncertain"
)

// Filled says the broker confirmed the whole fill. "Accepted, working" is
// not a fill: answer [Uncertain]. A fill without an execution, or with an
// invalid one, becomes uncertain.
func Filled(orderID string, executions []Execution, positionID string) Outcome {
	return fill(statusFilled, orderID, executions, positionID)
}

// PartiallyFilled says the broker confirmed a part of the volume and the
// rest will not fill.
func PartiallyFilled(orderID string, executions []Execution, positionID string) Outcome {
	return fill(statusPartial, orderID, executions, positionID)
}

func fill(status, orderID string, executions []Execution, positionID string) Outcome {
	return Outcome{status: status, orderID: orderID, positionID: positionID,
		executions: append([]Execution(nil), executions...)}
}

// Rejected says the broker refused the request and nothing is live there. A
// timeout, a 5xx, a dropped connection or a "duplicate client id" answer is
// [Uncertain], never Rejected. An unknown code becomes uncertain.
func Rejected(code RejectCode, message string) Outcome {
	return Outcome{status: statusRejected, code: code, text: message}
}

// Uncertain says the request may or may not have reached the broker, or that
// it was accepted and is not final. The platform then searches with Find.
func Uncertain(reason string) Outcome {
	return Outcome{status: statusUncertain, text: reason}
}

// Status is "filled", "partially_filled", "rejected" or "uncertain".
func (o Outcome) Status() string {
	if o.status == "" {
		return statusUncertain
	}
	return o.status
}

// Text is the message of a rejection or the reason of an uncertain outcome.
func (o Outcome) Text() string { return o.text }

// ErrNotConnected says the broker session is down. Return it (or wrap it)
// from a read.
var ErrNotConnected = errors.New("not connected")

// NotConnected is [ErrNotConnected] with your own text for people.
func NotConnected(message string) error { return notConnected(message) }

type notConnected string

func (e notConnected) Error() string      { return string(e) }
func (notConnected) Is(target error) bool { return target == ErrNotConnected }

// ErrUnsupported says a method is not implemented; the optional interfaces
// normally say it for you.
var ErrUnsupported = errors.New("not implemented")

// RateLimitedError says the broker answered HTTP 429. Return it from a read,
// or call [NoteRateLimited], so the platform backs off.
type RateLimitedError struct{ RetryAfter time.Duration }

func (e *RateLimitedError) Error() string { return "the broker rate-limited the call" }

// PtrDecimal returns a pointer to d, for optional fields.
func PtrDecimal(d Decimal) *Decimal { return &d }
