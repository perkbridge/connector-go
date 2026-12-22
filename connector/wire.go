package connector

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	maxText    = 256
	maxMessage = 1024
	maxItems   = 10_000
	maxQuotes  = 500
	maxFound   = 1000
	maxFills   = 1000
)

var (
	nameRE      = regexp.MustCompile(`^[!-~]{1,128}$`)
	currencyRE  = regexp.MustCompile(`^[A-Z0-9]{2,8}$`)
	referenceRE = regexp.MustCompile(`^nile-[a-z0-9]{1,13}$`)
	timeRE      = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?Z$`)
)

// clip cuts s to at most limit bytes of valid UTF-8, on a character boundary.
func clip(s string, limit int) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	if len(s) <= limit {
		return s
	}
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit]
}

func formatTime(t time.Time) (string, error) {
	u := t.UTC()
	if t.IsZero() || u.Year() < 1 || u.Year() > 9999 {
		return "", errors.New("the time is not set")
	}
	return u.Format("2006-01-02T15:04:05.999999999Z"), nil
}

func parseTime(s string) (time.Time, error) {
	if !timeRE.MatchString(s) {
		return time.Time{}, errors.New("a time is RFC 3339 UTC ending in Z")
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, errors.New("a time is RFC 3339 UTC ending in Z")
	}
	return t.UTC(), nil
}

// object builds the wire form of one value and keeps the first problem.
// Free text is redacted, then cut to the schema's limit; anything else that
// breaks the schema is an error, never repaired.
type object struct {
	kind   string
	fields map[string]any
	redact func(string) string
	err    error
}

type redactor = func(string) string

func newObject(kind string, r redactor) *object {
	return &object{kind: kind, fields: map[string]any{}, redact: r}
}

func (o *object) fail(field, format string, args ...any) {
	if o.err == nil {
		o.err = fmt.Errorf("%s.%s %s", o.kind, field, fmt.Sprintf(format, args...))
	}
}

func (o *object) done() (map[string]any, error) { return o.fields, o.err }

func (o *object) name(f, v string) {
	if !nameRE.MatchString(v) {
		o.fail(f, "must be printable ASCII without spaces, 1 to 128 characters")
	}
	o.fields[f] = v
}

func (o *object) text(f, v string) {
	if !utf8.ValidString(v) || len(v) > maxText {
		o.fail(f, "must be UTF-8 text of at most 256 bytes")
	}
	o.fields[f] = v
}

func (o *object) optText(f, v string) {
	if v != "" {
		o.text(f, v)
	}
}

func (o *object) free(f, v string, limit int) { o.fields[f] = clip(o.redact(v), limit) }

func (o *object) optFree(f, v string, limit int) {
	if v != "" {
		o.free(f, v, limit)
	}
}

func (o *object) enum(f, v string, allowed ...string) {
	if indexOf(allowed, v) < 0 {
		o.fail(f, "must be one of %s, not %q", strings.Join(allowed, ", "), clip(v, 64))
	}
	o.fields[f] = v
}

func (o *object) currency(f, v string) {
	if !currencyRE.MatchString(v) {
		o.fail(f, "must be 2 to 8 upper-case letters or digits")
	}
	o.fields[f] = v
}

func (o *object) dec(f string, v Decimal) { o.fields[f] = v.String() }

func (o *object) optDec(f string, v *Decimal) {
	if v != nil {
		o.dec(f, *v)
	}
}

func (o *object) time(f string, v time.Time) {
	s, err := formatTime(v)
	if err != nil {
		o.fail(f, "is not a set time")
	}
	o.fields[f] = s
}

func (o *object) optTime(f string, v time.Time) {
	if !v.IsZero() {
		o.time(f, v)
	}
}

// wireList converts a list; a nil list is an empty one.
func wireList[T any](o *object, f string, items []T, limit int, conv func(T, redactor) (map[string]any, error)) {
	out, err := convertAll(items, limit, o.redact, conv)
	if err != nil {
		o.fail(f, "%v", err)
	}
	o.fields[f] = out
}

func convertAll[T any](items []T, limit int, r redactor, conv func(T, redactor) (map[string]any, error)) ([]any, error) {
	if len(items) > limit {
		return nil, fmt.Errorf("has more than %d items", limit)
	}
	out := make([]any, 0, len(items))
	for i, it := range items {
		w, err := conv(it, r)
		if err != nil {
			return nil, fmt.Errorf("item %d: %w", i, err)
		}
		out = append(out, w)
	}
	return out, nil
}

func (o *object) side(v Side) { o.enum("side", string(v), "buy", "sell") }

func wireSession(s Session, r redactor) (map[string]any, error) {
	o := newObject("Session", r)
	o.enum("state", string(s.State), "connected", "reconnecting", "needs_sign_in", "restarting", "locked")
	if (s.State == Locked) != (s.Reason != "") {
		o.fail("reason", "is set exactly when the state is locked")
	}
	if s.Reason != "" {
		o.enum("reason", string(s.Reason), "login_refused", "competing_session", "lease_expired")
	}
	if s.CloseOnly != "" {
		if s.State != Connected {
			o.fail("close_only", "is set only when the state is connected")
		}
		o.enum("close_only", string(s.CloseOnly), "key_can_withdraw", "account_mode")
	}
	o.optFree("detail", s.Detail, maxMessage)
	return o.done()
}

func wireAccount(a Account, r redactor) (map[string]any, error) {
	o := newObject("Account", r)
	o.name("login", a.Login)
	o.text("server", a.Server)
	o.enum("trade_mode", string(a.TradeMode), "demo", "live")
	o.currency("currency", a.Currency)
	o.dec("balance", a.Balance)
	o.dec("equity", a.Equity)
	o.dec("margin", a.Margin)
	o.fields["trading_allowed"] = a.TradingAllowed
	o.time("server_time", a.ServerTime)
	return o.done()
}

func wireSymbol(s SymbolSpec, r redactor) (map[string]any, error) {
	o := newObject("SymbolSpec", r)
	o.name("name", s.Name)
	o.optFree("description", s.Description, maxText)
	o.dec("volume_min", s.VolumeMin)
	o.dec("volume_max", s.VolumeMax)
	o.dec("volume_step", s.VolumeStep)
	o.dec("tick_size", s.TickSize)
	if s.Digits < 0 || s.Digits > 12 {
		o.fail("digits", "must be 0 to 12")
	}
	o.fields["digits"] = s.Digits
	o.enum("trade_directions", string(s.TradeDirections), "both", "long_only", "short_only", "close_only", "disabled")
	o.optDec("contract_size", s.ContractSize)
	o.optDec("tick_value", s.TickValue)
	o.optDec("pip_size", s.PipSize)
	return o.done()
}

func wireSchedule(s SymbolSchedule, r redactor) (map[string]any, error) {
	o := newObject("SymbolSchedule", r)
	o.name("symbol", s.Symbol)
	if s.BaseCurrency != "" {
		o.currency("base_currency", s.BaseCurrency)
	}
	if s.ProfitCurrency != "" {
		o.currency("profit_currency", s.ProfitCurrency)
	} else if s.BaseCurrency != "" {
		o.fail("profit_currency", "must be set with a base currency")
	}
	if s.Sessions == nil {
		return o.done()
	}
	week := make([][]map[string]any, 0, len(s.Sessions))
	for _, day := range s.Sessions {
		if len(day) > maxSessions {
			o.fail("sessions", "must have at most %d sessions a day", maxSessions)
		}
		list, prev := make([]map[string]any, 0, len(day)), 0
		for _, x := range day {
			if x.From < prev || x.To <= x.From || x.To > secondsOfDay {
				o.fail("sessions", "must be ascending within the day and not overlap")
			}
			prev = x.To
			list = append(list, map[string]any{"from": x.From, "to": x.To})
		}
		week = append(week, list)
	}
	o.fields["sessions"] = week
	return o.done()
}

func wireQuote(q Quote, r redactor) (map[string]any, error) {
	o := newObject("Quote", r)
	o.name("symbol", q.Symbol)
	o.dec("bid", q.Bid)
	o.dec("ask", q.Ask)
	o.time("time", q.Time)
	o.enum("data_quality", string(q.DataQuality), "fresh", "delayed", "none")
	return o.done()
}

func wireBar(b Bar, r redactor) (map[string]any, error) {
	o := newObject("Bar", r)
	o.time("time", b.Time)
	o.dec("open", b.Open)
	o.dec("high", b.High)
	o.dec("low", b.Low)
	o.dec("close", b.Close)
	o.dec("volume", b.Volume)
	return o.done()
}

func wirePosition(p Position, r redactor) (map[string]any, error) {
	o := newObject("Position", r)
	o.name("id", p.ID)
	o.name("symbol", p.Symbol)
	o.side(p.Side)
	o.dec("volume", p.Volume)
	o.dec("price", p.Price)
	o.optDec("sl", p.SL)
	o.optDec("tp", p.TP)
	o.time("opened_at", p.OpenedAt)
	o.optText("reference", p.Reference)
	o.optDec("swap", p.Swap)
	o.optDec("profit", p.Profit)
	return o.done()
}

func wirePending(p PendingOrder, r redactor) (map[string]any, error) {
	o := newObject("PendingOrder", r)
	o.name("id", p.ID)
	o.name("symbol", p.Symbol)
	o.side(p.Side)
	o.enum("kind", string(p.Kind), "limit", "stop", "stop_limit")
	o.dec("volume", p.Volume)
	o.dec("price", p.Price)
	o.optDec("stop_price", p.StopPrice)
	o.optDec("sl", p.SL)
	o.optDec("tp", p.TP)
	if p.TIF != "" {
		o.enum("tif", string(p.TIF), "gtc", "ioc", "fok", "day", "gtd")
	}
	o.optTime("expires_at", p.ExpiresAt)
	o.time("created_at", p.CreatedAt)
	o.optText("reference", p.Reference)
	return o.done()
}

func wireBook(b Book, r redactor) (map[string]any, error) {
	o := newObject("Book", r)
	o.fields["complete"] = b.Complete
	wireList(o, "orders", b.Orders, maxItems, wirePending)
	return o.done()
}

func wireExecution(e Execution, r redactor) (map[string]any, error) {
	o := newObject("Execution", r)
	o.name("id", e.ID)
	o.dec("volume", e.Volume)
	o.dec("price", e.Price)
	o.time("time", e.Time)
	return o.done()
}

func wireDeal(d Deal, r redactor) (map[string]any, error) {
	o := newObject("Deal", r)
	o.name("id", d.ID)
	o.name("order_id", d.OrderID)
	o.name("position_id", d.PositionID)
	o.name("symbol", d.Symbol)
	o.side(d.Side)
	o.dec("volume", d.Volume)
	o.dec("price", d.Price)
	o.time("time", d.Time)
	o.dec("fee", d.Fee)
	o.optDec("swap", d.Swap)
	o.optDec("profit", d.Profit)
	o.optText("reference", d.Reference)
	if d.Entry != "" {
		o.enum("entry", string(d.Entry), "in", "out", "inout", "out_by")
	}
	return o.done()
}

func wireDeals(p DealPage, r redactor) (map[string]any, error) {
	o := newObject("DealPage", r)
	wireList(o, "deals", p.Deals, maxItems, wireDeal)
	if p.NextCursor == "" {
		o.fail("next_cursor", "is always set")
	}
	o.text("next_cursor", p.NextCursor)
	o.fields["has_more"] = p.HasMore
	o.optTime("history_from", p.HistoryFrom)
	return o.done()
}

func wireBalanceOp(b BalanceOp, r redactor) (map[string]any, error) {
	o := newObject("BalanceOp", r)
	o.name("id", b.ID)
	o.time("time", b.Time)
	o.enum("kind", string(b.Kind), "deposit", "withdrawal", "fee", "commission", "charge", "credit", "interest", "adjustment")
	o.dec("amount", b.Amount)
	o.currency("currency", b.Currency)
	o.optFree("comment", b.Comment, maxText)
	return o.done()
}

func wireBalanceOps(b BalanceOps, r redactor) (map[string]any, error) {
	o := newObject("BalanceOps", r)
	o.enum("source", string(b.Source), "terminal", "statement", "none")
	o.fields["complete"] = b.Complete
	o.time("covered_from", b.CoveredFrom)
	statement := b.Source == SourceStatement
	if statement == b.CompleteUntil.IsZero() {
		o.fail("complete_until", "is set exactly when the source is a statement")
	}
	o.optTime("complete_until", b.CompleteUntil)
	if b.Pending != nil {
		if !statement {
			o.fail("pending", "is only for a statement")
		}
		p := newObject("PendingBalanceOp", r)
		p.dec("amount", b.Pending.Amount)
		p.time("time", b.Pending.Time)
		w, err := p.done()
		if err != nil {
			o.fail("pending", "%v", err)
		}
		o.fields["pending"] = w
	}
	wireList(o, "ops", b.Ops, maxItems, wireBalanceOp)
	return o.done()
}

func wireFoundOrder(f FoundOrder, r redactor) (map[string]any, error) {
	o := newObject("FoundOrder", r)
	o.name("id", f.ID)
	o.text("reference", f.Reference)
	o.enum("state", string(f.State), "working", "filled", "partially_filled", "cancelled", "rejected", "expired")
	wireList(o, "executions", f.Executions, maxItems, wireExecution)
	if len(f.Executions) > 0 && len(f.PositionIDs) == 0 {
		o.fail("position_ids", "is required when the order has executions (netting: the symbol)")
	}
	if (f.State == StateFilled || f.State == StatePartiallyFilled) && len(f.Executions) == 0 {
		o.fail("executions", "is required for a filled order")
	}
	if len(f.PositionIDs) > maxFound {
		o.fail("position_ids", "has more than %d items", maxFound)
	} else if len(f.PositionIDs) > 0 {
		for _, id := range f.PositionIDs {
			if !nameRE.MatchString(id) {
				o.fail("position_ids", "must be printable ASCII without spaces, 1 to 128 characters")
			}
		}
		o.fields["position_ids"] = f.PositionIDs
	}
	o.optFree("message", f.Message, maxMessage)
	return o.done()
}

func wireFound(f Found, r redactor) (map[string]any, error) {
	o := newObject("Found", r)
	o.time("covered_from", f.CoveredFrom)
	wireList(o, "orders", f.Orders, maxFound, wireFoundOrder)
	return o.done()
}

func wireUncertain(reason string, r redactor) map[string]any {
	return map[string]any{"status": statusUncertain, "reason": clip(r(reason), maxMessage)}
}

// wireOutcome never fails: an outcome that breaks the contract is uncertain.
func wireOutcome(out Outcome, r redactor) map[string]any {
	o := newObject("Outcome", r)
	switch out.status {
	case "":
		return wireUncertain("the connector returned an empty Outcome", r)
	case statusUncertain:
		return wireUncertain(out.text, r)
	case statusRejected:
		o.enum("code", string(out.code), "invalid_volume", "invalid_price", "no_money", "market_closed",
			"symbol_disabled", "trading_disabled", "limit_reached", "other")
		o.free("message", out.text, maxMessage)
	default:
		o.name("order_id", out.orderID)
		o.name("position_id", out.positionID)
		if len(out.executions) == 0 {
			o.fail("executions", "is required for a fill")
		}
		wireList(o, "executions", out.executions, maxFills, wireExecution)
	}
	o.fields["status"] = out.status
	w, err := o.done()
	if err != nil {
		return wireUncertain("the connector's outcome is invalid: "+err.Error(), r)
	}
	return w
}
