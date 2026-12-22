package connector

import (
	"errors"
	"fmt"
	"time"
)

// args reads the arguments of one request and keeps the first problem.
// done reports it, or a field nobody asked for.
type args struct {
	m    map[string]any
	seen map[string]bool
	err  error
}

func newArgs(m map[string]any) *args { return &args{m: m, seen: map[string]bool{}} }

func (a *args) fail(name, why string) {
	if a.err == nil {
		a.err = fmt.Errorf("%s %s", name, why)
	}
}

func (a *args) done() error {
	for k := range a.m {
		if !a.seen[k] {
			a.fail(fmt.Sprintf("%q", clip(k, maxKey)), "is not a known argument")
		}
	}
	return a.err
}

func (a *args) has(name string) bool {
	a.seen[name] = true
	_, ok := a.m[name]
	return ok
}

func (a *args) str(name string) string {
	a.seen[name] = true
	s, ok := a.m[name].(string)
	if !ok {
		a.fail(name, "must be a string")
	}
	return s
}

func (a *args) name(name string) string {
	s := a.str(name)
	if !nameRE.MatchString(s) {
		a.fail(name, "must be printable ASCII without spaces, 1 to 128 characters")
	}
	return s
}

func (a *args) reference() string {
	s := a.str("reference")
	if !referenceRE.MatchString(s) {
		a.fail("reference", "must be nile-<base36>, at most 18 characters")
	}
	return s
}

func (a *args) enum(name string, allowed ...string) string {
	s := a.str(name)
	if indexOf(allowed, s) < 0 {
		a.fail(name, "has an unknown value")
	}
	return s
}

func (a *args) side() Side { return Side(a.enum("side", "buy", "sell")) }

func (a *args) dec(name string) Decimal {
	d, err := strictDecimal(a.str(name))
	if err != nil {
		a.fail(name, "must be a decimal like -1.50")
	}
	return d
}

func (a *args) optDec(name string) *Decimal {
	if !a.has(name) {
		return nil
	}
	d := a.dec(name)
	return &d
}

// clearable reads a stop: absent is unchanged, null removes it.
func (a *args) clearable(name string) (*Decimal, bool) {
	if a.has(name) && a.m[name] == nil {
		return nil, true
	}
	return a.optDec(name), false
}

func (a *args) time(name string) time.Time {
	t, err := parseTime(a.str(name))
	if err != nil {
		a.fail(name, "must be RFC 3339 UTC ending in Z")
	}
	return t
}

func (a *args) intBetween(name string, lo, hi int64) int64 {
	a.seen[name] = true
	n, ok := a.m[name].(int64)
	if !ok || n < lo || n > hi {
		a.fail(name, fmt.Sprintf("must be an integer from %d to %d", lo, hi))
	}
	return n
}

func (a *args) symbols(limit int) []string {
	a.seen["symbols"] = true
	list, ok := a.m["symbols"].([]any)
	if !ok || len(list) < 1 || len(list) > limit {
		a.fail("symbols", fmt.Sprintf("must be a list of 1 to %d names", limit))
		return nil
	}
	out := make([]string, 0, len(list))
	for _, v := range list {
		s, ok := v.(string)
		if !ok || !nameRE.MatchString(s) {
			a.fail("symbols", fmt.Sprintf("must be a list of 1 to %d names", limit))
			return nil
		}
		out = append(out, s)
	}
	return out
}

func readOrder(m map[string]any) (OrderRequest, error) {
	a := newArgs(m)
	r := OrderRequest{
		Reference: a.reference(),
		Symbol:    a.name("symbol"),
		Side:      a.side(),
		Kind:      OrderKind(a.enum("kind", "market", "limit", "stop", "stop_limit")),
		Volume:    a.dec("volume"),
		Price:     a.optDec("price"),
		StopPrice: a.optDec("stop_price"),
		SL:        a.optDec("sl"),
		TP:        a.optDec("tp"),
		TIF:       TimeInForce(a.enum("tif", "gtc", "ioc", "fok", "day", "gtd")),
	}
	if a.has("expires_at") {
		r.ExpiresAt = a.time("expires_at")
	}
	if r.Kind != Market && r.Price == nil {
		a.fail("price", "is required for this order kind")
	}
	if r.Kind == StopLimit && r.StopPrice == nil {
		a.fail("stop_price", "is required for a stop_limit order")
	}
	if r.TIF == GTD && r.ExpiresAt.IsZero() {
		a.fail("expires_at", "is required for a gtd order")
	}
	return r, a.done()
}

func readModify(m map[string]any) (ModifyRequest, error) {
	a := newArgs(m)
	r := ModifyRequest{Reference: a.reference(), Price: a.optDec("price"), StopPrice: a.optDec("stop_price")}
	r.SL, r.ClearSL = a.clearable("sl")
	r.TP, r.ClearTP = a.clearable("tp")
	a.seen["target"] = true
	target, ok := m["target"].(map[string]any)
	if !ok {
		a.fail("target", "must be an object")
	} else {
		t := newArgs(target)
		r.TargetKind = TargetKind(t.enum("kind", "position", "order"))
		r.TargetID = t.name("id")
		if err := t.done(); err != nil {
			a.fail("target", err.Error())
		}
	}
	if err := a.done(); err != nil {
		return r, err
	}
	if r.Price == nil && r.StopPrice == nil && r.SL == nil && r.TP == nil && !r.ClearSL && !r.ClearTP {
		return r, errors.New("a modify changes at least one field")
	}
	return r, nil
}

func readCancel(m map[string]any) (CancelRequest, error) {
	a := newArgs(m)
	r := CancelRequest{Reference: a.reference(), OrderID: a.name("order_id")}
	return r, a.done()
}

func readClose(m map[string]any) (CloseRequest, error) {
	a := newArgs(m)
	r := CloseRequest{Reference: a.reference(), Symbol: a.name("symbol"), Side: a.side(), Volume: a.dec("volume")}
	if a.has("position_id") {
		r.PositionID = a.name("position_id")
	}
	return r, a.done()
}
