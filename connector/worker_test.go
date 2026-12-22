package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const placeArgs = `{"reference":"nile-a1","symbol":"EURUSD","side":"buy","kind":"market","volume":"0.10","tif":"ioc"}`

const closeArgs = `{"reference":"nile-a2","symbol":"EURUSD","side":"buy","volume":"0.10","position_id":"P-1"}`

func outcomeOf(t testing.TB, res map[string]any) (status, text string) {
	t.Helper()
	if res["error"] != nil {
		t.Fatalf("a mutating call answered an error: %v", res)
	}
	r := res["result"].(map[string]any)
	text, _ = r["reason"].(string)
	if text == "" {
		text, _ = r["message"].(string)
	}
	return r["status"].(string), text
}

func errorOf(t testing.TB, res map[string]any) (code, message string) {
	t.Helper()
	e, ok := res["error"].(map[string]any)
	if !ok {
		t.Fatalf("not an error: %v", res)
	}
	return e["code"].(string), e["message"].(string)
}

func quietLog(t testing.TB) *strings.Builder {
	var b strings.Builder
	old := log.Writer()
	log.SetOutput(&b)
	t.Cleanup(func() { log.SetOutput(old) })
	return &b
}

var testTime = time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

func TestAMutatingCallIsUncertainWhateverGoesWrong(t *testing.T) {
	logs := quietLog(t)
	exec := Execution{ID: "X-1", Volume: MustDecimal("0.10"), Price: MustDecimal("1.1"), Time: testTime}
	creds := NewCredentials(map[string]string{"password": "hunter2 &x"})
	for name, tc := range map[string]struct {
		place func(context.Context, OrderRequest) Outcome
		want  string
	}{
		"panic":              {func(context.Context, OrderRequest) Outcome { panic("login hunter2 &x failed") }, "login *** failed"},
		"nil dereference":    {func(context.Context, OrderRequest) Outcome { var o *Outcome; return *o }, "nil pointer"},
		"zero outcome":       {func(context.Context, OrderRequest) Outcome { return Outcome{} }, "empty Outcome"},
		"no execution":       {func(context.Context, OrderRequest) Outcome { return Filled("O-1", nil, "P-1") }, "executions"},
		"no position":        {func(context.Context, OrderRequest) Outcome { return Filled("O-1", []Execution{exec}, "") }, "position_id"},
		"execution no time":  {func(context.Context, OrderRequest) Outcome { return Filled("O-1", []Execution{{ID: "X"}}, "P-1") }, "time"},
		"unknown code":       {func(context.Context, OrderRequest) Outcome { return Rejected("nope", "x") }, "code"},
		"secret in a reason": {func(context.Context, OrderRequest) Outcome { return Uncertain("GET /?p=hunter2+%26x: EOF") }, "GET /?p=***: EOF"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, &fake{place: tc.place}, creds)
			status, text := outcomeOf(t, r.call(1, "place", 5000, placeArgs))
			if status != "uncertain" || !strings.Contains(text, tc.want) {
				t.Fatalf("%s: %s", status, text)
			}
		})
	}
	if strings.Contains(logs.String(), "hunter2") || !strings.Contains(logs.String(), "panic in place") {
		t.Fatalf("log: %s", logs)
	}
}

func TestARejectionKeepsCodeAndRedactedText(t *testing.T) {
	r := newRig(t, &fake{place: func(context.Context, OrderRequest) Outcome {
		return Rejected(NoMoney, "account of topsecret has no money"+strings.Repeat("é", 2000))
	}}, NewCredentials(map[string]string{"p": "topsecret"}))
	res := r.call(1, "place", 5000, placeArgs)
	status, text := outcomeOf(t, res)
	if status != "rejected" || res["result"].(map[string]any)["code"] != "no_money" ||
		!strings.HasPrefix(text, "account of *** has no money") || len(text) > 1024 || len(text) < 1022 {
		t.Fatalf("%v", res)
	}
}

// A call that ignores ctx is answered uncertain at the deadline, and the
// worker then ends itself: only a new worker can still close positions.
func TestAHungMutatingCallEndsTheWorker(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)
	var closes, disconnects atomic.Int32
	c := &fake{
		place:      func(context.Context, OrderRequest) Outcome { <-release; return Uncertain("late") },
		close:      func(context.Context, CloseRequest) Outcome { closes.Add(1); return Uncertain("x") },
		disconnect: func(context.Context) error { disconnects.Add(1); return nil },
	}
	r := newRig(t, c, Credentials{})
	r.send(1, "place", 5000, placeArgs)
	start := time.Now()
	r.send(2, "close", 9000, `{"reference":"nile-a2","symbol":"EURUSD","side":"buy","volume":"0.10","position_id":"P-1"}`)
	res, ok := r.next()
	if !ok {
		t.Fatal("no answer")
	}
	status, text := outcomeOf(t, res)
	if took := time.Since(start); res["id"] != 1.0 || status != "uncertain" || !strings.Contains(text, "may have reached") ||
		took < 4900*time.Millisecond || took > 6*time.Second {
		t.Fatalf("%v after %v", res, took)
	}
	if res, open := r.next(); open {
		t.Fatalf("answered %v instead of closing the channel", res)
	}
	if err := r.wait(); !errors.Is(err, errRestart) {
		t.Fatalf("ended with %v", err)
	}
	if closes.Load() != 0 || disconnects.Load() != 1 {
		t.Fatalf("%d closes, %d disconnects", closes.Load(), disconnects.Load())
	}
}

// A connector that honours ctx answers itself, just before the deadline, and
// the worker goes on.
func TestAMutatingCallThatHonoursItsContextKeepsTheWorker(t *testing.T) {
	t.Parallel()
	r := newRig(t, &fake{
		place: func(ctx context.Context, _ OrderRequest) Outcome { <-ctx.Done(); return Uncertain("timeout") },
		close: func(context.Context, CloseRequest) Outcome { return Uncertain("closed") },
	}, Credentials{}, func(w *worker) { w.margin = 4900 * time.Millisecond })
	// min(margin, a tenth) applies: 500 ms before the deadline
	if _, text := outcomeOf(t, r.call(1, "place", 5000, placeArgs)); text != "timeout" {
		t.Fatal(text)
	}
	if _, text := outcomeOf(t, r.call(2, "close", 5000,
		`{"reference":"nile-a2","symbol":"EURUSD","side":"buy","volume":"0.10"}`)); text != "closed" {
		t.Fatal(text)
	}
}

func TestMutatingCallsRunOneAtATimeInOrderBesideReads(t *testing.T) {
	t.Parallel()
	var running, max, order atomic.Int32
	gate := make(chan struct{})
	r := newRig(t, &fake{
		place: func(_ context.Context, q OrderRequest) Outcome {
			if n := running.Add(1); n > max.Load() {
				max.Store(n)
			}
			defer running.Add(-1)
			<-gate
			return Uncertain(fmt.Sprintf("%s ran as %d", q.Reference, order.Add(1)))
		},
		session: func(context.Context) (Session, error) { return Session{State: Connected}, nil },
	}, Credentials{})
	for i := 1; i <= 3; i++ {
		r.send(i, "place", 10000, strings.Replace(placeArgs, "nile-a1", fmt.Sprintf("nile-a%d", i), 1))
	}
	if res := r.call(9, "session", 1000, "{}"); res["id"] != 9.0 {
		t.Fatalf("a read waits for a mutating call: %v", res)
	}
	close(gate)
	for i := 1; i <= 3; i++ {
		res, _ := r.next()
		if _, text := outcomeOf(t, res); text != fmt.Sprintf("nile-a%d ran as %d", i, i) {
			t.Fatal(text)
		}
	}
	if max.Load() != 1 {
		t.Fatalf("%d mutating calls at once", max.Load())
	}
}

func TestThreeHungReadsInARowEndTheWorker(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)
	c := &fake{
		account: func(context.Context) (Account, error) { <-release; return Account{}, nil },
		// honours ctx: a slow answer, not a hung connector
		orders:  func(ctx context.Context) (Book, error) { <-ctx.Done(); return Book{}, ctx.Err() },
		session: func(context.Context) (Session, error) { return Session{State: Connected}, nil },
	}
	r := newRig(t, c, Credentials{})
	hang := func(id int) {
		if code, msg := errorOf(t, r.call(id, "account", 1000, "{}")); code != "venue_error" || msg != "deadline exceeded" {
			t.Fatal(code, msg)
		}
	}
	hang(1)
	if code, msg := errorOf(t, r.call(2, "orders", 1000, "{}")); code != "venue_error" || !strings.Contains(msg, "context deadline") {
		t.Fatal(code, msg)
	}
	hang(3)
	hang(4)
	if res := r.call(5, "session", 1000, "{}"); res["result"] == nil { // resets the count
		t.Fatal(res)
	}
	for i := 6; i <= 8; i++ { // the lanes are full from 7 on: these never start
		hang(i)
	}
	if _, open := r.next(); open {
		t.Fatal("still open")
	}
	if err := r.wait(); !errors.Is(err, errRestart) {
		t.Fatal(err)
	}
}

func TestAHungScheduleTakesNoPlaceOfTheOtherReads(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	c := &fullFake{fake: fake{session: func(context.Context) (Session, error) { return Session{State: Connected}, nil }}}
	c.schedule = func(context.Context, []string) ([]SymbolSchedule, error) { <-release; return nil, nil }
	r := newRig(t, c, Credentials{})
	const asked = `{"symbols":["EURUSD"]}`
	if _, msg := errorOf(t, r.call(1, "schedule", 1000, asked)); msg != "deadline exceeded" {
		t.Fatal(msg)
	}
	for i := 2; i <= 2+readLanes+readMissLimit; i++ {
		if _, msg := errorOf(t, r.call(i, "schedule", 5000, asked)); !strings.Contains(msg, "has not returned") {
			t.Fatal(msg)
		}
	}
	if res := r.call(20, "session", 1000, "{}"); res["result"] == nil {
		t.Fatal(res)
	}
	close(release)
	for i := 21; ; i++ {
		res := r.call(i, "schedule", 1000, asked)
		if res["result"] != nil {
			break
		}
		if i > 200 {
			t.Fatal(res)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestReadErrors(t *testing.T) {
	quietLog(t)
	for name, tc := range map[string]struct {
		err        error
		code, text string
		retry      any
	}{
		"not connected":  {fmt.Errorf("socket: %w", ErrNotConnected), "not_connected", "socket: not connected", nil},
		"own text":       {NotConnected("signed out"), "not_connected", "signed out", nil},
		"rate limited":   {fmt.Errorf("orders: %w", &RateLimitedError{RetryAfter: time.Hour}), "venue_error", "orders: the broker rate-limited the call", 600000.0},
		"unsupported":    {ErrUnsupported, "unsupported_method", "not implemented", nil},
		"redacted error": {errors.New("token hunter2 expired"), "venue_error", "token *** expired", nil},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, &fake{positions: func(context.Context) ([]Position, error) { return nil, tc.err }},
				NewCredentials(map[string]string{"p": "hunter2"}))
			res := r.call(1, "positions", 1000, "{}")
			code, text := errorOf(t, res)
			var retry any
			if m, ok := res["meta"].(map[string]any); ok {
				retry = m["rate_limited"].(map[string]any)["retry_after_ms"]
			}
			if code != tc.code || text != tc.text || retry != tc.retry {
				t.Fatalf("%v", res)
			}
		})
	}
	r := newRig(t, &fake{}, Credentials{}) // every read panics
	if code, text := errorOf(t, r.call(1, "account", 1000, "{}")); code != "venue_error" || !strings.Contains(text, "panic") {
		t.Fatal(code, text)
	}
}

func TestAnInvalidAnswerIsAnInternalError(t *testing.T) {
	d := MustDecimal("1")
	order := FoundOrder{ID: "O", Reference: "nile-a", State: StateFilled}
	for name, c := range map[string]*fake{
		"account": {account: func(context.Context) (Account, error) { return Account{}, nil }},
		"quotes":  {quotes: func(context.Context, []string) ([]Quote, error) { return []Quote{{Symbol: "A", Bid: d, Ask: d}}, nil }},
		"symbols": {symbols: func(context.Context) ([]SymbolSpec, error) { return []SymbolSpec{{Name: "EUR USD"}}, nil }},
		"session": {session: func(context.Context) (Session, error) { return Session{State: Locked}, nil }},
		"session while reconnecting": {session: func(context.Context) (Session, error) {
			return Session{State: Reconnecting, CloseOnly: KeyCanWithdraw}, nil
		}},
		"session with another reason": {session: func(context.Context) (Session, error) {
			return Session{State: Connected, CloseOnly: "other"}, nil
		}},
		"deals": {deals: func(context.Context, time.Time, string) (DealPage, error) { return DealPage{}, nil }},
		"find": {find: func(context.Context, string, time.Time) (Found, error) {
			return Found{testTime, []FoundOrder{order}}, nil
		}},
		"orders": {orders: func(context.Context) (Book, error) { return Book{true, make([]PendingOrder, 10_001)}, nil }},
		"positions": {positions: func(context.Context) ([]Position, error) {
			return []Position{{ID: "P", Symbol: "A", Side: "long"}}, nil
		}},
	} {
		args := map[string]string{"quotes": `{"symbols":["A"]}`, "deals": `{"since":"2026-12-01T00:00:00Z"}`,
			"find": `{"reference":"nile-a","since":"2026-12-01T00:00:00Z"}`}[name]
		if args == "" {
			args = "{}"
		}
		method, _, _ := strings.Cut(name, " ")
		code, text := errorOf(t, newRig(t, c, Credentials{}).call(1, method, 1000, args))
		if code != "internal" || !strings.Contains(text, "the connector's answer is invalid") {
			t.Errorf("%s: %s %s", name, code, text)
		}
	}
}

func TestAnAnswerAboveOneMiBIsSaidNotDropped(t *testing.T) {
	many := make([]SymbolSpec, 10_000)
	for i := range many {
		many[i] = SymbolSpec{Name: "S", Description: strings.Repeat("d", 200), TradeDirections: Both}
	}
	r := newRig(t, &fake{symbols: func(context.Context) ([]SymbolSpec, error) { return many, nil }}, Credentials{})
	if code, text := errorOf(t, r.call(1, "symbols", 10000, "{}")); code != "internal" || !strings.Contains(text, "too large") {
		t.Fatal(code, text)
	}
}

func TestAClosedChannelEndsTheBrokerSession(t *testing.T) {
	quietLog(t)
	for name, disconnect := range map[string]func(context.Context) error{
		"clean": func(context.Context) error { return nil },
		"error": func(context.Context) error { return errors.New("no") },
		"panic": func(context.Context) error { panic("no") },
		"hung":  func(context.Context) error { select {} },
	} {
		called := make(chan struct{}, 2)
		r := newRig(t, &fake{disconnect: func(ctx context.Context) error {
			called <- struct{}{}
			return disconnect(ctx)
		}}, Credentials{}, func(w *worker) { w.exitLimit = 50 * time.Millisecond })
		_ = r.conn.Close()
		if err := r.wait(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		if len(called) != 1 {
			t.Errorf("%s: %d disconnects", name, len(called))
		}
	}
}

func TestServeConnGivesParamsAndCredentials(t *testing.T) {
	ours, theirs := net.Pipe()
	got := make(chan Env, 1)
	c := &fake{connect: func(_ context.Context, e Env) (Session, error) { got <- e; return Session{State: Connected}, nil }}
	done := make(chan error, 1)
	go func() {
		done <- ServeConn(theirs, c, NewParams(map[string]string{"n": "7"}), NewCredentials(map[string]string{"u": "me"}))
	}()
	r := &rig{t: t, conn: ours, done: done}
	r.call(1, "connect", 1000, `{"rate_budget_per_second":4}`)
	e := <-got
	if n, err := e.Params.Int("n"); n != 7 || err != nil || e.Credentials.Reveal("u") != "me" || e.RateBudget != 4 {
		t.Fatalf("%+v", e)
	}
	_ = ours.Close()
	if err := r.wait(); err != nil {
		t.Fatal(err)
	}
}

func TestNothingIsLeftOutSilently(t *testing.T) {
	// optional values that are set reach the wire
	d := MustDecimal("0.5")
	got := map[string]map[string]any{}
	id := func(s string) string { return s }
	add := func(k string, m map[string]any, err error) {
		if err != nil {
			t.Errorf("%s: %v", k, err)
		}
		got[k] = m
	}
	m, err := wirePosition(Position{"P", "A", Buy, d, d, &d, &d, testTime, "r", &d, &d}, id)
	add("position 11", m, err)
	m, err = wirePending(PendingOrder{"O", "A", Sell, StopLimit, d, d, &d, &d, &d, GTD, testTime, testTime, "r"}, id)
	add("pending 13", m, err)
	m, err = wireDeal(Deal{"X", "O", "P", "A", Buy, d, d, testTime, d, &d, &d, "r", EntryInOut}, id)
	add("deal 13", m, err)
	m, err = wireSymbol(SymbolSpec{"A", "text", d, d, d, d, 5, Both, &d, &d, &d}, id)
	add("symbol 11", m, err)
	m, err = wireBalanceOp(BalanceOp{"B", testTime, Deposit, d, "USD", "text"}, id)
	add("balance op 6", m, err)
	for k, m := range got {
		if want := k[strings.LastIndex(k, " ")+1:]; fmt.Sprint(len(m)) != want {
			b, _ := json.Marshal(m)
			t.Errorf("%s: %d fields: %s", k, len(m), b)
		}
	}
}

// The late return of a hung order frees the lane; the close that waited there
// must still not start in a worker that is ending.
func TestAWaitingCloseNeverStartsAfterAMissedDeadline(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	var closes atomic.Int32
	r := newRig(t, &fake{
		place: func(context.Context, OrderRequest) Outcome { <-release; return Uncertain("late") },
		close: func(context.Context, CloseRequest) Outcome { closes.Add(1); return Uncertain("x") },
	}, Credentials{})
	r.send(1, "place", 5000, placeArgs)
	r.send(2, "close", 9000, closeArgs)
	if res, _ := r.next(); res["id"] != 1.0 {
		t.Fatal(res)
	}
	close(release)
	if err := r.wait(); !errors.Is(err, errRestart) {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if closes.Load() != 0 {
		t.Fatal("the close was started")
	}
}

func TestAWaitingCallNeverStartsAfterTheChannelClosed(t *testing.T) {
	release, started := make(chan struct{}), make(chan struct{})
	var closes atomic.Int32
	r := newRig(t, &fake{
		place: func(context.Context, OrderRequest) Outcome { close(started); <-release; return Uncertain("late") },
		close: func(context.Context, CloseRequest) Outcome { closes.Add(1); return Uncertain("x") },
		disconnect: func(context.Context) error { // the hung order returns meanwhile
			close(release)
			time.Sleep(100 * time.Millisecond)
			return nil
		},
	}, Credentials{})
	r.send(1, "place", 5000, placeArgs)
	r.send(2, "close", 9000, closeArgs)
	<-started
	_ = r.conn.Close()
	if err := r.wait(); err != nil {
		t.Fatal(err)
	}
	if closes.Load() != 0 {
		t.Fatal("the close was started")
	}
}

// Too little of its deadline is left for a call that waited this long.
func TestACallWhoseContextEndedWhileItWaitedIsNotStarted(t *testing.T) {
	t.Parallel()
	r := newRig(t, &fake{
		place: func(context.Context, OrderRequest) Outcome {
			time.Sleep(4700 * time.Millisecond)
			return Uncertain("first")
		},
		close: func(context.Context, CloseRequest) Outcome { panic("started") },
	}, Credentials{})
	r.send(1, "place", 9000, placeArgs)
	r.send(2, "close", 5000, closeArgs)
	for _, want := range []string{"first", "nothing was sent"} {
		res, _ := r.next()
		if _, text := outcomeOf(t, res); !strings.Contains(text, want) {
			t.Fatal(res)
		}
	}
}

// A call that waited past its own deadline was not sent, says so, and leaves
// the call before it alone.
func TestACallThatOnlyWaitedSaysNothingWasSent(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	r := newRig(t, &fake{
		place: func(context.Context, OrderRequest) Outcome { <-release; return Uncertain("first") },
		close: func(context.Context, CloseRequest) Outcome { panic("started") },
	}, Credentials{})
	r.send(1, "place", 9000, placeArgs)
	r.send(2, "close", 5000, closeArgs)
	res, _ := r.next()
	if status, text := outcomeOf(t, res); res["id"] != 2.0 || status != "uncertain" || !strings.Contains(text, "nothing was sent") {
		t.Fatal(res)
	}
	close(release)
	res, _ = r.next()
	if _, text := outcomeOf(t, res); res["id"] != 1.0 || text != "first" {
		t.Fatal(res)
	}
	// and the worker still trades
	if _, text := outcomeOf(t, r.call(3, "place", 5000, placeArgs)); text != "first" {
		t.Fatal(text)
	}
}

func TestALateReadIsAnsweredOnce(t *testing.T) {
	t.Parallel()
	returned := make(chan struct{})
	r := newRig(t, &fake{
		account: func(context.Context) (Account, error) {
			time.Sleep(1100 * time.Millisecond)
			defer close(returned)
			return Account{}, errors.New("late")
		},
		session: func(context.Context) (Session, error) { return Session{State: Connected}, nil },
	}, Credentials{})
	if _, text := errorOf(t, r.call(1, "account", 1000, "{}")); text != "deadline exceeded" {
		t.Fatal(text)
	}
	<-returned
	time.Sleep(50 * time.Millisecond) // a second answer would be waiting now
	if res := r.call(2, "session", 1000, "{}"); res["id"] != 2.0 {
		t.Fatalf("answered twice: %v", res)
	}
}

func TestAMissingModifyIsUncertainAndAMisspeltOneIsRefused(t *testing.T) {
	r := newRig(t, &fake{}, Credentials{})
	status, text := outcomeOf(t, r.call(1, "modify", 5000, `{}`))
	if status != "uncertain" || !strings.Contains(text, "not implemented; nothing was sent") {
		t.Fatal(status, text)
	}
	if err := newRig(t, &wrongModify{}, Credentials{}).wait(); err == nil || !strings.Contains(err.Error(), "Modify has the wrong signature") {
		t.Fatal(err)
	}
	if err := newRig(t, byValue{&fake{}}, Credentials{}).wait(); err == nil || !strings.Contains(err.Error(), "receiver") {
		t.Fatal(err)
	}
}

type wrongModify struct{ fake }

type byValue struct{ Connector }

func (*byValue) Modify(context.Context, ModifyRequest) Outcome { return Outcome{} }

func (*wrongModify) Modify(context.Context, ModifyRequest) error { return nil }

func TestGoexitIsAnswered(t *testing.T) {
	r := newRig(t, &fake{
		place:   func(context.Context, OrderRequest) Outcome { runtime.Goexit(); return Outcome{} },
		account: func(context.Context) (Account, error) { runtime.Goexit(); return Account{}, nil },
	}, Credentials{})
	if status, _ := outcomeOf(t, r.call(1, "place", 5000, placeArgs)); status != "uncertain" {
		t.Fatal(status)
	}
	if code, _ := errorOf(t, r.call(2, "account", 1000, "{}")); code != "venue_error" {
		t.Fatal(code)
	}
}

func TestAHungOrderEndsTheWorkerWhenThePlatformStoppedReading(t *testing.T) {
	t.Parallel()
	r := newRig(t, &fake{place: func(context.Context, OrderRequest) Outcome { select {} }}, Credentials{})
	r.send(1, "place", 5000, placeArgs)
	select { // the answer is never read
	case err := <-r.done:
		if !errors.Is(err, errRestart) {
			t.Fatal(err)
		}
	case <-time.After(7 * time.Second):
		t.Fatal("the worker is still alive")
	}
}
