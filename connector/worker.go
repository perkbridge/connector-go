package connector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"reflect"
	"runtime/debug"
	"sync"
	"time"
)

const (
	protocol = "perkbridge.connector.rpc/v1"
	// Version is the SDK version, reported to the platform.
	Version = "0.1.0"

	maxID           = 1<<53 - 1
	minDeadlineMS   = 1000
	minMutatingMS   = 5000
	maxDeadlineMS   = 30000
	maxRetryAfterMS = 600_000

	readLanes = 4
	// readMissLimit: this many reads in a row that had not returned at their
	// deadline end the worker (ADR-075 D3.10).
	readMissLimit = 3
	// methodSchedule is the read with a slot of its own.
	methodSchedule = "schedule"
	// answerMargin is the most time kept back from a call's deadline for the
	// answer; ctx ends this much earlier.
	answerMargin   = 500 * time.Millisecond
	exitDisconnect = 1500 * time.Millisecond
	// lastAnswerWait is how long the final answer may wait for a platform that
	// has stopped reading.
	lastAnswerWait = 500 * time.Millisecond
)

// errRestart ends a worker whose connector no longer returns in time: the
// platform restarts it.
var errRestart = errors.New("the worker must be restarted")

var allMethods = []string{
	"describe", "connect", "session", "disconnect", "account", "symbols", "quotes", "bars",
	"place", "modify", "cancel", "close", "positions", "orders", "deals", "balance_ops", "schedule", "find",
}

func isMutating(method string) bool {
	return method == "place" || method == "modify" || method == "cancel" || method == "close"
}

// Serve runs the connector on the channel the platform gave this process and
// never returns: the process ends when the platform closes the channel. Call
// it at the end of main.
func Serve(c Connector) {
	code, err := serveProcess(c)
	if err != nil {
		fmt.Fprintln(os.Stderr, "connector: "+err.Error())
	}
	// os.Exit: a call hung inside the broker must not keep the process alive
	os.Exit(code)
}

func serveProcess(c Connector) (int, error) {
	params, err := loadParams(envOr("PERKBRIDGE_CONNECTOR_PROPERTIES", defaultPropertiesPath))
	if err != nil {
		return 78, err
	}
	creds, err := loadCredentials(envOr("PERKBRIDGE_CONNECTOR_CREDENTIALS", defaultCredentialsPath))
	if err != nil {
		return 78, err
	}
	f := os.NewFile(3, "connector-channel")
	conn, err := net.FileConn(f)
	if err != nil {
		return 64, errors.New("no platform channel on file descriptor 3: the platform starts this program, or use ServeConn in a test")
	}
	_ = f.Close() // conn is its own copy
	if err := ServeConn(conn, c, params, creds); err != nil {
		return 70, err
	}
	return 0, nil
}

// ServeConn runs the connector on conn until the other end closes it, for
// tests; a real connector calls [Serve]. It returns nil after a clean end. It
// closes conn and calls Disconnect once (for at most 1.5 seconds) before it
// returns.
func ServeConn(conn io.ReadWriteCloser, c Connector, params Params, creds Credentials) error {
	return newWorker(conn, c, params, creds).serve()
}

type worker struct {
	conn    io.ReadWriteCloser
	c       Connector
	params  Params
	creds   Credentials
	secrets []string
	methods map[string]bool

	lanes chan struct{} // slots of the concurrent reads
	hours chan struct{} // the one slot of schedule: a hung one takes no read's place

	writeMu sync.Mutex

	mu      sync.Mutex
	lastMut chan struct{} // closed when the mutating call before the next one is over
	misses  int           // reads in a row that had not returned at their deadline
	fatal   error         // why the worker ends itself
	closing bool          // the channel is over

	margin    time.Duration
	exitLimit time.Duration
}

func newWorker(conn io.ReadWriteCloser, c Connector, params Params, creds Credentials) *worker {
	w := &worker{conn: conn, c: c, params: params, creds: creds, secrets: creds.secretValues(),
		methods: map[string]bool{}, lanes: make(chan struct{}, readLanes), hours: make(chan struct{}, 1),
		margin: answerMargin, exitLimit: exitDisconnect}
	for _, m := range allMethods {
		w.methods[m] = true
	}
	_, w.methods["bars"] = c.(BarsProvider)
	_, w.methods["balance_ops"] = c.(BalanceOpsProvider)
	_, w.methods[methodSchedule] = c.(ScheduleProvider)
	_, w.methods["modify"] = c.(Modifier)
	return w
}

func (w *worker) redact(s string) string { return redact(s, w.secrets) }

// checkOptional refuses a connector with an optional method of the wrong
// signature: it would otherwise count as left out without a word.
func (w *worker) checkOptional() error {
	t := reflect.TypeOf(w.c)
	if t.Kind() != reflect.Pointer { // methods on the pointer would be left out too
		t = reflect.PointerTo(t)
	}
	for name, m := range map[string]string{"Bars": "bars", "BalanceOps": "balance_ops", "Schedule": "schedule", "Modify": "modify"} {
		if f, has := t.MethodByName(name); has && !w.methods[m] {
			return fmt.Errorf("the connector's method %s has the wrong signature or receiver: %v (see BarsProvider, BalanceOpsProvider, ScheduleProvider and Modifier)", name, f.Type)
		}
	}
	return nil
}

func (w *worker) serve() error {
	if err := w.checkOptional(); err != nil {
		_ = w.conn.Close()
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := w.loop(ctx)
	w.mu.Lock()
	w.closing = true // a call still waiting its turn is not started any more
	w.mu.Unlock()
	_ = w.conn.Close() // the platform sees a broken worker at once
	w.disconnectOnExit()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.fatal != nil {
		return w.fatal
	}
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func (w *worker) loop(ctx context.Context) error {
	for {
		body, err := readFrame(w.conn)
		if err != nil {
			return err
		}
		req, err := decodeRequest(body)
		if err != nil {
			return err
		}
		w.dispatch(ctx, req)
	}
}

// disconnectOnExit ends the broker session when the channel is gone, so a
// broker with one session per login sees the old one end before the next
// worker signs in. Best effort: a hung Disconnect is abandoned.
func (w *worker) disconnectOnExit() {
	ctx, cancel := context.WithTimeout(context.Background(), w.exitLimit)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = recover() }()
		_ = w.c.Disconnect(ctx)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

type request struct {
	id       int64
	method   string
	deadline time.Duration
	args     map[string]any
}

func decodeRequest(body []byte) (request, error) {
	v, err := decodeBody(body)
	if err != nil {
		return request{}, err
	}
	m, ok := v.(map[string]any)
	if !ok {
		return request{}, frameErr("a request is an object")
	}
	a := newArgs(m)
	r := request{id: a.intBetween("id", 1, maxID), method: a.enum("method", allMethods...)}
	ms := a.intBetween("deadline_ms", minDeadlineMS, maxDeadlineMS)
	if isMutating(r.method) && ms < minMutatingMS {
		a.fail("deadline_ms", "must be at least 5000 for a mutating call")
	}
	r.deadline = time.Duration(ms) * time.Millisecond
	a.seen["args"] = true
	if r.args, ok = m["args"].(map[string]any); !ok {
		a.fail("args", "must be an object")
	}
	if err := a.done(); err != nil {
		return request{}, frameErr("request: %v", err)
	}
	return r, nil
}

// call is one request in progress. Exactly one answer is sent: the
// connector's, or the one of the deadline.
type call struct {
	w   *worker
	req request

	mu       sync.Mutex
	answered bool
	started  bool
	retry    *time.Duration // the broker's rate limit, if it was hit
}

type callKey struct{}

// NoteRateLimited tells the platform that the broker rate-limited this call,
// so it backs off. ctx is the one the method received.
func NoteRateLimited(ctx context.Context, retryAfter time.Duration) {
	if c, ok := ctx.Value(callKey{}).(*call); ok {
		c.mu.Lock()
		c.retry = &retryAfter
		c.mu.Unlock()
	}
}

// answer sends the connector's answer, unless the deadline came first. A read
// that returned in time ends a run of missed ones.
func (c *call) answer(frame map[string]any) {
	c.mu.Lock()
	first := !c.answered
	c.answered = true
	c.mu.Unlock()
	if !first {
		return
	}
	if !isMutating(c.req.method) && c.req.method != methodSchedule {
		c.w.mu.Lock()
		c.w.misses = 0
		c.w.mu.Unlock()
	}
	c.transmit(frame)
}

// expire takes the answer over at the deadline. started says whether the
// connector was called. For a mutating call that was, the worker is marked as
// ending in the same step, so that no later mutating call can start.
func (c *call) expire() (first, started bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.answered {
		return false, c.started
	}
	c.answered = true
	if c.started && isMutating(c.req.method) {
		c.w.setFatal(c.req.method + " did not return by its deadline")
	}
	return true, c.started
}

func (c *call) transmit(frame map[string]any) {
	c.mu.Lock()
	retry := c.retry
	c.mu.Unlock()
	frame["id"] = c.req.id
	if retry != nil {
		ms := min(max(retry.Milliseconds(), 0), maxRetryAfterMS)
		frame["meta"] = map[string]any{"rate_limited": map[string]any{"retry_after_ms": ms}}
	}
	c.w.send(frame)
}

// begin reports whether the connector may still be called.
func (c *call) begin() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.started = !c.answered
	return c.started
}

func (w *worker) send(frame map[string]any) {
	b, err := encodeFrame(frame)
	if err != nil { // too large: say so instead of staying silent
		const why = "the answer was too large to send"
		small := map[string]any{"id": frame["id"], "error": map[string]any{"code": "internal", "message": why}}
		if res, ok := frame["result"].(map[string]any); ok && res["status"] != nil {
			small = map[string]any{"id": frame["id"], "result": wireUncertain(why, w.redact)}
		}
		b, _ = encodeFrame(small)
	}
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	_, _ = w.conn.Write(b) // a broken channel ends the read loop too
}

func errorFrame(code, message string) map[string]any {
	return map[string]any{"error": map[string]any{"code": code, "message": clip(message, maxMessage)}}
}

func (w *worker) uncertain(reason string) map[string]any {
	return map[string]any{"result": wireUncertain(reason, w.redact)}
}

func (w *worker) dispatch(ctx context.Context, req request) {
	c := &call{w: w, req: req}
	if !w.methods[req.method] {
		why := req.method + " is not implemented"
		if isMutating(req.method) { // never an error answer
			c.transmit(w.uncertain(why + "; nothing was sent"))
		} else {
			c.transmit(errorFrame("unsupported_method", why))
		}
		return
	}
	if req.method == methodSchedule {
		select {
		case w.hours <- struct{}{}:
		default:
			c.transmit(errorFrame("venue_error", "an earlier schedule call has not returned"))
			return
		}
	}
	timer := time.AfterFunc(req.deadline, func() { w.missed(c) })
	margin := min(w.margin, req.deadline/10)
	cctx, cancel := context.WithTimeout(context.WithValue(ctx, callKey{}, c), req.deadline-margin)
	finish := func() { timer.Stop(); cancel() }
	if isMutating(req.method) {
		// a chain in arrival order: one at a time, and slow reads never delay
		// a close
		w.mu.Lock()
		prev, mine := w.lastMut, make(chan struct{})
		w.lastMut = mine
		w.mu.Unlock()
		go func() {
			defer close(mine)
			defer finish()
			frame := w.uncertain("the connector ended its goroutine")
			defer func() { c.answer(frame) }() // also after runtime.Goexit
			if prev != nil {
				<-prev
			}
			frame = w.mutate(cctx, c)
		}()
		return
	}
	lanes := w.lanes
	if req.method == methodSchedule {
		lanes = w.hours // taken before the timer started
	}
	go func() {
		if req.method != methodSchedule {
			select {
			case lanes <- struct{}{}:
			case <-cctx.Done():
				cancel()
				return // the timer still runs and answers at the deadline
			}
		}
		defer finish()
		frame := errorFrame("venue_error", "the connector ended its goroutine")
		defer func() { c.answer(frame) }() // also after runtime.Goexit
		defer func() { <-lanes }()         // before the answer: the slot is free for the next call
		frame = w.read(cctx, c)
	}()
}

// missed answers a call that has not returned at its deadline. A mutating
// call may still reach the broker, and a connector that ignores ctx holds its
// lane for good, so the worker then ends and the platform starts a new one;
// it settles the order with Find. The same goes for repeated reads.
func (w *worker) missed(c *call) {
	first, started := c.expire()
	if !first {
		return
	}
	if isMutating(c.req.method) {
		if started {
			w.last(c, w.uncertain("the call passed its deadline; it may have reached the broker"))
		} else { // the call it waited for has its own deadline
			c.transmit(w.uncertain("the call passed its deadline while it waited for another; nothing was sent"))
		}
		return
	}
	if c.req.method == methodSchedule { // it holds only its own slot
		c.transmit(errorFrame("venue_error", "deadline exceeded"))
		return
	}
	w.mu.Lock()
	w.misses++ // before the answer: the next read may end the run
	over := w.misses >= readMissLimit
	w.mu.Unlock()
	late := errorFrame("venue_error", "deadline exceeded")
	if !over {
		c.transmit(late)
		return
	}
	w.setFatal(fmt.Sprintf("%d reads in a row did not return by their deadline", readMissLimit))
	w.last(c, late)
}

// last sends the final answer and closes the channel, also when the platform
// has stopped reading.
func (w *worker) last(c *call, frame map[string]any) {
	unblock := time.AfterFunc(lastAnswerWait, func() { _ = w.conn.Close() })
	defer unblock.Stop()
	c.transmit(frame)
	_ = w.conn.Close()
}

// setFatal records why the worker ends itself. Closing the channel then stops
// the read loop.
func (w *worker) setFatal(why string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.fatal == nil {
		w.fatal = fmt.Errorf("%w: %s", errRestart, why)
	}
}

// ended reports whether the worker is ending itself.
func (w *worker) ended() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.fatal != nil || w.closing
}

// mutate runs a mutating call. Whatever goes wrong is uncertain, never an
// error answer.
func (w *worker) mutate(ctx context.Context, c *call) (frame map[string]any) {
	run, err := w.bindMutating(c.req)
	if err != nil {
		return w.uncertain("bad arguments, nothing was sent: " + err.Error())
	}
	if ctx.Err() != nil || w.ended() || !c.begin() {
		return w.uncertain("the worker is ending or the call waited too long; nothing was sent")
	}
	defer func() {
		if p := recover(); p != nil {
			w.logPanic(c.req.method, p)
			frame = w.uncertain(fmt.Sprintf("panic in the connector: %v", p))
		}
	}()
	return map[string]any{"result": wireOutcome(run(ctx), w.redact)}
}

func (w *worker) logPanic(method string, p any) {
	log.Print(w.redact(fmt.Sprintf("connector: panic in %s: %v\n%s", method, p, debug.Stack())))
}

func (w *worker) bindMutating(req request) (func(context.Context) Outcome, error) {
	switch req.method {
	case "place":
		r, err := readOrder(req.args)
		return func(ctx context.Context) Outcome { return w.c.Place(ctx, r) }, err
	case "modify":
		r, err := readModify(req.args)
		return func(ctx context.Context) Outcome { return w.c.(Modifier).Modify(ctx, r) }, err
	case "cancel":
		r, err := readCancel(req.args)
		return func(ctx context.Context) Outcome { return w.c.Cancel(ctx, r) }, err
	default:
		r, err := readClose(req.args)
		return func(ctx context.Context) Outcome { return w.c.Close(ctx, r) }, err
	}
}

// readCall is a bound read: it calls the connector and converts its answer.
// bad reports an answer that breaks the contract, err the connector's error.
type readCall func(ctx context.Context) (result map[string]any, bad, err error)

func (w *worker) read(ctx context.Context, c *call) (frame map[string]any) {
	run, err := w.bindRead(c.req)
	if err != nil {
		return errorFrame("bad_arguments", w.redact(err.Error()))
	}
	if !c.begin() {
		return errorFrame("venue_error", "deadline exceeded")
	}
	defer func() {
		if p := recover(); p != nil {
			w.logPanic(c.req.method, p)
			frame = errorFrame("venue_error", w.redact(fmt.Sprintf("panic in the connector: %v", p)))
		}
	}()
	result, bad, err := run(ctx)
	if err != nil {
		return w.readError(ctx, err)
	}
	if bad != nil {
		return errorFrame("internal", w.redact("the connector's answer is invalid: "+bad.Error()))
	}
	return map[string]any{"result": result}
}

func (w *worker) readError(ctx context.Context, err error) map[string]any {
	var limited *RateLimitedError
	code := "venue_error"
	switch {
	case errors.As(err, &limited):
		NoteRateLimited(ctx, limited.RetryAfter)
	case errors.Is(err, ErrNotConnected):
		code = "not_connected"
	case errors.Is(err, ErrUnsupported):
		code = "unsupported_method"
	}
	return errorFrame(code, w.redact(err.Error()))
}

// one binds a read that returns one value, list one that returns many.
func one[T any](w *worker, conv func(T, redactor) (map[string]any, error), f func(context.Context) (T, error)) readCall {
	return func(ctx context.Context) (map[string]any, error, error) {
		v, err := f(ctx)
		if err != nil {
			return nil, nil, err
		}
		out, bad := conv(v, w.redact)
		return out, bad, nil
	}
}

func list[T any](w *worker, limit int, conv func(T, redactor) (map[string]any, error), f func(context.Context) ([]T, error)) readCall {
	return func(ctx context.Context) (map[string]any, error, error) {
		v, err := f(ctx)
		if err != nil {
			return nil, nil, err
		}
		items, bad := convertAll(v, limit, w.redact, conv)
		return map[string]any{"items": items}, bad, nil
	}
}

func (w *worker) bindRead(req request) (readCall, error) {
	a := newArgs(req.args)
	var run readCall
	switch req.method {
	case "describe":
		run = func(context.Context) (map[string]any, error, error) { return w.describe(), nil, nil }
	case "connect":
		env := Env{Params: w.params, Credentials: w.creds, RateBudget: int(a.intBetween("rate_budget_per_second", 1, 1000))}
		run = one(w, wireSession, func(ctx context.Context) (Session, error) { return w.c.Connect(ctx, env) })
	case "session":
		run = one(w, wireSession, w.c.Session)
	case "disconnect":
		run = func(ctx context.Context) (map[string]any, error, error) {
			return map[string]any{}, nil, w.c.Disconnect(ctx)
		}
	case "account":
		run = one(w, wireAccount, w.c.Account)
	case "symbols":
		run = list(w, maxItems, wireSymbol, w.c.Symbols)
	case "quotes":
		names := a.symbols(maxQuotes)
		run = list(w, maxQuotes, wireQuote, func(ctx context.Context) ([]Quote, error) { return w.c.Quotes(ctx, names) })
	case "bars":
		symbol, tf := a.name("symbol"), Timeframe(a.enum("timeframe", "M1", "M5", "M15", "M30", "H1", "H4", "D1"))
		start, end := a.time("start"), a.time("end")
		run = list(w, maxItems, wireBar, func(ctx context.Context) ([]Bar, error) {
			return w.c.(BarsProvider).Bars(ctx, symbol, tf, start, end)
		})
	case "positions":
		run = list(w, maxItems, wirePosition, w.c.Positions)
	case "orders":
		run = one(w, wireBook, w.c.Orders)
	case "deals":
		since, cursor := a.time("since"), ""
		if a.has("cursor") {
			if cursor = a.str("cursor"); len(cursor) > maxText {
				a.fail("cursor", "must be at most 256 bytes")
			}
		}
		run = one(w, wireDeals, func(ctx context.Context) (DealPage, error) { return w.c.Deals(ctx, since, cursor) })
	case "balance_ops":
		since := a.time("since")
		run = one(w, wireBalanceOps, func(ctx context.Context) (BalanceOps, error) {
			return w.c.(BalanceOpsProvider).BalanceOps(ctx, since)
		})
	case methodSchedule:
		names := a.symbols(maxSchedules)
		run = list(w, maxSchedules, wireSchedule, func(ctx context.Context) ([]SymbolSchedule, error) {
			return w.c.(ScheduleProvider).Schedule(ctx, names)
		})
	default: // find
		ref, since := a.reference(), a.time("since")
		run = one(w, wireFound, func(ctx context.Context) (Found, error) { return w.c.Find(ctx, ref, since) })
	}
	return run, a.done()
}

func (w *worker) describe() map[string]any {
	methods := make([]string, 0, len(allMethods))
	for _, m := range allMethods {
		if w.methods[m] {
			methods = append(methods, m)
		}
	}
	return map[string]any{"protocol": protocol, "methods": methods,
		"sdk": map[string]any{"language": "go", "version": Version}}
}
