# Write your own connector (Go)

A connector is the broker part of a trading account on PerkBridge Connect. You
write one Go type that talks to your broker's API. Risk limits, halts,
close-only, the order journal and statistics stay with the platform.

> **Status.** PerkBridge Connect accepts, builds and checks Go connectors. Its Go
> runtime image is not published yet, so none runs until then. You can write and
> test one with this SDK now.

## Start

1. Implement [`connector.Connector`](../connector/connector.go): `Connect`,
   `Session`, `Disconnect`, `Account`, `Symbols`, `Quotes`, `Positions`,
   `Orders`, `Deals`, `Find`, and the order methods `Place`, `Cancel`, `Close`.
2. Optional: `Bars`, `BalanceOps`, `Schedule`, `Modify`. Let the compiler check them, for
   example `var _ connector.Modifier = (*MyBroker)(nil)`.
3. Call `connector.Serve(&MyBroker{})` in `main`.

Two things to copy from:

- [`connector/example_test.go`](../connector/example_test.go): `Place` and
  `Find` over a broker's HTTP API.
- [`memory`](../memory): a complete connector over an in-memory broker.
  [`examples/reference`](../examples/reference/main.go) is its program.

## The rules that matter

1. **Outcomes.** An order method returns `Filled`, `PartiallyFilled`,
   `Rejected` or `Uncertain`. `Filled` only from the broker's confirmation:
   "accepted, working" is `Uncertain`. A timeout, a 5xx, a dropped connection
   and "duplicate client id" are `Uncertain`, **never** `Rejected`. A `Cancel`
   or `Modify` that worked also answers `Uncertain` ("cancelled; confirm by
   reading the book"): the platform confirms by its own read.
2. **The reference.** Put `OrderRequest.Reference` (at most 18 characters)
   into the broker's own client order id field. `Find` searches the broker by
   it and returns the executions, the position ids and `CoveredFrom`, the
   earliest time the search really reached. When the search fails, return the
   error, not an empty `Found`: empty means "no such order". A broker that
   cannot search by its reference field cannot be a connector. The manifest's
   `window_days` must be a few days **shorter** than the order history your
   broker keeps: the platform asks that far back, and refuses to open **and
   close** when `CoveredFrom` is later than what it asked for.
3. **Never drop a field.** Send every field of a request to the broker, or
   answer `Rejected` before you send anything. A stop loss, a limit price or a
   time in force that is left out in silence makes a different order.
4. **No retries inside order methods.** The platform decides whether to send
   again. Reads may retry inside their deadline.
5. **Deadlines.** Reads have 1 to 30 s, order methods 5 to 30 s. `ctx` ends
   shortly before: pass it to every broker call. An order method that has not
   returned at its deadline, or three such reads in a row, ends the program,
   and the platform starts it again.
6. **Concurrency.** Up to four reads, and one `Schedule` beside them, run at
   the same time as each other and as one order method. Order methods never run at the same time.
7. **Money.** `Decimal` for prices, volumes and money, never `float64`. For a
   broker that sends JSON numbers, decode into `json.Number` and pass its text
   to `ParseDecimal`.
8. **Closing.** `CloseRequest.Side` is the side of the **position**: closing a
   buy position sells. Never let a close open or reverse a position. On a
   netting broker without position ids `PositionID` is empty and the position
   id you report is the symbol.
9. **Stops.** In a `ModifyRequest` a nil `SL` or `TP` means unchanged; only
   `ClearSL` and `ClearTP` remove a stop.
10. **Deals.** Return the pages with `NextCursor` always set. Set `Entry`,
    `Profit` and `Swap` on every deal: the platform never guesses them and its
    risk engine cannot use the account without them.
11. **Rate limits.** On an HTTP 429 return a `*RateLimitedError` from a read, or
    call `NoteRateLimited(ctx, d)`. `Env.RateBudget` is the manifest's rate
    limit: the broker calls per second that all your methods together may make.
    Return `ErrNotConnected` from a read when the session is down.
12. **Disconnect** must be quick and safe to call at any time. It is also
    called, for at most 1.5 s, when the platform ends the program.
13. **Pending orders.** `Place` with kind `Limit`, `Stop` or `StopLimit` answers
    `Uncertain` when the broker accepted the order; the platform finds it by its
    reference and compares it with `Orders`. `Price` is the order's price, and for
    `StopLimit` the limit price, with the trigger in `StopPrice`. `Orders` lists
    **every** resting order of the account with all its fields, `Volume` being what
    is still open: the platform reads a missing `SL` as "no stop loss". Return
    `Complete: false` when you could not read them all. `Modify` with
    `TargetOrder` changes only what is set. `Find` must also find orders that
    were cancelled or expired, with that state.
14. **Keys that can withdraw money.** When the broker tells what the key may do,
    look in `Connect`, before you return `Connected`, and again in `Session`
    from time to time (every few minutes, inside your rate budget). For a key
    that can withdraw or transfer money return
    `Session{State: Connected, CloseOnly: KeyCanWithdraw, Detail: "..."}` and say
    in `Detail` what the person must switch off. Do the same with `AccountMode`
    for a leverage, margin or position mode you do not support. The platform
    refuses such a login before its first use. On an account that has run, or
    that holds a position or an order, it refuses new orders and keeps closing
    possible: keep `Account.TradingAllowed` true as long as the key can close.
    Leave `CloseOnly` empty again once the person has changed it. This needs a
    connector image from ADR-085 L5 or later; an older one refuses the session.

## The time of a quote

`Quote.Time` is the time of the **last price change**: the broker's timestamp of the last tick or, when it
gives none, the moment your connector received the last update that changed bid or ask. Never the time of
the call, and a quote whose price did not change keeps its time. PerkBridge counts a change of the time, of
bid or of ask as a new price and calls a symbol stale when none came for a while (nile ADR-082), so a
connector that stamps `time.Now()` on every answer would never look stale. The memory connector does it right.

## Currencies and trading hours

`Schedule` (`connector.ScheduleProvider`) tells each symbol's currencies and
weekly trading hours. Without it an account cannot have market-close rules,
exchange holidays, or news rules with automatic currencies. A connector that
has it lists `symbol_schedule` under `venue.features` in the manifest.

```go
week, err := connector.WeekUTC(time.Now(), "America/New_York",
	connector.Hours{Opens: "sun 17:00", Closes: "fri 17:00"})
if err != nil {
	return nil, err
}
return []connector.SymbolSchedule{
	{Symbol: "EURUSD", BaseCurrency: "EUR", ProfitCurrency: "USD", Sessions: &week},
}, nil
```

- Take the hours from the broker when it tells them, else from the exchange's
  published hours. A daily break of more than five minutes counts as a close.
  Do not add holidays: they come from the account's exchange calendar.
- `Sessions` is in UTC, Sunday first. Call `WeekUTC` every time, so that
  summer time is right.
- **Not sure? Leave it out.** A symbol left out, or with nil `Sessions`, is
  unknown, and the platform refuses new positions under the rules that need
  it (and those rules do not close open positions). A wrong table closes positions at the wrong time or not at all.
- `Schedule` has **2 seconds** to answer, for up to 50 symbols: read the
  broker's hours when you connect, and compute the answer from memory. Hours
  you gave before stay in use for several hours (at most 14) when a later
  answer is missing or incomplete. While a call has not returned, the next one
  is answered with an error for you.
- A market that never closes is `{"mon 00:00", "mon 00:00"}` in `UTC`.
- Currencies are three capital letters. Leave `BaseCurrency` out for shares,
  indices and coins. Automatic news rules cannot use codes such as `USDT`.

## Credentials, parameters and network

`Env.Credentials.Reveal("password")` gives a login field, `Env.Params.Get("api_url")`
a parameter. A `Secret` prints `***`, and the SDK removes secret values from the
messages it reports. It cannot do that for your own output: never log them.

Outbound connections go through the account's proxy. `net/http` uses it by
itself (`http.ProxyFromEnvironment`, the default transport; set `Proxy` when
you make your own `http.Transport`). For FIX or other TCP protocols use
`Env.Net.OpenConnection(ctx, host, port)` and put TLS on top with
`tls.Client(conn, &tls.Config{ServerName: host})`.

A panic in a method becomes an answer. A panic in a goroutine you start ends
the program: recover there yourself.

## Package and upload

You upload the **source**, as a zip with these files at its root:

- `connector.yaml`: the manifest, with `language: go`, `go: "1.27"` and
  `entry: ./cmd/acme-fx`, the folder of your main package.
- `go.mod` and `go.sum` (`go mod tidy`). `go.mod` requires
  `github.com/perkbridge/connector-go` and no Go newer than 1.27.5.
- your `.go` files.

Not accepted: `replace`, `go.work`, `vendor/`, compiled files (`.a`, `.o`,
`.so`, `.syso`), private modules and cgo.

Your server builds the program when you create the demo check, reaching only
`proxy.golang.org` and `sum.golang.org`. The demo check records the program's
SHA-256, and an account of that version runs only that program. It depends on
the runtime image and the server's CPU type: run the demo check once with each
image and each CPU type you use.

## Test it

- Call your methods directly, against your broker's **demo** account.
- `connector.ServeConn` runs the whole channel over a `net.Pipe`; see
  `memory/memory_test.go` for a small client.
- `memory.Faults` shows how real connectors go wrong. The platform checks each
  fill and rejection through your `Find`; what it cannot confirm stays
  `uncertain`. A connector that lies about its own broker can still defeat the
  risk engine: run connectors that you wrote or reviewed, on your own accounts.
