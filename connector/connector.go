package connector

import (
	"context"
	"time"
)

// Env is what Connect receives.
type Env struct {
	Params      Params
	Credentials Credentials
	// RateBudget is the manifest's rate limit: the broker calls per second that
	// all your methods together may make, reads and orders.
	RateBudget int
	Net        Net
}

// Connector is the broker part of a trading account. Every method must be
// safe for concurrent use: reads run at the same time as each other and as
// one mutating call. Mutating calls (Place, Modify, Cancel, Close) never run
// at the same time as each other.
//
// ctx ends shortly before the call's deadline, which leaves time to answer.
// Pass it to every broker call. A mutating call that has not returned at its
// deadline is answered "uncertain" for you and the worker is then restarted,
// because the call may still reach the broker.
type Connector interface {
	// Connect signs in. A refused login is Session{State: Locked, Reason:
	// LoginRefused}, not an error.
	Connect(ctx context.Context, env Env) (Session, error)
	// Session reports the session without calling the broker when possible.
	Session(ctx context.Context) (Session, error)
	// Disconnect ends the broker session. It is also called when the platform
	// closes the channel, so it must be quick (1.5 s) and safe to call at any
	// time, twice, and while other calls run.
	Disconnect(ctx context.Context) error

	Account(ctx context.Context) (Account, error)
	Symbols(ctx context.Context) ([]SymbolSpec, error)
	Quotes(ctx context.Context, symbols []string) ([]Quote, error)
	Positions(ctx context.Context) ([]Position, error)
	Orders(ctx context.Context) (Book, error)
	// Deals returns the deals since a time; cursor is the NextCursor of the
	// last page, or "" for the first.
	Deals(ctx context.Context, since time.Time, cursor string) (DealPage, error)
	// Find searches the broker for orders by the platform's reference.
	Find(ctx context.Context, reference string, since time.Time) (Found, error)

	Place(ctx context.Context, r OrderRequest) Outcome
	Cancel(ctx context.Context, r CancelRequest) Outcome
	Close(ctx context.Context, r CloseRequest) Outcome
}

// The optional methods. Serve refuses a connector that has a method named Bars,
// BalanceOps, Schedule or Modify of another signature, also one that comes from an
// embedded type. Let the compiler check yours:
//
//	var _ connector.Modifier = (*MyBroker)(nil)

// BarsProvider is implemented by a connector that has price history. List
// "bars" under optional in the manifest.
type BarsProvider interface {
	Bars(ctx context.Context, symbol string, tf Timeframe, start, end time.Time) ([]Bar, error)
}

// BalanceOpsProvider is implemented by a connector that can list deposits,
// withdrawals and charges. List "balance_ops" under optional in the manifest.
type BalanceOpsProvider interface {
	BalanceOps(ctx context.Context, since time.Time) (BalanceOps, error)
}

// ScheduleProvider is implemented by a connector that knows its symbols'
// currencies and weekly trading hours. The market-close rules, exchange
// holidays and news rules with automatic currencies need it. Leave out a
// symbol you are not sure of. List "symbol_schedule" under venue.features in
// the manifest.
type ScheduleProvider interface {
	Schedule(ctx context.Context, symbols []string) ([]SymbolSchedule, error)
}

// Modifier is implemented by a connector that can change stops and pending
// orders. List "modify" under optional in the manifest.
type Modifier interface {
	Modify(ctx context.Context, r ModifyRequest) Outcome
}
