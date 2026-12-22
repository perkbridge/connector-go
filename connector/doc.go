// Package connector is the Go SDK for user-written broker connectors of
// PerkBridge Connect (ADR-075).
//
// A connector is the broker part of a trading account. You implement
// [Connector] (and, if your broker supports them, [BarsProvider],
// [BalanceOpsProvider] and [Modifier]) and call [Serve] in main. The SDK owns
// the channel to the platform, deadlines, panics and logging; the platform
// keeps risk limits, halts, close-only and statistics.
//
// Rules that matter most:
//
//   - Mutating methods (Place, Modify, Cancel, Close) return an [Outcome],
//     never an error. [Filled] only from the broker's confirmation; a timeout,
//     a 5xx, a dropped connection or "duplicate client id" is [Uncertain],
//     never [Rejected]. A panic, a passed deadline or a zero Outcome becomes
//     uncertain. The SDK cannot catch a panic in a goroutine you start: recover
//     there yourself, or it ends the program and prints its text unredacted.
//   - Never retry inside Place or Close: the platform decides whether to send
//     again, after it searched with Find.
//   - Write OrderRequest.Reference into the broker's client order id field;
//     Find searches by it.
//   - Money, prices and volumes are [Decimal]; there is no float64 here.
//   - Never log a credential: [Secret] prints "***", but Reveal gives the text
//     and your own output is not redacted.
package connector
