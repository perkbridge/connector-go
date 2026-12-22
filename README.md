# PerkBridge connector SDK for Go

Write a connector to your broker in Go and run it on the PerkBridge platform.
You implement one interface; the platform does the rest: risk checks, order
journal, reconciliation, restarts, credentials and the dashboard.

```go
package main

import "github.com/perkbridge/connector-go/connector"

func main() { connector.Serve(&MyBroker{}) } // MyBroker implements connector.Connector
```

The rules a connector must keep are in the
[package documentation](connector/doc.go). The three that matter most:

- An order you are not sure about is `connector.Uncertain`, never `Rejected`.
- Send your order's `Reference` to the broker, and find orders by it in `Find`.
- Honour `ctx` in every method. An order method that has not returned by its
  deadline ends the program, and the platform starts a new one.

**Start with the [guide](docs/guide.md).** Package [`memory`](memory) is an
in-memory broker with a complete reference connector.

Status: 0.1.0, in development. The platform can build and check Go connectors,
but its Go runtime image is not published yet; the
[guide](docs/guide.md#package-and-upload) says how to package one.

## Develop

    go vet ./... && go test -race ./...
    go test ./connector -run xxx -fuzz FuzzDecodeRequest -fuzztime 30s

`connector/testdata/rpc-v1` holds the platform's protocol examples, unchanged.
They are the contract shared with the platform and the Python SDK.

## License

Apache 2.0, see [LICENSE](LICENSE).
