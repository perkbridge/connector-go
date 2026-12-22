package connector_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"time"

	"github.com/perkbridge/connector-go/connector"
	"github.com/perkbridge/connector-go/memory"
)

// Acme talks to a broker with a small JSON API. Only the methods that decide
// about money are shown; the embedded connector stands for the others.
type Acme struct {
	connector.Connector
	url   string
	token connector.Secret
}

type acmeOrder struct {
	ID         string `json:"id"`
	ClientID   string `json:"client_id"`
	Status     string `json:"status"` // working, filled, rejected
	Reason     string `json:"reason"`
	PositionID string `json:"position_id"`
	Fills      []struct {
		ID     string            `json:"id"`
		Volume connector.Decimal `json:"volume"`
		Price  connector.Decimal `json:"price"`
		Time   time.Time         `json:"time"`
	} `json:"fills"`
}

func (o acmeOrder) executions() []connector.Execution {
	var out []connector.Execution
	for _, f := range o.Fills {
		out = append(out, connector.Execution{ID: f.ID, Volume: f.Volume, Price: f.Price, Time: f.Time})
	}
	return out
}

// do sends one request. http.DefaultTransport honours HTTPS_PROXY, and ctx
// ends before the call's deadline.
func (a *Acme) do(ctx context.Context, method, path string, in, out any) (int, error) {
	body, err := json.Marshal(in)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, method, a.url+path, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+a.token.Reveal())
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode == http.StatusTooManyRequests {
		connector.NoteRateLimited(ctx, 2*time.Second)
	}
	if res.StatusCode != http.StatusOK {
		return res.StatusCode, fmt.Errorf("HTTP %d", res.StatusCode)
	}
	return res.StatusCode, json.NewDecoder(http.MaxBytesReader(nil, res.Body, 1<<20)).Decode(out)
}

func (a *Acme) Place(ctx context.Context, r connector.OrderRequest) connector.Outcome {
	var o acmeOrder
	status, err := a.do(ctx, http.MethodPost, "/orders", map[string]any{
		"client_id": r.Reference, // Find searches by it
		"symbol":    r.Symbol, "side": r.Side, "volume": r.Volume,
	}, &o)
	switch {
	case status == http.StatusUnprocessableEntity: // the broker's word that there is no order
		return connector.Rejected(connector.RejectOther, err.Error())
	case err != nil: // a timeout, a 5xx, a lost connection: the order may exist
		return connector.Uncertain(err.Error())
	case o.Status == "filled":
		return connector.Filled(o.ID, o.executions(), o.PositionID)
	case o.Status == "rejected":
		return connector.Rejected(connector.RejectOther, o.Reason)
	}
	return connector.Uncertain("the broker answered " + o.Status)
}

func (a *Acme) Find(ctx context.Context, reference string, since time.Time) (connector.Found, error) {
	var orders []acmeOrder
	if _, err := a.do(ctx, http.MethodGet, "/orders?client_id="+url.QueryEscape(reference), nil, &orders); err != nil {
		return connector.Found{}, err // never an empty Found: that would say "no such order"
	}
	// this broker keeps 90 days of orders: do not claim more than that
	found := connector.Found{CoveredFrom: since}
	if oldest := time.Now().AddDate(0, 0, -90); oldest.After(since) {
		found.CoveredFrom = oldest
	}
	for _, o := range orders {
		f := connector.FoundOrder{ID: o.ID, Reference: o.ClientID, State: connector.OrderState(o.Status), Executions: o.executions()}
		if len(f.Executions) > 0 {
			f.PositionIDs = []string{o.PositionID}
		}
		found.Orders = append(found.Orders, f)
	}
	return found, nil
}

// A connector to a broker's HTTP API.
func Example() {
	broker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		const order = `{"id":"77","client_id":"nile-1","status":"filled","position_id":"5",
			"fills":[{"id":"901","volume":"0.10","price":"1.0850","time":"2026-12-22T10:00:00Z"}]}`
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusBadGateway) // the order went through, the answer got lost
			return
		}
		_, _ = fmt.Fprintf(w, "[%s]", order)
	}))
	defer broker.Close()

	a := &Acme{Connector: memory.New(memory.NewVenue(memory.Options{}), memory.Faults{}), url: broker.URL, token: connector.NewSecret("t")}
	out := a.Place(context.Background(), connector.OrderRequest{Reference: "nile-1", Symbol: "EURUSD", Side: connector.Buy,
		Kind: connector.Market, Volume: connector.MustDecimal("0.10"), TIF: connector.IOC})
	fmt.Println(out.Status(), out.Text())
	found, err := a.Find(context.Background(), "nile-1", time.Now().Add(-time.Hour))
	fmt.Println(found.Orders[0].State, found.Orders[0].Executions[0].Price, err)
	// Output:
	// uncertain HTTP 502
	// filled 1.0850 <nil>
}
