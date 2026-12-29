package ctrader

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// fakeServer answers the Open API handshake and a few requests over a local
// WebSocket, recording the payload types it received.
func fakeServer(t *testing.T, handle func(conn *websocket.Conn, m Message) bool) (received *[]int, closeFn func()) {
	t.Helper()
	var mu sync.Mutex
	var got []int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for {
			_, data, err := conn.Read(context.Background())
			if err != nil {
				return
			}
			var m Message
			if json.Unmarshal(data, &m) != nil {
				continue
			}
			if m.PayloadType == PayloadHeartbeat {
				continue
			}
			mu.Lock()
			got = append(got, m.PayloadType)
			mu.Unlock()
			if !handle(conn, m) {
				return
			}
		}
	}))
	old := endpointURL
	endpointURL = func(bool) string { return "ws" + strings.TrimPrefix(srv.URL, "http") }
	return &got, func() {
		endpointURL = old
		srv.Close()
	}
}

func reply(t *testing.T, conn *websocket.Conn, m Message, payloadType int, payload any) {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(Message{ClientMsgID: m.ClientMsgID, PayloadType: payloadType, Payload: raw})
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Write(context.Background(), websocket.MessageText, b); err != nil {
		t.Fatal(err)
	}
}

func TestClientAuthTrendbarsAndOrder(t *testing.T) {
	received, closeFn := fakeServer(t, func(conn *websocket.Conn, m Message) bool {
		switch m.PayloadType {
		case PayloadAppAuthReq:
			var p struct {
				ClientID     string `json:"clientId"`
				ClientSecret string `json:"clientSecret"`
			}
			_ = json.Unmarshal(m.Payload, &p)
			if p.ClientID != "cid" || p.ClientSecret != "csecret" {
				t.Errorf("application auth payload = %s", m.Payload)
			}
			reply(t, conn, m, PayloadAppAuthRes, map[string]any{})
		case PayloadGetAccountsReq:
			reply(t, conn, m, PayloadGetAccountsRes, map[string]any{
				"accessToken": "token",
				"ctidTraderAccount": []map[string]any{
					{"ctidTraderAccountId": 123, "isLive": false},
				},
			})
		case PayloadAccountAuthReq:
			reply(t, conn, m, PayloadAccountAuthRes, map[string]any{"ctidTraderAccountId": 123})
		case PayloadGetTrendbarsReq:
			reply(t, conn, m, PayloadGetTrendbarsRes, map[string]any{
				"ctidTraderAccountId": 123,
				"period":              "M5",
				"symbolId":            41,
				"trendbar": []map[string]any{{
					"volume": 10, "period": "M5", "low": 123000,
					"deltaOpen": 1000, "deltaHigh": 5000, "deltaClose": 2000,
					"utcTimestampInMinutes": 30000000,
				}},
			})
		case PayloadNewOrderReq:
			var p struct {
				ClientOrderID string `json:"clientOrderId"`
			}
			_ = json.Unmarshal(m.Payload, &p)
			reply(t, conn, m, PayloadExecutionEvent, map[string]any{
				"ctidTraderAccountId": 123,
				"executionType":       "ORDER_FILLED",
				"order": map[string]any{
					"orderId": 9, "orderStatus": "ORDER_STATUS_FILLED",
					"clientOrderId": p.ClientOrderID, "executionPrice": 1.105,
					"executedVolume": 1000,
				},
			})
		case PayloadUnsubscribeSpotsReq:
			reply(t, conn, m, PayloadUnsubscribeSpotsRes, map[string]any{})
		case PayloadSubscribeSpotsReq:
			reply(t, conn, m, PayloadSubscribeSpotsRes, map[string]any{"ctidTraderAccountId": 123, "subscribedSymbolId": []int64{41}})
			// Then push a spot event as the venue does.
			reply(t, conn, Message{PayloadType: PayloadSpotEvent}, PayloadSpotEvent, map[string]any{
				"ctidTraderAccountId": 123, "symbolId": 41, "bid": 110500, "ask": 110600, "timestamp": 1700000000000,
			})
		default:
			reply(t, conn, m, PayloadErrorRes, map[string]any{"errorCode": "UNEXPECTED", "description": "unexpected request"})
		}
		return true
	})
	defer closeFn()

	c := &Client{Creds: Credentials{ClientID: "cid", ClientSecret: "csecret", AccessToken: "token", AccountID: 123, Demo: true}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	bars, err := c.Trendbars(ctx, 41, PeriodM5, 0, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(bars) != 1 || bars[0].Low != 123000 || bars[0].DeltaHigh != 5000 || bars[0].UtcTimestampInMinutes != 30000000 {
		t.Fatalf("trendbars = %+v", bars)
	}
	ev, err := c.NewOrder(ctx, map[string]any{"symbolId": 41, "orderType": OrderLimit, "tradeSide": SideBuy, "volume": 1000, "limitPrice": 1.1}, "ob-client-1")
	if err != nil {
		t.Fatal(err)
	}
	if ev.Order == nil || ev.Order.OrderID != 9 || ev.Order.ClientOrderID != "ob-client-1" {
		t.Fatalf("execution event = %+v", ev)
	}
	got := make(chan SpotEvent, 1)
	off, _, err := c.subscribe(ctx, []int64{41}, 0, func(ev SpotEvent) { got <- ev })
	if err != nil {
		t.Fatal(err)
	}
	defer off()
	select {
	case ev := <-got:
		if ev.SymbolID != 41 || ev.Bid != 110500 {
			t.Fatalf("spot event = %+v", ev)
		}
	case <-ctx.Done():
		t.Fatal("no spot event")
	}
	want := []int{PayloadAppAuthReq, PayloadGetAccountsReq, PayloadAccountAuthReq, PayloadGetTrendbarsReq, PayloadNewOrderReq, PayloadSubscribeSpotsReq}
	if len(*received) != len(want) {
		t.Fatalf("received payload types = %v, want %v", *received, want)
	}
	for i := range want {
		if (*received)[i] != want[i] {
			t.Fatalf("received payload types = %v, want %v", *received, want)
		}
	}
	c.Close()
}

func TestErrorResponseIsError(t *testing.T) {
	_, closeFn := fakeServer(t, func(conn *websocket.Conn, m Message) bool {
		switch m.PayloadType {
		case PayloadAppAuthReq:
			reply(t, conn, m, PayloadAppAuthRes, map[string]any{})
		case PayloadGetAccountsReq:
			reply(t, conn, m, PayloadGetAccountsRes, map[string]any{"ctidTraderAccount": []map[string]any{{"ctidTraderAccountId": 123}}})
		case PayloadAccountAuthReq:
			reply(t, conn, m, PayloadAccountAuthRes, map[string]any{"ctidTraderAccountId": 123})
		default:
			reply(t, conn, m, PayloadErrorRes, map[string]any{"errorCode": "CH_ACCESS_TOKEN_INVALID", "description": "token expired"})
		}
		return true
	})
	defer closeFn()
	c := &Client{Creds: Credentials{ClientID: "cid", ClientSecret: "csecret", AccessToken: "token", AccountID: 123, Demo: true}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := c.TraderInfo(ctx)
	var ce *Error
	if !errors.As(err, &ce) || ce.Code != "CH_ACCESS_TOKEN_INVALID" {
		t.Fatalf("err = %v, want cTrader error CH_ACCESS_TOKEN_INVALID", err)
	}
	c.Close()
}

func TestStreamDisconnectAndSharedSubscriptions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sockets := make(chan *websocket.Conn, 2)
	var spots, bars atomic.Int32
	_, finish := fakeServer(t, func(conn *websocket.Conn, m Message) bool {
		switch m.PayloadType {
		case PayloadSubscribeSpotsReq:
			if spots.Add(1) == 1 {
				reply(t, conn, m, PayloadErrorRes, map[string]any{"errorCode": "ALREADY_SUBSCRIBED"})
				return true
			}
		case PayloadSubscribeLiveTrendbarReq:
			bars.Add(1)
			sockets <- conn
			reply(t, conn, m, PayloadSubscribeLiveTrendbarRes, map[string]any{})
			return true
		}
		reply(t, conn, m, m.PayloadType+1, map[string]any{"ctidTraderAccount": []map[string]any{{"ctidTraderAccountId": 123}}})
		return true
	})
	defer finish()
	c := &Client{Creds: Credentials{ClientID: "a", ClientSecret: "b", AccessToken: "c", AccountID: 123, Demo: true}}
	defer c.Close()
	for i, k := range []int{PayloadAccountDisconnect, PayloadClientDisconnect, PayloadAccountsTokenInvalidated} {
		ready := make(chan struct{})
		result := make(chan error, 1)
		go func() { result <- c.Stream(ctx, []int64{5}, PeriodM1, func() { close(ready) }, func(SpotEvent) {}) }()
		select {
		case <-ready:
		case err := <-result:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		off, _, err := c.subscribe(ctx, []int64{5}, PeriodM1, func(SpotEvent) {})
		if err != nil {
			t.Fatal(err)
		}
		off()
		if !c.Connected() || int(spots.Load()) != i+1 || int(bars.Load()) != i+1 {
			t.Fatal("unexpected subscription count or connection state")
		}
		reply(t, <-sockets, Message{}, k, map[string]any{"ctidTraderAccountId": 123})
		select {
		case err := <-result:
			if !errors.Is(err, errDisconnected) || c.Connected() {
				t.Fatalf("disconnect: %v ready=%v", err, c.Connected())
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}
func TestLogOmitsSecrets(t *testing.T) {
	for _, e := range []error{errors.New("https://example/?token=secret"), &Error{Code: "BAD_TOKEN", Description: "secret"}, &Error{Code: "secret key"}} {
		if strings.Contains(outcome(e), "secret") {
			t.Fatal("leaked detail")
		}
	}
}

func TestConcurrentSymbols(t *testing.T) {
	var lists, details atomic.Int32
	_, finish := fakeServer(t, func(conn *websocket.Conn, m Message) bool {
		switch m.PayloadType {
		case PayloadSymbolsListReq:
			lists.Add(1)
			time.Sleep(20 * time.Millisecond)
		case PayloadSymbolByIDReq:
			details.Add(1)
			time.Sleep(20 * time.Millisecond)
		}
		reply(t, conn, m, m.PayloadType+1, map[string]any{"ctidTraderAccount": []map[string]any{{"ctidTraderAccountId": 123}}, "symbol": []map[string]any{{"symbolId": 1, "symbolName": "ABC"}}})
		return true
	})
	defer finish()
	c := &Client{Creds: Credentials{ClientID: "a", ClientSecret: "b", AccessToken: "c", AccountID: 123, Demo: true}}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			s, err := c.SymbolByName(ctx, "ABC")
			if err != nil {
				t.Error(err)
				return
			}
			if _, err := c.SymbolDetails(ctx, s.SymbolID); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if lists.Load() != 1 || details.Load() != 1 {
		t.Fatalf("list=%d details=%d", lists.Load(), details.Load())
	}
}

func TestDirectFirstAndProxyFallback(t *testing.T) {
	var proxyHits atomic.Int32
	server := func(proxy bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if proxy {
				proxyHits.Add(1)
			}
			ws, err := websocket.Accept(w, r, nil)
			if err == nil {
				defer ws.CloseNow()
				ws.Read(r.Context())
			}
		}))
	}
	dst := server(false)
	defer dst.Close()
	proxy := server(true)
	defer proxy.Close()
	u, _ := url.Parse(proxy.URL)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, fail := range []bool{false, true} {
		tr := &http.Transport{Proxy: http.ProxyURL(u), DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if addr != u.Host && fail {
				return nil, errors.New("direct unavailable")
			}
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		}}
		c := Client{HTTP: &http.Client{Transport: tr}}
		ws, err := c.dial(ctx, "ws"+strings.TrimPrefix(dst.URL, "http"))
		if err != nil {
			t.Fatal(err)
		}
		ws.CloseNow()
		if fail != (proxyHits.Load() == 1) {
			t.Fatalf("fail=%v proxy hits=%d", fail, proxyHits.Load())
		}
	}
}

func TestConfirmedCloseGuards(t *testing.T) {
	c := &Client{ready: true, Creds: Credentials{AccountID: 123}}
	h := &c.holdings
	h.hedged = true
	p := confirmedPosition{Position{TradeData: TradeData{SymbolID: 41, Volume: 100, TradeSide: SideBuy}}, time.Now()}
	h.open = map[int64]confirmedPosition{7: p}
	check := func(id, sym, v int64, side int) {
		t.Helper()
		if sent, err := c.TryConfirmedClose(context.Background(), id, sym, v, side); sent || err != nil {
			t.Fatal("unverified close attempted")
		}
	}
	check(7, 41, 50, SideBuy)
	check(8, 41, 100, SideBuy)
	check(7, 42, 100, SideBuy)
	check(7, 41, 100, SideSell)
	h.hedged = false
	check(7, 41, 100, SideBuy)
	h.hedged = true
	c.ready = false
	check(7, 41, 100, SideBuy)
	c.ready = true
	p.at = time.Now().Add(-4 * time.Second)
	h.open[7] = p
	check(7, 41, 100, SideBuy)
	c.observeExecution(nil, []byte(`{"ctidTraderAccountId":123,"executionType":3,"position":{"positionId":7,"positionStatus":1,"tradeData":{"tradeSide":1,"symbolId":41,"volume":100}}}`))
	if time.Since(h.open[7].at) > time.Second {
		t.Fatal("no confirmed fill")
	}
	c.observeExecution(nil, []byte(`{"ctidTraderAccountId":123,"executionType":3,"position":{"positionId":7,"positionStatus":2}}`))
	check(7, 41, 100, SideBuy)
}

func TestExitPricesAndAccountPnL(t *testing.T) {
	c := &Client{Creds: Credentials{ClientID: "a", ClientSecret: "b", AccessToken: "c", AccountID: 123, Demo: true}, light: map[string]LightSymbol{"XAUUSD": {SymbolID: 41}}}
	c.rememberQuote(SpotEvent{CtidTraderAccountID: 123, SymbolID: 41, Bid: 360328000, Ask: 360345000, Timestamp: 100})
	c.rememberQuote(SpotEvent{CtidTraderAccountID: 123, SymbolID: 41, Ask: 360342000, Timestamp: 101})
	c.rememberQuote(SpotEvent{CtidTraderAccountID: 123, SymbolID: 41, Bid: 1, Timestamp: 99})
	if c.ExitPrice("XAUUSD", false) != 3603.28 || c.ExitPrice("XAUUSD", true) != 3603.42 {
		t.Fatal("bid/ask")
	}
	_, closeServer := fakeServer(t, func(conn *websocket.Conn, m Message) bool {
		if m.PayloadType == 2187 {
			reply(t, conn, m, 2188, map[string]any{"ctidTraderAccountId": 123, "moneyDigits": 2, "positionUnrealizedPnL": []map[string]any{{"positionId": 7, "grossUnrealizedPnL": -304, "netUnrealizedPnL": -312}, {"positionId": 8, "netUnrealizedPnL": 0}}})
		} else {
			reply(t, conn, m, m.PayloadType+1, map[string]any{"ctidTraderAccount": []map[string]any{{"ctidTraderAccountId": 123}}})
		}
		return true
	})
	defer closeServer()
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	got, costs, err := c.NetPnL(ctx)
	if err != nil || len(got) != 2 || costs["7"] != -0.08 || got["7"] != -3.12 || got["8"] != 0 {
		t.Fatal(got, err)
	}
}

func TestAssetMetadataCache(t *testing.T) {
	c := Client{AssetCacheDir: t.TempDir(), Creds: Credentials{AccountID: 123, Demo: true}}
	c.saveAssets([]Asset{{AssetID: 1, Name: "EUR"}})
	a, e := c.Assets(context.Background())
	if e != nil || len(a) != 1 || a[0].Name != "EUR" {
		t.Fatal(a, e)
	}
	c.Creds.Demo = false
	if c.readAssets() != nil {
		t.Fatal("demo metadata leaked")
	}
	c.Creds.Demo = true
	c.Creds.AccountID++
	if c.readAssets() != nil {
		t.Fatal("other account metadata")
	}
}
