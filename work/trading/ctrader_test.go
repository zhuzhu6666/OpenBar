package trading

import (
	"candle/ctrader"
	"context"
	"encoding/json"
	"github.com/coder/websocket"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"
)

func TestCtraderVolumeInLots(t *testing.T) {
	// 0.01 lots of a forex symbol whose lot is 100,000 units (10,000,000 cents).
	v, err := ctraderVolume("0.01", 10_000_000)
	if err != nil || v != 100_000 {
		t.Fatalf("volume = %d, %v; want 100000", v, err)
	}
	if got := ctraderLots(100_000, 10_000_000); got != "0.01" {
		t.Fatalf("lots = %q, want 0.01", got)
	}
	if _, err := ctraderVolume("0", 10_000_000); err == nil {
		t.Fatal("zero volume must be rejected")
	}
	cfg := Config{Exchange: Ctrader, Market: Perpetual, APIKey: "cid", Secret: "csecret", AccessToken: "token", AccountID: "123", Demo: true}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid cTrader config rejected: %v", err)
	}
	cfg.AccountID = ""
	if err := cfg.Validate(); err == nil {
		t.Fatal("cTrader config without an account ID must be rejected")
	}
}

// Redirect the SDK's WebSocket upgrade to a loopback server only.
type ctraderLoopback struct{ dst *url.URL }

func (l ctraderLoopback) RoundTrip(r *http.Request) (*http.Response, error) {
	req := r.Clone(r.Context())
	req.URL.Scheme = l.dst.Scheme
	req.URL.Host = l.dst.Host
	req.Host = l.dst.Host
	return http.DefaultTransport.RoundTrip(req)
}
func TestCtraderSnapshotRequestCount(t *testing.T) { testCtraderRequests(t, false) }
func TestCtraderAmendPosition(t *testing.T)        { testCtraderRequests(t, true) }
func testCtraderRequests(t *testing.T, amend bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var mu sync.Mutex
	counts := map[int]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer ws.CloseNow()
		for {
			_, b, err := ws.Read(ctx)
			if err != nil {
				return
			}
			var m ctrader.Message
			if json.Unmarshal(b, &m) != nil {
				return
			}
			mu.Lock()
			counts[m.PayloadType]++
			if m.PayloadType == ctrader.PayloadAmendPositionSLTPReq {
				var req struct {
					PositionID           int64
					StopLoss, TakeProfit float64
				}
				if json.Unmarshal(m.Payload, &req) != nil || req.PositionID != 7 || req.StopLoss != 96 || req.TakeProfit != 103 {
					t.Errorf("amend %+v", req)
				}
			}
			mu.Unlock()
			m.PayloadType++
			m.Payload = json.RawMessage(`{"ctidTraderAccount":[{"ctidTraderAccountId":123}],"trader":{"depositAssetId":1,"accountType":0},"asset":[{"assetId":1,"name":"EUR"}],"symbol":[{"symbolName":"ABC","symbolId":1,"lotSize":10000000}],"position":[{"positionId":7,"positionStatus":1,"stopLoss":96,"price":100,"tradeData":{"symbolId":1,"tradeSide":1,"volume":100000}}],"order":[{"orderId":8,"tradeData":{"symbolId":1,"tradeSide":1,"volume":100000}}]}`)
			if m.PayloadType == ctrader.PayloadAmendPositionSLTPReq+1 || m.PayloadType == ctrader.PayloadClosePositionReq+1 {
				m.PayloadType = ctrader.PayloadExecutionEvent
				m.Payload = json.RawMessage(`{"executionType":2}`)
			}
			b, _ = json.Marshal(m)
			if ws.Write(ctx, websocket.MessageText, b) != nil {
				return
			}
		}
	}))
	defer srv.Close()
	dst, _ := url.Parse(srv.URL)
	api := &ctrader.Client{HTTP: &http.Client{Transport: ctraderLoopback{dst}}, Creds: ctrader.Credentials{ClientID: "cid", ClientSecret: "secret", AccessToken: "token", AccountID: 123, Demo: true}}
	defer api.Close()
	c := &Client{cfg: Config{Exchange: Ctrader, Market: Perpetual}, ctraderShared: api}
	var p Position
	for i := 0; i < 2; i++ {
		snap := c.CtraderSnapshot(ctx, []string{"ABC", "XYZ"})
		if snap.BalanceErr != nil || snap.HoldingsErr != nil || len(snap.Balances) != 1 || snap.Balances[0].Asset != "EUR" || len(snap.Positions) != 1 || len(snap.Orders) != 1 {
			t.Fatalf("snapshot: %+v", snap)
		}
		p = snap.Positions[0]
	}
	if amend {
		if p.StopLoss != "96" {
			t.Fatal("missing server stop")
		}
		if _, err := c.ReplaceProtection(ctx, p, nil, p.StopLoss, "103"); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		n := counts[ctrader.PayloadReconcileReq]
		mu.Unlock()
		if n != 2 {
			t.Fatalf("extra reconcile before amend: %d", n)
		}
		p.StopLoss = "95"
		if _, err := c.ReplaceProtection(ctx, p, nil, p.StopLoss, "104"); err == nil {
			t.Fatal("stale protection accepted")
		}
		mu.Lock()
		defer mu.Unlock()
		if counts[ctrader.PayloadAmendPositionSLTPReq] != 1 || counts[ctrader.PayloadCancelOrderReq] != 0 || counts[ctrader.PayloadNewOrderReq] != 0 || counts[ctrader.PayloadClosePositionReq] != 0 {
			t.Fatal(counts)
		}
		return
	}
	if _, err := c.ctraderClose(ctx, p); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if counts[ctrader.PayloadClosePositionReq] != 1 {
		t.Fatal(counts)
	}
	if counts[ctrader.PayloadTraderReq] != 2 || counts[ctrader.PayloadReconcileReq] != 2 || counts[ctrader.PayloadAssetListReq] != 1 || counts[ctrader.PayloadDealListReq] != 0 {
		t.Fatal(counts)
	}
}
