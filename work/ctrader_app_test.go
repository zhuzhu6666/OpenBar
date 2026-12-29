package main

import (
	"candle/ctrader"
	"candle/lang"
	"candle/market"
	"candle/trading"
	"strings"
	"testing"
	"time"
)

func TestCtraderChartStatus(t *testing.T) {
	a := testApp()
	a.symbol = market.CtraderName("EURUSD")
	a.stream = reconnecting
	a.streamErr = "SUBSCRIPTION_FAILED"
	tt := newTester(a, true)
	if !strings.Contains(a.feedTip(a.symbol), a.streamErr) {
		t.Fatal("subscription error missing")
	}
	for _, tc := range []struct {
		state int
		label string
	}{{reconnecting, lang.T("重连中")}, {subscribed, lang.T("等待报价")}, {live, lang.T("实时")}} {
		a.stream = tc.state
		a.publishUI()
		tt.Frame()
		tt.Frame()
		if !tt.HasText(tc.label) {
			t.Errorf("missing status %s", tc.label)
		}
	}
}

func TestCtraderLiveCandleRefresh(t *testing.T) {
	a := testApp()
	a.symbol = market.CtraderName("XAUUSD")
	a.interval = "5m"
	a.bars = fakeBars(100, 300000)
	tt := newTester(a, true)
	n := len(a.bars)
	b := a.bars[n-1]
	b.L, b.O, b.H = 3603.16, 3603.32, 3606.15
	for _, bid := range []float64{3605.84, 3605.83, 3605.86} {
		b.C = bid
		a.addBars([]market.Bar{b})
		a.cell.repaintData()
		a.publishUI()
		tt.Frame()
		tt.Frame()
		if len(a.bars) != n || a.live()[n-1].C != bid {
			t.Fatal("live price did not update in place")
		}
	}
}

func TestCtraderFilledPositionToolbar(t *testing.T) {
	a := testApp()
	a.set.DrawTools = false
	a.symbol = market.CtraderName("XAUUSD")
	cfg := trading.Config{Exchange: trading.Ctrader, Market: trading.Perpetual, Demo: true, AccountID: "123", APIKey: "a", Secret: "b", AccessToken: "c", Default: true}
	a.trading.Profiles = []trading.Config{cfg}
	id, err := a.realIdentity()
	if err != nil {
		t.Fatal(err)
	}
	a.bindRealIdentity(id)
	s := &a.realTrade
	s.On = true
	s.Kind = "market"
	tt := newTester(a, true)
	frame := func() { a.publishUI(); tt.Frame(); tt.Frame() }
	p := trading.Position{ID: "7", Symbol: "XAUUSD", Amount: "0.01", EntryPrice: "3602.03", Side: "long", PositionSide: "long"}
	s.applyCtraderPosition(p, false)
	s.recentFill = p
	s.fillAt = time.Now()
	frame()
	if !tt.HasText(lang.T("平仓")) || !a.realCanAct("close", p) || a.realCanAct("entry", p) || a.realCanWrite() {
		t.Fatal("only this filled position should be closable")
	}
	s.Writing = true
	if a.realCanAct("close", p) {
		t.Fatal("concurrent write allowed")
	}
	s.Writing = false
	s.fillAt = time.Now().Add(-4 * time.Second)
	if a.realCanAct("close", p) {
		t.Fatal("stale fill allowed")
	}
	p.Amount = "0.005"
	s.applyCtraderPosition(p, false)
	if len(s.Positions) != 1 || s.Positions[0].Amount != p.Amount {
		t.Fatal("partial fill")
	}
	s.applyCtraderPosition(p, true)
	frame()
	if tt.HasText(lang.T("平仓")) || len(s.Positions) != 0 {
		t.Fatal("closed position still shown")
	}
}

func TestCtraderPnLTagStaysVisible(t *testing.T) {
	a := testApp()
	a.set.DrawTools = false
	a.symbol = market.CtraderName("XAUUSD")
	a.infos[a.symbol] = market.Symbol{Name: a.symbol, Base: "XAUUSD", Tick: 0.01}
	cfg := trading.Config{Exchange: trading.Ctrader, Market: trading.Perpetual, Demo: true, AccountID: "123", APIKey: "a", Secret: "b", AccessToken: "c", Default: true}
	a.trading.Profiles = []trading.Config{cfg}
	id, err := a.realIdentity()
	if err != nil {
		t.Fatal(err)
	}
	a.bindRealIdentity(id)
	s := &a.realTrade
	s.On = true
	s.Kind = "market"
	s.Balances = []trading.Balance{{Asset: "EUR", Total: "1000"}}
	p := trading.Position{ID: "7", Symbol: "XAUUSD", Side: "long", Amount: "0.01", EntryPrice: "3602.51"}
	s.Positions = []trading.Position{p}
	s.pnl = &ctraderPnL{client: &ctrader.Client{}, cancel: func() {}}
	if got := a.positionPnLText(a.displayPosition(p)); got != "—" {
		t.Fatal(got)
	}
	tt := newTester(a, true)
	tt.Frame()
	tt.Frame()
	row := firstTradeRow(s.Levels)
	if row == nil {
		t.Fatal("no price level")
	}
	for i, amount := range []float64{-3.12, 0, 1.05, -4.14} {
		s.pnl.net = map[string]float64{"7": amount}
		s.Updated = time.Now()
		a.publishUI()
		for range 3 {
			tt.Frame()
			if !tt.HasText(a.realSignedMoney(amount)) || !tt.HasText("平仓") || firstTradeRow(s.Levels) != row {
				t.Fatalf("frame %d: %v", i, tt.Texts())
			}
		}
	}
	if s.Positions[0] != p {
		t.Fatal("display changed order information")
	}
	p.MarkPrice = "3603.28"
	p.UnrealizedPnL = "0.61"
	if got := a.positionPnLText(p); !strings.Contains(got, "0.02%") {
		t.Fatal(got)
	}
}

func TestCtraderDefaultBarsAndHistory(t *testing.T) {
	a := testApp()
	a.symbol = market.CtraderName("XAUUSD")
	a.initialFit = newCell(chartSettings{Symbol: a.symbol, Interval: "15m"}, a.set.Chart).initialFit
	a.open(market.CtraderName("XAUUSD"), "15m")
	a.loading = false
	a.bars = fakeBars(600, 900000)
	tt := newTester(a, true)
	tt.Frame()
	tt.Frame()
	from, to := a.view.span(a.plotW, len(a.bars))
	if n := to - from + 1; n < 249 || n > 252 {
		t.Fatalf("visible %d width %v view %+v", n, a.plotW, a.view)
	}
	a.view.pan(a.plotW * 1.5)
	a.syncChart()
	if !a.older {
		t.Fatal("no history request near left edge")
	}
	a.view.spacing *= 2
	a.rememberBarCount()
	a.initialFit = true
	a.fitInitialBars()
	if a.set.CtraderVisibleBars >= 150 {
		t.Fatal("zoom lost")
	}
}
func TestCtraderLocalMark(t *testing.T) {
	f := ctraderPnL{currency: "USD", last: time.Now(), costs: map[string]float64{"7": -0.25}}
	p := trading.Position{ID: "7", Side: "long", Units: 10, QuoteCurrency: "USD", EntryPrice: "100"}
	for _, side := range []string{"long", "short"} {
		p.Side = side
		want := 9.75
		if side == "short" {
			want = -10.25
		}
		if v, ok := f.estimate(p, 101); !ok || v != want {
			t.Fatal(side, v)
		}
	}
	f.last = time.Now().Add(-10 * time.Second)
	if _, ok := f.estimate(p, 101); ok {
		t.Fatal("stale estimate")
	}
}
