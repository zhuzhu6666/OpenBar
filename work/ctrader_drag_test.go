package main

import (
	"candle/lang"
	"candle/market"
	"candle/trading"
	"context"
	"github.com/egoist/mygo/ui"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"
)

type dragBroker struct {
	autoFakeAPI
	calls  int
	sl, tp string
}

func (b *dragBroker) ReplaceProtection(_ context.Context, _ trading.Position, _ []trading.Order, sl, tp string) ([]trading.Order, error) {
	b.calls++
	b.sl, b.tp = sl, tp
	return nil, nil
}
func TestCtraderDragStops(t *testing.T) {
	for _, side := range []string{"long", "short"} {
		t.Run(side, func(t *testing.T) {
			a := testApp()
			a.set.DrawTools = false
			a.symbol = market.CtraderName("XAUUSD")
			a.infos[a.symbol] = market.Symbol{Name: a.symbol, Base: "XAUUSD", Tick: 0.25}
			a.scale = prices{manual: true, lo: 90, hi: 110}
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
			s.Updated = time.Now()
			p := trading.Position{ID: "7", Units: 2, QuoteCurrency: "USD", Symbol: "XAUUSD", Amount: "0.01", EntryPrice: "100", MarkPrice: "100", Side: side, PositionSide: side}
			d := 1.0
			p.StopLoss = "96"
			if side == "short" {
				d = -1
				p.StopLoss = "104"
			}
			s.Positions = []trading.Position{p}
			b := &dragBroker{}
			a.trading.makeClient = func(trading.Config, *http.Client) (tradingAPI, error) { return b, nil }
			a.spawn = func(f func()) { f() }
			s.schedule = func(context.Context, func()) {}
			tt := newTester(a, true)
			frame := func() { tt.Frame(); tt.Frame() }
			frame()
			drag := func(from ui.Point, price float64) {
				t.Helper()
				to := testPoint(from.X, chartTop(a)+a.shown.y(price, a.axis))
				tt.Press(from, 0)
				tt.MoveTo(to)
				tt.Frame()
				if s.stopDrag == nil || math.Abs(s.stopDrag.price-price) > 0.01 || s.Pending != nil || s.Writing {
					t.Fatalf("preview %+v expected %v", s.stopDrag, price)
				}
				before := b.calls
				a.post = func(func()) {}
				tt.Release(to)
				if s.stopDrag != nil || s.Pending != nil || tt.HasText(lang.T("确认提交真实交易")) {
					t.Fatal("unexpected review")
				}
				if b.calls > before+1 {
					t.Fatal("duplicate submit")
				}
				s.Writing = false
				s.Updated = time.Now()
				frame()
			}
			handle := func(text string) ui.Point { r := findBounds(t, tt, text); return testPoint(r.X+r.W/2, r.Y+r.H/2) }
			drag(handle("TP"), 100+3*d)
			if b.calls != 1 || realValue(b.tp) != 100+3*d || b.sl != p.StopLoss || !strings.Contains(stopPriceLabel(p, "tp", 100+3*d), "+6.00 USD") {
				t.Fatalf("TP %+v %s", b, stopPriceLabel(p, "tp", 100+3*d))
			}
			drag(handle("SL"), 100-2*d)
			if b.calls != 2 || realValue(b.sl) != 100-2*d || b.tp != "" || !strings.Contains(stopPriceLabel(p, "sl", 100-2*d), "-4.00 USD") {
				t.Fatal("SL")
			}
			moved := false
			for _, lv := range s.Levels {
				if lv.Tone == "sl" {
					moved = true
					drag(testPoint(a.bounds.X+a.plotW-8-lv.tagWidth/2, a.bounds.Y+lv.Y+11), 100-5*d)
					if b.calls != 3 || realValue(b.sl) != 100-5*d {
						t.Fatal("moving existing stop")
					}

					break
				}
			}
			if !moved {
				t.Fatal("missing server price tag")
			}
			drag(handle("SL"), 100+2*d)
			if b.calls != 3 || s.Positions[0] != p {
				t.Fatal("wrong side accepted")
			}
		})
	}
}
