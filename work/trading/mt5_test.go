package trading

import (
	"context"
	"errors"
	m "github.com/voorz/mtapi"
	"path/filepath"
	"testing"
)

type mtStub struct {
	mtWriter
	calls         int
	kind          string
	opt           m.TradeOptions
	volume, price float64
	pos           m.Position
	pending       m.Order
	result        m.TradeResult
	err           error
}

func (f *mtStub) Close() error { return nil }
func (f *mtStub) SubscribeQuote(context.Context, string) (m.Quote, error) {
	q, _ := f.Quote("")
	return q, nil
}
func (f *mtStub) Quote(string) (m.Quote, bool) { return m.Quote{Bid: 100, Ask: 101}, true }
func (f *mtStub) send(kind string, v, p float64, opt m.TradeOptions) (m.TradeResult, error) {
	f.calls++
	f.kind = kind
	f.volume = v
	f.price = p
	f.opt = opt
	return f.result, f.err
}
func (f *mtStub) Buy(_ context.Context, _ string, v float64, o m.TradeOptions) (m.TradeResult, error) {
	return f.send("buy/market", v, 0, o)
}
func (f *mtStub) Sell(_ context.Context, _ string, v float64, o m.TradeOptions) (m.TradeResult, error) {
	return f.send("sell/market", v, 0, o)
}
func (f *mtStub) BuyLimit(_ context.Context, _ string, v, p float64, o m.TradeOptions) (m.TradeResult, error) {
	return f.send("buy/limit", v, p, o)
}
func (f *mtStub) SellLimit(_ context.Context, _ string, v, p float64, o m.TradeOptions) (m.TradeResult, error) {
	return f.send("sell/limit", v, p, o)
}
func (f *mtStub) BuyStop(_ context.Context, _ string, v, p float64, o m.TradeOptions) (m.TradeResult, error) {
	return f.send("buy/stop", v, p, o)
}
func (f *mtStub) SellStop(_ context.Context, _ string, v, p float64, o m.TradeOptions) (m.TradeResult, error) {
	return f.send("sell/stop", v, p, o)
}
func (f *mtStub) Orders(context.Context) ([]m.Order, error)       { return []m.Order{f.pending}, nil }
func (f *mtStub) Positions(context.Context) ([]m.Position, error) { return []m.Position{f.pos}, nil }
func (f *mtStub) CancelOrder(_ context.Context, id int64, _ *m.OrderRef) (m.TradeResult, error) {
	if id != 7 {
		panic("wrong order")
	}
	return f.send("cancel", 0, 0, m.TradeOptions{})
}
func (f *mtStub) ModifyPosition(_ context.Context, id int64, sl, tp *float64, _ *m.PositionRef) (m.TradeResult, error) {
	if id != 8 || sl == nil || *sl != 90 || tp != nil {
		panic("wrong amendment")
	}
	return f.send("protect", 0, 0, m.TradeOptions{})
}
func (f *mtStub) ClosePosition(_ context.Context, id int64, _ *m.PositionRef, o m.TradeOptions) (m.TradeResult, error) {
	if id != 8 {
		panic("wrong position")
	}
	return f.send("close", 0, 0, o)
}
func TestMT5Actions(t *testing.T) {
	ctx := t.Context()
	cfg := Config{Exchange: MT5, Market: Perpetual, AccountID: "123", Secret: "dummy"}
	c, e := NewClient(cfg, nil)
	if e != nil {
		t.Fatal(e)
	}
	if SaveConfigs(filepath.Join(t.TempDir(), "accounts.json"), []Config{cfg}, nil) == nil {
		t.Fatal("plaintext allowed")
	}
	cfg.Demo = true
	if cfg.Validate() == nil {
		t.Fatal("demo routed to live")
	}
	f := &mtStub{result: m.TradeResult{Retcode: m.RetcodeDone, Order: 7}, pos: m.Position{Ticket: 8, Symbol: "XAUUSD+", Price: 100, Volume: 0.01, TP: 120}, pending: m.Order{Ticket: 7, Symbol: "XAUUSD+", Volume: 0.01, Price: 99, Type: m.TypeBuyLimit}}
	c.mtWriter = func(context.Context) (mtWriter, error) { return f, nil }
	for _, side := range []string{"buy", "sell"} {
		for _, kind := range []string{"market", "limit", "stop"} {
			sl, tp := "90", "110"
			if side == "sell" {
				sl, tp = tp, sl
			}
			r := OrderRequest{Symbol: "XAUUSD+", Side: side, Type: kind, Amount: "0.01"}
			if kind != "market" {
				r.Price = "100"
				if kind == "stop" && side == "buy" {
					r.Price = "102"
				}
			}
			result, e := c.PlaceEntry(ctx, r, sl, tp)
			if e != nil || result.Pending || result.Order.ID != "7" || f.kind != side+"/"+kind || f.volume != 0.01 || mtNum(f.opt.SL) != sl || mtNum(f.opt.TP) != tp {
				t.Fatal(kind, side, e, f.kind)
			}
		}
	}
	p := mtRow(f.pos)
	o := mtPending(f.pending)
	if e = c.Cancel(ctx, o); e != nil || f.kind != "cancel" {
		t.Fatal(e)
	}
	if _, e = c.Protect(ctx, p, "90", ""); e != nil || f.kind != "protect" {
		t.Fatal(e)
	}
	if _, e = c.Close(ctx, p); e != nil || f.kind != "close" {
		t.Fatal(e)
	}
	p.Amount = "1"
	o.ID = "9"
	if _, e = c.Close(ctx, p); e == nil {
		t.Fatal("stale position")
	}
	if e = c.Cancel(ctx, o); e == nil || f.calls != 9 {
		t.Fatal("wrong cancellation", f.calls)
	}
	r := OrderRequest{Symbol: "EURUSD+", Amount: "0.01", Side: "buy", Type: "market"}
	f.result.Retcode = 10019
	if _, e = c.Place(ctx, r); e == nil {
		t.Fatal("rejection accepted")
	}
	f.result.Retcode = 10010
	f.result.Volume = .005
	got, e := c.Place(ctx, r)
	if e != nil || got.Status != "partially_filled" || got.Filled != "0.005" {
		t.Fatal(got, e)
	}
	f.err = context.DeadlineExceeded
	_, e = c.Place(ctx, r)
	var unknown *UnknownOutcome
	if !errors.As(e, &unknown) || f.calls != 12 {
		t.Fatal("ambiguous write retried", e, f.calls)
	}
}
