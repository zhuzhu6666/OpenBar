package trading

import (
	"candle/mt5conn"
	"context"
	"errors"
	"fmt"
	m "github.com/voorz/mtapi"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

var mtName = regexp.MustCompile("^[A-Za-z0-9_#.+-]{1,31}$")

func validateMT5(cfg Config) error {
	id, e := strconv.ParseUint(cfg.AccountID, 10, 63)
	if cfg.Demo || e != nil || id == 0 || cfg.Secret == "" || strings.ContainsAny(cfg.Secret, "\x00\r\n") {
		return errors.New("Bybit-Live-2 requires a live MT5 login and trading password")
	}
	return nil
}
func mtNum(x float64) string { return strconv.FormatFloat(x, 'f', -1, 64) }
func mtID(x int64) string    { return strconv.FormatInt(x, 10) }
func mtSide(t int) string {
	if t%2 == 0 {
		return "buy"
	}
	return "sell"
}
func mtDir(t int) string {
	if t == m.TypeBuy {
		return "long"
	}
	return "short"
}

// Reads share one short-lived session. Each write uses a separate connection so
// delayed trade events can never acknowledge a subsequent request.
var mtRead struct {
	sync.Mutex
	client     *m.Client
	cfg        Config
	timer      *time.Timer
	generation uint64
}

func (c *Client) mtDial(ctx context.Context) (*m.Client, error) {
	id, e := strconv.ParseUint(c.cfg.AccountID, 10, 63)
	if e != nil || id == 0 || c.cfg.Demo {
		return nil, errors.New("Invalid Live-2 login")
	}
	return mt5conn.Dial(ctx, id, c.cfg.Secret, false)
}
func (c *Client) mtReader(ctx context.Context) (*m.Client, func(), error) {
	mtRead.Lock()
	if mtRead.timer != nil {
		mtRead.timer.Stop()
	}
	mtRead.generation++
	g := mtRead.generation
	if mtRead.client != nil && (!mtRead.client.Connected() || mtRead.cfg.AccountID != c.cfg.AccountID || mtRead.cfg.Secret != c.cfg.Secret) {
		mtRead.client.Close()
		mtRead.client = nil
	}
	if mtRead.client == nil {
		api, e := c.mtDial(ctx)
		if e != nil {
			mtRead.cfg = Config{}
			mtRead.Unlock()
			return nil, nil, e
		}
		mtRead.client = api
		mtRead.cfg = c.cfg
	}
	return mtRead.client, func() {
		mtRead.timer = time.AfterFunc(30*time.Second, func() {
			mtRead.Lock()
			defer mtRead.Unlock()
			if g == mtRead.generation {
				mtRead.client.Close()
				mtRead.client = nil
				mtRead.cfg = Config{}
			}
		})
		mtRead.Unlock()
	}, nil
}

func (c *Client) mtBalances(ctx context.Context) ([]Balance, error) {
	api, done, e := c.mtReader(ctx)
	if e != nil {
		return nil, e
	}
	defer done()
	a, e := api.Account(ctx)
	if e != nil {
		return nil, e
	}
	return []Balance{{Asset: a.Currency, Free: mtNum(a.Equity - a.Margin), Locked: mtNum(a.Margin), Total: mtNum(a.Equity)}}, nil
}
func (c *Client) mtLeverage(ctx context.Context, symbol string) ([]LeverageSetting, error) {
	api, done, e := c.mtReader(ctx)
	if e != nil {
		return nil, e
	}
	defer done()
	a, e := api.Account(ctx)
	if e != nil {
		return nil, e
	}
	return appendLeverage(nil, symbol, "cross", "net", strconv.Itoa(a.Leverage)), nil
}
func mtRow(p m.Position) Position {
	return Position{ID: mtID(p.Ticket), Symbol: p.Symbol, Amount: mtNum(p.Volume), Side: mtDir(p.Type), PositionSide: mtDir(p.Type), MarginMode: "cross", EntryPrice: mtNum(p.Price), StopLoss: zeroEmpty(p.SL), TakeProfit: zeroEmpty(p.TP), UnrealizedPnL: mtNum(p.Profit)}
}
func (c *Client) mtPositions(ctx context.Context, symbol string) ([]Position, error) {
	api, done, e := c.mtReader(ctx)
	if e != nil {
		return nil, e
	}
	defer done()
	ps, e := api.Positions(ctx)
	if e != nil {
		return nil, e
	}
	var out []Position
	for _, p := range ps {
		if symbol == "" || symbol == p.Symbol {
			out = append(out, mtRow(p))
		}
	}
	return out, nil
}
func mtPending(p m.Order) Order {
	kind := "limit"
	if p.Type >= m.TypeBuyStop {
		kind = "stop"
	}
	if p.Type >= m.TypeBuyStopLimit {
		kind = "stop-limit"
	}
	return Order{ID: mtID(p.Ticket), Symbol: p.Symbol, Side: mtSide(p.Type), Amount: mtNum(p.Volume), Type: kind, Price: mtNum(p.Price), StopLoss: zeroEmpty(p.SL), TakeProfit: zeroEmpty(p.TP), Status: "open", Time: mtID(p.Time.Add(-2 * time.Hour).UnixMilli())}
}
func (c *Client) mtOrders(ctx context.Context, symbol string, history bool) ([]Order, error) {
	api, done, e := c.mtReader(ctx)
	if e != nil {
		return nil, e
	}
	defer done()
	var out []Order
	if history {
		now := time.Now().Add(2 * time.Hour)
		ds, e := api.Deals(ctx, now.AddDate(0, 0, -30), now)
		if e != nil {
			return nil, e
		}
		for _, d := range ds {
			if d.Type < 0 || d.Type > 1 || d.Volume <= 0 || symbol != "" && symbol != d.Symbol {
				continue
			}
			out = append(out, Order{ID: mtID(d.Ticket), Symbol: d.Symbol, Side: mtSide(d.Type), Type: "deal", Amount: mtNum(d.Volume), Filled: mtNum(d.Volume), AvgPrice: mtNum(d.Price), Price: mtNum(d.Price), Status: "filled", Time: mtID(d.Time.Add(-2 * time.Hour).UnixMilli()), PnL: mtNum(d.Profit + d.Commission + d.Swap), ReduceOnly: d.Entry == m.DealEntryOut})
		}
	} else {
		os, e := api.Orders(ctx)
		if e != nil {
			return nil, e
		}
		for _, o := range os {
			if symbol == "" || symbol == o.Symbol {
				out = append(out, mtPending(o))
			}
		}
	}
	return out, nil
}

func mtResult(r m.TradeResult, e error, id string) error {
	var te *m.TradeError
	if errors.As(e, &te) {
		r.Retcode = te.Retcode
		r.Comment = te.Message
	} else if e != nil {
		return &UnknownOutcome{ClientID: id}
	}
	switch r.Retcode {
	case 10008, m.RetcodeDone, m.RetcodeDonePartial:
		return nil
	case 0, 10012, 10031:
		return &UnknownOutcome{ClientID: id}
	}
	return &APIError{Exchange: MT5, Code: strconv.Itoa(r.Retcode), Message: r.Comment}
}
func mtValue(s string) (float64, error) {
	if s == "" {
		return 0, nil
	}
	v, e := strconv.ParseFloat(s, 64)
	if e != nil || !positive(s) || !(v > 0) || math.IsInf(v, 0) {
		return 0, errors.New("Invalid MT5 decimal")
	}
	return v, nil
}
func mtParams(r OrderRequest) (float64, float64, m.TradeOptions, error) {
	var opt m.TradeOptions
	if r.ReduceOnly || r.MarginMode == "isolated" || r.PositionSide == "long" && r.Side != "buy" || r.PositionSide == "short" && r.Side != "sell" {
		return 0, 0, opt, errors.New("MT5: use the position ticket to close or reduce")
	}
	vol, e := mtValue(r.Amount)
	if e != nil || vol <= 0 || vol > 1e6 || math.Abs(vol*1e8-math.Round(vol*1e8)) > 0.00001 || math.Round(vol*1e8) < 1 {
		return 0, 0, opt, errors.New("Invalid lot size")
	}
	price, e := mtValue(r.Price)
	if e != nil {
		return 0, 0, opt, e
	}
	opt.SL, e = mtValue(r.stopLoss)
	if e != nil {
		return 0, 0, opt, e
	}
	opt.TP, e = mtValue(r.takeProfit)
	if e != nil {
		return 0, 0, opt, e
	}
	opt.Comment = r.ClientID
	return vol, price, opt, nil
}

type mtWriter interface {
	Close() error
	SubscribeQuote(context.Context, string) (m.Quote, error)
	Quote(string) (m.Quote, bool)
	Positions(context.Context) ([]m.Position, error)
	Orders(context.Context) ([]m.Order, error)
	Buy(context.Context, string, float64, m.TradeOptions) (m.TradeResult, error)
	Sell(context.Context, string, float64, m.TradeOptions) (m.TradeResult, error)
	BuyLimit(context.Context, string, float64, float64, m.TradeOptions) (m.TradeResult, error)
	SellLimit(context.Context, string, float64, float64, m.TradeOptions) (m.TradeResult, error)
	BuyStop(context.Context, string, float64, float64, m.TradeOptions) (m.TradeResult, error)
	SellStop(context.Context, string, float64, float64, m.TradeOptions) (m.TradeResult, error)
	CancelOrder(context.Context, int64, *m.OrderRef) (m.TradeResult, error)
	ModifyPosition(context.Context, int64, *float64, *float64, *m.PositionRef) (m.TradeResult, error)
	ClosePosition(context.Context, int64, *m.PositionRef, m.TradeOptions) (m.TradeResult, error)
}

func (c *Client) mtWrite(ctx context.Context) (mtWriter, error) {
	if c.mtWriter != nil {
		return c.mtWriter(ctx)
	}
	return c.mtDial(ctx)
}
func mtQuote(ctx context.Context, api mtWriter, sym string) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	if _, e := api.SubscribeQuote(ctx, sym); e != nil {
		return e
	}
	timer := time.NewTicker(25 * time.Millisecond)
	defer timer.Stop()
	for {
		if q, ok := api.Quote(sym); ok && q.Bid > 0 && q.Ask >= q.Bid {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.New("MT5: no two-sided quote")
		case <-timer.C:
		}
	}
}
func (c *Client) mtPlace(ctx context.Context, r OrderRequest) (Order, error) {
	vol, price, opt, e := mtParams(r)
	if e != nil {
		return Order{}, e
	}
	api, e := c.mtWrite(ctx)
	if e != nil {
		return Order{}, e
	}
	defer api.Close()
	if e = mtQuote(ctx, api, r.Symbol); e != nil {
		return Order{}, e
	}
	var res m.TradeResult
	switch r.Side + "/" + r.Type {
	case "buy/market":
		res, e = api.Buy(ctx, r.Symbol, vol, opt)
	case "sell/market":
		res, e = api.Sell(ctx, r.Symbol, vol, opt)
	case "buy/limit":
		res, e = api.BuyLimit(ctx, r.Symbol, vol, price, opt)
	case "sell/limit":
		res, e = api.SellLimit(ctx, r.Symbol, vol, price, opt)
	case "buy/stop":
		res, e = api.BuyStop(ctx, r.Symbol, vol, price, opt)
	case "sell/stop":
		res, e = api.SellStop(ctx, r.Symbol, vol, price, opt)
	default:
		return Order{}, fmt.Errorf("MT5: unsupported order")
	}
	if e = mtResult(res, e, r.ClientID); e != nil {
		return Order{}, e
	}
	return mtReceipt(res, r), nil
}
func mtReceipt(res m.TradeResult, r OrderRequest) Order {
	o := Order{ClientID: r.ClientID, Symbol: r.Symbol, Side: r.Side, Type: r.Type, Amount: r.Amount, Price: r.Price, Status: "accepted", ReduceOnly: r.ReduceOnly}
	if res.Order > 0 {
		o.ID = mtID(res.Order)
	}
	if res.Retcode == m.RetcodeDonePartial {
		o.Status = "partially_filled"
	}
	if res.Volume > 0 && r.Type == "market" {
		o.Filled = mtNum(res.Volume)
		o.AvgPrice = zeroEmpty(res.Price)
	}
	return o
}
func (c *Client) mtCancel(ctx context.Context, o Order) error {
	api, e := c.mtWrite(ctx)
	if e != nil {
		return e
	}
	defer api.Close()
	os, e := api.Orders(ctx)
	if e != nil {
		return e
	}
	for _, v := range os {
		if v.Ticket > 0 && mtID(v.Ticket) == o.ID && v.Symbol == o.Symbol && mtSide(v.Type) == o.Side && mtNum(v.Volume) == o.Amount && mtNum(v.Price) == o.Price && mtPending(v).Type == o.Type {
			r, e := api.CancelOrder(ctx, v.Ticket, nil)
			return mtResult(r, e, o.ID)
		}
	}
	return errors.New("MT5 order changed; refresh before cancelling")
}
func mtPosition(ctx context.Context, api mtWriter, p Position) (int64, error) {
	ps, e := api.Positions(ctx)
	if e != nil {
		return 0, e
	}
	for _, v := range ps {
		row := mtRow(v)
		if v.Ticket > 0 && p.ID == row.ID && p.Symbol == row.Symbol && p.Side == row.Side && p.Amount == row.Amount && p.EntryPrice == row.EntryPrice && p.StopLoss == row.StopLoss && p.TakeProfit == row.TakeProfit {
			return v.Ticket, nil
		}
	}
	return 0, errors.New("MT5 position changed; refresh first")
}
func (c *Client) mtClose(ctx context.Context, p Position) (Order, error) {
	api, e := c.mtWrite(ctx)
	if e != nil {
		return Order{}, e
	}
	defer api.Close()
	if e = mtQuote(ctx, api, p.Symbol); e != nil {
		return Order{}, e
	}
	id, e := mtPosition(ctx, api, p)
	if e != nil {
		return Order{}, e
	}
	r, e := api.ClosePosition(ctx, id, nil, m.TradeOptions{})
	if e = mtResult(r, e, p.ID); e != nil {
		return Order{}, e
	}
	return mtReceipt(r, OrderRequest{Symbol: p.Symbol, Side: closeSide(p), Type: "market", Amount: p.Amount, ReduceOnly: true}), nil
}
func (c *Client) mtProtect(ctx context.Context, p Position, sl, tp string) ([]Order, error) {
	if sl == "" && tp == "" {
		return nil, errors.New("Enter a stop loss or take profit")
	}
	a, e := mtValue(sl)
	if e != nil {
		return nil, e
	}
	b, e := mtValue(tp)
	if e != nil {
		return nil, e
	}
	api, e := c.mtWrite(ctx)
	if e != nil {
		return nil, e
	}
	defer api.Close()
	id, e := mtPosition(ctx, api, p)
	if e != nil {
		return nil, e
	}
	var x, y *float64
	if sl != "" {
		x = &a
	}
	if tp != "" {
		y = &b
	}
	r, e := api.ModifyPosition(ctx, id, x, y, nil)
	if e = mtResult(r, e, p.ID); e != nil {
		return nil, e
	}
	return []Order{{ID: p.ID, Symbol: p.Symbol, Side: closeSide(p), Type: "tpsl", Amount: p.Amount, Status: "accepted", StopLoss: sl, TakeProfit: tp, Algo: true, ReduceOnly: true, PositionSide: p.PositionSide}}, nil
}
