package trading

import (
	"cmp"
	"context"
	"errors"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"candle/ctrader"
	"candle/lang"
)

// cTrader through cTrader Open API: a trading account whose positions each
// have their own ID (hedged accounts), sized in lots. One access token
// authorises the account; the application's client ID and secret, with the
// refresh token, renew it when it expires.

var ctraderSymbol = regexp.MustCompile(`^[A-Za-z0-9._#-]{1,32}$`)

func ctraderAccountID(s string) int64 {
	n, _ := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	return n
}

func ctraderCreds(cfg Config) ctrader.Credentials {
	return ctrader.Credentials{
		ClientID:     cfg.APIKey,
		ClientSecret: cfg.Secret,
		AccessToken:  cfg.AccessToken,
		RefreshToken: cfg.RefreshToken,
		AccountID:    ctraderAccountID(cfg.AccountID),
		Demo:         cfg.Demo,
	}
}

// CtraderCredentials are cfg's cTrader credentials, for the market data.
func CtraderCredentials(cfg Config) ctrader.Credentials { return ctraderCreds(cfg) }

// ctrader is a client for one operation: the account's shared session when
// the caller keeps one, else a connection of its own that done closes.
func (c *Client) ctrader() (api *ctrader.Client, done func()) {
	if c.ctraderShared != nil {
		return c.ctraderShared, func() {}
	}
	api = &ctrader.Client{HTTP: c.http, Creds: ctraderCreds(c.cfg)}
	if c.tokenUpdate != nil {
		api.OnTokens = c.tokenUpdate
	}
	return api, api.Close
}

func ctraderAPIError(err error) error {
	var ce *ctrader.Error
	if errors.As(err, &ce) {
		return &APIError{Exchange: Ctrader, Code: ce.Code, Message: ce.Description}
	}
	return err
}

func ctraderSymbols(ctx context.Context, api *ctrader.Client) (map[int64]string, error) {
	list, err := api.SymbolsList(ctx)
	if err != nil {
		return nil, err
	}
	m := make(map[int64]string, len(list))
	for _, s := range list {
		m[s.SymbolID] = strings.ReplaceAll(s.SymbolName, "/", "")
	}
	return m, nil
}

func ctraderLookup(ctx context.Context, api *ctrader.Client, symbol string) (ctrader.LightSymbol, ctrader.Symbol, error) {
	ls, err := api.SymbolByName(ctx, symbol)
	if err != nil {
		return ctrader.LightSymbol{}, ctrader.Symbol{}, &APIError{Exchange: Ctrader, Code: "SYMBOL_NOT_FOUND", Message: err.Error()}
	}
	det, err := api.SymbolDetails(ctx, ls.SymbolID)
	if err != nil {
		return ctrader.LightSymbol{}, ctrader.Symbol{}, err
	}
	return ls, det, nil
}

// ctraderVolume turns lots into the protocol's volume, in cents of a unit.
func ctraderVolume(lots string, lotSize int64) (int64, error) {
	f, err := strconv.ParseFloat(strings.TrimSpace(lots), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f <= 0 {
		return 0, errors.New("Amount must be a positive decimal")
	}
	if lotSize <= 0 {
		lotSize = 10_000_000 // 100,000 units, as most forex symbols
	}
	v := math.Round(f * float64(lotSize))
	if v < 1 || v > math.MaxInt64 {
		return 0, errors.New("Amount is too small or too large")
	}
	return int64(v), nil
}

// ctraderLots is the protocol's volume as lots.
func ctraderLots(volume, lotSize int64) string {
	if lotSize <= 0 {
		lotSize = 10_000_000
	}
	return strconv.FormatFloat(float64(volume)/float64(lotSize), 'f', -1, 64)
}

// ctraderMoney formats an amount scaled by 10^digits.
func ctraderMoney(v float64, digits uint32) string {
	if digits > 18 {
		digits = 18
	}
	s := strconv.FormatFloat(v/math.Pow10(int(digits)), 'f', int(digits), 64)
	if strings.Contains(s, ".") {
		s = strings.TrimRight(strings.TrimRight(s, "0"), ".")
	}
	return s
}

func ctraderSide(side int) string {
	if side == ctrader.SideSell {
		return "sell"
	}
	return "buy"
}

func ctraderPositionSide(side int) string {
	if side == ctrader.SideSell {
		return "short"
	}
	return "long"
}

func ctraderOrderType(t int) string {
	switch t {
	case ctrader.OrderLimit:
		return "limit"
	case ctrader.OrderStop, ctrader.OrderStopLimit:
		return "stop"
	case ctrader.OrderStopLossTakeProf:
		return "tpsl"
	}
	return "market"
}

func ctraderOrderStatus(s int) string {
	switch s {
	case ctrader.OrderStatusAccepted:
		return "accepted"
	case ctrader.OrderStatusFilled:
		return "filled"
	case ctrader.OrderStatusRejected:
		return "rejected"
	case ctrader.OrderStatusExpired:
		return "expired"
	case ctrader.OrderStatusCancelled:
		return "cancelled"
	}
	return ""
}

func (c *Client) ctraderBalances(ctx context.Context) ([]Balance, error) {
	api, done := c.ctrader()
	defer done()
	tr, err := api.TraderInfo(ctx)
	if err != nil {
		return nil, ctraderAPIError(err)
	}
	return ctraderBalance(ctx, api, tr)
}
func ctraderBalance(ctx context.Context, api *ctrader.Client, tr ctrader.Trader) ([]Balance, error) {
	assets, err := api.Assets(ctx)
	if err != nil {
		return nil, ctraderAPIError(err)
	}
	asset := ""
	for _, a := range assets {
		if a.AssetID == tr.DepositAssetID {
			asset = cmp.Or(a.Name, a.DisplayName)
			break
		}
	}
	if asset == "" {
		asset = "USD"
	}
	bal := ctraderMoney(tr.Balance, tr.MoneyDigits)
	return []Balance{{Asset: asset, Total: bal, Free: bal, Locked: "0"}}, nil
}

func (c *Client) ctraderPositions(ctx context.Context, symbol string) ([]Position, error) {
	api, done := c.ctrader()
	defer done()
	positions, _, err := api.Reconcile(ctx)
	if err != nil {
		return nil, ctraderAPIError(err)
	}
	names, err := ctraderSymbols(ctx, api)
	if err != nil {
		return nil, ctraderAPIError(err)
	}
	return ctraderPositionRows(ctx, api, names, positions, symbol), nil
}
func ctraderPositionRows(ctx context.Context, api *ctrader.Client, names map[int64]string, positions []ctrader.Position, symbol string) []Position {
	out := []Position{}
	for _, p := range positions {
		if p.PositionStatus != 1 { // POSITION_STATUS_OPEN
			continue
		}
		code := names[p.TradeData.SymbolID]
		if code == "" || symbol != "" && !strings.EqualFold(code, symbol) {
			continue
		}
		lotSize := int64(10_000_000)
		if det, err := api.SymbolDetails(ctx, p.TradeData.SymbolID); err == nil && det.LotSize > 0 {
			lotSize = det.LotSize
		}
		out = append(out, ctraderPositionRow(api, p, code, lotSize))
	}
	return out
}

func ctraderPositionRow(api *ctrader.Client, p ctrader.Position, code string, lotSize int64) Position {
	side := ctraderPositionSide(int(p.TradeData.TradeSide))
	return Position{
		ID: strconv.FormatInt(p.PositionID, 10), Symbol: code, Side: side, Amount: ctraderLots(p.TradeData.Volume, lotSize),
		EntryPrice: strconv.FormatFloat(p.Price, 'f', -1, 64), MarginMode: "cross", PositionSide: side,
		StopLoss: zeroEmpty(p.StopLoss), TakeProfit: zeroEmpty(p.TakeProfit), TrailingStop: p.TrailingStopLoss, Units: float64(p.TradeData.Volume) / 100, QuoteCurrency: api.QuoteCurrency(p.TradeData.SymbolID),
	}
}

// CtraderFill reports the resulting position, not the size of the last deal.
// Unknown instruments and incomplete events are left to account reconciliation.
func CtraderFill(api *ctrader.Client, ev ctrader.ExecutionEvent) (row Position, closed, ok bool) {
	p := ev.Position
	if ev.CtidTraderAccountID != api.Creds.AccountID || p == nil || p.PositionID <= 0 || (ev.ExecutionType != ctrader.ExecOrderFilled && ev.ExecutionType != ctrader.ExecOrderPartialFill) {
		return
	}
	if p.PositionStatus == 2 {
		return Position{ID: strconv.FormatInt(p.PositionID, 10)}, true, true
	}
	if p.PositionStatus != 1 || p.TradeData.Volume <= 0 || p.Price <= 0 || (p.TradeData.TradeSide != ctrader.SideBuy && p.TradeData.TradeSide != ctrader.SideSell) {
		return
	}
	light, det, found := api.CachedInstrument(p.TradeData.SymbolID)
	if !found {
		return
	}
	return ctraderPositionRow(api, *p, strings.ReplaceAll(light.SymbolName, "/", ""), det.LotSize), false, true
}

func zeroEmpty(v float64) string {
	if v == 0 {
		return ""
	}
	return strconv.FormatFloat(v, 'f', -1, 64)
}

func (c *Client) ctraderOrders(ctx context.Context, symbol string, history bool) ([]Order, error) {
	api, done := c.ctrader()
	defer done()
	names, err := ctraderSymbols(ctx, api)
	if err != nil {
		return nil, ctraderAPIError(err)
	}
	if history {
		return c.ctraderHistory(ctx, api, names, symbol)
	}
	_, orders, err := api.Reconcile(ctx)
	if err != nil {
		return nil, ctraderAPIError(err)
	}
	return ctraderOrderRows(ctx, api, names, orders, symbol), nil
}
func ctraderOrderRows(ctx context.Context, api *ctrader.Client, names map[int64]string, orders []ctrader.Order, symbol string) []Order {
	out := []Order{}
	for _, o := range orders {
		code := names[o.TradeData.SymbolID]
		if code == "" || symbol != "" && !strings.EqualFold(code, symbol) {
			continue
		}
		lotSize := int64(10_000_000)
		if det, err := api.SymbolDetails(ctx, o.TradeData.SymbolID); err == nil && det.LotSize > 0 {
			lotSize = det.LotSize
		}
		price := o.LimitPrice
		if o.OrderType == ctrader.OrderStop || o.OrderType == ctrader.OrderStopLimit {
			price = o.StopPrice
		}
		filled := ctraderLots(o.ExecutedVolume, lotSize)
		out = append(out, Order{
			ID:           strconv.FormatInt(o.OrderID, 10),
			ClientID:     o.ClientOrderID,
			Symbol:       code,
			Side:         ctraderSide(int(o.TradeData.TradeSide)),
			Type:         ctraderOrderType(int(o.OrderType)),
			Amount:       ctraderLots(o.TradeData.Volume, lotSize),
			Price:        zeroEmpty(price),
			Filled:       filled,
			Status:       ctraderOrderStatus(int(o.OrderStatus)),
			Time:         strconv.FormatInt(o.UtcLastUpdateTimestamp, 10),
			AvgPrice:     zeroEmpty(o.ExecutionPrice),
			StopLoss:     zeroEmpty(o.StopLoss),
			TakeProfit:   zeroEmpty(o.TakeProfit),
			ReduceOnly:   o.ClosingOrder,
			PositionSide: ctraderPositionSide(int(o.TradeData.TradeSide)),
		})
	}
	return out
}

func (c *Client) ctraderHistory(ctx context.Context, api *ctrader.Client, names map[int64]string, symbol string) ([]Order, error) {
	now := c.now()
	deals, _, err := api.DealList(ctx, now.Add(-7*24*time.Hour).UnixMilli(), now.UnixMilli(), 200)
	if err != nil {
		return nil, ctraderAPIError(err)
	}
	lotSizes := map[int64]int64{}
	out := []Order{}
	for _, d := range deals {
		code := names[d.SymbolID]
		if code == "" || symbol != "" && !strings.EqualFold(code, symbol) {
			continue
		}
		lotSize, ok := lotSizes[d.SymbolID]
		if !ok {
			lotSize = 10_000_000
			if det, err := api.SymbolDetails(ctx, d.SymbolID); err == nil && det.LotSize > 0 {
				lotSize = det.LotSize
			}
			lotSizes[d.SymbolID] = lotSize
		}
		status := ""
		switch d.DealStatus {
		case 2:
			status = "filled"
		case 3:
			status = "partially_filled"
		case 4, 5, 6, 7:
			status = "rejected"
		}
		o := Order{
			ID:       strconv.FormatInt(d.OrderID, 10),
			Symbol:   code,
			Side:     ctraderSide(int(d.TradeSide)),
			Type:     "market",
			Amount:   ctraderLots(d.Volume, lotSize),
			Filled:   ctraderLots(d.FilledVolume, lotSize),
			AvgPrice: zeroEmpty(d.ExecutionPrice),
			Price:    zeroEmpty(d.ExecutionPrice),
			Status:   status,
			Time:     strconv.FormatInt(d.ExecutionTimestamp, 10),
		}
		if d.ClosePositionDetail != nil {
			cp := d.ClosePositionDetail
			o.PnL = ctraderMoney(cp.GrossProfit, cp.MoneyDigits)
			o.EntryPrice = zeroEmpty(cp.EntryPrice)
		}
		out = append(out, o)
	}
	return out, nil
}

func (c *Client) ctraderPlace(ctx context.Context, r OrderRequest) (Order, error) {
	api, done := c.ctrader()
	defer done()
	ls, det, err := ctraderLookup(ctx, api, r.Symbol)
	if err != nil {
		return Order{}, ctraderAPIError(err)
	}
	volume, err := ctraderVolume(r.Amount, det.LotSize)
	if err != nil {
		return Order{}, err
	}
	payload := map[string]any{
		"symbolId":  ls.SymbolID,
		"tradeSide": ctrader.SideBuy,
		"volume":    volume,
	}
	if r.Side == "sell" {
		payload["tradeSide"] = ctrader.SideSell
	}
	switch r.Type {
	case "limit":
		price, err := strconv.ParseFloat(strings.TrimSpace(r.Price), 64)
		if err != nil || price <= 0 {
			return Order{}, errors.New("Limit price must be a positive decimal")
		}
		payload["orderType"] = ctrader.OrderLimit
		payload["limitPrice"] = price
	case "stop":
		price, err := strconv.ParseFloat(strings.TrimSpace(r.Price), 64)
		if err != nil || price <= 0 {
			return Order{}, errors.New("Stop price must be a positive decimal")
		}
		payload["orderType"] = ctrader.OrderStop
		payload["stopPrice"] = price
	default:
		payload["orderType"] = ctrader.OrderMarket
	}
	ev, err := api.NewOrder(ctx, payload, r.ClientID)
	if err != nil {
		if _, ok := err.(*ctrader.Error); ok {
			return Order{}, ctraderAPIError(err)
		}
		if ctx.Err() == nil {
			return Order{}, &UnknownOutcome{ClientID: r.ClientID}
		}
		return Order{}, err
	}
	o := Order{ClientID: r.ClientID, Symbol: r.Symbol, Side: r.Side, Type: r.Type, Amount: r.Amount, Price: r.Price, Status: "accepted"}
	if ev.Order != nil {
		o.ID = strconv.FormatInt(ev.Order.OrderID, 10)
		if s := ctraderOrderStatus(int(ev.Order.OrderStatus)); s != "" {
			o.Status = s
		}
		if ev.Order.ExecutionPrice > 0 {
			o.AvgPrice = zeroEmpty(ev.Order.ExecutionPrice)
		}
		if ev.Order.ExecutedVolume > 0 {
			o.Filled = ctraderLots(ev.Order.ExecutedVolume, det.LotSize)
		}
	}
	return o, nil
}

func (c *Client) ctraderCancel(ctx context.Context, o Order) error {
	if o.ID == "" {
		return errors.New(lang.T("撤销 cTrader 订单需要订单号"))
	}
	id, err := strconv.ParseInt(o.ID, 10, 64)
	if err != nil {
		return errors.New(lang.T("cTrader 订单号无效"))
	}
	api, done := c.ctrader()
	defer done()
	if _, err := api.CancelOrder(ctx, id); err != nil {
		if _, ok := err.(*ctrader.Error); ok {
			return ctraderAPIError(err)
		}
		if ctx.Err() == nil {
			return &UnknownOutcome{ClientID: o.ClientID}
		}
		return err
	}
	return nil
}

// ctraderFindPosition is the open position p names: by its ID, else the one
// of its market and side.
func (c *Client) ctraderFindPosition(ctx context.Context, api *ctrader.Client, p Position) (Position, error) {
	positions, err := c.ctraderPositions(ctx, p.Symbol)
	if err != nil {
		return Position{}, err
	}
	for _, q := range positions {
		if (p.ID != "" && q.ID == p.ID && (p.Side == "" || q.Side == p.Side)) || (p.ID == "" && strings.EqualFold(q.Symbol, p.Symbol) && q.Side == p.Side) {
			return q, nil
		}
	}
	return Position{}, errors.New("Position is no longer open; refresh the account")
}

func (c *Client) ctraderClose(ctx context.Context, p Position) (Order, error) {
	api, done := c.ctrader()
	defer done()
	if id, e := strconv.ParseInt(p.ID, 10, 64); e == nil && id > 0 && positive(p.Amount) && (p.Side == "long" || p.Side == "short") {
		ls, det, e := ctraderLookup(ctx, api, p.Symbol)
		if e != nil {
			return Order{}, ctraderAPIError(e)
		}
		volume, e := ctraderVolume(p.Amount, det.LotSize)
		if e == nil && det.LotSize > 0 && compare(p.Amount, ctraderLots(volume, det.LotSize)) == 0 {
			side := ctrader.SideBuy
			if p.Side == "short" {
				side = ctrader.SideSell
			}
			if sent, err := api.TryConfirmedClose(ctx, id, ls.SymbolID, volume, side); sent {
				return ctraderCloseResult(p, p.Amount, err)
			}
		}
	}
	open, err := c.ctraderFindPosition(ctx, api, p)
	if err != nil {
		return Order{}, err
	}
	positionID, err := strconv.ParseInt(open.ID, 10, 64)
	if err != nil {
		return Order{}, errors.New(lang.T("cTrader 持仓号无效"))
	}
	_, det, err := ctraderLookup(ctx, api, open.Symbol)
	if err != nil {
		return Order{}, ctraderAPIError(err)
	}
	lots := open.Amount
	if positive(p.Amount) && compare(p.Amount, open.Amount) < 0 {
		lots = p.Amount
	}
	volume, err := ctraderVolume(lots, det.LotSize)
	if err != nil {
		return Order{}, err
	}
	_, err = api.ClosePosition(ctx, positionID, volume)
	return ctraderCloseResult(open, lots, err)
}
func ctraderCloseResult(open Position, lots string, err error) (Order, error) {
	if err != nil {
		if _, ok := err.(*ctrader.Error); ok {
			return Order{}, ctraderAPIError(err)
		}
		return Order{}, err
	}
	return Order{Symbol: open.Symbol, Side: closeSide(open), Type: "market", Amount: lots, Status: "accepted", ReduceOnly: true, PositionSide: open.PositionSide}, nil
}

func (c *Client) ctraderProtect(ctx context.Context, p Position, stopLoss, takeProfit string) ([]Order, error) {
	if stopLoss == "" && takeProfit == "" {
		return nil, errors.New("Enter a stop loss or take profit")
	}
	for _, v := range []string{stopLoss, takeProfit} {
		if v != "" && !positive(v) {
			return nil, errors.New("Trigger prices must be positive decimals")
		}
	}
	api, done := c.ctrader()
	defer done()
	var sl, tp *float64
	if stopLoss != "" {
		if v, err := strconv.ParseFloat(stopLoss, 64); err == nil && v > 0 {
			sl = &v
		}
	}
	if takeProfit != "" {
		if v, err := strconv.ParseFloat(takeProfit, 64); err == nil && v > 0 {
			tp = &v
		}
	}
	open := p
	var err error
	sent := false
	if id, e := strconv.ParseInt(p.ID, 10, 64); e == nil && id > 0 && p.EntryPrice != "" && positive(p.Amount) && !p.TrailingStop {
		ls, det, e := ctraderLookup(ctx, api, p.Symbol)
		if e != nil {
			return nil, ctraderAPIError(e)
		}
		sent, err = api.TryConfirmedAmend(ctx, id, func(q ctrader.Position) bool {
			d := q.TradeData
			return det.LotSize > 0 && d.SymbolID == ls.SymbolID && ctraderPositionSide(int(d.TradeSide)) == p.Side && compare(p.Amount, ctraderLots(d.Volume, det.LotSize)) == 0 && p.EntryPrice == strconv.FormatFloat(q.Price, 'f', -1, 64) && p.StopLoss == zeroEmpty(q.StopLoss) && p.TakeProfit == zeroEmpty(q.TakeProfit)
		}, sl, tp)
	}
	if !sent {
		open, err = c.ctraderFindPosition(ctx, api, p)
		if err != nil {
			return nil, err
		}
		positionID, err := strconv.ParseInt(open.ID, 10, 64)
		if err != nil {
			return nil, errors.New(lang.T("cTrader 持仓号无效"))
		}
		if p.ID != "" && (p.StopLoss != open.StopLoss || p.TakeProfit != open.TakeProfit || p.EntryPrice != "" && p.EntryPrice != open.EntryPrice || p.Amount != "" && compare(p.Amount, open.Amount) != 0) {
			return nil, errors.New(lang.T("持仓或保护价格已改变，请重新核对"))
		}
		if open.TrailingStop {
			return nil, errors.New(lang.T("请在 cTrader 中修改跟踪止损持仓"))
		}
		_, err = api.AmendPositionSLTP(ctx, positionID, sl, tp)
	}
	if err != nil {
		if _, ok := err.(*ctrader.Error); ok {
			return nil, ctraderAPIError(err)
		}
		return nil, err
	}
	return []Order{{ID: open.ID, Symbol: open.Symbol, Side: closeSide(open), Type: "tpsl", Amount: open.Amount, Status: "accepted", StopLoss: stopLoss, TakeProfit: takeProfit, Algo: true, ReduceOnly: true, PositionSide: open.PositionSide}}, nil
}

func (c *Client) ctraderLeverages(ctx context.Context, symbol string) ([]LeverageSetting, error) {
	api, done := c.ctrader()
	defer done()
	tr, err := api.TraderInfo(ctx)
	if err != nil {
		return nil, ctraderAPIError(err)
	}
	return ctraderLeverageRows(tr, symbol), nil
}
func ctraderLeverageRows(tr ctrader.Trader, symbol string) []LeverageSetting {
	lev := ""
	if tr.LeverageInCents > 0 {
		lev = strconv.FormatFloat(float64(tr.LeverageInCents)/100, 'f', -1, 64)
	}
	return appendLeverage(nil, cmp.Or(symbol, "*"), "cross", "net", lev)
}

func (c *Client) ctraderPositionMode(ctx context.Context) (string, error) {
	api, done := c.ctrader()
	defer done()
	tr, err := api.TraderInfo(ctx)
	if err != nil {
		return "", ctraderAPIError(err)
	}
	return ctraderMode(tr), nil
}
func ctraderMode(tr ctrader.Trader) string {
	switch v := tr.AccountType.(type) {
	case string:
		if strings.Contains(strings.ToUpper(v), "NETTED") {
			return "net"
		}
	case float64:
		if int(v) == 1 {
			return "net"
		}
	}
	return "hedge"
}

// CtraderSnapshot shares one reconcile across all symbols in a UI refresh.
type CtraderSnapshot struct {
	Positions                          []Position
	Orders                             []Order
	Balances                           []Balance
	Leverages                          []LeverageSetting
	Mode                               string
	HoldingsErr, BalanceErr, TraderErr error
}

func (c *Client) CtraderSnapshot(ctx context.Context, symbols []string) CtraderSnapshot {
	api, done := c.ctrader()
	defer done()
	var snap CtraderSnapshot
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		tr, err := api.TraderInfo(ctx)
		if err != nil {
			snap.TraderErr = ctraderAPIError(err)
			snap.BalanceErr = snap.TraderErr
			return
		}
		snap.Mode = ctraderMode(tr)
		if len(symbols) > 0 {
			snap.Leverages = ctraderLeverageRows(tr, symbols[0])
		}
		snap.Balances, snap.BalanceErr = ctraderBalance(ctx, api, tr)
	}()
	positions, orders, err := api.Reconcile(ctx)
	if err == nil {
		var names map[int64]string
		names, err = ctraderSymbols(ctx, api)
		if err == nil {
			snap.Positions = ctraderPositionRows(ctx, api, names, positions, "")
			for _, symbol := range symbols {
				snap.Orders = append(snap.Orders, ctraderOrderRows(ctx, api, names, orders, symbol)...)
			}
		}
	}
	snap.HoldingsErr = ctraderAPIError(err)
	<-finished
	return snap
}
