package ctrader

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"
)

type confirmedPosition struct {
	position Position
	at       time.Time
}

// Protected by Client.mu. A response started before a fill must not restore
// the previous volume, even if the caller decodes that response later.
type positionState struct {
	revision uint64
	hedged   bool
	open     map[int64]confirmedPosition
}

func (c *Client) observeExecution(conn *websocket.Conn, payload json.RawMessage) {
	var ev ExecutionEvent
	err := json.Unmarshal(payload, &ev)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != conn {
		return
	}
	h := &c.holdings
	h.revision++
	if err != nil || ev.CtidTraderAccountID != c.Creds.AccountID || ev.Position == nil {
		h.open = nil
		return
	}
	p := ev.Position
	delete(h.open, p.PositionID)
	if ev.ExecutionType != ExecOrderFilled || p.PositionStatus != 1 || p.PositionID <= 0 {
		return
	}
	if h.open == nil {
		h.open = make(map[int64]confirmedPosition)
	}
	h.open[p.PositionID] = confirmedPosition{*p, time.Now()}
}

// TryConfirmedClose consumes a recent exact full-position match once.
// A true result means the caller must never retry, including on timeout.
func (c *Client) TryConfirmedClose(ctx context.Context, id, symbol, volume int64, side int) (bool, error) {
	c.mu.Lock()
	h := &c.holdings
	p, ok := h.open[id]
	if !ok || !c.ready || !h.hedged || id <= 0 || volume <= 0 || p.position.TradeData.SymbolID != symbol || int(p.position.TradeData.TradeSide) != side || p.position.TradeData.Volume != volume || time.Since(p.at) > 3*time.Second {
		c.mu.Unlock()
		return false, nil
	}
	s := c.session
	delete(h.open, id)
	h.revision++
	c.mu.Unlock()
	_, err := c.sessionOrder(ctx, s, PayloadClosePositionReq, map[string]any{"ctidTraderAccountId": c.Creds.AccountID, "positionId": id, "volume": volume}, "")
	return true, err
}

// Consume one recent server snapshot. Never retry a submitted amendment.
func (c *Client) TryConfirmedAmend(ctx context.Context, id int64, matches func(Position) bool, sl, tp *float64) (bool, error) {
	c.mu.Lock()
	h := &c.holdings
	p, ok := h.open[id]
	if !ok || !c.ready || c.session == nil || !h.hedged || time.Since(p.at) > 3*time.Second || p.position.TrailingStopLoss || !matches(p.position) {
		c.mu.Unlock()
		return false, nil
	}
	s := c.session
	delete(h.open, id)
	h.revision++
	c.mu.Unlock()
	_, err := c.sessionOrder(ctx, s, PayloadAmendPositionSLTPReq, c.stopPayload(id, sl, tp), "")
	return true, err
}

// QuoteCurrency reads cached metadata without making network requests.
func (c *Client) QuoteCurrency(id int64) string {
	c.symMu.Lock()
	var quote int64
	for _, l := range c.lightList {
		if l.SymbolID == id {
			quote = l.QuoteAssetID
			break
		}
	}
	c.symMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, asset := range c.assets {
		if asset.AssetID == quote && quote != 0 {
			return asset.Name
		}
	}
	return ""
}

func (c *Client) CachedInstrument(id int64) (LightSymbol, Symbol, bool) {
	c.symMu.Lock()
	defer c.symMu.Unlock()
	d, ok := c.details[id]
	if !ok || d.LotSize <= 0 {
		return LightSymbol{}, Symbol{}, false
	}
	for _, l := range c.lightList {
		if l.SymbolID == id {
			return l, d, true
		}
	}
	return LightSymbol{}, Symbol{}, false
}

func (c *Client) rememberQuote(ev SpotEvent) {
	if ev.SymbolID <= 0 || ev.CtidTraderAccountID != c.Creds.AccountID {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.quotes == nil {
		c.quotes = make(map[int64]SpotEvent)
	}
	q := c.quotes[ev.SymbolID]
	if ev.Timestamp != 0 && ev.Timestamp < q.Timestamp {
		return
	}
	if ev.Bid != 0 {
		q.Bid = ev.Bid
	}
	if ev.Ask != 0 {
		q.Ask = ev.Ask
	}
	q.Timestamp = max(q.Timestamp, ev.Timestamp)
	c.quotes[ev.SymbolID] = q
}

func (c *Client) ExitPrice(symbol string, short bool) float64 {
	c.symMu.Lock()
	id := c.light[strings.ToUpper(symbol)].SymbolID
	c.symMu.Unlock()
	c.mu.Lock()
	q := c.quotes[id]
	c.mu.Unlock()
	if short {
		return float64(q.Ask) / 1e5
	}
	return float64(q.Bid) / 1e5
}

func (c *Client) NetPnL(ctx context.Context) (map[string]float64, map[string]float64, error) {
	raw, err := c.Do(ctx, PayloadGetPositionUnrealizedPnLReq, map[string]any{"ctidTraderAccountId": c.Creds.AccountID})
	if err != nil {
		return nil, nil, err
	}
	var res struct {
		CtidTraderAccountID   int64
		MoneyDigits           uint32
		PositionUnrealizedPnL []struct {
			PositionID         int64
			NetUnrealizedPnL   *int64
			GrossUnrealizedPnL *int64
		}
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, nil, err
	}
	if res.CtidTraderAccountID != c.Creds.AccountID || res.MoneyDigits > 18 {
		return nil, nil, errors.New("cTrader: invalid PnL response")
	}
	costs := map[string]float64{}
	amounts := make(map[string]float64, len(res.PositionUnrealizedPnL))
	for _, p := range res.PositionUnrealizedPnL {
		if p.NetUnrealizedPnL != nil {
			id := strconv.FormatInt(p.PositionID, 10)
			if p.GrossUnrealizedPnL != nil {
				costs[id] = (float64(*p.NetUnrealizedPnL) - float64(*p.GrossUnrealizedPnL)) / math.Pow10(int(res.MoneyDigits))
			}
			amounts[id] = float64(*p.NetUnrealizedPnL) / math.Pow10(int(res.MoneyDigits))
		}
	}
	return amounts, costs, nil
}
