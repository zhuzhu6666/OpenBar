package main

import (
	"context"
	"encoding/json"
	"path/filepath"
	"slices"
	"sync/atomic"
	"time"

	"candle/ctrader"
	"candle/market"
	"candle/trading"
)

// cTrader's market data reads the cTrader trading account kept with the
// other exchange accounts (the 交易所 API dialog): its credentials never go
// into settings.json, so no export, share link or sync folder carries them.

// ctraderProfile is the cTrader account the charts read: the default
// exchange account when it is cTrader's, else the first cTrader one.
func (a *application) ctraderProfile() (trading.Config, bool) {
	profiles := a.realAccountProfiles()
	if cfg, ok := trading.DefaultConfig(profiles); ok && cfg.Exchange == trading.Ctrader {
		return cfg, true
	}
	for _, p := range profiles {
		if p.Exchange == trading.Ctrader {
			return p, true
		}
	}
	return trading.Config{}, false
}

// ctraderAPI is the Open API client of the cTrader account's market data,
// kept while the account is the same; a renewed token is shared with it.
func (a *application) ctraderAPI() *ctrader.Client {
	cfg, ok := a.ctraderProfile()
	if !ok {
		return nil
	}
	return a.ctraderAPIFor(cfg)
}

// ctraderAPIFor is the Open API client of cfg's cTrader account, one
// connection shared by its market data and its trading, kept while the
// account is saved. A new account, a changed one or a new proxy closes it.
func (a *application) ctraderAPIFor(cfg trading.Config) *ctrader.Client {
	id := trading.ProfileID(cfg)
	if a.ctraderClients == nil {
		a.ctraderClients = map[string]*ctrader.Client{}
	}
	if client, ok := a.ctraderClients[id]; ok {
		return client
	}
	client := &ctrader.Client{HTTP: a.bin.HTTP, Creds: trading.CtraderCredentials(cfg)}
	if a.file != "" {
		client.AssetCacheDir = filepath.Join(filepath.Dir(a.file), "ctrader-cache")
	}
	client.OnTokens = func(access, refresh string) {
		a.post(func() { a.updateCtraderTokens(cfg, access, refresh) })
	}
	client.Subscribe(func(k int, raw json.RawMessage) {
		if k != ctrader.PayloadExecutionEvent {
			return
		}
		var ev ctrader.ExecutionEvent
		if json.Unmarshal(raw, &ev) != nil || ev.CtidTraderAccountID != client.Creds.AccountID {
			return
		}
		row, closed, valid := trading.CtraderFill(client, ev)
		a.post(func() {
			s := &a.realTrade
			if a.ctraderClients[id] != client || !s.On || s.Config.Exchange != trading.Ctrader || trading.ProfileID(s.Config) != id {
				return
			}
			if valid {
				s.applyCtraderPosition(row, closed)
				a.syncCtraderPnL()
				if !closed && ev.ExecutionType == ctrader.ExecOrderFilled && s.PositionMode == "hedge" {
					s.recentFill = row
					s.fillAt = time.Now()
				}
			}
			if s.Writing || ev.ExecutionType == ctrader.ExecOrderAccepted && ev.Order != nil && ev.Order.OrderType == ctrader.OrderMarket {
				return
			}
			if s.Querying {
				s.executionPending = true
				return
			}
			a.refreshRealTrading(valid)
		})
	})
	a.ctraderClients[id] = client
	return client
}

func (s *realTradingState) applyCtraderPosition(row trading.Position, closed bool) {
	s.fillAt = time.Time{}
	i := slices.IndexFunc(s.Positions, func(p trading.Position) bool { return p.ID == row.ID })
	switch {
	case closed:
		if i >= 0 {
			s.Positions = slices.Delete(s.Positions, i, i+1)
		}
	case i >= 0:
		s.Positions[i] = row
	default:
		s.Positions = append(s.Positions, row)
	}
	s.Levels = nil
	s.Revision++
}

// closeCtraderClients ends every cTrader session, so the next use connects
// again, through a new proxy for one.
func (a *application) closeCtraderClients() {
	for _, client := range a.ctraderClients {
		client.Close()
	}
	a.realTrade.stopCtraderPnL()
	a.ctraderClients = nil
}

// updateCtraderTokens keeps renewed access and refresh tokens in the saved
// account and its vault entry.
func (a *application) updateCtraderTokens(cfg trading.Config, access, refresh string) {
	if access == "" {
		return
	}
	id := trading.ProfileID(cfg)
	profiles := append([]trading.Config(nil), a.trading.Profiles...)
	changed := false
	for i := range profiles {
		if trading.ProfileID(profiles[i]) == id {
			profiles[i].AccessToken, profiles[i].RefreshToken = access, refresh
			changed = true
		}
	}
	if changed {
		if path := a.tradingPath(); path != "" {
			_ = trading.SaveConfigs(path, profiles, vault)
		}
		a.trading.Profiles = profiles
	}
	if trading.ProfileID(a.trading.Config) == id {
		a.trading.Config.AccessToken, a.trading.Config.RefreshToken = access, refresh
	}
}

// ctraderFeed is the feed of the CTRADER: markets; with no account its every
// call says how to set one up.
func (a *application) ctraderFeed() market.Ctrader {
	return market.Ctrader{API: a.ctraderAPI()}
}

// resetCtrader drops the instruments read with the account before, for an
// account added, changed or deleted, and reads the new one's.
func (a *application) resetCtrader() {
	a.ctraderGen++
	a.ctraderList, a.ctraderByID, a.ctraderLoading = nil, nil, false
	a.ctraderErr = ""
	a.closeCtraderClients()
	a.searchGen++
	a.loadCtrader()
}

// loadCtrader reads the instruments the cTrader account may trade, for the
// search, once there is an account.
func (a *application) loadCtrader() {
	if a.ctraderList != nil || a.ctraderLoading {
		return
	}
	api := a.ctraderAPI()
	if api == nil {
		return
	}
	a.ctraderLoading = true
	a.spawn(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = api.Assets(ctx)
	})
	gen := a.ctraderGen
	a.spawn(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		list, err := market.CtraderList(ctx, market.Ctrader{API: api})
		cancel()
		a.post(func() {
			if gen != a.ctraderGen {
				return
			}
			a.ctraderLoading = false
			if err != nil {
				a.ctraderErr = err.Error()
				a.publishUI()
				return
			}
			a.ctraderErr = ""
			byID := make(map[string]int, len(list))
			for i, in := range list {
				byID[in.ID] = i
			}
			a.ctraderList, a.ctraderByID = list, byID
			a.searchGen++
			a.publishUI()
		})
	})
}

// Keep valuations separate from the immutable position used for close checks.
type ctraderPnL struct {
	client       *ctrader.Client
	cancel       context.CancelFunc
	net, costs   map[string]float64
	currency     string
	positions    []trading.Position
	last, logged time.Time
}

func (s *realTradingState) stopCtraderPnL() {
	if s.pnl != nil {
		s.pnl.cancel()
		s.pnl = nil
	}
}

func (a *application) syncCtraderPnL() {
	s := &a.realTrade
	if !s.On || s.Config.Exchange != trading.Ctrader || len(s.Positions) == 0 || len(s.Balances) == 0 {
		s.stopCtraderPnL()
		return
	}
	currency := a.realQuote()
	if s.pnl != nil && s.pnl.currency == currency && slices.Equal(s.pnl.positions, s.Positions) {
		return
	}
	s.stopCtraderPnL()
	ctx, cancel := context.WithCancel(context.Background())
	feed := &ctraderPnL{client: a.ctraderAPIFor(s.Config), cancel: cancel, currency: currency, positions: slices.Clone(s.Positions)}
	s.pnl = feed
	a.spawn(func() { feed.streamMarks(ctx, a) })
	a.spawn(func() {
		for ctx.Err() == nil {
			req, stop := context.WithTimeout(ctx, 3*time.Second)
			net, costs, err := feed.client.NetPnL(req)
			stop()
			if ctx.Err() != nil {
				return
			}
			a.post(func() {
				if s.pnl == feed && err == nil {
					feed.net, feed.costs, feed.last = net, costs, time.Now()
				}
			})
			delay := 1500 * time.Millisecond
			if err != nil {
				delay = 2 * time.Second
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
		}
	})
}

func (f *ctraderPnL) streamMarks(ctx context.Context, a *application) {
	var queued atomic.Bool
	for ctx.Err() == nil {
		var ids []int64
		marks := map[int64]bool{}
		for _, p := range f.positions {
			if sym, e := f.client.SymbolByName(ctx, p.Symbol); e == nil && !marks[sym.SymbolID] {
				ids = append(ids, sym.SymbolID)
				marks[sym.SymbolID] = true
			}
			if q := p.QuoteCurrency; q != "" && q != f.currency {
				for _, pair := range []string{q + f.currency, f.currency + q} {
					if fx, e := f.client.SymbolByName(ctx, pair); e == nil {
						if !slices.Contains(ids, fx.SymbolID) {
							ids = append(ids, fx.SymbolID)
						}
						break
					}
				}
			}
		}
		if len(ids) > 0 {
			f.client.Stream(ctx, ids, 0, nil, func(ev ctrader.SpotEvent) {
				if !marks[ev.SymbolID] || !queued.CompareAndSwap(false, true) {
					return
				}
				started := time.Now()
				a.post(func() {
					queued.Store(false)
					if a.realTrade.pnl != f {
						return
					}
					if time.Since(f.logged) > time.Second {
						for _, p := range f.positions {
							if _, ok := f.estimate(p, f.client.ExitPrice(p.Symbol, p.Side == "short")); ok {
								ctrader.LogMark(started)
								f.logged = time.Now()
								break
							}
						}
					}
				})
			})
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (f *ctraderPnL) estimate(p trading.Position, price float64) (float64, bool) {
	cost, ok := f.costs[p.ID]
	entry := realValue(p.EntryPrice)
	if !ok || price <= 0 || entry <= 0 || p.Units <= 0 || p.QuoteCurrency == "" || time.Since(f.last) > 6*time.Second {
		return 0, false
	}
	gross := (price - entry) * p.Units
	if p.Side == "short" {
		gross = -gross
	}
	if q := p.QuoteCurrency; q != f.currency {
		if rate := f.client.ExitPrice(q+f.currency, gross < 0); rate > 0 {
			gross *= rate
		} else if rate := f.client.ExitPrice(f.currency+q, gross >= 0); rate > 0 {
			gross /= rate
		} else {
			return 0, false
		}
	}
	return gross + cost, true
}
