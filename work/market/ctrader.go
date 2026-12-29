package market

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"time"

	"candle/ctrader"
	"candle/lang"
)

// Ctrader reads the markets of a cTrader trading account through cTrader
// Open API: the account's instruments, their candles and live quotes, named
// "CTRADER:EURUSD" for the account's "EURUSD". The credentials are the
// Open API application's and the account's, kept with the other exchange
// accounts; API is nil while there is none. Bars and prices are the bid.
type Ctrader struct {
	API *ctrader.Client
}

const (
	ctraderPrefix = "CTRADER:"
	ctraderPage   = 1000 // the most bars one request asks for
)

// IsCtrader is whether OpenBar's name for a market is one of cTrader's.
func IsCtrader(id string) bool { return strings.HasPrefix(id, ctraderPrefix) }

// CtraderName is OpenBar's name for the account's symbol code.
func CtraderName(code string) string { return ctraderPrefix + code }

func ctraderCode(id string) (string, error) {
	code, ok := strings.CutPrefix(id, ctraderPrefix)
	if !ok || code == "" || strings.ContainsAny(code, "/?#& ") {
		return "", fmt.Errorf("ctrader: %q is not a cTrader market", id)
	}
	return code, nil
}

func (c Ctrader) api() (*ctrader.Client, error) {
	if c.API == nil || !c.API.Configured() {
		return nil, errors.New(lang.T("还没有配置 cTrader：请在「交易所 API」里添加 cTrader 账户（Client ID、Client Secret、Access Token、账户 ID）"))
	}
	return c.API, nil
}

// ctraderFrames are the candle periods the API has, by OpenBar's bar size;
// the other sizes are made of these.
var ctraderFrames = map[string]int{
	"1m": ctrader.PeriodM1, "2m": ctrader.PeriodM2, "3m": ctrader.PeriodM3, "4m": ctrader.PeriodM4,
	"5m": ctrader.PeriodM5, "10m": ctrader.PeriodM10, "15m": ctrader.PeriodM15, "30m": ctrader.PeriodM30,
	"1h": ctrader.PeriodH1, "4h": ctrader.PeriodH4, "12h": ctrader.PeriodH12,
	"1d": ctrader.PeriodD1, "1w": ctrader.PeriodW1, "1M": ctrader.PeriodMN1,
}

var ctraderLengths = []string{"1m", "2m", "3m", "4m", "5m", "10m", "15m", "30m", "1h", "4h", "12h", "1d", "1w", "1M"}

// ctraderSymbol resolves a market's code to the account's symbol and its
// trading conditions.
func ctraderSymbol(ctx context.Context, api *ctrader.Client, symbol string) (ctrader.LightSymbol, ctrader.Symbol, error) {
	code, err := ctraderCode(symbol)
	if err != nil {
		return ctrader.LightSymbol{}, ctrader.Symbol{}, err
	}
	ls, err := api.SymbolByName(ctx, code)
	if err != nil {
		return ctrader.LightSymbol{}, ctrader.Symbol{}, err
	}
	det, err := api.SymbolDetails(ctx, ls.SymbolID)
	if err != nil {
		return ctrader.LightSymbol{}, ctrader.Symbol{}, err
	}
	return ls, det, nil
}

// ctraderBar turns a cTrader trendbar into OpenBar's Bar: low and the deltas
// are in 1/100000 units.
func ctraderBar(tb ctrader.Trendbar, digits int) Bar {
	pow := math.Pow10(digits)
	round := func(v float64) float64 { return math.Round(v*pow) / pow }
	low := float64(tb.Low)
	return Bar{
		T: tb.UtcTimestampInMinutes * 60_000,
		O: round((low + float64(tb.DeltaOpen)) / 1e5),
		H: round((low + float64(tb.DeltaHigh)) / 1e5),
		L: round(low / 1e5),
		C: round((low + float64(tb.DeltaClose)) / 1e5),
		V: float64(tb.Volume),
	}
}

// ctraderBars turns trendbars into bars, oldest first.
func ctraderBars(bars []ctrader.Trendbar, digits int) []Bar {
	out := make([]Bar, 0, len(bars))
	for _, tb := range bars {
		out = append(out, ctraderBar(tb, digits))
	}
	slices.SortFunc(out, func(a, b Bar) int { return cmp.Compare(a.T, b.T) })
	return out
}

// Klines returns up to limit bars opening at or before end (the newest when
// end is 0), oldest first, made of the API's own periods where it has none
// of interval.
func (c Ctrader) Klines(ctx context.Context, symbol, interval string, end int64, limit int) ([]Bar, error) {
	if g, ok, err := groupingOf(interval, ctraderLengths, time.UTC); err != nil || ok {
		if err != nil {
			return nil, err
		}
		return g.klines(ctx, c, symbol, end, limit, ctraderPage)
	}
	api, err := c.api()
	if err != nil {
		return nil, err
	}
	ls, det, err := ctraderSymbol(ctx, api, symbol)
	if err != nil {
		return nil, err
	}
	period, ok := ctraderFrames[interval]
	if !ok {
		return nil, fmt.Errorf("ctrader: no %s bars", interval)
	}
	to := end
	if to <= 0 {
		to = time.Now().UnixMilli()
	}
	var bars []Bar
	for len(bars) < limit {
		n := min(limit-len(bars), ctraderPage)
		got, err := api.Trendbars(ctx, ls.SymbolID, period, to, n)
		if err != nil {
			return nil, err
		}
		page := ctraderBars(got, det.Digits)
		page = slices.DeleteFunc(page, func(b Bar) bool { return b.T > to })
		if len(page) == 0 {
			break
		}
		bars = append(page, bars...)
		oldest := page[0].T
		if oldest <= 0 {
			break
		}
		to = oldest - 1
	}
	if len(bars) > limit {
		bars = bars[len(bars)-limit:]
	}
	return bars, nil
}

// Stream follows symbol's live bars of interval as the API sends them. The
// bars it delivers are the forming one (closed false) and, when a new bar
// opens, the previous one closed.
func (c Ctrader) Stream(ctx context.Context, symbol, interval string, fn func(bar Bar, closed bool, at int64)) error {
	if g, ok, err := groupingOf(interval, ctraderLengths, time.UTC); err != nil || ok {
		if err != nil {
			return err
		}
		return g.stream(ctx, c, symbol, fn)
	}
	api, err := c.api()
	if err != nil {
		return err
	}
	ls, det, err := ctraderSymbol(ctx, api, symbol)
	if err != nil {
		return err
	}
	period, ok := ctraderFrames[interval]
	if !ok {
		return fmt.Errorf("ctrader: no %s bars", interval)
	}
	ready, _ := ctx.Value(readyKey{}).(func())
	iv, _ := ParseInterval(interval)
	live := ctraderLive{period: period, iv: iv, digits: det.Digits}
	return api.Stream(ctx, []int64{ls.SymbolID}, period, ready, func(ev ctrader.SpotEvent) {
		if ev.SymbolID == ls.SymbolID {
			live.update(ev, fn)
		}
	})
}

// Live trendbars can omit deltaClose. The bid is the forming candle's close.
// Keep server timestamps and volume, including when several periods share a socket.
type ctraderLive struct {
	period, digits int
	iv             Interval
	last           Bar
	bid            uint64
	bidAt          int64
	at             int64
}

func (l *ctraderLive) update(ev ctrader.SpotEvent, fn func(Bar, bool, int64)) {
	at := ev.Timestamp
	if at == 0 {
		at = time.Now().UnixMilli()
	}
	if at < l.at {
		return
	}
	l.at = at
	if ev.Bid != 0 {
		l.bid = ev.Bid
		l.bidAt = at
	}
	bar := l.last
	found := false
	for _, tb := range ev.Trendbar {
		if tb.Period != 0 && int(tb.Period) != l.period {
			continue
		}
		bar = ctraderBar(tb, l.digits)
		if bar.T < l.last.T {
			return
		}
		found = true
		break
	}
	if !found && (ev.Bid == 0 || bar.T == 0 || l.iv.bucket(at, time.UTC, false) != l.iv.bucket(bar.T, time.UTC, false)) {
		return
	}
	if bar.T == l.last.T {
		bar.H = max(bar.H, l.last.H)
		bar.L = min(bar.L, l.last.L)

	} else if ev.Bid == 0 && (l.bid == 0 || l.iv.bucket(l.bidAt, time.UTC, false) != l.iv.bucket(bar.T, time.UTC, false)) {
		return
	}
	if l.bid != 0 {
		scale := math.Pow10(l.digits)
		bar.C = math.Round(float64(l.bid)/1e5*scale) / scale
		bar.H = max(bar.H, bar.C)
		bar.L = min(bar.L, bar.C)
	}
	if bar == l.last {
		return
	}
	if l.last.T != 0 && bar.T > l.last.T {
		fn(l.last, true, at)
	}
	l.last = bar
	fn(bar, false, at)
}

type readyKey struct{}

// WithCtraderReady reports subscription confirmation even while the market is quiet.
func WithCtraderReady(ctx context.Context, fn func()) context.Context {
	return context.WithValue(ctx, readyKey{}, fn)
}

// Symbols looks the account's instruments up: what they read as and the
// step of their prices.
func (c Ctrader) Symbols(ctx context.Context, names ...string) ([]Symbol, error) {
	api, err := c.api()
	if err != nil {
		return nil, err
	}
	var out []Symbol
	for _, n := range names {
		ls, det, err := ctraderSymbol(ctx, api, n)
		if err != nil {
			return nil, err
		}
		code := strings.ReplaceAll(ls.SymbolName, "/", "")
		s := Symbol{Name: CtraderName(code), Base: code, Desc: ls.Description}
		if det.Digits >= 0 {
			s.Tick = math.Pow(10, -float64(det.Digits))
		}
		out = append(out, s)
	}
	return out, nil
}

// Watch calls fn with each market's bid as the spots stream brings it.
func (c Ctrader) Watch(ctx context.Context, symbols []string, fn func(Ticker)) error {
	api, err := c.api()
	if err != nil {
		return err
	}
	type watched struct {
		id   int64
		name string
	}
	byID := make(map[int64]watched, len(symbols))
	ids := make([]int64, 0, len(symbols))
	for _, s := range symbols {
		code, err := ctraderCode(s)
		if err != nil {
			return err
		}
		ls, err := api.SymbolByName(ctx, code)
		if err != nil {
			return err
		}
		code = strings.ReplaceAll(ls.SymbolName, "/", "")
		byID[ls.SymbolID] = watched{ls.SymbolID, code}
		ids = append(ids, ls.SymbolID)
	}
	return api.Stream(ctx, ids, 0, nil, func(ev ctrader.SpotEvent) {
		w, ok := byID[ev.SymbolID]
		if !ok || ev.Bid == 0 {
			return
		}
		fn(Ticker{Symbol: CtraderName(w.name), Last: float64(ev.Bid) / 1e5})
	})
}

// CtraderList is the instruments the account may trade, for the search.
func CtraderList(ctx context.Context, c Ctrader) ([]Instrument, error) {
	api, err := c.api()
	if err != nil {
		return nil, err
	}
	list, err := api.SymbolsList(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Instrument, 0, len(list))
	for _, s := range list {
		if s.SymbolName == "" || !s.Enabled {
			continue
		}
		code := strings.ReplaceAll(s.SymbolName, "/", "")
		out = append(out, Instrument{ID: CtraderName(code), Code: code, Name: s.Description, Venue: "cTrader"})
	}
	return out, nil
}
