package market

import (
	"context"
	"fmt"
	"github.com/voorz/mtapi"
	"math"
	"sort"

	"strings"
	"time"
)

type MT5 struct{ session *mtSession }

func (m MT5) connect(ctx context.Context) (*mtSession, error) {
	if m.session != nil {
		return m.session, nil
	}
	return bybitSession(ctx)
}

const mt5Prefix = "MT5:"

// mt5Page is the server's ceiling for one history request. It counts bars in
// the requested time window, so illiquid or closed periods can still return a
// short page even when older history exists.
const mt5Page = 5000

// IsMT5 is whether OpenBar's name for a market is one of the terminal's.
func IsMT5(id string) bool { return strings.HasPrefix(id, mt5Prefix) }

// MT5Name is OpenBar's name for the terminal's symbol.
func MT5Name(code string) string { return mt5Prefix + code }

func mt5Code(id string) (string, error) {
	code, ok := strings.CutPrefix(id, mt5Prefix)
	if !ok || code == "" {
		return "", fmt.Errorf("mt5: %q is not an MT5 market", id)
	}
	return code, nil
}

// mt5Frames are MT5's own timeframes, by OpenBar's bar size; the other sizes
// are made of these.
var mt5Frames = map[string]mtapi.Timeframe{
	"1m": 1, "2m": 2, "3m": 3, "4m": 4, "5m": 5, "6m": 6, "10m": 10, "12m": 12, "15m": 15, "20m": 20, "30m": 30,
	"1h": mtapi.TFH1, "2h": 16386, "3h": 16387, "4h": mtapi.TFH4, "6h": 16390, "8h": 16392, "12h": 16396,
	"1d": mtapi.TFD1, "1w": mtapi.TFW1, "1M": mtapi.TFMN1,
}

// mt5Bases are the timeframes the other sizes are made of. Hours are made of
// single ones: the terminal's 2 hours and up open by the broker's day, which
// is not UTC's.
var mt5Bases = []string{"1m", "2m", "3m", "4m", "5m", "6m", "10m", "12m", "15m", "20m", "30m", "1h", "1d", "1w", "1M"}

// mt5Grouping is how bars of interval are made, false for one the terminal
// has. A broker's day opens at its own midnight, hours from UTC's, and its
// week on a Sunday: half a day on, a day and a half for a week, each is on
// the date it is of.
func mt5Grouping(interval string) (grouping, bool, error) {
	if mt5Frames[interval] != 0 {
		return grouping{}, false, nil
	}
	g, _, err := groupingOf(interval, mt5Bases, time.UTC)
	switch g.iv.Unit {
	case 'd', 'M':
		g.shift = 12 * 3_600_000
	case 'w':
		g.shift = 36 * 3_600_000
	}
	return g, true, err
}

// Klines returns up to limit bars opening at or before end (the newest when
// end is 0), oldest first, made of the terminal's own timeframes where it
// has none of interval.
func (m MT5) Klines(ctx context.Context, symbol, interval string, end int64, limit int) ([]Bar, error) {
	if g, ok, err := mt5Grouping(interval); err != nil || ok {
		if err != nil {
			return nil, err
		}
		return g.klines(ctx, m, symbol, end, limit, mt5Page)
	}
	code, err := mt5Code(symbol)
	if err != nil {
		return nil, err
	}
	s, e := m.connect(ctx)
	if e != nil {
		return nil, e
	}
	return s.history(ctx, code, interval, end, limit)
}

// PageSize returns the largest MT5 page worth asking for. The server caps a
// response at mt5Page, and older pages can contain market closures and other
// gaps, so asking for its ceiling avoids spending a page on a small slice of
// an otherwise full trading session.
func (MT5) PageSize() int { return mt5Page }

func (s *mtSession) history(ctx context.Context, code, iv string, end int64, limit int) ([]Bar, error) {
	if _, ok := s.symbols[code]; !ok {
		return nil, fmt.Errorf("MT5: %s: %w", code, mtapi.ErrSymbolNotFound)
	}
	if end == 0 {
		end = time.Now().UnixMilli()
	}
	limit = min(max(1, limit), mt5Page)
	offset := s.offset.Load()
	raw, e := s.client.CandlesUntil(ctx, code, mt5Frames[iv], limit, end/1000+offset)
	if e != nil {
		return nil, e
	}
	bars := make([]Bar, 0, len(raw))
	for _, b := range raw {
		t := (b.Timestamp - offset) * 1000
		if t <= end && b.Close > 0 {
			bars = append(bars, Bar{T: t, O: b.Open, H: b.High, L: b.Low, C: b.Close, V: float64(b.TickVolume)})
		}
	}
	return bars[max(0, len(bars)-limit):], nil
}

func (m MT5) Stream(ctx context.Context, symbol, interval string, fn func(bar Bar, closed bool, at int64)) error {
	if g, ok, err := mt5Grouping(interval); err != nil || ok {
		if err != nil {
			return err
		}
		return g.stream(ctx, m, symbol, fn)
	}
	code, err := mt5Code(symbol)
	if err != nil {
		return err
	}
	s, e := m.connect(ctx)
	if e != nil {
		return e
	}
	timer := time.NewTicker(time.Second)
	defer timer.Stop()
	var prev Bar
	var lastPoll time.Time
	for {
		count := 2
		if !lastPoll.IsZero() {
			count = min(mt5Page, 2+int(time.Since(lastPoll)/time.Minute))
		}
		lastPoll = time.Now()
		bars, e := s.history(ctx, code, interval, 0, count)
		if e != nil {
			return e
		}
		if prev.T != 0 && len(bars) > 0 && bars[0].T > prev.T && count < mt5Page {
			bars, e = s.history(ctx, code, interval, 0, min(mt5Page, 3+int((bars[len(bars)-1].T-prev.T)/60000)))
			if e != nil {
				return e
			}
		}
		at := time.Now().UnixMilli()
		for i, b := range bars {
			if prev.T == 0 && i < len(bars)-1 || b.T < prev.T {
				continue
			}
			closed := i < len(bars)-1
			if closed || b != prev {
				fn(b, closed, at)
			}
			prev = b
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
}
func (m MT5) Watch(ctx context.Context, symbols []string, fn func(Ticker)) error {
	codes := make([]string, 0, len(symbols))
	for _, s := range symbols {
		code, err := mt5Code(s)
		if err != nil {
			return err
		}
		codes = append(codes, code)
	}
	if len(codes) == 0 {
		return nil
	}
	s, e := m.connect(ctx)
	if e != nil {
		return e
	}
	return s.watch(ctx, codes, fn)
}
func tickSizeMT5(v mtapi.Symbol) float64 {
	if v.TickSize > 0 {
		return v.TickSize
	}
	return math.Pow10(-v.Digits)
}
func (m MT5) Symbols(ctx context.Context, names ...string) ([]Symbol, error) {
	s, e := m.connect(ctx)
	if e != nil {
		return nil, e
	}
	var out []Symbol
	for _, n := range names {
		code, e := mt5Code(n)
		if e != nil {
			return nil, e
		}
		v, ok := s.symbols[code]
		if !ok {
			return nil, mtapi.ErrSymbolNotFound
		}
		out = append(out, Symbol{Name: n, Base: code, Quote: v.Currency, Tick: tickSizeMT5(v), Desc: v.Description})
	}
	return out, nil
}
func (m MT5) List(ctx context.Context) ([]Instrument, error) {
	s, e := m.connect(ctx)
	if e != nil {
		return nil, e
	}
	out := make([]Instrument, 0, len(s.symbols))
	for code, v := range s.symbols {
		out = append(out, Instrument{ID: MT5Name(code), Code: code, Name: v.Description, Alias: strings.ReplaceAll(v.Path, "\\", " "), Venue: "MT5", Tick: tickSizeMT5(v)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Code < out[j].Code })
	return out, nil
}
