package main

import (
	"candle/market"
	"candle/trading"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type mt5Fixture struct {
	mu    sync.Mutex
	down  bool
	calls int
}

func (b *mt5Fixture) setDown(d bool) { b.mu.Lock(); defer b.mu.Unlock(); b.down = d }
func (b *mt5Fixture) count() int     { b.mu.Lock(); defer b.mu.Unlock(); return b.calls }
func (b *mt5Fixture) List(context.Context) ([]market.Instrument, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls++
	if b.down {
		return nil, errors.New("MT5 offline")
	}
	var out []market.Instrument
	for _, code := range []string{"EURUSD.a", "#AAPL", "Volatility 75 Index"} {
		out = append(out, market.Instrument{ID: market.MT5Name(code), Code: code, Name: code, Venue: "MT5", Tick: 0.01})
	}
	return out, nil
}
func (b *mt5Fixture) Symbols(_ context.Context, n ...string) ([]market.Symbol, error) {
	var out []market.Symbol
	for _, v := range n {
		out = append(out, market.Symbol{Name: v, Base: strings.TrimPrefix(v, "MT5:"), Desc: "what it is", Tick: 0.01})
	}
	return out, nil
}
func (b *mt5Fixture) Klines(context.Context, string, string, int64, int) ([]market.Bar, error) {
	at := time.Now().Truncate(time.Hour).UnixMilli()
	return []market.Bar{{T: at - 3600000, O: 1, H: 3, L: 1, C: 2, V: 10}, {T: at, O: 2, H: 4, L: 2, C: 3, V: 5}}, nil
}
func (b *mt5Fixture) Stream(ctx context.Context, _ string, _ string, _ func(market.Bar, bool, int64)) error {
	<-ctx.Done()
	return ctx.Err()
}
func (b *mt5Fixture) Watch(ctx context.Context, _ []string, _ func(market.Ticker)) error {
	<-ctx.Done()
	return ctx.Err()
}
func mt5App(t *testing.T, set settings) (*application, *mt5Fixture, chan func()) {
	t.Helper()
	b := &mt5Fixture{}
	a := testAppFrom(set)
	a.mt5Source = b
	posts := make(chan func(), 256)
	a.post = func(fn func()) { posts <- fn }
	a.spawn = func(fn func()) { go fn() }
	return a, b, posts
}

func TestMT5IsAskedForOnlyWhenPicked(t *testing.T) {
	a, source, posts := mt5App(t, defaultSettings())
	source.setDown(true)
	tt := newTester(a, false)
	a.openSymSearch("")
	tt.Frame()
	if got := source.count(); got > 0 {
		t.Fatalf("asked the source %v with no MT5 market in use", got)
	}

	click(t, tt, "选择交易所")
	tt.Wheel(testPoint(1000, 400), 0, 5000, false, 0)
	tt.Advance(time.Second)
	click(t, tt, "交易所：MT5")
	drainPosts(t, posts, func() bool { return a.mt5Err != "" })
	tt.Frame()
	tt.Frame()
	if !strings.Contains(a.mt5Err, "MT5 offline") || !tt.HasText(a.mt5Err) {
		t.Fatalf("the source not running, the search says %q", a.mt5Err)
	}

	source.setDown(false)
	click(t, tt, "重试")
	drainPosts(t, posts, func() bool { return len(a.mt5List) == 3 })
	tt.Frame()
	tt.Frame()
	if a.mt5Err != "" || !tt.HasText("#AAPL") || !tt.HasText("Volatility 75 Index") {
		t.Fatalf("the broker's symbols are not listed (%q)", a.mt5Err)
	}
	if n := source.count(); n != 2 {
		t.Fatalf("asked the source %d times, want once a click: %v", n, source.count())
	}
}

// With an MT5 market watched, opening the search is enough to find the rest.
func TestMT5SymbolsComeForWhoWatchesOne(t *testing.T) {
	set := defaultSettings()
	set.Watch = append(set.Watch, "MT5:EURUSD.a")
	a, _, posts := mt5App(t, set)
	tt := newTester(a, false)
	a.openSymSearch("aapl")
	tt.Frame()
	drainPosts(t, posts, func() bool { return a.mt5List != nil })
	var found []string
	for _, h := range a.foundFor("aapl").hits {
		found = append(found, h.Symbol)
	}
	if !strings.Contains(strings.Join(found, " "), "MT5:#AAPL") {
		t.Fatalf("aapl finds %v", found)
	}
}

// A broker's code opens as it is written, spaces, # and .P and all, and
// every place that asks where a market is from says MT5.
func TestMT5MarketOnTheChart(t *testing.T) {
	for _, code := range []string{"EURUSD.a", "#AAPL", "Volatility 75 Index", "EURUSD.P"} {
		t.Run(code, func(t *testing.T) {
			a, _, posts := mt5App(t, defaultSettings())
			a.icons.dir = t.TempDir()
			sym := "MT5:" + code
			a.set.Watch = append(a.set.Watch, sym)
			a.open(sym, "1h")
			drainPosts(t, posts, func() bool { return len(a.bars) == 2 && a.infos[sym].Name != "" })
			if base, _ := a.names(sym); base != code || a.tick(sym) != 0.01 || a.after(sym) != " what it is" {
				t.Errorf("named %q%q, step %v", base, a.after(sym), a.tick(sym))
			}
			if got := []string{a.venue(sym), exchangeTag(sym), exchangeName(sym), venueName(sym), sectionLabel(sectionOf(sym)), a.feedMeta(sym).Source}; strings.Join(got, " ") != "MT5 MT5 MT5 MT5 MT5 MT5" {
				t.Errorf("from %q", got)
			}
			if groups := byFeed([]string{"BTCUSDT", sym, "EXNESS:XAUUSD"}); len(groups) != 3 {
				t.Errorf("quotes grouped as %v", groups)
			}
			// Another broker's bars, or ones from before the server time was
			// corrected, must not come back from the disk.
			if files, _ := filepath.Glob(filepath.Join(a.icons.dir, "klines", "MT5")); len(files) > 0 {
				t.Errorf("bars kept on the disk: %v", files)
			}
			a.stop()
		})
	}
}

func TestMT5NewsAndImport(t *testing.T) {
	a := testApp()
	a.infos["MT5:Volatility 75 Index"] = market.Symbol{Name: "MT5:Volatility 75 Index", Base: "Volatility 75 Index", Desc: "Volatility 75 Index"}
	if got := a.after("MT5:Volatility 75 Index"); got != "" {
		t.Errorf("a market described by its own code reads it twice: %q", got)
	}
	for sym, want := range map[string]string{"MT5:EURUSD.a": "EURUSD", "MT5:#AAPL": "AAPL", "MT5:XAUUSD": "XAUUSD"} {
		if got := a.newsQuery(sym); got != want {
			t.Errorf("news of %s asks for %q, want %q", sym, got, want)
		}
	}
	a.mt5List = []market.Instrument{{ID: "MT5:XAUUSD", Code: "XAUUSD", Venue: "MT5"}}
	if got, ok := a.marketOf("MT5:XAUUSD"); !ok || got != "MT5:XAUUSD" {
		t.Errorf("an imported MT5:XAUUSD is %q, %v", got, ok)
	}
	if _, err := realChartSymbol(trading.Config{Exchange: trading.Binance}, "MT5:BTCUSDT"); err == nil {
		t.Error("a Binance account traded an MT5 chart")
	}
}

func TestExchangeNameInAlerts(t *testing.T) {
	for sym, want := range map[string]string{"BTCUSDT": "Binance", "EXNESS:XAUUSD": "Exness", "Oanda:XAUUSD": "Oanda"} {
		if got := exchangeName(sym); got != want {
			t.Errorf("{{exchange}} of %s is %q, want %q", sym, got, want)
		}
	}
}

// mt5PagedFeed serves at most max bars per request even when the caller asks
// for MT5's full 5000-bar page, reproducing the short pages produced by
// weekends and market closures.
type mt5PagedFeed struct {
	mu     sync.Mutex
	bars   []market.Bar
	max    int
	limits []int
}

func (f *mt5PagedFeed) PageSize() int { return 5000 }
func (f *mt5PagedFeed) List(context.Context) ([]market.Instrument, error) {
	return []market.Instrument{{ID: market.MT5Name("XAUAUD+"), Code: "XAUAUD+", Venue: "MT5"}}, nil
}
func (f *mt5PagedFeed) Symbols(_ context.Context, names ...string) ([]market.Symbol, error) {
	out := make([]market.Symbol, 0, len(names))
	for _, n := range names {
		out = append(out, market.Symbol{Name: n, Base: strings.TrimPrefix(n, "MT5:"), Tick: 0.01})
	}
	return out, nil
}
func (f *mt5PagedFeed) Klines(_ context.Context, _, _ string, end int64, limit int) ([]market.Bar, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.limits = append(f.limits, limit)
	stop := len(f.bars)
	for stop > 0 && end > 0 && f.bars[stop-1].T > end {
		stop--
	}
	n := min(limit, f.max, stop)
	return append([]market.Bar(nil), f.bars[stop-n:stop]...), nil
}
func (f *mt5PagedFeed) Stream(ctx context.Context, _, _ string, _ func(market.Bar, bool, int64)) error {
	<-ctx.Done()
	return ctx.Err()
}
func (f *mt5PagedFeed) Watch(ctx context.Context, _ []string, _ func(market.Ticker)) error {
	<-ctx.Done()
	return ctx.Err()
}
func (f *mt5PagedFeed) requests() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []int
	for _, n := range f.limits {
		if n > 1 { // day-open lookups ask for one bar and are unrelated to history paging
			out = append(out, n)
		}
	}
	return out
}

func TestMT5InitialBarsAndLeftSwipeLoadOlder(t *testing.T) {
	all := fakeBars(8000, 300_000)
	f := &mt5PagedFeed{bars: all, max: 800}
	a := testAppFrom(defaultSettings())
	a.mt5Source = f
	posts := make(chan func(), 64)
	a.post = func(fn func()) { posts <- fn }
	a.spawn = func(fn func()) { go fn() }
	sym := market.MT5Name("XAUAUD+")
	a.infos[sym] = market.Symbol{Name: sym, Base: "XAUAUD+", Tick: 0.01}
	a.open(sym, "5m")
	drainPosts(t, posts, func() bool { return len(a.bars) > 0 && !a.loading })
	a.spawn = func(fn func()) { fn() }
	tt := newTester(a, true)
	defer tt.Close()

	if len(a.bars) != 800 || a.atStart {
		t.Fatalf("MT5 startup: %d bars, atStart=%v", len(a.bars), a.atStart)
	}
	if got := f.requests(); len(got) != 1 || got[0] != 5000 {
		t.Fatalf("MT5 startup requests %v, want [5000]", got)
	}
	from, to := a.view.span(a.plotW, len(a.bars))
	if n := to - from + 1; n < 249 || n > 252 {
		t.Fatalf("MT5 visible bars %d, want about 250 (span %d..%d)", n, from, to)
	}

	for range 3 {
		if len(f.requests()) > 1 {
			break
		}
		dragPlot(tt, a, 200, 200, 600, 0)
	}
	if got := f.requests(); len(got) < 2 || got[1] != 5000 {
		t.Fatalf("MT5 older request after left swipe: %v", got)
	}
	drainPosts(t, posts, func() bool { return !a.older && len(a.bars) > 800 })
	tt.Frame()
	if len(a.bars) != 1600 || a.atStart {
		t.Fatalf("MT5 after left swipe: %d bars, atStart=%v", len(a.bars), a.atStart)
	}
}

func TestMT5ShortPageHistoryOnlyEndsOnEmpty(t *testing.T) {
	a := testApp()
	a.symbol = market.MT5Name("XAUUSD+")
	bars := fakeBars(1000, 60_000)
	a.bars, a.atStart = append([]market.Bar(nil), bars[200:]...), false
	a.olderCamePage(bars[:200], nil, 5000)
	if a.atStart || len(a.bars) != 1000 {
		t.Fatalf("MT5 short page: %d bars, atStart=%v", len(a.bars), a.atStart)
	}
	a.olderCamePage(nil, nil, 5000)
	if !a.atStart {
		t.Fatal("an empty MT5 page did not mark the start")
	}
}
