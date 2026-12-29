package market

import (
	"candle/mt5conn"
	"context"
	"crypto/tls"
	"github.com/voorz/mtapi"
	"os"
	"testing"
	"time"
)

type fakeMT struct {
	bars []mtapi.Candle
	tf   mtapi.Timeframe
	end  int64
	sub  chan struct{}
}

func (f *fakeMT) CandlesUntil(_ context.Context, _ string, tf mtapi.Timeframe, _ int, end int64) ([]mtapi.Candle, error) {
	f.tf = tf
	f.end = end
	return f.bars, nil
}
func (f *fakeMT) Subscribe(context.Context, ...string) error { close(f.sub); return nil }
func testMT(f *fakeMT) MT5 {
	s := &mtSession{client: f, symbols: map[string]mtapi.Symbol{"EURUSD": {Digits: 5, Currency: "USD", Description: "Euro"}}, watchers: make(map[chan mtapi.Quote]map[string]bool)}
	s.offset.Store(7200)
	return MT5{session: s}
}
func TestMT5Direct(t *testing.T) {
	ctx := context.Background()
	f := &fakeMT{bars: []mtapi.Candle{{Timestamp: 7260, Close: 1, TickVolume: 40}, {Timestamp: 7320, Close: 2}}}
	m := testMT(f)
	b, e := m.Klines(ctx, "MT5:EURUSD", "5m", 60000, 1)
	if e != nil || len(b) != 1 || b[0].T != 60000 || b[0].V != 40 || f.tf != 5 || f.end != 7260 {
		t.Fatal(b, e)
	}
	list, e := m.List(ctx)
	if e != nil || len(list) != 1 || list[0].Tick != 0.00001 {
		t.Fatal(list, e)
	}
	if mt5conn.Verify(tls.ConnectionState{}) == nil {
		t.Fatal("untrusted")
	}
	for iv, tf := range map[string]mtapi.Timeframe{"9h": mtapi.TFH1, "8h": 16392, "45m": 15, "7m": 1, "10m": 10} {
		_, e = m.Klines(ctx, "MT5:EURUSD", iv, 0, 1)
		if e != nil || f.tf != tf {
			t.Fatal(iv, e, f.tf)
		}
	}
}
func TestMT5Watch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	f := &fakeMT{sub: make(chan struct{})}
	m := testMT(f)
	go func() {
		<-f.sub
		m.session.push(mtapi.Quote{Symbol: "EURUSD", Ask: 2})
		m.session.push(mtapi.Quote{Symbol: "EURUSD", Bid: 1})
	}()
	var last float64
	m.Watch(ctx, []string{"MT5:EURUSD"}, func(v Ticker) { last = v.Last; cancel() })
	if last != 1 {
		t.Fatal(last)
	}
}
func TestMT5LiveDirect(t *testing.T) {
	if os.Getenv("CANDLE_LIVE") != "1" {
		t.Skip()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	defer cancel()
	m := MT5{}
	list, err := m.List(ctx)
	if err != nil || len(list) == 0 {
		t.Fatal(err)
	}
	const sym = "MT5:XAUUSD+"
	info, e := m.Symbols(ctx, sym)
	if e != nil {
		t.Fatal(e)
	}
	t.Log(len(list), info)
	for _, iv := range []string{"1m", "5m", "15m", "1h", "1d"} {
		b, e := m.Klines(ctx, sym, iv, 0, 10)
		if e != nil || len(b) == 0 {
			t.Fatal(iv, e)
		}
		t.Log(iv, len(b), time.UnixMilli(b[len(b)-1].T), b[len(b)-1].C)
	}
	sc, stop := context.WithCancel(ctx)
	defer stop()
	n := 0
	m.Stream(sc, sym, "1m", func(b Bar, _ bool, _ int64) {
		n++
		if n == 2 {
			stop()
		}
	})
	if n < 2 {
		t.Fatal("no chart updates")
	}
	n = 0
	m.Watch(ctx, []string{sym, "MT5:EURUSD+"}, func(v Ticker) {
		n++
		if n == 10 {
			cancel()
		}
	})
	if n < 10 {
		t.Fatal("no ticks")
	}
	t.Log("chart and tick updates OK")
}
func TestMT5Names(t *testing.T) {
	if !IsMT5("MT5:EURUSD.a") || IsMT5("EXNESS:EURUSD") || IsMT5("BTCUSDT") {
		t.Fatal("IsMT5 mixes up markets")
	}
	if MT5Name("#AAPL") != "MT5:#AAPL" {
		t.Fatalf("MT5Name = %q", MT5Name("#AAPL"))
	}
	for _, bad := range []string{"EURUSD", "MT5:"} {
		if _, err := mt5Code(bad); err == nil {
			t.Errorf("mt5Code(%q) did not fail", bad)
		}
	}
	if IsPerp("MT5:EURUSD.P") {
		t.Error("a broker's own .P is not a perpetual")
	}
}

func serveMT5(t *testing.T, opens ...string) (MT5, func(string) int64) {
	at := func(d string) int64 {
		x, e := time.Parse("2006-01-02 15:04", d)
		if e != nil {
			t.Fatal(e)
		}
		return x.UnixMilli()
	}
	f := &fakeMT{}
	for i, d := range opens {
		f.bars = append(f.bars, mtapi.Candle{Timestamp: at(d)/1000 + 7200, Open: float64(i + 1), High: 99, Low: 1, Close: 1, TickVolume: 1})
	}
	return testMT(f), at
}

// A broker's day turns at 21:00 or 22:00 UTC the evening before, so its
// January opens in December and its week, stamped on Sunday, on Saturday.
func TestMT5LongBarsGoByTheBrokersDays(t *testing.T) {
	for _, tc := range []struct {
		interval string
		opens    []string
		want     map[string]float64 // each bar's open and how many it is made of
	}{
		{"3M", []string{"2025-12-31 22:00", "2026-01-31 22:00", "2026-02-28 22:00", "2026-03-31 21:00", "2026-04-30 21:00", "2026-05-31 21:00"},
			map[string]float64{"2025-12-31 22:00": 3, "2026-03-31 21:00": 3}},
		// The weeks of Monday 29 December and 5 January are a pair, as every other feed's are.
		{"2w", []string{"2025-12-27 22:00", "2026-01-03 22:00", "2026-01-10 22:00", "2026-01-17 22:00"},
			map[string]float64{"2025-12-27 22:00": 2, "2026-01-10 22:00": 2}},
		{"2d", []string{"2026-01-04 22:00", "2026-01-05 22:00", "2026-01-06 22:00", "2026-01-07 22:00"},
			map[string]float64{"2026-01-04 22:00": 2, "2026-01-06 22:00": 2}},
	} {
		m, at := serveMT5(t, tc.opens...)
		bars, err := m.Klines(context.Background(), "MT5:EURUSD", tc.interval, 0, 10)
		if err != nil {
			t.Fatal(err)
		}
		got := map[int64]float64{}
		for _, b := range bars {
			got[b.T] = b.V
		}
		for open, n := range tc.want {
			if got[at(open)] != n || len(got) != len(tc.want) {
				t.Errorf("%s: bars %+v, want %v", tc.interval, bars, tc.want)
				break
			}
		}
	}
}
