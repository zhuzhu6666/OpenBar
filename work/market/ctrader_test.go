package market

import (
	"testing"

	"candle/ctrader"
)

func TestCtraderBarFromRelative(t *testing.T) {
	tb := ctrader.Trendbar{
		Low: 123450, DeltaOpen: 1000, DeltaHigh: 5000, DeltaClose: 2000,
		UtcTimestampInMinutes: 30_000_000, Volume: 7,
	}
	bar := ctraderBar(tb, 5)
	if bar.T != 30_000_000*60_000 {
		t.Errorf("T = %d", bar.T)
	}
	if bar.L != 1.2345 || bar.O != 1.2445 || bar.H != 1.2845 || bar.C != 1.2545 || bar.V != 7 {
		t.Errorf("bar = %+v, want O 1.2445 H 1.2845 L 1.2345 C 1.2545 V 7", bar)
	}
	if _, err := ctraderCode("CTRADER:EURUSD"); err != nil {
		t.Errorf("EURUSD: %v", err)
	}
	if _, err := ctraderCode("CTRADER:a b"); err == nil {
		t.Error("a code with a space must be rejected")
	}
}

func TestCtraderLiveBid(t *testing.T) {
	iv, _ := ParseInterval("5m")
	live := ctraderLive{period: ctrader.PeriodM5, iv: iv, digits: 2}
	tb := ctrader.Trendbar{Volume: 592, Period: 5, Low: 360316000, DeltaOpen: 16000, DeltaHigh: 299000, UtcTimestampInMinutes: 29975040}
	at := int64(1798502573033)
	var bars []Bar
	var closed []bool
	send := func(offset int64, bid uint64, tbs ...ctrader.Trendbar) {
		live.update(ctrader.SpotEvent{Timestamp: at + offset, Bid: bid, Trendbar: tbs}, func(b Bar, end bool, _ int64) { bars = append(bars, b); closed = append(closed, end) })
	}
	send(0, 360584000, tb)
	send(300, 360583000)
	send(200, 360581000)
	tb.Volume++
	send(600, 0, tb)
	send(900, 360630000)
	send(140000, 360700000)
	tb.UtcTimestampInMinutes += 5
	send(141000, 360690000, tb)
	if len(bars) != 6 || bars[0].C != 3605.84 || bars[1].C != 3605.83 || bars[2].C != 3605.83 || bars[2].V != 593 || bars[3].H != 3606.30 || bars[4].C != 3606.30 || !closed[4] || bars[5].C != 3606.90 {
		t.Fatalf("bars %v closed %v", bars, closed)
	}
}
