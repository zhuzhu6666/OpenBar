package main

import (
	"candle/trading"
	"path/filepath"
	"testing"
)

func TestMT5AccountDialog(t *testing.T) {
	a := testApp()
	tt := newTester(a, false)
	a.openTrading()
	tt.Frame()
	click(t, tt, "MT5")
	tt.Frame()
	cfg := a.trading.Config
	if cfg.Exchange != trading.MT5 || cfg.Demo || cfg.Market != trading.Perpetual || !tt.HasText("交易密码") || !tt.HasText("差价合约（CFD）") {
		t.Fatal("missing MT5 Live-2 profile or password field")
	}
	if got, e := realChartSymbol(cfg, "MT5:XAUUSD+"); e != nil || got != "XAUUSD+" {
		t.Fatal(got, e)
	}
	if _, e := realChartSymbol(cfg, "BTCUSDT.P"); e == nil {
		t.Fatal("cross-venue trade")
	}
	a.realTrade.Config = cfg
	a.set.OrderConfirm.SkipAll = true
	if !a.realConfirmNeeded("entry", "buy") {
		t.Fatal("missing confirmation")
	}
}

// A saved MT5 profile must be usable from an MT5 chart even when the global
// default account belongs to another venue. Previously realIdentity rejected
// the chart before any MT5 request could be made, so the live button appeared
// to do nothing.
func TestMT5ChartUsesSavedMT5ProfileWhenDefaultIsAnotherVenue(t *testing.T) {
	a := testApp()
	a.file = filepath.Join(t.TempDir(), "settings.json")
	a.open("MT5:XAUUSD+", "5m")
	ct := trading.Config{ID: "ct", Name: "cTrader demo", Default: true, Exchange: trading.Ctrader, Market: trading.Perpetual, Demo: true, AccountID: "1", APIKey: "a", Secret: "b", AccessToken: "c", RefreshToken: "d"}
	mt := trading.Config{ID: "mt", Name: "Bybit-Live-2", Exchange: trading.MT5, Market: trading.Perpetual, AccountID: "12345678", Secret: "trading-password"}
	a.trading.Profiles = []trading.Config{ct, mt}
	id, err := a.realIdentity()
	if err != nil {
		t.Fatalf("MT5 chart rejected: %v", err)
	}
	if id.Config.ID != mt.ID || id.Symbol != "XAUUSD+" || id.Chart != "MT5:XAUUSD+" {
		t.Fatalf("real identity = %+v", id)
	}
	a.trading.Config = ct
	a.toggleRealTrading()
	if !a.realTrade.On || a.realTrade.Config.ID != mt.ID || a.trading.Config.ID != mt.ID {
		t.Fatalf("live MT5 did not bind the saved MT5 profile: on=%v real=%q trading=%q msg=%q", a.realTrade.On, a.realTrade.Config.ID, a.trading.Config.ID, a.realTrade.Message)
	}
}
