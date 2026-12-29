//go:build windows

package market

import (
	"candle/trading"
	"context"
	"os"
	"strconv"
	"testing"
	"time"
)

func TestMT5ReadOnlyTrading(t *testing.T) {
	if os.Getenv("CANDLE_LIVE") != "1" {
		t.Skip()
	}
	id, p, e := loadSecret()
	if e != nil {
		t.Fatal(e)
	}
	defer clear(p)
	c, e := trading.NewClient(trading.Config{Exchange: trading.MT5, Market: trading.Perpetual, AccountID: strconv.FormatUint(id, 10), Secret: string(p)}, nil)
	if e != nil {
		t.Fatal("config")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	b, e := c.Balances(ctx)
	if e != nil || len(b) != 1 || b[0].Asset == "" {
		t.Fatalf("balance %T", e)
	}
	if _, e = c.Positions(ctx, ""); e != nil {
		t.Fatalf("positions %T", e)
	}
	for _, history := range []bool{false, true} {
		if _, e = c.Orders(ctx, "XAUUSD+", history); e != nil {
			t.Fatalf("orders %T", e)
		}
	}
	if _, e = c.AccountLeverages(ctx, "XAUUSD+"); e != nil {
		t.Fatalf("leverage %T", e)
	}
}
