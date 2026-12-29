package market

import (
	"candle/lang"
	"candle/mt5conn"
	"context"

	"fmt"
	"github.com/voorz/mtapi"
	"sync"
	"sync/atomic"
)

type mtClient interface {
	CandlesUntil(context.Context, string, mtapi.Timeframe, int, int64) ([]mtapi.Candle, error)
	Subscribe(context.Context, ...string) error
}
type mtSession struct {
	client   mtClient
	symbols  map[string]mtapi.Symbol
	offset   atomic.Int64
	mu       sync.Mutex
	watchers map[chan mtapi.Quote]map[string]bool
}

var bybit struct {
	sync.Mutex
	session *mtSession
}

func bybitSession(ctx context.Context) (*mtSession, error) {
	bybit.Lock()
	defer bybit.Unlock()
	if bybit.session != nil {
		return bybit.session, nil
	}
	id, pass, err := loadSecret()
	if err != nil {
		return nil, fmt.Errorf("%s", lang.T("未找到 Bybit-Live-2 只读凭据，请先在 Windows 上运行 Live2 设置程序"))
	}
	defer clear(pass)
	c, err := mt5conn.Dial(ctx, id, string(pass), true)
	if err != nil {
		return nil, err
	}
	ss := c.SymbolSnapshot()
	if len(ss) == 0 {
		c.Close()
		return nil, fmt.Errorf("%s", lang.T("MT5 里没有品种：请先登录账户"))
	}
	s := &mtSession{client: c, symbols: ss, watchers: make(map[chan mtapi.Quote]map[string]bool)}
	s.offset.Store(7200)
	c.OnQuote(s.push)
	bybit.session = s
	return s, nil
}

func (s *mtSession) push(q mtapi.Quote) {
	d := q.WireTime - q.Time.Unix()
	if d >= 7195 && d <= 7205 {
		s.offset.Store(7200)
	} else if d >= 10795 && d <= 10805 {
		s.offset.Store(10800)
	}
	if !(q.Bid > 0) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for ch, w := range s.watchers {
		if w[q.Symbol] {
			select {
			case ch <- q:
			default:
			}
		}
	}
}

func (s *mtSession) watch(ctx context.Context, codes []string, fn func(Ticker)) error {
	ch := make(chan mtapi.Quote, 1024)
	wanted := map[string]bool{}
	for _, n := range codes {
		wanted[n] = true
	}
	s.mu.Lock()
	s.watchers[ch] = wanted
	s.mu.Unlock()
	defer func() { s.mu.Lock(); delete(s.watchers, ch); s.mu.Unlock() }()
	if err := s.client.Subscribe(ctx, codes...); err != nil {
		return err
	}
	opens := map[string]float64{}
	for _, name := range codes {
		bars, e := s.history(ctx, name, "1d", 0, 1)
		if e == nil && len(bars) > 0 {
			opens[name] = bars[0].O
		}
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case q := <-ch:
			fn(Ticker{Symbol: MT5Name(q.Symbol), Last: q.Bid, Open: opens[q.Symbol]})
		}
	}
}
