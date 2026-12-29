package ctrader

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"
)

func (c *Client) LastResponseMS() int64 { return c.responseMS.Load() }

var errDisconnected = errors.New("cTrader: session disconnected")

func (c *Client) Configured() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.Creds.Ready() }
func (c *Client) Connected() bool  { c.mu.Lock(); defer c.mu.Unlock(); return c.ready }

// One chart and the watchlist can share a spot, and several charts a period.
// References belong to a single socket. Late cleanup must never touch its replacement.
type topic struct {
	id     int64
	period int
}
type subscriptions struct {
	sync.Mutex
	done <-chan struct{}
	refs map[topic]int
}

func (c *Client) subscribe(ctx context.Context, ids []int64, period int, fn func(SpotEvent)) (func(), <-chan struct{}, error) {
	setup, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if len(ids) == 0 {
		return nil, nil, errors.New("cTrader: no symbols")
	}
	if err := c.Ensure(setup); err != nil {
		return nil, nil, err
	}
	c.mu.Lock()
	s := c.session
	c.mu.Unlock()
	s.Lock()
	defer s.Unlock()
	select {
	case <-s.done:
		return nil, nil, errDisconnected
	default:
	}
	var listener sync.Mutex
	active := true
	remove := c.Subscribe(func(t int, p json.RawMessage) {
		if t != PayloadSpotEvent {
			return
		}
		var ev SpotEvent
		if json.Unmarshal(p, &ev) != nil {
			return
		}
		listener.Lock()
		defer listener.Unlock()
		if active {
			select {
			case <-s.done:
				return
			default:
				fn(ev)
			}
		}
	})
	detach := func() { remove(); listener.Lock(); active = false; listener.Unlock() }
	seen := make(map[int64]bool)
	var fresh []int64
	for _, id := range ids {
		if !seen[id] && s.refs[topic{id, 0}] == 0 {
			seen[id] = true
			fresh = append(fresh, id)
		}
	}
	if len(fresh) > 0 {
		if err := c.spotRequest(setup, s, fresh); err != nil {
			detach()
			return nil, nil, err
		}
	}
	for _, id := range ids {
		s.refs[topic{id, 0}]++
	}
	bar := topic{ids[0], period}
	if period != 0 {
		if s.refs[bar] == 0 {
			if err := c.barRequest(setup, s, bar, PayloadSubscribeLiveTrendbarReq); err != nil && !alreadySubscribed(err) {
				detach()
				c.release(s, ids, topic{})
				return nil, nil, err
			}
		}
		s.refs[bar]++
	}
	off := sync.OnceFunc(func() { detach(); s.Lock(); defer s.Unlock(); c.release(s, ids, bar) })
	return off, s.done, nil
}
func alreadySubscribed(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == "ALREADY_SUBSCRIBED"
}
func (c *Client) spotRequest(ctx context.Context, s *subscriptions, ids []int64) error {
	_, err := c.request(ctx, s, PayloadSubscribeSpotsReq, map[string]any{"ctidTraderAccountId": c.Creds.AccountID, "symbolId": ids, "subscribeToSpotTimestamp": true}, nil)
	if !alreadySubscribed(err) {
		return err
	}
	// A duplicate in a batch does not confirm the other symbols.
	if len(ids) > 1 {
		for _, id := range ids {
			if err := c.spotRequest(ctx, s, []int64{id}); err != nil {
				return err
			}
		}
	}
	return nil
}
func (c *Client) barRequest(ctx context.Context, s *subscriptions, b topic, k int) error {
	m, err := c.request(ctx, s, k, map[string]any{"ctidTraderAccountId": c.Creds.AccountID, "symbolId": b.id, "period": b.period}, nil)
	if err == nil && ((k == PayloadSubscribeLiveTrendbarReq && m.PayloadType != PayloadSubscribeLiveTrendbarRes) || (k == PayloadUnsubscribeLiveTrendbarReq && m.PayloadType != PayloadUnsubscribeLiveTrendbarRes)) {
		return errors.New("cTrader: unexpected trendbar response")
	}
	return err
}
func (c *Client) release(s *subscriptions, ids []int64, bar topic) {
	select {
	case <-s.done:
		return
	default:
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	last := func(k topic) bool {
		s.refs[k]--
		if s.refs[k] > 0 {
			return false
		}
		delete(s.refs, k)
		return true
	}
	if bar.period != 0 && last(bar) {
		_ = c.barRequest(ctx, s, bar, PayloadUnsubscribeLiveTrendbarReq)
	}
	var unused []int64
	for _, id := range ids {
		if last(topic{id, 0}) {
			unused = append(unused, id)
		}
	}
	if len(unused) > 0 {
		_, _ = c.request(ctx, s, PayloadUnsubscribeSpotsReq, map[string]any{"ctidTraderAccountId": c.Creds.AccountID, "symbolId": unused}, nil)
	}
}

// Stream waits for cancellation or loss of the authenticated session.
func (c *Client) Stream(ctx context.Context, ids []int64, period int, ready func(), fn func(SpotEvent)) error {
	off, done, err := c.subscribe(ctx, ids, period, fn)
	if err != nil {
		return err
	}
	defer off()
	if ready != nil {
		ready()
	}
	select {
	case <-ctx.Done():
		return nil
	case <-done:
		return errDisconnected
	}
}
