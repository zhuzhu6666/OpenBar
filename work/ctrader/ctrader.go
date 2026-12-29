// Package ctrader speaks cTrader Open API over its JSON WebSocket protocol
// (port 5036): the same messages as Spotware's Protobuf schema, as JSON
// objects {"clientMsgId", "payloadType", "payload"}.
package ctrader

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// ProtoOAPayloadType values.
const (
	PayloadGetPositionUnrealizedPnLReq = 2187
	PayloadHeartbeat                   = 51
	PayloadAppAuthReq                  = 2100
	PayloadAppAuthRes                  = 2101
	PayloadAccountAuthReq              = 2102
	PayloadAccountAuthRes              = 2103
	PayloadNewOrderReq                 = 2106
	PayloadCancelOrderReq              = 2108
	PayloadAmendPositionSLTPReq        = 2110
	PayloadClosePositionReq            = 2111
	PayloadAssetListReq                = 2112
	PayloadAssetListRes                = 2113
	PayloadSymbolsListReq              = 2114
	PayloadSymbolsListRes              = 2115
	PayloadSymbolByIDReq               = 2116
	PayloadSymbolByIDRes               = 2117
	PayloadTraderReq                   = 2121
	PayloadTraderRes                   = 2122
	PayloadTraderUpdateEvent           = 2123
	PayloadReconcileReq                = 2124
	PayloadReconcileRes                = 2125
	PayloadExecutionEvent              = 2126
	PayloadSubscribeSpotsReq           = 2127
	PayloadSubscribeSpotsRes           = 2128
	PayloadUnsubscribeSpotsReq         = 2129
	PayloadUnsubscribeSpotsRes         = 2130
	PayloadSpotEvent                   = 2131
	PayloadOrderErrorEvent             = 2132
	PayloadDealListReq                 = 2133
	PayloadDealListRes                 = 2134
	PayloadSubscribeLiveTrendbarRes    = 2165
	PayloadUnsubscribeLiveTrendbarRes  = 2166
	PayloadSubscribeLiveTrendbarReq    = 2135
	PayloadUnsubscribeLiveTrendbarReq  = 2136
	PayloadGetTrendbarsReq             = 2137
	PayloadGetTrendbarsRes             = 2138
	PayloadErrorRes                    = 2142
	PayloadAccountsTokenInvalidated    = 2147
	PayloadClientDisconnect            = 2148
	PayloadGetAccountsReq              = 2149
	PayloadGetAccountsRes              = 2150
	PayloadAccountDisconnect           = 2164
)

// ProtoOATrendbarPeriod values.
const (
	PeriodM1  = 1
	PeriodM2  = 2
	PeriodM3  = 3
	PeriodM4  = 4
	PeriodM5  = 5
	PeriodM10 = 6
	PeriodM15 = 7
	PeriodM30 = 8
	PeriodH1  = 9
	PeriodH4  = 10
	PeriodH12 = 11
	PeriodD1  = 12
	PeriodW1  = 13
	PeriodMN1 = 14
)

// ProtoOAOrderType values.
const (
	OrderMarket           = 1
	OrderLimit            = 2
	OrderStop             = 3
	OrderStopLossTakeProf = 4
	OrderMarketRange      = 5
	OrderStopLimit        = 6
)

// ProtoOATradeSide values.
const (
	SideBuy  = 1
	SideSell = 2
)

// ProtoOAOrderStatus values.
const (
	OrderStatusAccepted  = 1
	OrderStatusFilled    = 2
	OrderStatusRejected  = 3
	OrderStatusExpired   = 4
	OrderStatusCancelled = 5
)

// ProtoOAExecutionType values.
const (
	ExecOrderAccepted       = 2
	ExecOrderFilled         = 3
	ExecOrderReplaced       = 4
	ExecOrderCancelled      = 5
	ExecOrderExpired        = 6
	ExecOrderRejected       = 7
	ExecOrderCancelRejected = 8
	ExecOrderPartialFill    = 11
)

// Credentials are one cTrader Open API application and the trader's account.
// AccessToken expires about every 30 days; RefreshToken renews it and does
// not expire.
type Credentials struct {
	ClientID     string
	ClientSecret string
	AccessToken  string
	RefreshToken string
	AccountID    int64
	Demo         bool
}

// Ready reports whether the credentials can open a session.
func (c Credentials) Ready() bool {
	return strings.TrimSpace(c.ClientID) != "" && strings.TrimSpace(c.ClientSecret) != "" &&
		strings.TrimSpace(c.AccessToken) != "" && c.AccountID > 0
}

// Validate checks the credentials before they are saved.
func (c Credentials) Validate() error {
	if strings.TrimSpace(c.ClientID) == "" || strings.TrimSpace(c.ClientSecret) == "" {
		return errors.New("cTrader Client ID and Client Secret are required")
	}
	if strings.TrimSpace(c.AccessToken) == "" {
		return errors.New("cTrader Access Token is required")
	}
	if c.AccountID <= 0 {
		return errors.New("cTrader account ID must be a positive number")
	}
	return nil
}

// Error is a cTrader error response.
type Error struct {
	Code        string
	Description string
}

func (e *Error) Error() string {
	if e.Description != "" {
		return "cTrader " + e.Code + ": " + e.Description
	}
	return "cTrader " + e.Code
}

// Enum is a protobuf enum in cTrader's JSON: a number, or its name as a
// string ("BUY", "ORDER_STATUS_FILLED", "M5").
type Enum int

var enumNames = map[string]int{
	// ProtoOATradeSide
	"BUY": 1, "SELL": 2,
	// ProtoOAOrderType
	"MARKET": 1, "LIMIT": 2, "STOP": 3, "STOP_LOSS_TAKE_PROFIT": 4, "MARKET_RANGE": 5, "STOP_LIMIT": 6,
	// ProtoOAOrderStatus
	"ORDER_STATUS_ACCEPTED": 1, "ORDER_STATUS_FILLED": 2, "ORDER_STATUS_REJECTED": 3, "ORDER_STATUS_EXPIRED": 4, "ORDER_STATUS_CANCELLED": 5,
	"ACCEPTED": 1, "FILLED": 2, "REJECTED": 3, "EXPIRED": 4, "CANCELLED": 5,
	// ProtoOAPositionStatus
	"POSITION_STATUS_OPEN": 1, "POSITION_STATUS_CLOSED": 2, "POSITION_STATUS_CREATED": 3, "POSITION_STATUS_ERROR": 4,
	"OPEN": 1, "CLOSED": 2, "CREATED": 3, "ERROR": 4,
	// ProtoOAExecutionType
	"ORDER_ACCEPTED": 2, "ORDER_FILLED": 3, "ORDER_REPLACED": 4, "ORDER_CANCELLED": 5, "ORDER_EXPIRED": 6,
	"ORDER_REJECTED": 7, "ORDER_CANCEL_REJECTED": 8, "SWAP": 9, "DEPOSIT_WITHDRAW": 10, "ORDER_PARTIAL_FILL": 11,
	"BONUS_DEPOSIT_WITHDRAW": 12, "BREAK_EVEN_SET": 13, "BREAK_EVEN_UPDATED": 14, "BREAK_EVEN_CLEARED": 15, "BREAK_EVEN_TRIGGERED": 16,
	// ProtoOATrendbarPeriod
	"M1": 1, "M2": 2, "M3": 3, "M4": 4, "M5": 5, "M10": 6, "M15": 7, "M30": 8, "H1": 9, "H4": 10, "H12": 11, "D1": 12, "W1": 13, "MN1": 14,
	// ProtoOADealStatus
	"PARTIALLY_FILLED": 3, "INTERNALLY_REJECTED": 5, "MISSED": 7,
	// ProtoOAAccountType
	"HEDGED": 0, "NETTED": 1, "SPREAD_BETTING": 2,
}

// UnmarshalJSON accepts the enum as a number or as its name.
func (e *Enum) UnmarshalJSON(b []byte) error {
	s := strings.TrimSpace(string(b))
	if s == "" || s == "null" {
		return nil
	}
	if n, err := strconv.Atoi(s); err == nil {
		*e = Enum(n)
		return nil
	}
	var name string
	if err := json.Unmarshal(b, &name); err != nil {
		return err
	}
	if v, ok := enumNames[strings.ToUpper(name)]; ok {
		*e = Enum(v)
		return nil
	}
	return nil
}

// Message is the envelope of every JSON message, in both directions.
type Message struct {
	ClientMsgID string          `json:"clientMsgId,omitempty"`
	PayloadType int             `json:"payloadType"`
	Payload     json.RawMessage `json:"payload"`
}

type call struct {
	ch    chan Message
	match func(Message) bool
}

// Client is one WebSocket session to cTrader Open API for one account. It
// reconnects on the next request after the connection drops.
type Client struct {
	HTTP     *http.Client
	Creds    Credentials
	OnTokens func(accessToken, refreshToken string) // called after a token refresh

	mu            sync.Mutex
	conn          *websocket.Conn
	ready         bool
	pending       map[string]*call
	subs          map[int]func(payloadType int, payload json.RawMessage)
	stop          chan struct{}
	session       *subscriptions
	holdings      positionState
	quotes        map[int64]SpotEvent
	assets        []Asset
	AssetCacheDir string
	assetLoading  chan struct{}
	subSeq        int

	connMu     sync.Mutex // serializes Ensure/Close
	writeMu    sync.Mutex
	seq        atomic.Uint64
	responseMS atomic.Int64

	symMu      sync.Mutex
	loading    map[int64]chan struct{}
	light      map[string]LightSymbol // keyed by upper-case symbol name
	lightList  []LightSymbol
	lightReady bool
	details    map[int64]Symbol
}

// endpointURL is where the JSON protocol listens: port 5036 of the demo or
// live proxy. Tests replace it with a local WebSocket server.
var endpointURL = func(demo bool) string {
	if demo {
		return "wss://demo.ctraderapi.com:5036"
	}
	return "wss://live.ctraderapi.com:5036"
}

// tokenURL exchanges a refresh token for a new access token.
var tokenURL = "https://openapi.ctrader.com/apps/token"

func (c *Client) httpClient() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return &http.Client{Timeout: 20 * time.Second}
}

// Only the socket upgrade is retried. Never replay a trading request.
func (c *Client) dial(ctx context.Context, endpoint string) (*websocket.Conn, error) {
	client := c.httpClient()
	dial := func(ctx context.Context, h *http.Client, route string) (*websocket.Conn, error) {
		start := time.Now()
		conn, _, err := websocket.Dial(ctx, endpoint, &websocket.DialOptions{HTTPClient: h})
		diagnose(route, 0, time.Since(start), err)
		return conn, err
	}
	tr := client.Transport
	if tr == nil {
		tr = http.DefaultTransport
	}
	transport, ok := tr.(*http.Transport)
	if !ok || transport.Proxy == nil {
		return dial(ctx, client, "dial_default")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.Replace(endpoint, "ws", "http", 1), nil)
	if err != nil {
		return nil, err
	}
	proxy, err := transport.Proxy(req)
	direct := *client
	plain := transport.Clone()
	plain.Proxy = nil
	direct.Transport = plain
	if err != nil || proxy == nil {
		return dial(ctx, &direct, "dial_direct")
	}
	attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
	conn, err := dial(attempt, &direct, "dial_direct")
	cancel()
	if err == nil || ctx.Err() != nil {
		return conn, err
	}
	return dial(ctx, client, "dial_proxy")
}

// Ensure connects and authenticates when no session is open.
func (c *Client) Ensure(ctx context.Context) error {
	c.connMu.Lock()
	defer c.connMu.Unlock()
	c.mu.Lock()
	if c.ready && c.conn != nil {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()
	if err := c.Creds.Validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	conn, err := c.dial(ctx, endpointURL(c.Creds.Demo))
	if err != nil {
		diagnose("dial", 0, 0, err)
		return fmt.Errorf("cTrader: cannot connect: %w", err)
	}
	conn.SetReadLimit(64 << 20)
	stop := make(chan struct{})
	c.mu.Lock()
	c.conn, c.ready, c.stop = conn, false, stop
	c.responseMS.Store(0)
	c.session = &subscriptions{done: stop, refs: make(map[topic]int)}
	if c.pending == nil {
		c.pending = map[string]*call{}
	}
	if c.subs == nil {
		c.subs = map[int]func(int, json.RawMessage){}
	}
	c.mu.Unlock()
	go c.readLoop(conn)
	if err := c.handshake(ctx); err != nil {
		c.drop(conn)
		return err
	}
	c.mu.Lock()
	if c.conn != conn {
		c.mu.Unlock()
		return errDisconnected
	}
	c.ready = true
	c.mu.Unlock()
	diagnose("authenticated", 0, 0, nil)
	go c.heartbeat(conn, stop)
	return nil
}

// Close ends the session.
func (c *Client) Close() {
	c.connMu.Lock()
	defer c.connMu.Unlock()
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()
	if conn != nil {
		c.drop(conn)
	}
}

func (c *Client) drop(conn *websocket.Conn) {
	c.mu.Lock()
	if c.conn == conn {
		c.conn, c.ready = nil, false
		c.quotes = nil
		c.holdings = positionState{revision: c.holdings.revision + 1}
		if c.stop != nil {
			close(c.stop)
			c.stop = nil
		}
		for id, cl := range c.pending {
			close(cl.ch)
			delete(c.pending, id)
		}
	}
	c.mu.Unlock()
	_ = conn.CloseNow()
}

func (c *Client) readLoop(conn *websocket.Conn) {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		_, data, err := conn.Read(ctx)
		cancel()
		if err != nil {
			diagnose("read", 0, 0, err)
			c.drop(conn)
			return
		}
		var m Message
		if err := json.Unmarshal(data, &m); err != nil {
			diagnose("decode", 0, 0, err)
			continue
		}
		if m.PayloadType == PayloadClientDisconnect || m.PayloadType == PayloadAccountDisconnect || m.PayloadType == PayloadAccountsTokenInvalidated {
			diagnose("disconnect", m.PayloadType, 0, errDisconnected)
			c.drop(conn)
			return
		}
		if m.PayloadType == PayloadSpotEvent {
			var ev SpotEvent
			if json.Unmarshal(m.Payload, &ev) == nil {
				c.rememberQuote(ev)
			}
		}
		if m.PayloadType == PayloadExecutionEvent {
			c.observeExecution(conn, m.Payload)
		}
		c.dispatch(m)
	}
}

func isEventType(t int) bool {
	switch t {
	case PayloadSpotEvent, PayloadExecutionEvent, PayloadTraderUpdateEvent,
		PayloadAccountsTokenInvalidated, PayloadClientDisconnect, PayloadAccountDisconnect,
		PayloadOrderErrorEvent, PayloadHeartbeat:
		return true
	}
	return false
}

func (c *Client) dispatch(m Message) {
	if isEventType(m.PayloadType) {
		c.mu.Lock()
		subs := make([]func(int, json.RawMessage), 0, len(c.subs))
		for _, fn := range c.subs {
			subs = append(subs, fn)
		}
		c.mu.Unlock()
		for _, fn := range subs {
			fn(m.PayloadType, m.Payload)
		}
	}
	c.mu.Lock()
	cl := c.pending[m.ClientMsgID]
	if cl == nil {
		for _, w := range c.pending {
			if w.match != nil && w.match(m) {
				cl = w
				break
			}
		}
	}
	defer c.mu.Unlock()
	if cl != nil {
		select {
		case cl.ch <- m:
		default:
		}
	}
}

func (c *Client) heartbeat(conn *websocket.Conn, stop chan struct{}) {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			c.writeMu.Lock()
			err := conn.Write(ctx, websocket.MessageText, []byte(`{"payloadType":51,"payload":{}}`))
			c.writeMu.Unlock()
			cancel()
			if err != nil {
				c.drop(conn)
				return
			}
		}
	}
}

// write sends one message on conn.
func (c *Client) write(ctx context.Context, conn *websocket.Conn, m Message) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	// Canceling a poll must not close the shared socket mid-frame.
	switch m.PayloadType {
	case PayloadNewOrderReq, PayloadClosePositionReq, PayloadCancelOrderReq, PayloadAmendPositionSLTPReq:
	default:
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
	}
	err = conn.Write(ctx, websocket.MessageText, b)
	if err != nil {
		c.drop(conn)
	}
	return err
}

// call sends a request and waits for the response with the same clientMsgId.
func (c *Client) call(ctx context.Context, payloadType int, payload any) (Message, error) {
	return c.callMatch(ctx, payloadType, payload, nil)
}

func (c *Client) callMatch(ctx context.Context, payloadType int, payload any, match func(Message) bool) (Message, error) {
	return c.request(ctx, nil, payloadType, payload, match)
}
func (c *Client) request(ctx context.Context, session *subscriptions, payloadType int, payload any, match func(Message) bool) (result Message, err error) {
	started := time.Now()
	defer func() { diagnose("request", payloadType, time.Since(started), err) }()
	if err := ctx.Err(); err != nil {
		return Message{}, err
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return Message{}, err
	}
	id := "ob-" + strconv.FormatUint(c.seq.Add(1), 10)
	cl := &call{ch: make(chan Message, 1), match: match}
	c.mu.Lock()
	conn := c.conn
	if session != nil && c.session != session {
		c.mu.Unlock()
		return Message{}, errDisconnected
	}
	if c.pending == nil {
		c.pending = map[string]*call{}
	}
	c.pending[id] = cl
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}()
	if conn == nil {
		return Message{}, errors.New("cTrader: not connected")
	}
	if err := c.write(ctx, conn, Message{ClientMsgID: id, PayloadType: payloadType, Payload: raw}); err != nil {
		return Message{}, err
	}
	select {
	case <-ctx.Done():
		return Message{}, ctx.Err()
	case m, ok := <-cl.ch:
		if !ok {
			return Message{}, errors.New("cTrader: connection closed")
		}
		c.responseMS.Store(max(1, time.Since(started).Milliseconds()))
		if m.PayloadType == PayloadErrorRes || m.PayloadType == PayloadOrderErrorEvent {
			var e struct {
				ErrorCode   string `json:"errorCode"`
				Description string `json:"description"`
			}
			_ = json.Unmarshal(m.Payload, &e)
			return m, &Error{Code: e.ErrorCode, Description: e.Description}
		}
		return m, nil
	}
}

func isTokenError(err error) bool {
	var e *Error
	if !errors.As(err, &e) {
		return false
	}
	return strings.Contains(strings.ToUpper(e.Code), "TOKEN")
}

// handshake authenticates the application and then the account.
func (c *Client) handshake(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	retry := func(fn func() error) error {
		err := fn()
		if err == nil || !isTokenError(err) {
			return err
		}
		if rerr := c.refresh(ctx); rerr != nil {
			return fmt.Errorf("cTrader token refresh: %w", rerr)
		}
		return fn()
	}
	if err := retry(func() error {
		_, err := c.call(ctx, PayloadAppAuthReq, map[string]any{"clientId": c.Creds.ClientID, "clientSecret": c.Creds.ClientSecret})
		return err
	}); err != nil {
		return err
	}
	if err := retry(func() error {
		res, err := c.call(ctx, PayloadGetAccountsReq, map[string]any{"accessToken": c.Creds.AccessToken})
		if err != nil {
			return err
		}
		var list struct {
			CtidTraderAccount []struct {
				CtidTraderAccountID int64 `json:"ctidTraderAccountId"`
				Live                *bool `json:"isLive"`
			} `json:"ctidTraderAccount"`
		}
		if json.Unmarshal(res.Payload, &list) != nil {
			return errors.New("cTrader: cannot read the account list")
		}
		for _, a := range list.CtidTraderAccount {
			if a.CtidTraderAccountID == c.Creds.AccountID {
				if a.Live != nil && *a.Live == c.Creds.Demo {
					return errors.New("cTrader: Demo/Live account mismatch")
				}
				return nil
			}
		}
		return fmt.Errorf("cTrader: account %d is not authorised by this access token", c.Creds.AccountID)
	}); err != nil {
		return err
	}
	if err := retry(func() error {
		_, err := c.call(ctx, PayloadAccountAuthReq, map[string]any{
			"ctidTraderAccountId": c.Creds.AccountID,
			"accessToken":         c.Creds.AccessToken,
		})
		return err
	}); err != nil {
		return err
	}
	return nil
}

// refresh exchanges the refresh token for a new access and refresh token at
// openapi.ctrader.com/apps/token.
func (c *Client) refresh(ctx context.Context) error {
	if strings.TrimSpace(c.Creds.RefreshToken) == "" {
		return errors.New("cTrader: the access token expired and no refresh token is saved")
	}
	q := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {c.Creds.RefreshToken},
		"client_id":     {c.Creds.ClientID},
		"client_secret": {c.Creds.ClientSecret},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, tokenURL+"?"+q.Encode(), nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	res, err := c.httpClient().Do(req)
	if err != nil {
		return errors.New("cTrader: token endpoint unavailable")
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil {
		return err
	}
	var t struct {
		AccessToken  string `json:"accessToken"`
		RefreshToken string `json:"refreshToken"`
		ErrorCode    any    `json:"errorCode"`
		Description  string `json:"description"`
	}
	if json.Unmarshal(body, &t) != nil {
		return errors.New("cTrader: cannot read the token response")
	}
	if t.AccessToken == "" {
		return &Error{Code: fmt.Sprint(t.ErrorCode), Description: t.Description}
	}
	c.mu.Lock()
	c.Creds.AccessToken = t.AccessToken
	if t.RefreshToken != "" {
		c.Creds.RefreshToken = t.RefreshToken
	}
	c.mu.Unlock()
	if c.OnTokens != nil {
		c.OnTokens(c.Creds.AccessToken, c.Creds.RefreshToken)
	}
	return nil
}

// Do ensures a session, sends one request and returns the response payload.
func (c *Client) Do(ctx context.Context, payloadType int, payload any) (json.RawMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := c.Ensure(ctx); err != nil {
		return nil, err
	}
	m, err := c.call(ctx, payloadType, payload)
	if err != nil {
		return nil, err
	}
	return m.Payload, nil
}

// Subscribe adds an event listener and returns a function that removes it.
// Events are delivered on the reader goroutine: listeners must not block.
func (c *Client) Subscribe(fn func(payloadType int, payload json.RawMessage)) (unsubscribe func()) {
	c.mu.Lock()
	c.subSeq++
	id := c.subSeq
	if c.subs == nil {
		c.subs = map[int]func(int, json.RawMessage){}
	}
	c.subs[id] = fn
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		delete(c.subs, id)
		c.mu.Unlock()
	}
}

// --- typed messages ---

// Trader is the account's balance and settings.
type Trader struct {
	CtidTraderAccountID   int64   `json:"ctidTraderAccountId"`
	Balance               float64 `json:"balance"`
	DepositAssetID        int64   `json:"depositAssetId"`
	LeverageInCents       uint32  `json:"leverageInCents"`
	MoneyDigits           uint32  `json:"moneyDigits"`
	AccountType           any     `json:"accountType"`
	TraderLogin           int64   `json:"traderLogin"`
	BrokerName            string  `json:"brokerName"`
	RegistrationTimestamp int64   `json:"registrationTimestamp"`
	IsLimitedRisk         bool    `json:"isLimitedRisk"`
}

// Asset is a currency the account can hold.
type Asset struct {
	AssetID     int64  `json:"assetId"`
	Name        string `json:"name"`
	DisplayName string `json:"displayName"`
	Digits      int    `json:"digits"`
}

// LightSymbol is a symbol as the symbol list gives it.
type LightSymbol struct {
	SymbolID     int64  `json:"symbolId"`
	SymbolName   string `json:"symbolName"`
	Enabled      bool   `json:"enabled"`
	BaseAssetID  int64  `json:"baseAssetId"`
	QuoteAssetID int64  `json:"quoteAssetId"`
	Description  string `json:"description"`
}

// Symbol is a symbol's trading conditions.
type Symbol struct {
	SymbolID    int64   `json:"symbolId"`
	Digits      int     `json:"digits"`
	PipPosition int     `json:"pipPosition"`
	MinVolume   int64   `json:"minVolume"`
	StepVolume  int64   `json:"stepVolume"`
	MaxVolume   int64   `json:"maxVolume"`
	LotSize     int64   `json:"lotSize"`
	SwapLong    float64 `json:"swapLong"`
	SwapShort   float64 `json:"swapShort"`
}

// Trendbar is one bar: low in 1/100000 units, the other prices are deltas
// added to low.
type Trendbar struct {
	Volume                int64  `json:"volume"`
	Period                Enum   `json:"period"`
	Low                   int64  `json:"low"`
	DeltaOpen             uint64 `json:"deltaOpen"`
	DeltaClose            uint64 `json:"deltaClose"`
	DeltaHigh             uint64 `json:"deltaHigh"`
	UtcTimestampInMinutes int64  `json:"utcTimestampInMinutes"`
}

// TradeData is the market and size of a position or order.
type TradeData struct {
	SymbolID      int64  `json:"symbolId"`
	Volume        int64  `json:"volume"`
	TradeSide     Enum   `json:"tradeSide"`
	OpenTimestamp int64  `json:"openTimestamp"`
	Label         string `json:"label"`
	Comment       string `json:"comment"`
}

// Position is an open position.
type Position struct {
	TrailingStopLoss       bool      `json:"trailingStopLoss"`
	PositionID             int64     `json:"positionId"`
	TradeData              TradeData `json:"tradeData"`
	PositionStatus         Enum      `json:"positionStatus"`
	Swap                   float64   `json:"swap"`
	Price                  float64   `json:"price"`
	StopLoss               float64   `json:"stopLoss"`
	TakeProfit             float64   `json:"takeProfit"`
	UtcLastUpdateTimestamp int64     `json:"utcLastUpdateTimestamp"`
	UsedMargin             float64   `json:"usedMargin"`
	MoneyDigits            uint32    `json:"moneyDigits"`
}

// Order is a pending or filled order.
type Order struct {
	OrderID                int64     `json:"orderId"`
	TradeData              TradeData `json:"tradeData"`
	OrderType              Enum      `json:"orderType"`
	OrderStatus            Enum      `json:"orderStatus"`
	ExecutionPrice         float64   `json:"executionPrice"`
	ExecutedVolume         int64     `json:"executedVolume"`
	UtcLastUpdateTimestamp int64     `json:"utcLastUpdateTimestamp"`
	LimitPrice             float64   `json:"limitPrice"`
	StopPrice              float64   `json:"stopPrice"`
	StopLoss               float64   `json:"stopLoss"`
	TakeProfit             float64   `json:"takeProfit"`
	ClientOrderID          string    `json:"clientOrderId"`
	PositionID             int64     `json:"positionId"`
	ClosingOrder           bool      `json:"closingOrder"`
}

// ClosePositionDetail is the profit a closing deal made.
type ClosePositionDetail struct {
	EntryPrice  float64 `json:"entryPrice"`
	GrossProfit float64 `json:"grossProfit"`
	Swap        float64 `json:"swap"`
	Commission  float64 `json:"commission"`
	Balance     float64 `json:"balance"`
	MoneyDigits uint32  `json:"moneyDigits"`
}

// Deal is an execution.
type Deal struct {
	DealID              int64                `json:"dealId"`
	OrderID             int64                `json:"orderId"`
	PositionID          int64                `json:"positionId"`
	Volume              int64                `json:"volume"`
	FilledVolume        int64                `json:"filledVolume"`
	SymbolID            int64                `json:"symbolId"`
	CreateTimestamp     int64                `json:"createTimestamp"`
	ExecutionTimestamp  int64                `json:"executionTimestamp"`
	ExecutionPrice      float64              `json:"executionPrice"`
	TradeSide           Enum                 `json:"tradeSide"`
	DealStatus          Enum                 `json:"dealStatus"`
	Commission          float64              `json:"commission"`
	MoneyDigits         uint32               `json:"moneyDigits"`
	ClosePositionDetail *ClosePositionDetail `json:"closePositionDetail"`
}

// ExecutionEvent reports the outcome of an order request.
type ExecutionEvent struct {
	CtidTraderAccountID int64     `json:"ctidTraderAccountId"`
	ExecutionType       Enum      `json:"executionType"`
	Position            *Position `json:"position"`
	Order               *Order    `json:"order"`
	Deal                *Deal     `json:"deal"`
	ErrorCode           string    `json:"errorCode"`
	IsServerEvent       bool      `json:"isServerEvent"`
}

// SpotEvent is a live quote and/or live trendbar.
type SpotEvent struct {
	CtidTraderAccountID int64      `json:"ctidTraderAccountId"`
	SymbolID            int64      `json:"symbolId"`
	Bid                 uint64     `json:"bid"`
	Ask                 uint64     `json:"ask"`
	Trendbar            []Trendbar `json:"trendbar"`
	SessionClose        uint64     `json:"sessionClose"`
	Timestamp           int64      `json:"timestamp"`
}

// TraderInfo reads the account's balance and settings.
func (c *Client) TraderInfo(ctx context.Context) (Trader, error) {
	body, err := c.Do(ctx, PayloadTraderReq, map[string]any{"ctidTraderAccountId": c.Creds.AccountID})
	if err != nil {
		return Trader{}, err
	}
	var r struct {
		Trader Trader `json:"trader"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return Trader{}, fmt.Errorf("cTrader trader: %w", err)
	}
	c.mu.Lock()
	c.holdings.hedged = r.Trader.AccountType == float64(0) || r.Trader.AccountType == "HEDGED"
	c.mu.Unlock()
	return r.Trader, nil
}

// Assets reads the account's deposit and quote assets.
func (c *Client) Assets(ctx context.Context) ([]Asset, error) {
	for {
		c.mu.Lock()
		if c.assets != nil {
			assets := c.assets
			c.mu.Unlock()
			return assets, nil
		}
		wait := c.assetLoading
		if wait == nil {
			c.assetLoading = make(chan struct{})
			c.mu.Unlock()
			defer func() { c.mu.Lock(); close(c.assetLoading); c.assetLoading = nil; c.mu.Unlock() }()
			break
		}
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-wait:
		}
	}
	if cached := c.readAssets(); len(cached) > 0 {
		c.mu.Lock()
		c.assets = cached
		c.mu.Unlock()
		diagnose("assets_cached", PayloadAssetListReq, 0, nil)
		return cached, nil
	}
	body, err := c.Do(ctx, PayloadAssetListReq, map[string]any{"ctidTraderAccountId": c.Creds.AccountID})
	if err != nil {
		return nil, err
	}
	var r struct {
		Asset []Asset `json:"asset"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, fmt.Errorf("cTrader assets: %w", err)
	}
	c.mu.Lock()
	c.assets = r.Asset
	c.mu.Unlock()
	c.saveAssets(r.Asset)
	return r.Asset, nil
}

// Wait only for a fetch of the same symbol. Key zero is the account list.
func (c *Client) reserveSymbol(ctx context.Context, id int64) (func(), error) {
	for {
		c.symMu.Lock()
		_, cached := c.details[id]
		if (id == 0 && c.lightReady) || (id != 0 && cached) {
			c.symMu.Unlock()
			return nil, nil
		}
		if c.loading == nil {
			c.loading = make(map[int64]chan struct{})
		}
		pending := c.loading[id]
		if pending == nil {
			pending = make(chan struct{})
			c.loading[id] = pending
			c.symMu.Unlock()
			return func() { c.symMu.Lock(); delete(c.loading, id); close(pending); c.symMu.Unlock() }, nil
		}
		c.symMu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-pending:
		}
	}
}

// SymbolsList reads every symbol of the account (cached per client).
func (c *Client) SymbolsList(ctx context.Context) ([]LightSymbol, error) {
	release, err := c.reserveSymbol(ctx, 0)
	if err != nil {
		return nil, err
	}
	if release == nil {
		c.symMu.Lock()
		defer c.symMu.Unlock()
		return c.lightList, nil
	}
	defer release()
	body, err := c.Do(ctx, PayloadSymbolsListReq, map[string]any{"ctidTraderAccountId": c.Creds.AccountID})
	if err != nil {
		return nil, err
	}
	var r struct {
		Symbol []LightSymbol `json:"symbol"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, fmt.Errorf("cTrader symbols: %w", err)
	}
	c.symMu.Lock()
	c.lightList = r.Symbol
	c.light = make(map[string]LightSymbol, len(r.Symbol))
	for _, s := range r.Symbol {
		if s.SymbolName != "" {
			c.light[strings.ToUpper(s.SymbolName)] = s
		}
	}
	c.lightReady = true
	c.symMu.Unlock()
	return r.Symbol, nil
}

// SymbolByName finds a symbol by its cTrader name, without slashes and in
// any case.
func (c *Client) SymbolByName(ctx context.Context, name string) (LightSymbol, error) {
	if _, err := c.SymbolsList(ctx); err != nil {
		return LightSymbol{}, err
	}
	key := strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(name), "/", ""))
	c.symMu.Lock()
	s, ok := c.light[key]
	c.symMu.Unlock()
	if !ok {
		return LightSymbol{}, fmt.Errorf("cTrader: no symbol %s on this account", name)
	}
	return s, nil
}

// SymbolDetails reads a symbol's trading conditions (cached per client).
func (c *Client) SymbolDetails(ctx context.Context, id int64) (Symbol, error) {
	release, err := c.reserveSymbol(ctx, id)
	if err != nil {
		return Symbol{}, err
	}
	if release == nil {
		c.symMu.Lock()
		defer c.symMu.Unlock()
		return c.details[id], nil
	}
	defer release()
	body, err := c.Do(ctx, PayloadSymbolByIDReq, map[string]any{"ctidTraderAccountId": c.Creds.AccountID, "symbolId": []int64{id}})
	if err != nil {
		return Symbol{}, err
	}
	var r struct {
		Symbol []Symbol `json:"symbol"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return Symbol{}, fmt.Errorf("cTrader symbol: %w", err)
	}
	if len(r.Symbol) == 0 {
		return Symbol{}, fmt.Errorf("cTrader: symbol %d not found", id)
	}
	s := r.Symbol[0]
	c.symMu.Lock()
	if c.details == nil {
		c.details = map[int64]Symbol{}
	}
	c.details[id] = s
	c.symMu.Unlock()
	return s, nil
}

// Trendbars reads up to count bars of period ending at or before to (ms,
// 0 for now), oldest first.
func (c *Client) Trendbars(ctx context.Context, symbolID int64, period int, to int64, count int) ([]Trendbar, error) {
	if to <= 0 {
		to = time.Now().UnixMilli()
	}
	body, err := c.Do(ctx, PayloadGetTrendbarsReq, map[string]any{
		"ctidTraderAccountId": c.Creds.AccountID,
		"toTimestamp":         to,
		"period":              period,
		"symbolId":            symbolID,
		"count":               count,
	})
	if err != nil {
		return nil, err
	}
	var r struct {
		Trendbar []Trendbar `json:"trendbar"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, fmt.Errorf("cTrader trendbars: %w", err)
	}
	return r.Trendbar, nil
}

// Reconcile reads open positions and pending orders.
func (c *Client) Reconcile(ctx context.Context) ([]Position, []Order, error) {
	c.mu.Lock()
	rev := c.holdings.revision
	c.mu.Unlock()
	started := time.Now()
	body, err := c.Do(ctx, PayloadReconcileReq, map[string]any{"ctidTraderAccountId": c.Creds.AccountID})
	if err != nil {
		return nil, nil, err
	}
	var r struct {
		Position []Position `json:"position"`
		Order    []Order    `json:"order"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, nil, fmt.Errorf("cTrader reconcile: %w", err)
	}
	c.mu.Lock()
	if c.ready && rev == c.holdings.revision {
		c.holdings.revision++
		c.holdings.open = make(map[int64]confirmedPosition, len(r.Position))
		for _, p := range r.Position {
			if p.PositionStatus == 1 {
				c.holdings.open[p.PositionID] = confirmedPosition{p, started}
			}
		}
	}
	c.mu.Unlock()
	return r.Position, r.Order, nil
}

// DealList reads executions between from and to (ms).
func (c *Client) DealList(ctx context.Context, from, to int64, maxRows int) ([]Deal, bool, error) {
	body, err := c.Do(ctx, PayloadDealListReq, map[string]any{
		"ctidTraderAccountId": c.Creds.AccountID,
		"fromTimestamp":       from,
		"toTimestamp":         to,
		"maxRows":             maxRows,
	})
	if err != nil {
		return nil, false, err
	}
	var r struct {
		Deal    []Deal `json:"deal"`
		HasMore bool   `json:"hasMore"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, false, fmt.Errorf("cTrader deals: %w", err)
	}
	return r.Deal, r.HasMore, nil
}

// orderCall sends an order request and waits for its execution event (or
// error), matching by clientMsgId or, when the venue does not echo it, by
// the clientOrderId the order carries.
func (c *Client) orderCall(ctx context.Context, payloadType int, payload map[string]any, clientOrderID string) (ExecutionEvent, error) {
	if err := c.Ensure(ctx); err != nil {
		return ExecutionEvent{}, err
	}
	return c.sessionOrder(ctx, nil, payloadType, payload, clientOrderID)
}
func (c *Client) sessionOrder(ctx context.Context, s *subscriptions, payloadType int, payload map[string]any, clientOrderID string) (ExecutionEvent, error) {
	match := func(m Message) bool {
		switch m.PayloadType {
		case PayloadExecutionEvent:
			if clientOrderID == "" {
				return false
			}
			var ev struct {
				Order *struct {
					ClientOrderID string `json:"clientOrderId"`
				} `json:"order"`
			}
			if json.Unmarshal(m.Payload, &ev) == nil && ev.Order != nil && ev.Order.ClientOrderID == clientOrderID {
				return true
			}
		case PayloadOrderErrorEvent:
			return m.ClientMsgID == ""
		}
		return false
	}
	m, err := c.request(ctx, s, payloadType, payload, match)
	if err != nil {
		return ExecutionEvent{}, err
	}
	var ev ExecutionEvent
	if err := json.Unmarshal(m.Payload, &ev); err != nil {
		return ExecutionEvent{}, fmt.Errorf("cTrader execution: %w", err)
	}
	if ev.ErrorCode != "" {
		return ev, &Error{Code: ev.ErrorCode}
	}
	if ev.ExecutionType == ExecOrderRejected || ev.ExecutionType == ExecOrderCancelRejected {
		code := "ORDER_REJECTED"
		if ev.ExecutionType == ExecOrderCancelRejected {
			code = "ORDER_CANCEL_REJECTED"
		}
		return ev, &Error{Code: code}
	}
	return ev, nil
}

// NewOrder places an order. payload holds the NewOrderReq fields besides
// ctidTraderAccountId and clientOrderId.
func (c *Client) NewOrder(ctx context.Context, payload map[string]any, clientOrderID string) (ExecutionEvent, error) {
	p := map[string]any{"ctidTraderAccountId": c.Creds.AccountID}
	for k, v := range payload {
		p[k] = v
	}
	if clientOrderID != "" {
		p["clientOrderId"] = clientOrderID
	}
	return c.orderCall(ctx, PayloadNewOrderReq, p, clientOrderID)
}

// CancelOrder cancels a pending order.
func (c *Client) CancelOrder(ctx context.Context, orderID int64) (ExecutionEvent, error) {
	return c.orderCall(ctx, PayloadCancelOrderReq, map[string]any{
		"ctidTraderAccountId": c.Creds.AccountID,
		"orderId":             orderID,
	}, "")
}

// ClosePosition closes (part of) a position.
func (c *Client) ClosePosition(ctx context.Context, positionID, volume int64) (ExecutionEvent, error) {
	return c.orderCall(ctx, PayloadClosePositionReq, map[string]any{
		"ctidTraderAccountId": c.Creds.AccountID,
		"positionId":          positionID,
		"volume":              volume,
	}, "")
}

// AmendPositionSLTP changes a position's stop loss and take profit. A nil
// field is left out; the server keeps an omitted protection price.
func (c *Client) AmendPositionSLTP(ctx context.Context, positionID int64, stopLoss, takeProfit *float64) (ExecutionEvent, error) {
	return c.orderCall(ctx, PayloadAmendPositionSLTPReq, c.stopPayload(positionID, stopLoss, takeProfit), "")
}
func (c *Client) stopPayload(positionID int64, stopLoss, takeProfit *float64) map[string]any {
	p := map[string]any{"ctidTraderAccountId": c.Creds.AccountID, "positionId": positionID}
	if stopLoss != nil {
		p["stopLoss"] = *stopLoss
	}
	if takeProfit != nil {
		p["takeProfit"] = *takeProfit
	}
	return p
}
