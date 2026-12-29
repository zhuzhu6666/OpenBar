package lang

// Texts of the cTrader market data and trading.
func init() {
	for zh, enText := range map[string]string{
		"最近请求 %d ms": "Last request %d ms",
		"等待报价":       "Waiting for quotes", "账户未连接": "Account offline", "账户已认证": "Account authenticated", "最近报价 %s": "Last quote %s",
		"cTrader 账户只在 CTRADER: 品种的图表上交易，CTRADER: 品种也只用 cTrader 账户交易":                          "A cTrader account trades on CTRADER: charts only, and CTRADER: charts trade with a cTrader account only",
		"还没有配置 cTrader：请在「交易所 API」里添加 cTrader 账户（Client ID、Client Secret、Access Token、账户 ID）": "cTrader is not set up: add a cTrader account in Exchange API (Client ID, Client Secret, Access Token, account ID)",
		"撤销 cTrader 订单需要订单号": "Canceling a cTrader order needs its order ID",
		"cTrader 订单号无效":      "Invalid cTrader order ID",
		"cTrader 持仓号无效":      "Invalid cTrader position ID",
		"cTrader 按手数（lots）下单，须符合品种的最小手数和手数步长。": "cTrader orders are in lots and must meet the instrument's minimum volume and volume step.",
		"在 openapi.ctrader.com 的 Applications 里创建应用取得 Client ID 和 Client Secret，用 Playground 取得 Access Token 和 Refresh Token；账户 ID 是 ctidTraderAccountId，一个 cTID 下各经纪商的账户各有自己的 ID。Access Token 约 30 天过期，有 Refresh Token 时会自动续期。配置后 CTRADER: 品种的 K 线和实时报价也用这个账户。": "Create an application in Applications at openapi.ctrader.com for the Client ID and Client Secret, and use the Playground for the Access Token and Refresh Token. The account ID is the ctidTraderAccountId; each broker account under one cTID has its own. The Access Token expires after about 30 days and is renewed with the Refresh Token. CTRADER: charts and live quotes use this account too.",
		"cTrader 账户 ID":       "cTrader account ID",
		"cTrader Open API 应用": "cTrader Open API application",
		"cTrader 连接失败：%s":     "cTrader connection failed: %s",
	} {
		en[zh] = enText
	}
}
