package lang

// Texts of the MetaTrader 5 market data.
func init() {
	for zh, enText := range map[string]string{
		"MT5 实盘仅支持手动确认下单":     "Live MT5 orders require manual confirmation.",
		"MT5 账户只能交易 MT5 图表品种": "MT5 accounts and charts must be used together.",
		"MT5 账户 ID": "MT5 account ID",
		"交易密码":      "Trading password",
		"Bybit-Live-2 实盘。请输入 MT5 交易密码，行情只读密码不能下单。": "Live Bybit-Live-2 account. Enter the MT5 trading password. Investor passwords cannot place orders.",
		"MT5 数量按手填写。": "Enter MT5 volume in lots.",
		"未找到 Bybit-Live-2 只读凭据，请先在 Windows 上运行 Live2 设置程序": "Bybit-Live-2 credentials missing. Run Live2 setup on Windows first.",
		"MT5 里没有品种：请先登录账户":                                 "MT5 has no symbols: log in to an account first",
		"正在连接 MT5…": "Connecting to MT5…",
		"设置教程":      "Setup guide",
	} {
		en[zh] = enText
	}
}
