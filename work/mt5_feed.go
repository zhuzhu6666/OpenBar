package main

import (
	"context"
	"slices"
	"time"

	mygostyle "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"candle/lang"
	"candle/market"
)

type mt5Source interface {
	market.Feed
	List(context.Context) ([]market.Instrument, error)
}

func (a *application) mt5Feed() mt5Source {
	if a.mt5Source != nil {
		return a.mt5Source
	}
	return market.MT5{}
}
func (a *application) wantsMT5() bool {
	return a.set.SearchExchange == "MT5" || slices.ContainsFunc(a.quotedSymbols(), market.IsMT5)
}

func (a *application) loadMT5() {
	if a.mt5Loading || !a.wantsMT5() {
		return
	}
	feed := a.mt5Feed()
	a.mt5Loading, a.mt5Err = true, ""
	a.spawn(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		list, err := feed.List(ctx)
		cancel()
		a.post(func() {
			defer a.publishUI()
			a.mt5Loading = false
			if err != nil {
				a.mt5Err = shorten(errText(err), 160)
				return
			}
			if slices.Equal(list, a.mt5List) {
				return
			}
			byID := make(map[string]int, len(list))
			for i, in := range list {
				byID[in.ID] = i
			}
			a.mt5List, a.mt5ByID = list, byID
			a.searchGen++
		})
	})
}

// mt5Note says, with MT5 picked in the search, that its symbols are on their
// way or why they did not come.
func (a *application) mt5Note(t *ui.Theme) {
	ui.Column().Style(mygostyle.Padding(4, 28, 12, 28), mygostyle.Gap(8)).Children(func() {
		if a.mt5Err == "" {
			ui.Text(lang.T("正在连接 MT5…")).Style(mygostyle.FontSize(12), mygostyle.TextColor(t.TextMuted))
			return
		}
		ui.Text(a.mt5Err).Style(mygostyle.FontSize(12), mygostyle.TextColor(t.TextMuted))
		ui.Row().Style(mygostyle.Gap(12), mygostyle.Align(mygostyle.Center)).Children(func() {
			ui.Button(lang.T("重试")).OnClick(func() {
				a.loadMT5()
				a.publishUI()
			})
		})
	})
}
