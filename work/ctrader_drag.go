package main

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	mygostyle "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"candle/lang"
	"candle/trading"
)

type realStopDrag struct {
	position trading.Position
	tone     string
	start    float32
	price    float64
}

func stopPriceLabel(p trading.Position, tone string, price float64) string {
	label := strings.ToUpper(tone) + " " + strconv.FormatFloat(price, 'f', -1, 64)
	entry := realValue(p.EntryPrice)
	if p.Units <= 0 || entry <= 0 {
		return label
	}
	delta := price - entry
	if p.Side == "short" {
		delta = -delta
	}
	currency := p.QuoteCurrency
	if currency == "" && strings.EqualFold(p.Symbol, "XAUUSD") {
		currency = "USD"
	}
	if currency == "" {
		return label
	}
	return label + " · " + lang.F("预计毛盈亏 %s %s", lang.Signed(fmt.Sprintf("%+.2f", delta*p.Units)), currency)
}

func (a *application) stopDragError(p trading.Position, tone string, price float64) string {
	mark := realValue(a.displayPosition(p).MarkPrice)
	if mark <= 0 || a.stream != live {
		return lang.T("请等待最新报价后再拖动")
	}
	above := (p.Side == "long") == (tone == "tp")
	if price <= 0 || price == mark || (price > mark) != above {
		if p.Side == "long" {
			return lang.T("多仓止损须低于现价，止盈须高于现价")
		}
		return lang.T("空仓止损须高于现价，止盈须低于现价")
	}
	return ""
}

func (a *application) stopHandle(k palette, p trading.Position, tone string, tagWidth float32) {
	s, owner := &a.realTrade, a.cell
	label, text, col := lang.T("拖动设置止损，松开即提交"), "SL", k.down
	if tone == "tp" {
		label, text, col = lang.T("拖动设置止盈，松开即提交"), "TP", k.up
	}
	key := "drag-" + tone + "-" + p.ID
	width := float32(30)
	if tagWidth > 0 {
		key = "price-" + key
		width = tagWidth
	}
	el := ui.Box().Key(key).Label(label).Tooltip(label).Style(mygostyle.Width(width), mygostyle.Height(22), mygostyle.NoShrink(true), mygostyle.Align(mygostyle.Center), mygostyle.Justify(mygostyle.Center), mygostyle.Cursor(mygostyle.CursorResizeNS))
	if tagWidth == 0 {
		el.Style(mygostyle.Background(col.Alpha(0.12)), mygostyle.Radius(4)).Children(func() { fixedText(span(text, 11, col, 600)).IgnoreInput(true) })
	}
	var drag *realStopDrag
	clear := func() {
		if drag != nil && s.stopDrag == drag {
			s.stopDrag = nil
			owner.repaintData()
		}
		drag = nil
	}
	ui.OnCleanup(clear)
	el.OnPointer(func(ev ui.PointerEvent) {
		a.on(owner, func() {
			switch ev.Kind {
			case ui.PointerPress:
				if ev.Button != 0 || s.Writing || s.Pending != nil || !a.realVisibleHere() || !a.realCanWrite() {
					return
				}
				if p.TrailingStop {
					a.notify(lang.T("请在 cTrader 中修改跟踪止损持仓"), "")
					return
				}
				drag = &realStopDrag{position: p, tone: tone, start: ev.Window.Y}
				s.stopDrag = drag
			case ui.PointerCancel:
				clear()
			case ui.PointerMove, ui.PointerRelease:
				if drag == nil || s.stopDrag != drag {
					return
				}
				if ev.Button != 0 || !a.realVisibleHere() || !slices.Contains(s.Positions, p) || s.Writing {
					clear()
					return
				}
				y := ev.Window.Y - a.bounds.Y
				drag.price = 0
				if math.Abs(float64(ev.Window.Y-drag.start)) >= 3 && y >= 0 && y <= a.plotH && ev.Window.X >= a.bounds.X && ev.Window.X <= a.bounds.X+a.plotW && a.shown.hi > a.shown.lo {
					drag.price = a.roundPrice(a.symbol, a.shown.at(y, a.axis))
				}
				owner.repaintData()
				if ev.Kind == ui.PointerMove {
					return
				}
				price := drag.price
				click := math.Abs(float64(ev.Window.Y-drag.start)) < 3
				clear()
				if click {
					a.editRealStops(p)
					return
				}
				if price <= 0 || !a.realCanWrite() || s.Pending != nil {
					return
				}
				if (tone == "sl" && price == realValue(p.StopLoss)) || (tone == "tp" && price == realValue(p.TakeProfit)) {
					return
				}
				sl, tp := p.StopLoss, p.TakeProfit
				value := strconv.FormatFloat(price, 'f', -1, 64)
				if tone == "sl" {
					sl = value
				} else {
					tp = value
				}
				a.submitRealAction(realAction{Kind: "protect", Identity: s.identity, Position: p, SL: sl, TP: tp, DraggedStop: tone, Covered: a.realCoveredEntries(p)})
				a.publishUI()
			}
		})
	})
}
