package main

import (
	"fmt"
	"strings"

	"github.com/bensema/gotdx/types"
)

// marketSpec 描述一个可选市场及其两位小写前缀（sh / sz / bj）。
type marketSpec struct {
	market types.Market
	prefix string
}

// knownMarkets 是日线接口支持的三个市场，按探测顺序排列。
var knownMarkets = []marketSpec{
	{types.MarketSH, "sh"},
	{types.MarketSZ, "sz"},
	{types.MarketBJ, "bj"},
}

// parsedCode 是归一化后的证券代码：两位小写市场前缀 + 六位数字，market 为对应的协议市场编号。
type parsedCode struct {
	full     string       // 全码，如 sh600000
	number   string       // 六位数字部分
	market   types.Market // 主市场（全码输入为显式市场；纯数字输入为推断市场）
	inferred bool         // true = 输入为 6 位纯数字，market 由前缀推断（允许回退探测其余市场）
}

// parseCode 把用户输入的代码归一为全码并推断主市场。
//
// 接受 sh600000 / sz000001 / bj920001 全码与 6 位纯数字（大小写不敏感）；非法输入返回错误
// （调用方映射为 422）。6 位纯数字按 data-capture 旧 reader._MARKET_BY_PREFIX 推断市场
// （6/9/5 → SH，0/1/2/3 → SZ，4/8 → BJ），并前置一条 92 → BJ；推断为空时按 knownMarkets
// 顺序探测其余市场（见 candidates）。
func parseCode(raw string) (parsedCode, error) {
	raw = strings.ToUpper(strings.TrimSpace(raw))
	if raw == "" {
		return parsedCode{}, fmt.Errorf("代码不能为空")
	}
	head := strings.ToLower(raw[:min(2, len(raw))])
	for _, m := range knownMarkets {
		if head == m.prefix {
			number := raw[2:]
			if !isDigits(number) || len(number) != 6 {
				return parsedCode{}, fmt.Errorf("代码 %q 的数字部分必须是 6 位", raw)
			}
			return parsedCode{full: m.prefix + number, number: number, market: m.market}, nil
		}
	}
	if !isDigits(raw) || len(raw) != 6 {
		return parsedCode{}, fmt.Errorf("无法解析的代码: %q", raw)
	}
	main, ok := inferMarket(raw)
	if !ok {
		return parsedCode{}, fmt.Errorf("无法从 %q 推断市场，请写成全码（如 sh000001 / sz000001 / bj920001）", raw)
	}
	prefix := ""
	for _, m := range knownMarkets {
		if m.market == main {
			prefix = m.prefix
		}
	}
	return parsedCode{full: prefix + raw, number: raw, market: main, inferred: true}, nil
}

// inferMarket 按 6 位纯数字前缀推断主市场；与 data-capture 旧 reader._MARKET_BY_PREFIX 一致，
// 只额外把 92 段归入北交所（旧表把 9 都归沪）。返回第二个值为 false 表示无法推断。
func inferMarket(number string) (types.Market, bool) {
	switch {
	case strings.HasPrefix(number, "92"):
		return types.MarketBJ, true
	case strings.HasPrefix(number, "6"), strings.HasPrefix(number, "9"), strings.HasPrefix(number, "5"):
		return types.MarketSH, true
	case strings.HasPrefix(number, "0"), strings.HasPrefix(number, "1"),
		strings.HasPrefix(number, "2"), strings.HasPrefix(number, "3"):
		return types.MarketSZ, true
	case strings.HasPrefix(number, "4"), strings.HasPrefix(number, "8"):
		return types.MarketBJ, true
	}
	return 0, false
}

// candidates 返回需要尝试的市场顺序：主市场在前，其余两个市场随后（仅当纯数字推断输入时才
// 回退探测其余市场；全码输入按给定市场处理，不回退）。
func (p parsedCode) candidates() []types.Market {
	if !p.inferred {
		return []types.Market{p.market}
	}
	out := make([]types.Market, 0, len(knownMarkets))
	out = append(out, p.market)
	for _, m := range knownMarkets {
		if m.market != p.market {
			out = append(out, m.market)
		}
	}
	return out
}

// isDigits 判断字符串是否全部为 ASCII 数字（空串返回 false）。
func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}
