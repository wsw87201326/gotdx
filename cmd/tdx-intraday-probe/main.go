// Command tdx-intraday-probe 是当日根实测探针（2026-12-17 验收清单第 5 项）。
//
// 直连通达信行情站（不经过 sidecar，避免 sidecar 缓存干扰观测），对一组样例
// 代码取最近若干天的日线并输出 JSON 行：当日根是否出现、OHLCV 是多少。用于
// 盘中（10:00）、收盘后（15:00~16:00 每 5 分钟）与次日复核三次采样对比。
//
// 用法：
//
//	tdx-intraday-probe.exe -out C:\gotdx\intraday-probe.jsonl
//	tdx-intraday-probe.exe -codes sz000001,sh600000 -days 10
//
// 默认样例：sz000001（主板）、sh600000（主板）、sz300750（创业板）、
// sh688981（科创板）、sh510300（ETF）、bj920001（北交所）。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/bensema/gotdx"
	"github.com/bensema/gotdx/proto"
	"github.com/bensema/gotdx/types"
)

// beijing 是北京时间固定时区（与 sidecar 口径一致，不依赖 Windows 时区库）。
var beijing = time.FixedZone("CST", 8*3600)

// defaultCodes 是验收清单第 5 项的六个样例（覆盖主板 / 创业板 / 科创板 / ETF / 北交所）。
const defaultCodes = "sz000001,sh600000,sz300750,sh688981,sh510300,bj920001"

// barOut 是输出 JSON 的单根 K 线。
type barOut struct {
	Date   string  `json:"date"`
	Open   float64 `json:"open"`
	High   float64 `json:"high"`
	Low    float64 `json:"low"`
	Close  float64 `json:"close"`
	Vol    uint64  `json:"vol"`
	Amount float64 `json:"amount"`
}

// probeRecord 是一次采样中单个代码的结果。
type probeRecord struct {
	At       string   `json:"at"`
	Date     string   `json:"date"` // 采样当天（北京时间 YYYY-MM-DD）
	Code     string   `json:"code"`
	HasToday bool     `json:"has_today"`
	Today    *barOut  `json:"today,omitempty"`
	Last     *barOut  `json:"last,omitempty"`
	Bars     []barOut `json:"bars"`
	Error    string   `json:"error,omitempty"`
}

// parseCode 把全码（sh600000）拆成市场编号与 6 位数字。
func parseCode(full string) (uint8, string, error) {
	s := strings.ToLower(strings.TrimSpace(full))
	if len(s) != 8 {
		return 0, "", fmt.Errorf("代码 %q 需为 8 位全码（如 sz000001）", full)
	}
	number := s[2:]
	for _, c := range number {
		if c < '0' || c > '9' {
			return 0, "", fmt.Errorf("代码 %q 的数字部分非法", full)
		}
	}
	switch s[:2] {
	case "sh":
		return types.MarketSH.Uint8(), number, nil
	case "sz":
		return types.MarketSZ.Uint8(), number, nil
	case "bj":
		return types.MarketBJ.Uint8(), number, nil
	default:
		return 0, "", fmt.Errorf("代码 %q 市场前缀非法（应 sh/sz/bj）", full)
	}
}

// ymd 把时间格式化为 YYYYMMDD（北京时间）。
func ymd(t time.Time) uint32 {
	t = t.In(beijing)
	return uint32(t.Year()*10000 + int(t.Month())*100 + t.Day())
}

// dateStr 把 YYYYMMDD 格式化为 YYYY-MM-DD。
func dateStr(d uint32) string {
	return fmt.Sprintf("%04d-%02d-%02d", d/10000, (d%10000)/100, d%100)
}

// toBarOut 把 gotdx 原始 K 线转成输出结构。
func toBarOut(b proto.HistoryKLineBar) barOut {
	return barOut{
		Date:   dateStr(b.DateNum),
		Open:   b.Open,
		High:   b.High,
		Low:    b.Low,
		Close:  b.Close,
		Vol:    b.Vol,
		Amount: b.Amount,
	}
}

func main() {
	codesFlag := flag.String("codes", defaultCodes, "逗号分隔的 8 位全码清单")
	days := flag.Int("days", 10, "向前取多少个自然日（含今天）")
	outPath := flag.String("out", "", "JSONL 追加写入的文件路径（留空只打印到 stdout）")
	timeout := flag.Int("timeout", 3, "单次请求超时（秒）")
	flag.Parse()

	now := time.Now().In(beijing)
	today := ymd(now)
	startTime := now.AddDate(0, 0, -(*days - 1))
	start := ymd(startTime)

	client := gotdx.New(
		gotdx.WithPoolSize(4),
		gotdx.WithTimeoutSec(*timeout),
		gotdx.WithEmptyNodeSwitchDisabled(true),
	)
	defer client.Disconnect()
	if _, err := client.Connect(); err != nil {
		fmt.Fprintf(os.Stderr, "连接行情站失败: %v\n", err)
		os.Exit(1)
	}

	var outFile *os.File
	if *outPath != "" {
		f, err := os.OpenFile(*outPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			fmt.Fprintf(os.Stderr, "打开输出文件失败: %v\n", err)
			os.Exit(1)
		}
		defer f.Close()
		outFile = f
	}

	at := now.Format(time.RFC3339)
	for _, raw := range strings.Split(*codesFlag, ",") {
		code := strings.TrimSpace(raw)
		if code == "" {
			continue
		}
		rec := probeRecord{At: at, Date: dateStr(today), Code: code, Bars: []barOut{}}
		market, number, err := parseCode(code)
		if err != nil {
			rec.Error = err.Error()
		} else {
			bars, qerr := client.StockHistoryKLine(market, number, types.KLINE_TYPE_DAILY, start, today, 0)
			if qerr != nil {
				rec.Error = qerr.Error()
			} else {
				for _, b := range bars {
					if b.DateNum == 0 {
						continue
					}
					rec.Bars = append(rec.Bars, toBarOut(b))
				}
				sort.Slice(rec.Bars, func(i, j int) bool { return rec.Bars[i].Date < rec.Bars[j].Date })
				if n := len(rec.Bars); n > 0 {
					last := rec.Bars[n-1]
					rec.Last = &last
					if last.Date == rec.Date {
						rec.HasToday = true
						todayBar := last
						rec.Today = &todayBar
					}
				}
			}
		}

		line, _ := json.Marshal(rec)
		fmt.Println(string(line))
		if outFile != nil {
			_, _ = outFile.Write(append(line, '\n'))
		}
	}
}
