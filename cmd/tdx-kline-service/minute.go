package main

import (
	"context"
	"fmt"
	"time"

	"github.com/bensema/gotdx/proto"
)

// 分时端点（GET /api/tdx-minute）：把主站分时协议包成本地 HTTP 接口，供 data-capture 的
// /api/tdx-kline/minute 透传。
//
// 主站分时报文只有「价格 / 均价 / 每分钟成交量」三元组，不带时间，也没有昨收：
//   - 时间按下标还原：沪深京常规交易日 240 点，按分钟结束点标记 09:31 … 11:30 /
//     13:01 … 15:00（与 gotdx webviewer 的 stockMinuteEnd 同口径），跳过午休；
//   - 昨收取未复权日线里分时所属交易日的上一根收盘（除权除息日按除权前价格计算，
//     涨跌幅基准会有偏差）；
//   - 成交量协议原生单位是手，shares 口径按 ×100 换算（逐分钟截断，合计与日线总量
//     可能有几十股级误差）。

// minutePoint 是单个分时采样点。
type minutePoint struct {
	Time   string  `json:"time"`
	Price  float64 `json:"price"`
	Avg    float64 `json:"avg"`
	Volume float64 `json:"volume"`
}

// minuteResp 是分时端点的响应：code 全码、date 分时所属交易日、pre_close 昨收
// （上市首日等没有上一根时为 null）、points 升序采样点（盘中为截至当前的部分序列）。
type minuteResp struct {
	Code     string        `json:"code"`
	Date     string        `json:"date"`
	PreClose *float64      `json:"pre_close"`
	Points   []minutePoint `json:"points"`
}

// minuteQuery 是解析并校验后的分时查询参数。
type minuteQuery struct {
	code    parsedCode
	date    string // "" = 最新交易日
	dateYMD uint32
	lots    bool
}

// minuteSource 是分时取数抽象：复用日线取数（定位最新交易日与昨收），外加当日分时与
// 历史分时两次协议。真实实现为 gotdxSource；测试用内存桩替换。
type minuteSource interface {
	klineSource
	MinuteToday(market uint8, code string) ([]proto.MinuteTimeData, error)
	MinuteHistory(date uint32, market uint8, code string) ([]proto.HistoryMinuteTimeData, error)
}

// minuteService 编排一次分时查询：日线定基准 → 按日期取当日 / 历史分时 → 换算输出。
type minuteService struct {
	ks  *klineService
	src minuteSource
}

func newMinuteService(ks *klineService, src minuteSource) *minuteService {
	return &minuteService{ks: ks, src: src}
}

// preCloseWindowDays 是指定历史日期时向前取日线定昨收的自然日窗口（覆盖春节 / 国庆长假）。
const preCloseWindowDays = 60

// parseMinuteQuery 解析并校验分时查询参数（对应 HTTP query string）。
func parseMinuteQuery(code, date, volumeUnit string, now time.Time) (minuteQuery, error) {
	q := minuteQuery{}
	pc, err := parseCode(code)
	if err != nil {
		return q, &httpError{kind: errInvalidParam, detail: err.Error()}
	}
	q.code = pc
	if date != "" {
		d, err := parseYMDParam(date)
		if err != nil {
			return q, &httpError{kind: errInvalidParam, detail: fmt.Sprintf("date 日期非法: %q（应为 YYYY-MM-DD）", date)}
		}
		if d.ymd() > ymdOf(now.In(beijing)) {
			return q, &httpError{kind: errInvalidParam, detail: fmt.Sprintf("date %s 晚于今天", d.format())}
		}
		q.date, q.dateYMD = d.format(), d.ymd()
	}
	switch volumeUnit {
	case "", "shares":
		q.lots = false
	case "lots":
		q.lots = true
	default:
		return q, &httpError{kind: errInvalidParam, detail: "volume_unit 只能是 shares 或 lots"}
	}
	return q, nil
}

// Handle 执行一次分时查询。
//
// 未给 date（最新模式）：取与 /api/tdx-kline 默认请求同窗口的最近日线（缓存键一致，
// 弹窗先拉过日线时直接命中进程内缓存），末根即最新交易日——末根是今天走当日分时
// （盘中实时），否则走该日的历史分时；昨收 = 倒数第二根收盘。
//
// 给了 date：取该日之前 preCloseWindowDays 内的日线定昨收，再取该日分时。date 为今天时
// 走当日分时（开盘前可能得到空序列，仍返回 200）；历史日期无分时数据返回 404。
func (s *minuteService) Handle(ctx context.Context, q minuteQuery) (minuteResp, error) {
	today := ymdOf(s.ks.now().In(beijing))
	resp := minuteResp{Code: q.code.full, Points: []minutePoint{}}

	if q.dateYMD == 0 {
		rows, _, _, err := s.ks.Handle(ctx, latestKlineQuery(q.code, today))
		if err != nil {
			return minuteResp{}, classifyUpstream(err)
		}
		if len(rows) == 0 {
			return minuteResp{}, &httpError{kind: errNotFound, detail: "代码无日线数据，无法定位分时交易日"}
		}
		last := rows[len(rows)-1]
		date := ymdNumOfUnixMilli(last.Timestamp)
		resp.Date = ymdOfUnixMilli(last.Timestamp)
		if len(rows) >= 2 {
			resp.PreClose = ptr(rows[len(rows)-2].Close)
		}
		live := date == today
		pts, err := s.fetchPoints(ctx, q, date, live)
		if err != nil {
			return minuteResp{}, err
		}
		// 非今天的交易日拿到空序列属异常（历史分时应有全天 240 点）；今天开盘前为空属正常。
		if len(pts) == 0 && !live {
			return minuteResp{}, &httpError{kind: errNotFound, detail: fmt.Sprintf("%s 无分时数据", resp.Date)}
		}
		resp.Points = pts
		return resp, nil
	}

	if q.dateYMD == today {
		// 显式指定今天：日线窗口含今天——今天这根已出现时昨收是倒数第二根，否则是最后一根。
		rows, _, _, err := s.ks.Handle(ctx, latestKlineQuery(q.code, today))
		if err != nil {
			return minuteResp{}, classifyUpstream(err)
		}
		if n := len(rows); n > 0 {
			if ymdNumOfUnixMilli(rows[n-1].Timestamp) == today {
				if n >= 2 {
					resp.PreClose = ptr(rows[n-2].Close)
				}
			} else {
				resp.PreClose = ptr(rows[n-1].Close)
			}
		}
		resp.Date = q.date
		pts, err := s.fetchPoints(ctx, q, today, true)
		if err != nil {
			return minuteResp{}, err
		}
		resp.Points = pts
		return resp, nil
	}

	// 指定历史日期：日线取该日之前的窗口，最后一根收盘即昨收。
	startYMD := ymdAddDays(q.dateYMD, -preCloseWindowDays)
	endYMD := ymdAddDays(q.dateYMD, -1)
	rows, _, _, err := s.ks.Handle(ctx, klineQuery{
		code:        q.code,
		start:       ymdOfUnixMilli(ymdToTime(startYMD).UnixMilli()),
		startYMD:    startYMD,
		end:         ymdOfUnixMilli(ymdToTime(endYMD).UnixMilli()),
		endYMD:      endYMD,
		hasExplicit: true,
		endOfNow:    today,
	})
	if err != nil {
		return minuteResp{}, classifyUpstream(err)
	}
	if len(rows) > 0 {
		resp.PreClose = ptr(rows[len(rows)-1].Close)
	}
	resp.Date = q.date
	pts, err := s.fetchPoints(ctx, q, q.dateYMD, false)
	if err != nil {
		return minuteResp{}, err
	}
	if len(pts) == 0 {
		return minuteResp{}, &httpError{kind: errNotFound, detail: fmt.Sprintf("%s 无分时数据（非交易日 / 停牌）", q.date)}
	}
	resp.Points = pts
	return resp, nil
}

// latestKlineQuery 构造与 /api/tdx-kline 默认请求同窗口的日线查询（未给 start、limit=250）。
func latestKlineQuery(code parsedCode, today uint32) klineQuery {
	return klineQuery{code: code, limit: 250, endOfNow: today}
}

// fetchPoints 按候选市场顺序取分时：主市场有数据即用；全部为空时返回空序列（当日分时
// 开盘前为空属正常，由调用方决定 404 还是 200）。任一市场出错且没有市场给出数据时报错
// （503）；只有一个候选市场时直接报错。
func (s *minuteService) fetchPoints(ctx context.Context, q minuteQuery, date uint32, live bool) ([]minutePoint, error) {
	markets := q.code.candidates()
	var firstErr error
	for _, m := range markets {
		var raw []rawPoint
		fetch := func() ([]rawPoint, error) {
			if live {
				return toRawToday(s.src.MinuteToday(m.Uint8(), q.code.number))
			}
			return toRawHistory(s.src.MinuteHistory(date, m.Uint8(), q.code.number))
		}
		err := s.call(ctx, func(context.Context) error {
			var e error
			raw, e = fetch()
			return e
		})
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			if len(markets) == 1 {
				return nil, err
			}
			continue
		}
		if len(raw) > 0 {
			return buildMinutePoints(raw, q.lots), nil
		}
	}
	if firstErr != nil {
		return nil, firstErr
	}
	return []minutePoint{}, nil
}

// rawPoint 是两种分时应答的公共形态（价格 / 均价 / 手数）。
type rawPoint struct {
	price float64
	avg   float64
	vol   int
}

func toRawToday(list []proto.MinuteTimeData, err error) ([]rawPoint, error) {
	if err != nil {
		return nil, err
	}
	out := make([]rawPoint, len(list))
	for i, p := range list {
		out[i] = rawPoint{price: p.Price, avg: p.Avg, vol: p.Vol}
	}
	return out, nil
}

func toRawHistory(list []proto.HistoryMinuteTimeData, err error) ([]rawPoint, error) {
	if err != nil {
		return nil, err
	}
	out := make([]rawPoint, len(list))
	for i, p := range list {
		out[i] = rawPoint{price: p.Price, avg: p.Avg, vol: p.Vol}
	}
	return out, nil
}

// buildMinutePoints 把原始采样点换算为输出点：时间按下标还原，成交量按 volume_unit 换算
// （协议原生单位是手；shares 口径 ×100）。
func buildMinutePoints(raw []rawPoint, lots bool) []minutePoint {
	out := make([]minutePoint, len(raw))
	for i, p := range raw {
		vol := float64(p.vol)
		if !lots {
			vol *= 100
		}
		out[i] = minutePoint{Time: minuteTime(i), Price: p.price, Avg: p.avg, Volume: vol}
	}
	return out
}

// minuteTime 把采样点下标还原为分钟结束点 HH:mm：0 → 09:31，119 → 11:30，
// 120 → 13:01，239 → 15:00（跳过午休）。
func minuteTime(index int) string {
	m := 9*60 + 31 + index
	if index >= 120 {
		m += 90
	}
	return fmt.Sprintf("%02d:%02d", m/60, m%60)
}

// call 在超时预算与并发许可内执行一次上游调用，失败重试一次（与日线 fetchWithRetry
// 同款：网络抖动重试一次，仍失败归为 503）。
func (s *minuteService) call(ctx context.Context, fn func(ctx context.Context) error) error {
	cctx, cancel := context.WithTimeout(ctx, s.ks.timeout)
	defer cancel()
	// 并发许可复用日线服务的信号量：分时与日线合计不超过 gotdx 连接池大小。
	select {
	case s.ks.sem <- struct{}{}:
	case <-cctx.Done():
		return &httpError{kind: errUpstream, detail: "请求排队超时"}
	}
	defer func() { <-s.ks.sem }()

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		if err := cctx.Err(); err != nil {
			if lastErr != nil {
				return &httpError{kind: errUpstream, detail: fmt.Sprintf("请求超时: %v", lastErr)}
			}
			return &httpError{kind: errUpstream, detail: fmt.Sprintf("请求超时: %v", err)}
		}
		err := fn(cctx)
		if err == nil {
			s.ks.markOK()
			return nil
		}
		lastErr = err
		if attempt == 0 {
			select {
			case <-time.After(s.ks.retryDelay):
			case <-cctx.Done():
				return &httpError{kind: errUpstream, detail: fmt.Sprintf("请求超时: %v", lastErr)}
			}
		}
	}
	return &httpError{kind: errUpstream, detail: fmt.Sprintf("上游分时取数失败: %v", lastErr)}
}

// ymdNumOfUnixMilli 把毫秒时间戳转为 YYYYMMDD 整数（北京时间）。
func ymdNumOfUnixMilli(ms int64) uint32 {
	return ymdOf(time.UnixMilli(ms).In(beijing))
}

func ptr(v float64) *float64 { return &v }
