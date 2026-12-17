package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/bensema/gotdx/proto"
	"github.com/bensema/gotdx/types"
)

// beijing 是北京时间固定时区（UTC+8，无夏令时）。用 FixedZone 而不是 LoadLocation，
// 避免 Windows 服务器上缺 tzdata 时 LoadLocation 失败。
var beijing = time.FixedZone("CST", 8*3600)

// pageLimit 是主站 StockHistoryKLine 单次请求的上限（根）。
const pageLimit = 1000

// 错误分类：handler 据此映射 HTTP 状态码。
var (
	errNotFound     = errors.New("code has no daily bars") // 404
	errUpstream     = errors.New("upstream tdx failure")   // 503
	errInvalidParam = errors.New("invalid param")          // 422
)

// httpError 携带面向调用方的 detail 文案与分类错误（Unwrap 到分类哨兵）。
type httpError struct {
	kind   error
	detail string
}

func (e *httpError) Error() string { return e.detail }
func (e *httpError) Unwrap() error { return e.kind }

// klineRow 是接口输出行，字段与 data-capture format=json 一致。
type klineRow struct {
	Timestamp int64   `json:"timestamp"`
	Open      float64 `json:"open"`
	Close     float64 `json:"close"`
	High      float64 `json:"high"`
	Low       float64 `json:"low"`
	Volume    float64 `json:"volume"`
	Turnover  float64 `json:"turnover"`
}

// klineQuery 是解析并校验后的查询参数。
type klineQuery struct {
	code        parsedCode
	start       string // "" = 未给
	end         string // "" = 未给
	limit       int
	lots        bool
	startYMD    uint32
	endYMD      uint32
	endOfNow    uint32 // 今天（YYYYMMDD，北京时间）
	hasExplicit bool   // 是否给了 start
}

// klineService 持有取数源、缓存与合并器，承担查询编排。
type klineService struct {
	src        klineSource
	now        func() time.Time
	cacheDir   string
	memTTL     time.Duration // 含当日根时的短 TTL（盘中 1 分钟）
	longTTL    time.Duration // 不含当日根时的长 TTL（最长 12 小时）
	timeout    time.Duration // 单请求预算（排队 + 翻页 + 重试）
	retryDelay time.Duration
	sem        chan struct{}
	flights    flightGroup
	mu         sync.Mutex
	mem        map[string]*memEntry
	lastOKAt   time.Time
	staleMu    sync.Mutex
	staleCount int64
}

// memEntry 是缓存的一条合并结果（整段已排序去重的日线，shares 口径 + 元信息）。
type memEntry struct {
	bars    []klineRow
	fetched time.Time
	// expires 是进程内缓存过期时刻（取数时按 cacheTTL 算好；落盘缓存读回的条目不用它）。
	expires time.Time
}

// newKlineService 构造服务；cacheDir 为空时禁用落盘缓存；poolSize 决定取数并发上限
// （HTTP 并发不得超过 gotdx 连接池大小）。
func newKlineService(src klineSource, cacheDir string, poolSize int) *klineService {
	if poolSize <= 0 {
		poolSize = 12
	}
	return &klineService{
		src:        src,
		now:        time.Now,
		cacheDir:   cacheDir,
		memTTL:     1 * time.Minute,
		longTTL:    12 * time.Hour,
		timeout:    10 * time.Second,
		retryDelay: 200 * time.Millisecond,
		sem:        make(chan struct{}, poolSize),
		mem:        make(map[string]*memEntry),
	}
}

// flightGroup 是 singleflight 合并器（同 key 并发只执行一次，其余等待共享结果）。
type flightGroup struct {
	mu sync.Mutex
	m  map[string]*flightCall
}

type flightCall struct {
	wg  sync.WaitGroup
	val any
	err error
}

// Do 按键执行 fn：同 key 在途时等待共享其结果，否则由当前调用执行并广播结果。
func (g *flightGroup) Do(key string, fn func() (any, error)) (any, error) {
	g.mu.Lock()
	if g.m == nil {
		g.m = make(map[string]*flightCall)
	}
	if c, ok := g.m[key]; ok {
		g.mu.Unlock()
		c.wg.Wait()
		return c.val, c.err
	}
	c := &flightCall{}
	c.wg.Add(1)
	g.m[key] = c
	g.mu.Unlock()
	c.val, c.err = fn()
	c.wg.Done()
	g.mu.Lock()
	delete(g.m, key)
	g.mu.Unlock()
	return c.val, c.err
}

// parseQuery 解析并校验查询参数（对应 HTTP query string）。
func parseQuery(code, start, end, limitStr, volumeUnit string, now time.Time) (klineQuery, error) {
	q := klineQuery{endOfNow: ymdOf(now.In(beijing))}
	pc, err := parseCode(code)
	if err != nil {
		return q, &httpError{kind: errInvalidParam, detail: err.Error()}
	}
	q.code = pc
	if limitStr == "" {
		q.limit = 250
	} else {
		n, err := parseIntRange(limitStr, 1, 5000)
		if err != nil {
			return q, &httpError{kind: errInvalidParam, detail: "limit 需为 1~5000 的整数"}
		}
		q.limit = n
	}
	switch volumeUnit {
	case "", "shares":
		q.lots = false
	case "lots":
		q.lots = true
	default:
		return q, &httpError{kind: errInvalidParam, detail: "volume_unit 只能是 shares 或 lots"}
	}
	if start != "" {
		d, err := parseYMDParam(start)
		if err != nil {
			return q, &httpError{kind: errInvalidParam, detail: fmt.Sprintf("start 日期非法: %q（应为 YYYY-MM-DD）", start)}
		}
		q.start, q.startYMD, q.hasExplicit = d.format(), d.ymd(), true
	}
	if end != "" {
		d, err := parseYMDParam(end)
		if err != nil {
			return q, &httpError{kind: errInvalidParam, detail: fmt.Sprintf("end 日期非法: %q（应为 YYYY-MM-DD）", end)}
		}
		q.end, q.endYMD = d.format(), d.ymd()
	}
	if q.hasExplicit && q.end != "" && q.startYMD > q.endYMD {
		return q, &httpError{kind: errInvalidParam, detail: fmt.Sprintf("start %s 晚于 end %s", q.start, q.end)}
	}
	return q, nil
}

// Handle 执行一次 K 线查询，返回输出行；stale=true 表示来自落盘旧缓存。
//
// 流程：查进程内缓存 → singleflight 内查上游（翻页合并）→ 失败时读落盘缓存 → 仍失败 503。
func (s *klineService) Handle(ctx context.Context, q klineQuery) (rows []klineRow, stale bool, staleDate string, err error) {
	// 缓存键：代码 + 实际请求窗口（start|end）。未给 start 时窗口起点由 limit 反推，
	// 因此不同 limit 对应不同键，不会互相串；缓存内容始终是 shares 口径，lots 在出口换算。
	key := cacheKey(q)

	// 1) 进程内缓存命中且未过期：直接裁尾返回。
	if entry := s.cacheGet(key); entry != nil {
		return s.finish(entry.bars, q), false, "", nil
	}

	// 2) singleflight 合并：同 key 只取一次。
	v, ferr := s.flights.Do(key, func() (any, error) {
		if entry := s.cacheGet(key); entry != nil {
			return entry, nil
		}
		bars, ferr := s.fetchWithBudget(ctx, q)
		if ferr != nil {
			return nil, ferr
		}
		now := s.now()
		entry := &memEntry{
			bars:    bars,
			fetched: now,
			expires: now.Add(s.cacheTTL(now, q.endYMD)),
		}
		s.cachePut(key, entry)
		s.markOK()
		s.persist(key, entry)
		return entry, nil
	})
	if ferr == nil {
		entry := v.(*memEntry)
		return s.finish(entry.bars, q), false, "", nil
	}

	// 3) 上游失败：尝试读落盘缓存——先精确匹配本次窗口，再退而求其次用该 code 任意窗口
	//    的缓存（finish 会按窗口过滤，宽条目回放也是安全的）。窗口内无行时不冒充「无数据」，
	//    继续报 503。
	for _, entry := range []*memEntry{s.loadPersisted(key), s.loadPersistedForCode(q.code.full)} {
		if entry == nil || len(entry.bars) == 0 {
			continue
		}
		staleRows := s.finish(entry.bars, q)
		if len(staleRows) == 0 {
			continue
		}
		s.serveStale()
		last := ymdOfUnixMilli(staleRows[len(staleRows)-1].Timestamp)
		return staleRows, true, last, nil
	}
	return nil, false, "", ferr
}

// cacheKey 生成查询窗口的缓存键：代码 + 生效窗口（YYYYMMDD 起止）。
func cacheKey(q klineQuery) string {
	end := q.endYMD
	if end == 0 {
		end = q.endOfNow
	}
	start := q.startYMD
	if !q.hasExplicit {
		start = estimateStart(end, q.limit)
	}
	// 推断输入（纯数字）与显式全码的语义不同（前者允许回退探测其余市场），必须分开缓存。
	kind := "full"
	if q.code.inferred {
		kind = "inferred"
	}
	return fmt.Sprintf("%s|%s|%d|%d", q.code.full, kind, start, end)
}

// finish 按请求窗口过滤、按 volume_unit 换算并裁尾 limit，输出最终行。
//
// 过滤窗口使落盘缓存的回退与回放都是安全的（缓存条目可能覆盖比本次请求更宽的区间）。
func (s *klineService) finish(bars []klineRow, q klineQuery) []klineRow {
	var startMs, endMs int64
	if q.startYMD != 0 {
		startMs = ymdToTime(q.startYMD).UnixMilli()
	}
	if q.endYMD != 0 {
		endMs = ymdToTime(q.endYMD).UnixMilli()
	}
	out := make([]klineRow, 0, len(bars))
	for _, r := range bars {
		if q.startYMD != 0 && r.Timestamp < startMs {
			continue
		}
		if q.endYMD != 0 && r.Timestamp > endMs {
			continue
		}
		if q.lots {
			r.Volume = r.Volume / 1000.0
		}
		out = append(out, r)
	}
	// 带 start 时不过滤行数（DC 口径：可能返回 8000+ 根）；未给 start 时裁尾部 limit 根。
	if !q.hasExplicit && len(out) > q.limit {
		out = out[len(out)-q.limit:]
	}
	return out
}

// cacheTTL 决定一次成功取数结果的进程内缓存时长。
//
// 不能只看「结果里有没有当日根」：竞价前（约 09:15 前）当日根尚未出现，若按
// 「不含当日根 → 长 TTL」缓存，会把末根是昨日的结果缓存 12 小时，整天看不到
// 当天新根；反过来收盘后当日根已定型，若因「含当日根 → 1 分钟」一直重取，
// 盘后每个窗口每分钟都会打一次上游。因此按窗口与时间判断：
//
//   - 请求窗口结束日早于今天（历史区间）：数据不会变，长 TTL；
//   - 窗口覆盖到今天：工作日 00:00–16:00 一律短 TTL（竞价前、盘中、盘后定价
//     交易 15:05~15:30 数值都可能变）；工作日 16:00 后与周末视为已定型，长 TTL。
//
// 注：未接入交易日历，工作日节假日按短 TTL 保守处理（只影响请求频率，不影响
// 正确性）。16:00 阈值按「收盘后采样到 16:00」的保守口径取，后续实测确认当日
// 终值稳定时间后可收紧。
func (s *klineService) cacheTTL(fetched time.Time, endYMD uint32) time.Duration {
	local := fetched.In(beijing)
	today := ymdOf(local)
	if endYMD != 0 && endYMD < today {
		return s.longTTL
	}
	wd := local.Weekday()
	if wd == time.Saturday || wd == time.Sunday {
		return s.longTTL
	}
	if local.Hour() < 16 {
		return s.memTTL
	}
	return s.longTTL
}

// cacheGet 返回未过期的进程内缓存条目。
func (s *klineService) cacheGet(key string) *memEntry {
	s.mu.Lock()
	e := s.mem[key]
	s.mu.Unlock()
	if e == nil || s.now().After(e.expires) {
		return nil
	}
	return e
}

func (s *klineService) cachePut(key string, e *memEntry) {
	s.mu.Lock()
	s.mem[key] = e
	s.mu.Unlock()
}

func (s *klineService) markOK() {
	s.mu.Lock()
	s.lastOKAt = s.now()
	s.mu.Unlock()
}

func (s *klineService) serveStale() {
	s.staleMu.Lock()
	s.staleCount++
	s.staleMu.Unlock()
}

// stats 返回 /health 用的统计。
func (s *klineService) stats() (lastOK time.Time, staleServed int64) {
	s.mu.Lock()
	lastOK = s.lastOKAt
	s.mu.Unlock()
	s.staleMu.Lock()
	staleServed = s.staleCount
	s.staleMu.Unlock()
	return
}

// fetchWithBudget 在超时预算内执行翻页取数（含重试与并发许可）。
func (s *klineService) fetchWithBudget(ctx context.Context, q klineQuery) ([]klineRow, error) {
	// context 的 Deadline 覆盖整个请求：排队 + 翻页 + 重试。
	cctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	// 并发许可（≤ poolSize）：等待也计入预算。
	select {
	case s.sem <- struct{}{}:
	case <-cctx.Done():
		return nil, &httpError{kind: errUpstream, detail: "请求排队超时"}
	}
	defer func() { <-s.sem }()

	bars, err := s.fetchWithRetry(cctx, q)
	if err != nil {
		return nil, classifyUpstream(err)
	}
	// 未给 start 且返回不足 limit 根时，可能是估算窗口不够长（长期停牌等）——向前放宽一次。
	if !q.hasExplicit && len(bars) < q.limit && len(bars) > 0 {
		if wide, werr := s.widenAndRefetch(cctx, q, bars); werr == nil {
			bars = wide
		}
	}
	return buildRows(bars), nil
}

// classifyUpstream 把取数错误归类为 404 / 503。
func classifyUpstream(err error) error {
	if errors.Is(err, errNotFound) {
		return &httpError{kind: errNotFound, detail: "代码无日线数据"}
	}
	var he *httpError
	if errors.As(err, &he) {
		return he
	}
	return &httpError{kind: errUpstream, detail: err.Error()}
}

// fetchWithRetry 执行一次完整取数（翻页），失败重试一次。
func (s *klineService) fetchWithRetry(ctx context.Context, q klineQuery) ([]proto.HistoryKLineBar, error) {
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return nil, fmt.Errorf("请求超时: %w", lastErr)
			}
			return nil, fmt.Errorf("请求超时: %w", err)
		}
		bars, err := s.fetchBars(ctx, q)
		if err == nil {
			return bars, nil
		}
		lastErr = err
		if errors.Is(err, errNotFound) {
			return nil, err // 无此代码不重试
		}
		if attempt == 0 {
			select {
			case <-time.After(s.retryDelay):
			case <-ctx.Done():
				return nil, fmt.Errorf("请求超时: %w", lastErr)
			}
		}
	}
	return nil, lastErr
}

// fetchBars 按查询窗口对候选市场做正向翻页，合并升序去重后返回。
//
// 显式 start：从 start 到 end（或今天）；未给 start：从按 limit 反推的窗口起点起翻页，
// 返回整段（裁尾 limit 在 finish 完成）。
func (s *klineService) fetchBars(ctx context.Context, q klineQuery) ([]proto.HistoryKLineBar, error) {
	end := q.endYMD
	if end == 0 {
		end = q.endOfNow
	}
	start := q.startYMD
	if !q.hasExplicit {
		start = estimateStart(end, q.limit)
	}
	if start > end {
		// 显式 start 晚于今天：旧接口对存在代码返回空表（200 []），对不存在代码返回 404。
		hasAny, perr := s.probeHasAnyHistory(ctx, q)
		if perr != nil {
			return nil, perr
		}
		if !hasAny {
			return nil, errNotFound
		}
		return []proto.HistoryKLineBar{}, nil
	}
	return s.fetchWindow(ctx, q, start, end)
}

// fetchWindow 在 [start, end] 窗口内按候选市场顺序取数：主市场有数据即用；全部为空时
// 追加一次全历史探测区分「区间无交易日」（200 []）与「代码无任何历史」（404）。
//
// 只有纯数字推断输入才回退其余市场（q.code.candidates 已按此规则给出列表）；显式全码
// 只查给定市场。
func (s *klineService) fetchWindow(ctx context.Context, q klineQuery, start, end uint32) ([]proto.HistoryKLineBar, error) {
	markets := q.code.candidates()
	var firstErr error
	for _, m := range markets {
		bars, err := s.paginate(ctx, m, q.code.number, start, end)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			// 只有一个候选市场时直接报错；多个候选时继续试其余市场。
			if len(markets) == 1 {
				return nil, err
			}
			continue
		}
		if len(bars) > 0 {
			return bars, nil
		}
	}
	if firstErr != nil {
		return nil, firstErr
	}
	// 所有候选市场区间内均为 0 根：区分「区间无交易日」与「代码无任何历史」。
	hasAny, perr := s.probeHasAnyHistory(ctx, q)
	if perr != nil {
		return nil, perr
	}
	if !hasAny {
		return nil, errNotFound
	}
	return []proto.HistoryKLineBar{}, nil
}

// probeHasAnyHistory 在请求区间为空时，按候选市场追加一次全历史探测（19900101~今天）：
// 任一市场有数据说明代码存在（区间内只是没有交易日）；全部为空返回 false。
func (s *klineService) probeHasAnyHistory(ctx context.Context, q klineQuery) (bool, error) {
	var firstErr error
	for _, m := range q.code.candidates() {
		if err := ctx.Err(); err != nil {
			if firstErr != nil {
				return false, fmt.Errorf("探测超时: %w", firstErr)
			}
			return false, fmt.Errorf("探测超时: %w", err)
		}
		bars, err := s.src.HistoryDaily(m.Uint8(), q.code.number, 19900101, q.endOfNow)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("上游探测失败: %w", err)
			}
			continue
		}
		if len(bars) > 0 {
			return true, nil
		}
	}
	if firstErr != nil {
		return false, firstErr
	}
	return false, nil
}

// widenAndRefetch 在「未给 start 且返回不足 limit 根」时把窗口起点放宽到 1990-01-01 重取一次。
//
// 仅当已取结果的首根贴近估算起点（窗口边界切到了数据）时才放宽，避免对上市不久、
// 全历史本来就不足 limit 根的代码做无谓重取。
func (s *klineService) widenAndRefetch(ctx context.Context, q klineQuery, bars []proto.HistoryKLineBar) ([]proto.HistoryKLineBar, error) {
	end := q.endYMD
	if end == 0 {
		end = q.endOfNow
	}
	start := estimateStart(end, q.limit)
	if len(bars) == 0 || bars[0].DateNum > ymdAddDays(start, 15) {
		return bars, nil
	}
	wide, err := s.fetchWindow(ctx, q, 19900101, end)
	if err != nil {
		return bars, err
	}
	if len(wide) < len(bars) {
		return bars, nil
	}
	return wide, nil
}

// paginate 从 start 正向翻页取数，直到某页不足 pageLimit 根或越过 end。
//
// 服务端对超长区间只返回区间内最早的 pageLimit 根，所以必须循环翻页；下一页起点为
// 上一页 lastDate + 1（闭区间，天然不重叠）。
func (s *klineService) paginate(ctx context.Context, market types.Market, number string, start, end uint32) ([]proto.HistoryKLineBar, error) {
	bars := make([]proto.HistoryKLineBar, 0, pageLimit)
	cur := start
	for pages := 0; pages < 64; pages++ {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("翻页超时: %w", err)
		}
		page, err := s.src.HistoryDaily(market.Uint8(), number, cur, end)
		if err != nil {
			return nil, fmt.Errorf("上游取数失败: %w", err)
		}
		bars = append(bars, page...)
		if len(page) < pageLimit {
			break
		}
		last := page[len(page)-1].DateNum
		if last >= end {
			break
		}
		next := ymdNextDay(last)
		if next <= cur {
			// 防御：日期未推进（异常响应），避免死循环。
			break
		}
		cur = next
		if cur > end {
			break
		}
	}
	return dedupeSort(bars), nil
}

// estimateStart 按 limit 反推日历起点：limit×1.6 + 60 天（含节假日与周末余量）。
func estimateStart(end uint32, limit int) uint32 {
	days := limit*16/10 + 60
	return ymdOf(ymdToTime(end).AddDate(0, 0, -days))
}

// buildRows 把 gotdx 的日线转为输出行（shares 口径），过滤非法日期，按日期升序去重
// （同一日期出现多次时保留后出现的一条，与旧 reader 的清洗口径一致）。
func buildRows(bars []proto.HistoryKLineBar) []klineRow {
	byDate := make(map[uint32]klineRow, len(bars))
	for _, b := range bars {
		if !validYMD(b.DateNum) {
			continue
		}
		byDate[b.DateNum] = klineRow{
			Timestamp: ymdToTime(b.DateNum).UnixMilli(),
			Open:      b.Open,
			Close:     b.Close,
			High:      b.High,
			Low:       b.Low,
			Volume:    float64(b.Vol),
			Turnover:  b.Amount,
		}
	}
	out := make([]klineRow, 0, len(byDate))
	for _, r := range byDate {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Timestamp < out[j].Timestamp })
	return out
}

// dedupeSort 按日期升序去重（保留后出现的一条）。
func dedupeSort(bars []proto.HistoryKLineBar) []proto.HistoryKLineBar {
	if len(bars) <= 1 {
		return bars
	}
	sort.SliceStable(bars, func(i, j int) bool { return bars[i].DateNum < bars[j].DateNum })
	out := bars[:1]
	for i := 1; i < len(bars); i++ {
		if bars[i].DateNum == out[len(out)-1].DateNum {
			out[len(out)-1] = bars[i]
			continue
		}
		out = append(out, bars[i])
	}
	return out
}

// --- 落盘缓存：按 key 存 {key, fetched, bars} 的 JSON 文件 ---

func (s *klineService) persistPath(key string) string {
	return filepath.Join(s.cacheDir, safeKey(key)+".json")
}

type persistedEntry struct {
	Key     string     `json:"key"`
	Fetched time.Time  `json:"fetched"`
	Bars    []klineRow `json:"bars"`
}

func (s *klineService) persist(key string, e *memEntry) {
	if s.cacheDir == "" {
		return
	}
	data, err := json.Marshal(persistedEntry{Key: key, Fetched: e.fetched, Bars: e.bars})
	if err != nil {
		return
	}
	if err := os.MkdirAll(s.cacheDir, 0o755); err != nil {
		return
	}
	// 原子写：先写临时文件再重命名。
	tmp := s.persistPath(key) + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return
	}
	_ = os.Rename(tmp, s.persistPath(key))
}

func (s *klineService) loadPersisted(key string) *memEntry {
	if s.cacheDir == "" {
		return nil
	}
	data, err := os.ReadFile(s.persistPath(key))
	if err != nil {
		return nil
	}
	var p persistedEntry
	if err := json.Unmarshal(data, &p); err != nil {
		return nil
	}
	return &memEntry{bars: p.Bars, fetched: p.Fetched}
}

// loadPersistedForCode 在该 code 的所有落盘缓存条目中挑覆盖最宽（根数最多）的一条。
func (s *klineService) loadPersistedForCode(fullCode string) *memEntry {
	if s.cacheDir == "" {
		return nil
	}
	entries, err := os.ReadDir(s.cacheDir)
	if err != nil {
		return nil
	}
	prefix := safeKey(fullCode) + "_"
	var best *memEntry
	for _, de := range entries {
		name := de.Name()
		if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(s.cacheDir, name))
		if err != nil {
			continue
		}
		var p persistedEntry
		if err := json.Unmarshal(data, &p); err != nil {
			continue
		}
		if best == nil || len(p.Bars) > len(best.bars) {
			best = &memEntry{bars: p.Bars, fetched: p.Fetched}
		}
	}
	return best
}

// --- 日期工具 ---

// ymdOf 把 time 转为 YYYYMMDD 整数。
func ymdOf(t time.Time) uint32 {
	return uint32(t.Year()*10000 + int(t.Month())*100 + t.Day())
}

// ymdToTime 把 YYYYMMDD 转为北京时间当日零点。
func ymdToTime(ymd uint32) time.Time {
	y, m, d := int(ymd/10000), int(ymd/100%100), int(ymd%100)
	return time.Date(y, time.Month(m), d, 0, 0, 0, 0, beijing)
}

// ymdOfUnixMilli 把毫秒时间戳转回 YYYY-MM-DD（按北京时间）。
func ymdOfUnixMilli(ms int64) string {
	t := time.UnixMilli(ms).In(beijing)
	return fmt.Sprintf("%04d-%02d-%02d", t.Year(), int(t.Month()), t.Day())
}

// ymdNextDay 返回 YYYYMMDD 的下一天。
func ymdNextDay(ymd uint32) uint32 {
	return ymdOf(ymdToTime(ymd).AddDate(0, 0, 1))
}

// ymdAddDays 返回 YYYYMMDD 加减若干日历天后的日期。
func ymdAddDays(ymd uint32, days int) uint32 {
	return ymdOf(ymdToTime(ymd).AddDate(0, 0, days))
}

// validYMD 判断 YYYYMMDD 是否在合法交易日区间（19900101 ~ 21001231）且为真实日期。
func validYMD(v uint32) bool {
	if v < 19900101 || v > 21001231 {
		return false
	}
	y, m, d := int(v/10000), int(v/100%100), int(v%100)
	if m < 1 || m > 12 || d < 1 || d > 31 {
		return false
	}
	t := time.Date(y, time.Month(m), d, 0, 0, 0, 0, beijing)
	return ymdOf(t) == v
}

// ymdParam 是解析后的日期参数。
type ymdParam struct {
	y, m, d int
}

func (p ymdParam) ymd() uint32    { return uint32(p.y*10000 + p.m*100 + p.d) }
func (p ymdParam) format() string { return fmt.Sprintf("%04d-%02d-%02d", p.y, p.m, p.d) }

// parseYMDParam 解析 YYYY-MM-DD（也接受 YYYYMMDD），校验日期真实存在。
func parseYMDParam(s string) (ymdParam, error) {
	s = strings.TrimSpace(s)
	var y, m, d int
	if strings.Contains(s, "-") {
		if _, err := fmt.Sscanf(s, "%d-%d-%d", &y, &m, &d); err != nil {
			return ymdParam{}, err
		}
	} else {
		if len(s) != 8 || !isDigits(s) {
			return ymdParam{}, fmt.Errorf("bad date")
		}
		v := 0
		for _, c := range s {
			v = v*10 + int(c-'0')
		}
		y, m, d = v/10000, v%10000/100, v%100
	}
	if y < 1990 || y > 2100 || m < 1 || m > 12 || d < 1 || d > 31 {
		return ymdParam{}, fmt.Errorf("date out of range")
	}
	t := time.Date(y, time.Month(m), d, 0, 0, 0, 0, beijing)
	if t.Year() != y || int(t.Month()) != m || t.Day() != d {
		return ymdParam{}, fmt.Errorf("invalid date")
	}
	return ymdParam{y: y, m: m, d: d}, nil
}

// parseIntRange 解析整数并校验范围。
func parseIntRange(s string, lo, hi int) (int, error) {
	s = strings.TrimSpace(s)
	if s == "" || !isDigits(s) {
		return 0, fmt.Errorf("not an integer")
	}
	n := 0
	for _, c := range s {
		n = n*10 + int(c-'0')
		if n > hi {
			return 0, fmt.Errorf("out of range")
		}
	}
	if n < lo {
		return 0, fmt.Errorf("out of range")
	}
	return n, nil
}

// safeKey 把缓存键转为安全的文件名（非字母数字替换为下划线）。
func safeKey(key string) string {
	var b strings.Builder
	for _, c := range key {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
			b.WriteRune(c)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}
