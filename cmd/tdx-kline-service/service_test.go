package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bensema/gotdx/proto"
	"github.com/bensema/gotdx/types"
)

// fakeSource 是 klineSource 的内存桩：hold 存每个市场代码的全部日线（升序），
// 按页返回区间内最早的 pageLimit 根（模拟服务端语义）；fail 控制错误；calls 记录调用。
type fakeSource struct {
	mu       sync.Mutex
	hold     map[string][]proto.HistoryKLineBar // key: "sh600000"
	fail     error
	failOnce int // >0 时前 failOnce 次调用返回 fail
	calls    int
	extra    int // 延迟注入：每次调用 sleep 的毫秒数
}

func newFakeSource() *fakeSource {
	return &fakeSource{hold: make(map[string][]proto.HistoryKLineBar)}
}

func (f *fakeSource) put(full string, bars ...proto.HistoryKLineBar) {
	f.mu.Lock()
	f.hold[full] = bars
	f.mu.Unlock()
}

func (f *fakeSource) key(market uint8, code string) string {
	return map[uint8]string{0: "sz", 1: "sh", 2: "bj"}[market] + code
}

// HistoryDaily 返回 [startDate, endDate] 闭区间内最早的至多 pageLimit 根（模拟主站）。
func (f *fakeSource) HistoryDaily(market uint8, code string, startDate, endDate uint32) ([]proto.HistoryKLineBar, error) {
	if f.extra > 0 {
		time.Sleep(time.Duration(f.extra) * time.Millisecond)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.fail != nil {
		if f.failOnce == 0 || f.calls <= f.failOnce {
			return nil, f.fail
		}
	}
	bars := f.hold[f.key(market, code)]
	var out []proto.HistoryKLineBar
	for _, b := range bars {
		if b.DateNum < startDate || b.DateNum > endDate {
			continue
		}
		out = append(out, b)
		if len(out) == pageLimit {
			break
		}
	}
	return out, nil
}

// mkBar 构造一根日线（DateNum 给定，价格 vol amount 固定便于断言）。
func mkBar(ymd uint32, price float64, vol uint64, amount float64) proto.HistoryKLineBar {
	return proto.HistoryKLineBar{
		DateTime: time.Date(int(ymd/10000), time.Month(ymd/100%100), int(ymd%100), 15, 0, 0, 0, beijing),
		DateNum:  ymd,
		Open:     price,
		High:     price,
		Low:      price,
		Close:    price,
		Amount:   amount,
		Vol:      vol,
	}
}

// mkDaily 生成从 from 起连续 n 个自然日（不跳周末，仅用于翻页数量测试）的日线。
func mkDaily(from uint32, n int) []proto.HistoryKLineBar {
	out := make([]proto.HistoryKLineBar, 0, n)
	t := ymdToTime(from)
	for i := 0; i < n; i++ {
		out = append(out, mkBar(ymdOf(t), 10, 1000, 10000))
		t = t.AddDate(0, 0, 1)
	}
	return out
}

// fixedNow 返回 2026-12-17 10:00 北京时间（测试用）。
func fixedNow() time.Time {
	return time.Date(2026, 12, 17, 10, 0, 0, 0, beijing)
}

// newTestService 构造一个带可控时钟、无落盘缓存的测试服务。
func newTestService(src klineSource) *klineService {
	svc := newKlineService(src, "", 12)
	svc.now = fixedNow
	svc.retryDelay = time.Millisecond
	return svc
}

func TestParseCode(t *testing.T) {
	cases := []struct {
		in     string
		full   string
		market types.Market
		inf    bool
		bad    bool
	}{
		{"sh600000", "sh600000", types.MarketSH, false, false},
		{"SZ000001", "sz000001", types.MarketSZ, false, false},
		{"bj920001", "bj920001", types.MarketBJ, false, false},
		{"600000", "sh600000", types.MarketSH, true, false},
		{"000001", "sz000001", types.MarketSZ, true, false},
		{"920001", "bj920001", types.MarketBJ, true, false},
		{"510300", "sh510300", types.MarketSH, true, false},
		{"159915", "sz159915", types.MarketSZ, true, false},
		{"113050", "sz113050", types.MarketSZ, true, false}, // 旧表 1 → SZ（纯数字转债需全码）
		{"", "", 0, false, true},
		{"sz12345", "", 0, false, true},
		{"abc", "", 0, false, true},
		{"sh00000x", "", 0, false, true},
	}
	for _, tc := range cases {
		got, err := parseCode(tc.in)
		if tc.bad {
			if err == nil {
				t.Errorf("parseCode(%q) = %+v, want error", tc.in, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("parseCode(%q) unexpected error: %v", tc.in, err)
			continue
		}
		if got.full != tc.full || got.market != tc.market || got.inferred != tc.inf {
			t.Errorf("parseCode(%q) = %+v, want full=%s market=%v inferred=%v", tc.in, got, tc.full, tc.market, tc.inf)
		}
	}
}

func TestParseQuery(t *testing.T) {
	q, err := parseQuery("sz000001", "", "", "", "", fixedNow())
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if q.limit != 250 || q.lots || q.endOfNow != 20261217 || q.hasExplicit {
		t.Fatalf("defaults wrong: %+v", q)
	}
	q, err = parseQuery("sz000001", "2026-01-01", "2026-02-01", "5000", "lots", fixedNow())
	if err != nil || q.limit != 5000 || !q.lots || q.startYMD != 20260101 || q.endYMD != 20260201 || !q.hasExplicit {
		t.Fatalf("explicit params wrong: %+v err=%v", q, err)
	}
	for _, tc := range []struct{ code, start, end, limit, unit string }{
		{"sz000001", "", "", "0", ""},
		{"sz000001", "", "", "5001", ""},
		{"sz000001", "", "", "abc", ""},
		{"sz000001", "", "", "", "weird"},
		{"sz000001", "2026-13-01", "", "", ""},
		{"sz000001", "2026-02-30", "", "", ""},
		{"sz000001", "2026-02-01", "2026-01-01", "", ""},
		{"badcode", "", "", "", ""},
	} {
		if _, err := parseQuery(tc.code, tc.start, tc.end, tc.limit, tc.unit, fixedNow()); err == nil {
			t.Errorf("parseQuery(%+v) want error", tc)
		}
	}
}

func TestBuildRowsFiltersAndSorts(t *testing.T) {
	bars := []proto.HistoryKLineBar{
		mkBar(20261215, 11, 500, 5000),
		mkBar(0, 1, 1, 1), // 非法日期
		mkBar(20261214, 10, 400, 4000),
		mkBar(20261215, 12, 600, 6000), // 重复日期，保留后出现的
		mkBar(20261301, 1, 1, 1),       // 非法日期
	}
	rows := buildRows(bars)
	if len(rows) != 2 {
		t.Fatalf("want 2 rows, got %d: %+v", len(rows), rows)
	}
	if rows[0].Timestamp != ymdToTime(20261214).UnixMilli() || rows[1].Timestamp != ymdToTime(20261215).UnixMilli() {
		t.Fatalf("rows not sorted ascending: %+v", rows)
	}
	if rows[1].Close != 12 || rows[1].Volume != 600 {
		t.Fatalf("duplicate date should keep last, got %+v", rows[1])
	}
	// 北京时间零点：2026-12-15 00:00 CST == 2026-12-14 16:00 UTC。
	if got := time.UnixMilli(rows[1].Timestamp).UTC().Format(time.RFC3339); got != "2026-12-14T16:00:00Z" {
		t.Fatalf("timestamp should be Beijing midnight, got %s", got)
	}
}

func TestServicePaginationExplicitStart(t *testing.T) {
	src := newFakeSource()
	src.put("sz000001", mkDaily(20200101, 2500)...) // 2500 根：3 页（2020-01-01 起，止于 2026-11 附近）
	svc := newTestService(src)
	q, _ := parseQuery("sz000001", "2020-01-01", "2026-12-17", "", "shares", fixedNow())
	rows, stale, _, err := svc.Handle(context.Background(), q)
	if err != nil || stale {
		t.Fatalf("Handle err=%v stale=%v", err, stale)
	}
	if len(rows) != 2500 {
		t.Fatalf("want 2500 rows (all, no limit trim when start given), got %d", len(rows))
	}
	wantFirst := ymdToTime(20200101).UnixMilli()
	wantLast := ymdToTime(ymdAddDays(20200101, 2499)).UnixMilli()
	if rows[0].Timestamp != wantFirst || rows[len(rows)-1].Timestamp != wantLast {
		t.Fatalf("bounds: first=%d want=%d last=%d want=%d", rows[0].Timestamp, wantFirst, rows[len(rows)-1].Timestamp, wantLast)
	}
	if src.calls != 3 {
		t.Fatalf("want 3 page calls, got %d", src.calls)
	}
}

func TestServiceRecentLimitTrimsTail(t *testing.T) {
	src := newFakeSource()
	src.put("sz000001", mkDaily(20100101, 6000)...) // 6000 根，止于 2026-05 附近
	svc := newTestService(src)
	q, _ := parseQuery("sz000001", "", "", "250", "", fixedNow())
	rows, _, _, err := svc.Handle(context.Background(), q)
	if err != nil {
		t.Fatalf("Handle err=%v", err)
	}
	if len(rows) != 250 {
		t.Fatalf("want 250 rows, got %d", len(rows))
	}
	// 末根应是最后一根（2010-01-01 + 5999 天）。
	wantLast := ymdToTime(ymdAddDays(20100101, 5999)).UnixMilli()
	if rows[249].Timestamp != wantLast {
		t.Fatalf("last row should be newest, got %d want %d", rows[249].Timestamp, wantLast)
	}
	// 不能用「单次拉取后裁尾」：limit=5000 窗口覆盖 6000 根时必须翻页拿到最新段。
	q2, _ := parseQuery("sz000001", "", "", "5000", "", fixedNow())
	rows2, _, _, err := svc.Handle(context.Background(), q2)
	if err != nil {
		t.Fatalf("Handle err=%v", err)
	}
	if len(rows2) != 5000 {
		t.Fatalf("want 5000 rows, got %d", len(rows2))
	}
	wantLast2 := ymdToTime(ymdAddDays(20100101, 5999)).UnixMilli()
	if rows2[4999].Timestamp != wantLast2 {
		t.Fatalf("limit=5000 must return newest 5000, got last=%d want=%d", rows2[4999].Timestamp, wantLast2)
	}
}

func TestServiceLotsAndShares(t *testing.T) {
	src := newFakeSource()
	src.put("sz000001", mkBar(20261216, 11.5, 123400, 9999))
	svc := newTestService(src)
	qs, _ := parseQuery("sz000001", "2026-12-16", "2026-12-16", "", "shares", fixedNow())
	rows, _, _, err := svc.Handle(context.Background(), qs)
	if err != nil || len(rows) != 1 || rows[0].Volume != 123400 {
		t.Fatalf("shares: %+v err=%v", rows, err)
	}
	ql, _ := parseQuery("sz000001", "2026-12-16", "2026-12-16", "", "lots", fixedNow())
	rows, _, _, err = svc.Handle(context.Background(), ql)
	if err != nil || len(rows) != 1 || rows[0].Volume != 123.4 {
		t.Fatalf("lots: %+v err=%v", rows, err)
	}
}

func TestServiceEmptyRange200VsMissing404(t *testing.T) {
	src := newFakeSource()
	src.put("sz000001", mkDaily(20261214, 10)...)
	svc := newTestService(src)
	// 区间无交易日（周末）：200 []
	q, _ := parseQuery("sz000001", "2026-12-12", "2026-12-13", "", "", fixedNow())
	rows, _, _, err := svc.Handle(context.Background(), q)
	if err != nil || len(rows) != 0 {
		t.Fatalf("weekend range: rows=%v err=%v", rows, err)
	}
	// 不存在代码：404
	q2, _ := parseQuery("sz999999", "2026-12-12", "2026-12-13", "", "", fixedNow())
	_, _, _, err = svc.Handle(context.Background(), q2)
	if !errors.Is(err, errNotFound) {
		t.Fatalf("missing code: want errNotFound, got %v", err)
	}
	// 区间在未来但代码存在：200 []
	q3, _ := parseQuery("sz000001", "2027-01-01", "2027-02-01", "", "", fixedNow())
	rows, _, _, err = svc.Handle(context.Background(), q3)
	if err != nil || len(rows) != 0 {
		t.Fatalf("future range: rows=%v err=%v", rows, err)
	}
}

func TestServiceInferredMarketFallback(t *testing.T) {
	src := newFakeSource()
	src.put("sh000688", mkDaily(20261214, 3)...) // 688 段推断为 SH（6 开头）走 SH；000688 推断为 SZ 但数据在 SH
	svc := newTestService(src)
	q, _ := parseQuery("000688", "2026-12-14", "2026-12-16", "", "", fixedNow())
	rows, _, _, err := svc.Handle(context.Background(), q)
	if err != nil || len(rows) != 3 {
		t.Fatalf("fallback failed: rows=%d err=%v", len(rows), err)
	}
	if q.code.full != "sz000688" || !q.code.inferred {
		t.Fatalf("want inferred sz000688, got %+v", q.code)
	}
	// 显式全码不回退：sz000688 无数据 → 404
	q2, _ := parseQuery("sz000688", "2026-12-14", "2026-12-16", "", "", fixedNow())
	if _, _, _, err := svc.Handle(context.Background(), q2); !errors.Is(err, errNotFound) {
		t.Fatalf("explicit full code should not fallback, got %v", err)
	}
}

func TestServiceUpstreamError503AndRetry(t *testing.T) {
	src := newFakeSource()
	src.put("sz000001", mkDaily(20261215, 2)...)
	src.fail = errors.New("boom")
	src.failOnce = 1 // 第一次失败，重试成功
	svc := newTestService(src)
	q, _ := parseQuery("sz000001", "2026-12-15", "2026-12-16", "", "", fixedNow())
	rows, _, _, err := svc.Handle(context.Background(), q)
	if err != nil || len(rows) != 2 {
		t.Fatalf("retry should succeed: rows=%d err=%v", len(rows), err)
	}
	// 持续失败 → 503 分类（errUpstream），且不会返回空数组冒充无数据。
	src2 := newFakeSource()
	src2.put("sz000001", mkDaily(20261215, 2)...)
	src2.fail = errors.New("down")
	svc2 := newTestService(src2)
	if _, _, _, err := svc2.Handle(context.Background(), q); !errors.Is(err, errUpstream) {
		t.Fatalf("want errUpstream, got %v", err)
	}
}

func TestServicePaginateDoesNotReturnPartialOnMidFailure(t *testing.T) {
	// 翻页第 2 页失败：不能把第 1 页当完整结果返回。
	src := &flakyPagingSource{hold: mkDaily(20200101, 2500)}
	svc := newTestService(src)
	svc.retryDelay = time.Millisecond
	q, _ := parseQuery("sz000001", "2020-01-01", "2026-12-17", "", "", fixedNow())
	_, _, _, err := svc.Handle(context.Background(), q)
	if err == nil || !errors.Is(err, errUpstream) {
		t.Fatalf("want errUpstream on mid-page failure, got %v", err)
	}
}

// flakyPagingSource 第 2 次调用（第 2 页）返回错误。
type flakyPagingSource struct {
	hold  []proto.HistoryKLineBar
	calls int
}

func (f *flakyPagingSource) HistoryDaily(market uint8, code string, startDate, endDate uint32) ([]proto.HistoryKLineBar, error) {
	f.calls++
	if startDate != 20200101 { // 第 2 页起永远失败（重试也一样）
		return nil, errors.New("page 2 failed")
	}
	var out []proto.HistoryKLineBar
	for _, b := range f.hold {
		if b.DateNum >= startDate && b.DateNum <= endDate {
			out = append(out, b)
			if len(out) == pageLimit {
				break
			}
		}
	}
	return out, nil
}

func TestServiceStaleFallbackFromDisk(t *testing.T) {
	dir := t.TempDir()
	src := newFakeSource()
	src.put("sz000001", mkBar(20261216, 11, 1000, 10000))
	svc := newKlineService(src, dir, 12)
	svc.now = fixedNow
	svc.retryDelay = time.Millisecond
	q, _ := parseQuery("sz000001", "2026-12-16", "2026-12-16", "", "", fixedNow())
	if _, _, _, err := svc.Handle(context.Background(), q); err != nil {
		t.Fatalf("first fetch err=%v", err)
	}
	// 落盘文件应存在。
	entries, _ := os.ReadDir(dir)
	if len(entries) == 0 {
		t.Fatal("expected persisted cache file")
	}
	// 新实例（模拟重启）+ 上游失败 → 读落盘缓存，标记 stale。
	src.fail = errors.New("down")
	src.failOnce = 0
	svc2 := newKlineService(src, dir, 12)
	svc2.now = func() time.Time { return fixedNow().Add(2 * time.Minute) }
	svc2.retryDelay = time.Millisecond
	rows, stale, date, err := svc2.Handle(context.Background(), q)
	if err != nil || !stale || len(rows) != 1 || date != "2026-12-16" {
		t.Fatalf("stale fallback: rows=%v stale=%v date=%q err=%v", rows, stale, date, err)
	}
}

func TestServiceCacheTTL(t *testing.T) {
	src := newFakeSource()
	src.put("sz000001", mkDaily(20261215, 4)...) // 不含今天（2026-12-17）
	svc := newTestService(src)
	q, _ := parseQuery("sz000001", "2026-12-15", "2026-12-16", "", "", fixedNow())
	if _, _, _, err := svc.Handle(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	callsAfterFirst := src.calls
	// 4 小时后仍在长 TTL 内：命中缓存，不多打上游。
	svc.now = func() time.Time { return fixedNow().Add(4 * time.Hour) }
	if _, _, _, err := svc.Handle(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	if src.calls != callsAfterFirst {
		t.Fatalf("expected cache hit within long TTL, got %d calls (was %d)", src.calls, callsAfterFirst)
	}
	// 13 小时后长 TTL 过期：重新取数。
	svc.now = func() time.Time { return fixedNow().Add(13 * time.Hour) }
	if _, _, _, err := svc.Handle(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	if src.calls == callsAfterFirst {
		t.Fatal("expected refetch after long TTL expired")
	}
}

func TestServiceTodayBarShortCacheAndNotStripped(t *testing.T) {
	src := newFakeSource()
	src.put("sz000001", mkDaily(20261215, 3)...) // 12-15、12-16、12-17（今天）
	svc := newTestService(src)
	q, _ := parseQuery("sz000001", "2026-12-15", "2026-12-17", "", "", fixedNow())
	rows, _, _, err := svc.Handle(context.Background(), q)
	if err != nil || len(rows) != 3 {
		t.Fatalf("today bar must be returned as-is: rows=%d err=%v", len(rows), err)
	}
	if ymdOfUnixMilli(rows[2].Timestamp) != "2026-12-17" {
		t.Fatalf("last row should be today, got %s", ymdOfUnixMilli(rows[2].Timestamp))
	}
	// 含当日根：1 分钟后过期（短 TTL），需重取。
	src.put("sz000001", append(mkDaily(20261215, 2), mkBar(20261217, 99, 1, 1))...)
	svc.now = func() time.Time { return fixedNow().Add(2 * time.Minute) }
	rows2, _, _, err := svc.Handle(context.Background(), q)
	if err != nil || len(rows2) != 3 || rows2[2].Close != 99 {
		t.Fatalf("today bar should not be long-cached; got %+v err=%v", rows2, err)
	}
}

// 竞价前（当日根尚未出现）的结果不能长缓存：否则开盘后整天看不到当天新根。
func TestServicePreOpenNoTodayBarShortCached(t *testing.T) {
	src := newFakeSource()
	src.put("sz000001", mkDaily(20261215, 2)...) // 12-15、12-16，今天根尚未出现
	svc := newTestService(src)
	preOpen := time.Date(2026, 12, 17, 8, 0, 0, 0, beijing)
	svc.now = func() time.Time { return preOpen }
	q, _ := parseQuery("sz000001", "", "", "", "", preOpen)
	rows, _, _, err := svc.Handle(context.Background(), q)
	if err != nil || len(rows) != 2 {
		t.Fatalf("pre-open rows=%d err=%v", len(rows), err)
	}
	callsAfterFirst := src.calls
	// 2 分钟后今天根出现（模拟 09:15 竞价数据落库）：必须重取而不是命中长缓存。
	src.put("sz000001", mkDaily(20261215, 3)...)
	svc.now = func() time.Time { return preOpen.Add(2 * time.Minute) }
	rows2, _, _, err := svc.Handle(context.Background(), q)
	if err != nil || len(rows2) != 3 || src.calls == callsAfterFirst {
		t.Fatalf("pre-open result must be short-cached: calls=%d (was %d) rows=%d err=%v",
			src.calls, callsAfterFirst, len(rows2), err)
	}
}

// 收盘后（16:00 后）当日根已定型：即使含当日根也应长缓存，不在盘后每分钟重打上游。
func TestServiceAfterCloseTodayBarLongCached(t *testing.T) {
	src := newFakeSource()
	src.put("sz000001", mkDaily(20261215, 3)...)
	svc := newTestService(src)
	afterClose := time.Date(2026, 12, 17, 16, 30, 0, 0, beijing)
	svc.now = func() time.Time { return afterClose }
	q, _ := parseQuery("sz000001", "2026-12-15", "2026-12-17", "", "", afterClose)
	if _, _, _, err := svc.Handle(context.Background(), q); err != nil {
		t.Fatal(err)
	}
	callsAfterFirst := src.calls
	// 4 小时后仍在长 TTL 内：命中缓存，返回旧值（不为测试值变化所动）。
	src.put("sz000001", append(mkDaily(20261215, 2), mkBar(20261217, 99, 1, 1))...)
	svc.now = func() time.Time { return afterClose.Add(4 * time.Hour) }
	rows, _, _, err := svc.Handle(context.Background(), q)
	if err != nil || len(rows) != 3 || rows[2].Close != 10 || src.calls != callsAfterFirst {
		t.Fatalf("expected long cache hit after close: calls=%d (was %d) rows=%v err=%v",
			src.calls, callsAfterFirst, rows, err)
	}
	// 13 小时后长 TTL 过期：重新取数拿到新值。
	svc.now = func() time.Time { return afterClose.Add(13 * time.Hour) }
	rows2, _, _, err := svc.Handle(context.Background(), q)
	if err != nil || len(rows2) != 3 || rows2[2].Close != 99 {
		t.Fatalf("expected refetch after long TTL expired: rows=%v err=%v", rows2, err)
	}
}

func TestCacheTTLPolicy(t *testing.T) {
	svc := newTestService(newFakeSource())
	day := func(y, m, d, h, min int) time.Time {
		return time.Date(y, time.Month(m), d, h, min, 0, 0, beijing)
	}
	cases := []struct {
		name string
		at   time.Time
		end  uint32
		want time.Duration
	}{
		{"工作日早盘 covering today", day(2026, 12, 17, 10, 0), 0, svc.memTTL},
		{"工作日 15:59 covering today", day(2026, 12, 17, 15, 59), 0, svc.memTTL},
		{"工作日 16:00 covering today", day(2026, 12, 17, 16, 0), 0, svc.longTTL},
		{"工作日早盘 历史区间", day(2026, 12, 17, 10, 0), 20261216, svc.longTTL},
		{"工作日盘后 显式 end=今天", day(2026, 12, 17, 16, 0), 20261217, svc.longTTL},
		{"周六 covering today", day(2026, 12, 19, 10, 0), 0, svc.longTTL},
		{"周日 历史区间", day(2026, 12, 20, 10, 0), 20261218, svc.longTTL},
	}
	for _, tc := range cases {
		if got := svc.cacheTTL(tc.at, tc.end); got != tc.want {
			t.Errorf("%s: cacheTTL=%v want %v", tc.name, got, tc.want)
		}
	}
}

func TestHTTPHandlerStatusMapping(t *testing.T) {
	src := newFakeSource()
	src.put("sz000001", mkBar(20261216, 11, 1000, 10000))
	a := &app{svc: newTestService(src)}

	do := func(url string) (*httptest.ResponseRecorder, []klineRow) {
		req := httptest.NewRequest(http.MethodGet, url, nil)
		rec := httptest.NewRecorder()
		a.handleKline(rec, req)
		var rows []klineRow
		if rec.Code == 200 {
			_ = json.Unmarshal(rec.Body.Bytes(), &rows)
		}
		return rec, rows
	}

	rec, rows := do("/api/tdx-kline?code=sz000001&start=2026-12-16&end=2026-12-16")
	if rec.Code != 200 || len(rows) != 1 || !strings.Contains(rec.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("ok path: code=%d rows=%v", rec.Code, rows)
	}
	if rec, _ := do("/api/tdx-kline?code=bad"); rec.Code != 422 {
		t.Fatalf("bad code: want 422, got %d", rec.Code)
	}
	if rec, _ := do("/api/tdx-kline?code=sz999999&start=2026-12-16&end=2026-12-16"); rec.Code != 404 {
		t.Fatalf("missing: want 404, got %d", rec.Code)
	}
	// 持续失败 → 503（换一个新服务避免命中进程内缓存）。
	srcDown := newFakeSource()
	srcDown.put("sz000001", mkBar(20261216, 11, 1000, 10000))
	srcDown.fail = errors.New("down")
	srcDown.failOnce = 0
	aDown := &app{svc: newTestService(srcDown)}
	recDown := httptest.NewRecorder()
	aDown.handleKline(recDown, httptest.NewRequest(http.MethodGet, "/api/tdx-kline?code=sz000001&start=2026-12-16&end=2026-12-16", nil))
	if recDown.Code != 503 {
		t.Fatalf("upstream: want 503, got %d", recDown.Code)
	}
}

func TestHTTPHandlerStaleHeader(t *testing.T) {
	dir := t.TempDir()
	src := newFakeSource()
	src.put("sz000001", mkBar(20261216, 11, 1000, 10000))
	svc := newKlineService(src, dir, 12)
	svc.now = fixedNow
	svc.retryDelay = time.Millisecond
	a := &app{svc: svc}

	req := httptest.NewRequest(http.MethodGet, "/api/tdx-kline?code=sz000001&start=2026-12-16&end=2026-12-16", nil)
	rec := httptest.NewRecorder()
	a.handleKline(rec, req)
	if rec.Code != 200 {
		t.Fatalf("first: %d", rec.Code)
	}
	src.fail = errors.New("down")
	svc2 := newKlineService(src, dir, 12)
	svc2.now = fixedNow
	svc2.retryDelay = time.Millisecond
	a2 := &app{svc: svc2}
	rec2 := httptest.NewRecorder()
	a2.handleKline(rec2, httptest.NewRequest(http.MethodGet, "/api/tdx-kline?code=sz000001&start=2026-12-16&end=2026-12-16", nil))
	if rec2.Code != 200 || rec2.Header().Get("X-Data-Stale") != "1" || rec2.Header().Get("X-Data-Date") != "2026-12-16" {
		t.Fatalf("stale headers: code=%d headers=%v", rec2.Code, rec2.Header())
	}
}

func TestHTTPHealth(t *testing.T) {
	a := &app{svc: newTestService(newFakeSource())}
	rec := httptest.NewRecorder()
	a.handleHealth(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != 200 {
		t.Fatalf("health: %d", rec.Code)
	}
	var m map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil || m["status"] != "ok" {
		t.Fatalf("health body: %s err=%v", rec.Body.String(), err)
	}
}

func TestSizingHelpers(t *testing.T) {
	if got := estimateStart(20261217, 250); got >= 20261217 {
		t.Fatalf("estimateStart should be earlier, got %d", got)
	}
	if got := ymdNextDay(20261231); got != 20270101 {
		t.Fatalf("ymdNextDay year rollover: got %d", got)
	}
	if !validYMD(20261217) || validYMD(20261301) || validYMD(0) {
		t.Fatal("validYMD wrong")
	}
	if got := safeKey("sz000001|20240101|20261217"); strings.ContainsAny(got, "|") {
		t.Fatalf("safeKey must strip separators: %q", got)
	}
}
