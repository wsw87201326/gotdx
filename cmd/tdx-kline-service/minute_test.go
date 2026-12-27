package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bensema/gotdx/proto"
)

// fakeMinuteSource 是 minuteSource 的内存桩：日线部分复用 fakeSource；today / hist 存分时
// 序列（today 键 "sh600000"，hist 键 "sh600000|20261225"）；minuteFail 控制分时协议报错，
// minuteCalls 记录分时协议调用次数。
type fakeMinuteSource struct {
	*fakeSource
	today       map[string][]proto.MinuteTimeData
	hist        map[string][]proto.HistoryMinuteTimeData
	minuteFail  error
	minuteCalls int
}

func newFakeMinuteSource() *fakeMinuteSource {
	return &fakeMinuteSource{
		fakeSource: newFakeSource(),
		today:      make(map[string][]proto.MinuteTimeData),
		hist:       make(map[string][]proto.HistoryMinuteTimeData),
	}
}

func (f *fakeMinuteSource) MinuteToday(market uint8, code string) ([]proto.MinuteTimeData, error) {
	f.minuteCalls++
	if f.minuteFail != nil {
		return nil, f.minuteFail
	}
	return f.today[f.key(market, code)], nil
}

func (f *fakeMinuteSource) MinuteHistory(date uint32, market uint8, code string) ([]proto.HistoryMinuteTimeData, error) {
	f.minuteCalls++
	if f.minuteFail != nil {
		return nil, f.minuteFail
	}
	return f.hist[f.key(market, code)+"|"+ymdOfUnixMilli(ymdToTime(date).UnixMilli())], nil
}

// mkToday 生成 n 个当日分时点：价格 10 + i*0.01、均价 10、量 100 + i。
func mkToday(n int) []proto.MinuteTimeData {
	out := make([]proto.MinuteTimeData, n)
	for i := range out {
		out[i] = proto.MinuteTimeData{Price: 10 + float64(i)*0.01, Avg: 10, Vol: 100 + i}
	}
	return out
}

// mkHist 生成 n 个历史分时点（同 mkToday 的取值规则）。
func mkHist(n int) []proto.HistoryMinuteTimeData {
	out := make([]proto.HistoryMinuteTimeData, n)
	for i := range out {
		out[i] = proto.HistoryMinuteTimeData{Price: 10 + float64(i)*0.01, Avg: 10, Vol: 100 + i}
	}
	return out
}

// newMinuteTestService 构造带可控时钟、无落盘缓存的分时测试服务。
func newMinuteTestService(src *fakeMinuteSource, now time.Time) (*klineService, *minuteService) {
	ks := newTestService(src)
	ks.now = func() time.Time { return now }
	return ks, newMinuteService(ks, src)
}

func TestParseMinuteQuery(t *testing.T) {
	now := time.Date(2026, 12, 27, 23, 0, 0, 0, beijing)
	cases := []struct {
		code, date, unit string
		wantDate         string
		wantLots         bool
		bad              bool
	}{
		{code: "sh600000", wantDate: "", wantLots: false},
		{code: "600000", date: "2026-12-25", unit: "lots", wantDate: "2026-12-25", wantLots: true},
		{code: "sz000001", date: "20261225", wantDate: "2026-12-25"},
		{code: "bad", bad: true},
		{code: "sh600000", date: "2026-13-01", bad: true},
		{code: "sh600000", date: "2026-12-28", bad: true}, // 晚于今天
		{code: "sh600000", unit: "hands", bad: true},
	}
	for _, tc := range cases {
		q, err := parseMinuteQuery(tc.code, tc.date, tc.unit, now)
		if tc.bad {
			if err == nil || !errors.Is(err, errInvalidParam) {
				t.Errorf("parseMinuteQuery(%q,%q,%q) = %+v, err=%v; want errInvalidParam", tc.code, tc.date, tc.unit, q, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("parseMinuteQuery(%q,%q,%q) unexpected error: %v", tc.code, tc.date, tc.unit, err)
			continue
		}
		if q.date != tc.wantDate || q.lots != tc.wantLots {
			t.Errorf("parseMinuteQuery(%q,%q,%q) = date %q lots=%v; want date %q lots=%v", tc.code, tc.date, tc.unit, q.date, q.lots, tc.wantDate, tc.wantLots)
		}
	}
}

func TestMinuteTimeLabels(t *testing.T) {
	cases := map[int]string{0: "09:31", 1: "09:32", 119: "11:30", 120: "13:01", 239: "15:00"}
	for i, want := range cases {
		if got := minuteTime(i); got != want {
			t.Errorf("minuteTime(%d) = %q, want %q", i, got, want)
		}
	}
}

// 周日晚（非交易日）：最新模式取末根（周五 12-25）的历史分时，不调当日分时。
func TestMinuteLatestOnNonTradingDay(t *testing.T) {
	src := newFakeMinuteSource()
	src.put("sh600000", mkBar(20261224, 10.81, 1000, 10000), mkBar(20261225, 10.90, 1000, 10000))
	src.hist["sh600000|2026-12-25"] = mkHist(240)
	_, svc := newMinuteTestService(src, time.Date(2026, 12, 27, 23, 0, 0, 0, beijing))

	resp, err := svc.Handle(context.Background(), minuteQuery{code: mustParseCode(t, "sh600000")})
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if resp.Code != "sh600000" || resp.Date != "2026-12-25" || resp.PreClose == nil || *resp.PreClose != 10.81 {
		t.Fatalf("meta: %+v preClose=%v", resp, resp.PreClose)
	}
	if len(resp.Points) != 240 || resp.Points[0].Time != "09:31" || resp.Points[239].Time != "15:00" {
		t.Fatalf("points: len=%d first=%+v last=%+v", len(resp.Points), resp.Points[0], resp.Points[239])
	}
	// 默认 shares：协议手数 ×100。
	if v := resp.Points[0].Volume; v != 10000 {
		t.Fatalf("shares volume: got %v, want 10000", v)
	}
}

// 交易日盘中：末根是今天 → 走当日分时（部分序列），昨收取倒数第二根。
func TestMinuteLatestLiveToday(t *testing.T) {
	src := newFakeMinuteSource()
	src.put("sz000001", mkBar(20261216, 11, 1000, 10000), mkBar(20261217, 11.5, 1000, 10000))
	src.today["sz000001"] = mkToday(30)
	_, svc := newMinuteTestService(src, time.Date(2026, 12, 17, 10, 30, 0, 0, beijing))

	resp, err := svc.Handle(context.Background(), minuteQuery{code: mustParseCode(t, "sz000001"), lots: true})
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if resp.Date != "2026-12-17" || resp.PreClose == nil || *resp.PreClose != 11 {
		t.Fatalf("meta: %+v preClose=%v", resp, resp.PreClose)
	}
	if len(resp.Points) != 30 || resp.Points[29].Time != "10:00" {
		t.Fatalf("live points: len=%d last=%+v", len(resp.Points), resp.Points[len(resp.Points)-1])
	}
	// lots：协议手数原样。
	if v := resp.Points[0].Volume; v != 100 {
		t.Fatalf("lots volume: got %v, want 100", v)
	}
}

// 交易日开盘前（今天这根日线还没出现）：最新模式落到上一交易日的历史分时。
func TestMinuteLatestPreOpenFallsBackToPrevDay(t *testing.T) {
	src := newFakeMinuteSource()
	src.put("sh600000", mkBar(20261216, 10, 1000, 10000), mkBar(20261217, 10.5, 1000, 10000))
	src.hist["sh600000|2026-12-17"] = mkHist(240)
	src.today["sh600000"] = nil
	_, svc := newMinuteTestService(src, time.Date(2026, 12, 18, 8, 30, 0, 0, beijing))

	resp, err := svc.Handle(context.Background(), minuteQuery{code: mustParseCode(t, "sh600000")})
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if resp.Date != "2026-12-17" || len(resp.Points) != 240 {
		t.Fatalf("pre-open: %+v len=%d", resp, len(resp.Points))
	}
}

// 显式指定今天但尚未开盘：200 + 空 points，昨收取今天之前最后一根。
func TestMinuteExplicitTodayPreOpenIsEmpty(t *testing.T) {
	src := newFakeMinuteSource()
	src.put("sh600000", mkBar(20261216, 10, 1000, 10000), mkBar(20261217, 10.5, 1000, 10000))
	_, svc := newMinuteTestService(src, time.Date(2026, 12, 18, 8, 30, 0, 0, beijing))

	resp, err := svc.Handle(context.Background(), minuteQuery{code: mustParseCode(t, "sh600000"), date: "2026-12-18", dateYMD: 20261218})
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if resp.Date != "2026-12-18" || resp.PreClose == nil || *resp.PreClose != 10.5 || len(resp.Points) != 0 || resp.Points == nil {
		t.Fatalf("explicit today: %+v preClose=%v", resp, resp.PreClose)
	}
}

// 指定历史日期：昨收取该日之前最后一根，分时取该日历史分时。
func TestMinuteExplicitHistoryDate(t *testing.T) {
	src := newFakeMinuteSource()
	src.put("sh600000", mkBar(20261218, 10.2, 1000, 10000), mkBar(20261221, 10.4, 1000, 10000), mkBar(20261222, 10.6, 1000, 10000))
	src.hist["sh600000|2026-12-22"] = mkHist(240)
	_, svc := newMinuteTestService(src, time.Date(2026, 12, 27, 23, 0, 0, 0, beijing))

	resp, err := svc.Handle(context.Background(), minuteQuery{code: mustParseCode(t, "sh600000"), date: "2026-12-22", dateYMD: 20261222})
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if resp.Date != "2026-12-22" || resp.PreClose == nil || *resp.PreClose != 10.4 || len(resp.Points) != 240 {
		t.Fatalf("explicit history: %+v preClose=%v len=%d", resp, resp.PreClose, len(resp.Points))
	}
}

// 无数据：历史日期无分时 → 404；代码无日线 → 404。
func TestMinuteNoData404(t *testing.T) {
	src := newFakeMinuteSource()
	src.put("sh600000", mkBar(20261225, 10, 1000, 10000))
	_, svc := newMinuteTestService(src, time.Date(2026, 12, 27, 23, 0, 0, 0, beijing))

	_, err := svc.Handle(context.Background(), minuteQuery{code: mustParseCode(t, "sh600000"), date: "2026-12-26", dateYMD: 20261226})
	if !errors.Is(err, errNotFound) {
		t.Fatalf("non-trading date: want errNotFound, got %v", err)
	}
	_, err = svc.Handle(context.Background(), minuteQuery{code: mustParseCode(t, "sh600000")})
	if !errors.Is(err, errNotFound) {
		t.Fatalf("latest without minute data: want errNotFound, got %v", err)
	}
	_, err = svc.Handle(context.Background(), minuteQuery{code: mustParseCode(t, "sz999999")})
	if !errors.Is(err, errNotFound) {
		t.Fatalf("no daily bars: want errNotFound, got %v", err)
	}
}

// 上游分时协议失败：重试一次后 503。
func TestMinuteUpstreamError503AndRetry(t *testing.T) {
	src := newFakeMinuteSource()
	src.put("sh600000", mkBar(20261225, 10, 1000, 10000))
	src.minuteFail = errors.New("down")
	_, svc := newMinuteTestService(src, time.Date(2026, 12, 27, 23, 0, 0, 0, beijing))

	_, err := svc.Handle(context.Background(), minuteQuery{code: mustParseCode(t, "sh600000")})
	if !errors.Is(err, errUpstream) || src.minuteCalls != 2 {
		t.Fatalf("upstream: err=%v calls=%d, want errUpstream after 2 calls", err, src.minuteCalls)
	}
}

// 纯数字推断输入：主市场有数据即用，不探测其余市场；主市场为空时回退其余市场。
func TestMinuteInferredMarketFallback(t *testing.T) {
	src := newFakeMinuteSource()
	src.put("sh600000", mkBar(20261224, 10, 1000, 10000), mkBar(20261225, 10.2, 1000, 10000))
	src.put("sz000688", mkBar(20261224, 20, 1000, 10000), mkBar(20261225, 20.2, 1000, 10000))
	src.hist["sh600000|2026-12-25"] = mkHist(240)
	src.hist["sz000688|2026-12-25"] = mkHist(240)
	_, svc := newMinuteTestService(src, time.Date(2026, 12, 27, 23, 0, 0, 0, beijing))

	// "600000" → 主市场 sh，一次命中。
	if _, err := svc.Handle(context.Background(), minuteQuery{code: mustParseCode(t, "600000")}); err != nil || src.minuteCalls != 1 {
		t.Fatalf("primary hit: err=%v calls=%d", err, src.minuteCalls)
	}
	// "000688" 主市场推断为 sz（0 开头），直接命中 sz。
	if _, err := svc.Handle(context.Background(), minuteQuery{code: mustParseCode(t, "000688")}); err != nil || src.minuteCalls != 2 {
		t.Fatalf("sz hit: err=%v calls=%d", err, src.minuteCalls)
	}
}

// HTTP：200 形状（pre_close 数值 / null）、422 / 404 / 503 映射。
func TestHTTPHandlerMinute(t *testing.T) {
	src := newFakeMinuteSource()
	src.put("sh600000", mkBar(20261225, 10, 1000, 10000))
	src.hist["sh600000|2026-12-25"] = mkHist(3)
	ks, ms := newMinuteTestService(src, time.Date(2026, 12, 27, 23, 0, 0, 0, beijing))
	a := &app{svc: ks, minute: ms}

	do := func(url string) (*httptest.ResponseRecorder, minuteResp) {
		rec := httptest.NewRecorder()
		a.handleMinute(rec, httptest.NewRequest(http.MethodGet, url, nil))
		var resp minuteResp
		if rec.Code == 200 {
			_ = json.Unmarshal(rec.Body.Bytes(), &resp)
		}
		return rec, resp
	}

	rec, resp := do("/api/tdx-minute?code=sh600000&volume_unit=lots")
	if rec.Code != 200 || !strings.Contains(rec.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("ok path: code=%d", rec.Code)
	}
	if resp.Code != "sh600000" || resp.Date != "2026-12-25" || len(resp.Points) != 3 {
		t.Fatalf("ok body: %+v", resp)
	}
	// 只有一根日线 → 昨收为 null（JSON 里是 null 而不是 0）。
	if resp.PreClose != nil || !strings.Contains(rec.Body.String(), `"pre_close":null`) {
		t.Fatalf("pre_close should be null: body=%s", rec.Body.String())
	}
	if rec, _ := do("/api/tdx-minute?code=bad"); rec.Code != 422 {
		t.Fatalf("bad code: want 422, got %d", rec.Code)
	}
	if rec, _ := do("/api/tdx-minute?code=sh600000&date=2026-12-26"); rec.Code != 404 {
		t.Fatalf("no minute data: want 404, got %d", rec.Code)
	}

	srcDown := newFakeMinuteSource()
	srcDown.put("sh600000", mkBar(20261225, 10, 1000, 10000))
	srcDown.minuteFail = errors.New("down")
	ksDown, msDown := newMinuteTestService(srcDown, time.Date(2026, 12, 27, 23, 0, 0, 0, beijing))
	aDown := &app{svc: ksDown, minute: msDown}
	recDown := httptest.NewRecorder()
	aDown.handleMinute(recDown, httptest.NewRequest(http.MethodGet, "/api/tdx-minute?code=sh600000", nil))
	if recDown.Code != 503 {
		t.Fatalf("upstream: want 503, got %d", recDown.Code)
	}
}

func mustParseCode(t *testing.T, raw string) parsedCode {
	t.Helper()
	pc, err := parseCode(raw)
	if err != nil {
		t.Fatalf("parseCode(%q): %v", raw, err)
	}
	return pc
}
