// Command tdx-kline-service 是 data-capture 的日线 sidecar：把 gotdx 主站未复权日线
// （StockHistoryKLine，自动正向翻页）包成本地 HTTP 端点，供 data-capture 的
// /api/tdx-kline 透传改造后调用；另附个股分时端点（当日实时 / 历史交易日）。
//
// 端点：
//   - GET /health            存活探针（含连接池就绪度、最近成功时间、陈旧服务次数）
//   - GET /api/tdx-kline     code=&start=&end=&limit=&volume_unit= → JSON 行数组
//   - GET /api/tdx-minute    code=&date=&volume_unit= → {code,date,pre_close,points}
//
// 监听地址由环境变量 TDX_KLINE_ADDR 指定，默认 127.0.0.1:9997；落盘缓存目录由
// TDX_KLINE_CACHE_DIR 指定，默认 exe 同级 tdx-kline-cache 目录（空串关闭）。
// 默认目录名刻意不叫 cache：exe 放在仓库根时 `cache/` 会与 gotdx 的 Go 包目录同名。
package main

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/bensema/gotdx"
)

// poolSize 是 gotdx 连接池大小，同时是 sidecar 取数并发上限。
const poolSize = 12

// defaultAddr 是默认监听地址（仅本机回环）。
const defaultAddr = "127.0.0.1:9997"

// app 持有服务与其依赖，供 handler 使用。
type app struct {
	svc     *klineService
	minute  *minuteService
	client  *gotdx.Client
	cacheOK bool
}

// main 读取配置、构造 gotdx 客户端并预热连接池，然后启动 HTTP 服务。
func main() {
	addr := os.Getenv("TDX_KLINE_ADDR")
	if addr == "" {
		addr = defaultAddr
	}
	cacheDir := os.Getenv("TDX_KLINE_CACHE_DIR")
	if cacheDir == "" {
		exe, err := os.Executable()
		if err == nil {
			cacheDir = filepath.Join(filepath.Dir(exe), "tdx-kline-cache")
		}
	}

	client := gotdx.New(
		gotdx.WithPoolSize(poolSize),
		gotdx.WithTimeoutSec(3),
		gotdx.WithEmptyNodeSwitchDisabled(true),
	)
	defer client.Disconnect()

	src := &gotdxSource{client: client}
	svc := newKlineService(src, cacheDir, poolSize)
	a := &app{
		svc:     svc,
		minute:  newMinuteService(svc, src),
		client:  client,
		cacheOK: cacheDir != "",
	}

	// 预热连接池：Connect 幂等建池（同步只建 1 条），余量由后台补建循环每秒补齐；
	// 等池补满（或超时 15 秒）后再对外放流量，避免冷池并发打满时触发 no available connection。
	go a.warmPool(15 * time.Second)

	mux := http.NewServeMux()
	mux.HandleFunc("/health", a.handleHealth)
	mux.HandleFunc("/api/tdx-kline", a.handleKline)
	mux.HandleFunc("/api/tdx-minute", a.handleMinute)

	log.Printf("tdx-kline-service listening on http://%s cache=%q pool=%d", addr, cacheDir, poolSize)
	if err := http.ListenAndServe(addr, mux); err != nil {
		log.Fatal(err)
	}
}

// warmPool 显式建池并等待补满；成功后打日志，超时只告警（后台补建仍会继续）。
func (a *app) warmPool(timeout time.Duration) {
	if _, err := a.client.Connect(); err != nil {
		log.Printf("warmPool: Connect failed: %v（后台补建继续）", err)
		return
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		st := a.client.PoolStats()
		if st.Idle+st.InUse >= st.Size {
			log.Printf("warmPool: pool ready (%d/%d) addr=%s", st.Idle, st.Size, a.client.CurrentAddress())
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	st := a.client.PoolStats()
	log.Printf("warmPool: pool not full after %s (%d/%d)", timeout, st.Idle, st.Size)
}

// handleHealth 返回存活与池状态（JSON）。
func (a *app) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	st := a.client.PoolStats()
	lastOK, stale := a.svc.stats()
	ready := st.Idle + st.InUse
	resp := map[string]any{
		"status":              "ok",
		"pool_ready":          ready,
		"pool_size":           st.Size,
		"pool_in_use":         st.InUse,
		"upstream_last_ok_at": formatTime(lastOK),
		"stale_served_total":  stale,
		"cache_dir":           a.svc.cacheDir,
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleKline 是 GET /api/tdx-kline：解析参数、调用服务、映射状态码。
//
// 状态码：200（含 []）/ 400 / 404（代码无任何日线数据）/ 422（参数非法）/ 503（上游失败）。
func (a *app) handleKline(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	q := r.URL.Query()
	kq, err := parseQuery(q.Get("code"), q.Get("start"), q.Get("end"), q.Get("limit"), q.Get("volume_unit"), time.Now())
	if err != nil {
		writeKlineError(w, err)
		return
	}
	rows, stale, staleDate, err := a.svc.Handle(r.Context(), kq)
	if err != nil {
		writeKlineError(w, err)
		return
	}
	if stale {
		w.Header().Set("X-Data-Stale", "1")
		w.Header().Set("X-Data-Date", staleDate)
	}
	writeJSON(w, http.StatusOK, rows)
}

// writeKlineError 按错误分类写 HTTP 状态码与 {"detail": ...}。
func writeKlineError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errInvalidParam):
		writeJSONError(w, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, errNotFound):
		writeJSONError(w, http.StatusNotFound, "代码无日线数据")
	case errors.Is(err, errUpstream):
		writeJSONError(w, http.StatusServiceUnavailable, err.Error())
	default:
		writeJSONError(w, http.StatusInternalServerError, err.Error())
	}
}

// handleMinute 是 GET /api/tdx-minute：解析参数、调用分时服务、映射状态码。
//
// 状态码：200（含空 points，今天开盘前）/ 400 / 404（无数据）/ 422（参数非法）/ 503（上游失败）。
func (a *app) handleMinute(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	q := r.URL.Query()
	mq, err := parseMinuteQuery(q.Get("code"), q.Get("date"), q.Get("volume_unit"), a.svc.now())
	if err != nil {
		writeMinuteError(w, err)
		return
	}
	resp, err := a.minute.Handle(r.Context(), mq)
	if err != nil {
		writeMinuteError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

// writeMinuteError 是分时端点的错误映射：404 带具体文案（哪一天无数据），其余同日线。
func writeMinuteError(w http.ResponseWriter, err error) {
	if errors.Is(err, errNotFound) {
		writeJSONError(w, http.StatusNotFound, err.Error())
		return
	}
	writeKlineError(w, err)
}

// writeJSON 写 JSON 响应（Content-Type application/json; charset=utf-8）。
func writeJSON(w http.ResponseWriter, status int, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

// writeJSONError 写 {"detail": msg} 错误响应。
func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"detail": msg})
}

// formatTime 把时间格式化为 RFC3339（零值返回空串）。
func formatTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Format(time.RFC3339)
}
