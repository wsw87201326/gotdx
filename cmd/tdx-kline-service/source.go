package main

import (
	"github.com/bensema/gotdx"
	"github.com/bensema/gotdx/proto"
	"github.com/bensema/gotdx/types"
)

// klineSource 是取数抽象：一次调用返回服务端给出的一页日线（最多 pageMax 根、日期升序）。
// 分时取数抽象见 minute.go 的 minuteSource（在 klineSource 之上加当日 / 历史分时）。
//
// 真实实现为 gotdxSource（调 gotdx 的 StockHistoryKLine）；测试用内存桩替换。
type klineSource interface {
	HistoryDaily(market uint8, code string, startDate, endDate uint32) ([]proto.HistoryKLineBar, error)
}

// gotdxSource 用 gotdx 主站客户端取未复权日线（周期固定日线、不自动翻页）。
type gotdxSource struct {
	client *gotdx.Client
}

// HistoryDaily 调 StockHistoryKLine 取一页日线：startDate / endDate 为 YYYYMMDD 闭区间，
// days 传 0（显式起止日期时 gotdx 要求 days 为 0）。
func (s *gotdxSource) HistoryDaily(market uint8, code string, startDate, endDate uint32) ([]proto.HistoryKLineBar, error) {
	return s.client.StockHistoryKLine(market, code, types.KLINE_TYPE_DAILY, startDate, endDate, 0)
}

// MinuteToday 调 GetMinuteTimeData 取当日分时（盘中为截至当前的部分序列；非交易日
// 返回最近交易日的全天序列，调用方按日线末根日期决定是否采用）。
func (s *gotdxSource) MinuteToday(market uint8, code string) ([]proto.MinuteTimeData, error) {
	reply, err := s.client.GetMinuteTimeData(market, code)
	if err != nil {
		return nil, err
	}
	return reply.List, nil
}

// MinuteHistory 调 GetHistoryTickChart 取指定交易日（YYYYMMDD）的历史分时。
func (s *gotdxSource) MinuteHistory(date uint32, market uint8, code string) ([]proto.HistoryMinuteTimeData, error) {
	reply, err := s.client.GetHistoryTickChart(date, market, code)
	if err != nil {
		return nil, err
	}
	return reply.List, nil
}
