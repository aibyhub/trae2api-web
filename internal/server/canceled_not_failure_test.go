// canceled_not_failure_test.go 锁定「取消 ≠ 失败」这一语义。
//
// 背景（2026-12-13 生产实测）：
//
//	status=ok       5077
//	status=canceled   85   ← 客户端/下游主动断开
//	status=error      34   ← 真实失败
//
// 取消是真实错误的 2.5 倍。此前 canceled 被同时算进「失败数」「成功率分母」
// 和「错误透视」，导致面板上真正的错误被非错误淹没。
// 语义修正：canceled 单独计数，不计失败、不进错误透视、不进成功率分母。
package server

import (
	"testing"
	"time"
)

func mixedEntries() []UsageEntry {
	now := time.Now().UnixMilli()
	return []UsageEntry{
		{TS: now, UID: "u1", Model: "m", Status: "ok"},
		{TS: now, UID: "u1", Model: "m", Status: "ok"},
		{TS: now, UID: "u1", Model: "m", Status: "canceled",
			Error: "客户端断开（下游取消）: Post \"https://x\": context canceled"},
		{TS: now, UID: "u1", Model: "m", Status: "error",
			Error: "upstream 5xx"},
	}
}

// 错误透视只收真实失败，取消不进。
func TestCanceledNotInErrStats(t *testing.T) {
	es := errStats(mixedEntries())
	for _, e := range es {
		if e.Kind == "canceled" {
			t.Fatalf("取消不应出现在错误透视里，实际: %+v", es)
		}
	}
	var total int
	for _, e := range es {
		total += e.Count
	}
	if total != 1 {
		t.Fatalf("错误透视应只有 1 条真失败，实际 %d 条: %+v", total, es)
	}
}

// 聚合（总数/按账号/按模型）里 canceled 单独计，不算 fails。
func TestCanceledNotCountedAsFail(t *testing.T) {
	var agg usageAgg
	for _, e := range mixedEntries() {
		aggBump(&agg, e)
	}
	if agg.Requests != 4 {
		t.Fatalf("requests=%d want 4", agg.Requests)
	}
	if agg.Fails != 1 {
		t.Fatalf("fails=%d want 1（只有 error 算失败）", agg.Fails)
	}
	if agg.Canceled != 1 {
		t.Fatalf("canceled=%d want 1（取消要单独可见）", agg.Canceled)
	}
}

// 趋势图分桶：取消进 cx，不进 fail。
func TestCanceledSeriesSeparated(t *testing.T) {
	series := buildUsageSeries(mixedEntries(), "day")
	if len(series) != 1 {
		t.Fatalf("series len=%d want 1", len(series))
	}
	p := series[0]
	if p.Requests != 4 {
		t.Fatalf("req=%d want 4", p.Requests)
	}
	if p.Fails != 1 {
		t.Fatalf("fail=%d want 1（只有 error）", p.Fails)
	}
	if p.Canceled != 1 {
		t.Fatalf("cx=%d want 1", p.Canceled)
	}
	// 成功数 = req - fail - cx，必须能对上，否则图表柱子高度会错位。
	if got := p.Requests - p.Fails - p.Canceled; got != 2 {
		t.Fatalf("成功数=%d want 2", got)
	}
}

// 回归护栏：真的 error 必须仍然被算成失败（别把修正做成「全都不算」）。
func TestErrorStillCountedAsFailure(t *testing.T) {
	es := []UsageEntry{{Status: "error", Error: "upstream 5xx"}}
	var agg usageAgg
	for _, e := range es {
		aggBump(&agg, e)
	}
	if agg.Fails != 1 {
		t.Fatalf("error 必须仍算失败，fails=%d", agg.Fails)
	}
	if len(errStats(es)) != 1 {
		t.Fatal("error 必须仍进错误透视")
	}
	if s := buildUsageSeries(es, "day"); len(s) != 1 || s[0].Fails != 1 {
		t.Fatalf("error 必须仍进趋势图 fail，got %+v", s)
	}
}

// 只有 canceled 时，失败数必须是 0（面板不能报红）。
func TestOnlyCanceledMeansZeroFailures(t *testing.T) {
	es := []UsageEntry{
		{Status: "canceled", Error: "客户端断开（下游取消）: context canceled"},
		{Status: "canceled", Error: "客户端断开（下游取消）: context canceled"},
	}
	var agg usageAgg
	for _, e := range es {
		aggBump(&agg, e)
	}
	if agg.Fails != 0 {
		t.Fatalf("全是取消时失败数应为 0，实际 %d", agg.Fails)
	}
	if agg.Canceled != 2 {
		t.Fatalf("canceled=%d want 2", agg.Canceled)
	}
	if len(errStats(es)) != 0 {
		t.Fatalf("全是取消时错误透视为空，实际 %+v", errStats(es))
	}
	if s := buildUsageSeries(es, "day"); s[0].Fails != 0 || s[0].Canceled != 2 {
		t.Fatalf("series=%+v", s[0])
	}
}
