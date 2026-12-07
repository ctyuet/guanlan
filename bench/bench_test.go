package main

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestNanotimeResolution(t *testing.T) {
	// 连续读取，找出能分辨的最小时间差。压测要量亚毫秒的请求，精度必须远小于 1 毫秒。
	minStep := int64(math.MaxInt64)
	prev := nanotime()
	for range 100_000 {
		now := nanotime()
		if now < prev {
			t.Fatalf("clock went backwards: %d -> %d", prev, now)
		}
		if d := now - prev; d > 0 && d < minStep {
			minStep = d
		}
		prev = now
	}
	if minStep > 10_000 {
		t.Fatalf("smallest clock step is %v, want under 10µs (%s)", time.Duration(minStep), clockSource)
	}
	t.Logf("%s: smallest step %v", clockSource, time.Duration(minStep))
}

func TestPercentile(t *testing.T) {
	s := []int64{10, 20, 30, 40, 50, 60, 70, 80, 90, 100}
	for _, tc := range []struct {
		p    float64
		want int64
	}{{0, 10}, {0.5, 50}, {0.9, 90}, {0.99, 100}, {1, 100}} {
		if got := percentile(s, tc.p); got != tc.want {
			t.Errorf("percentile(%v) = %d, want %d", tc.p, got, tc.want)
		}
	}
	if percentile(nil, 0.5) != 0 {
		t.Error("percentile of an empty slice should be 0")
	}
	if m := median([]float64{3, 1, 2, 10}); m != 2.5 {
		t.Errorf("median = %v, want 2.5", m)
	}
}

func TestZipfHotSet(t *testing.T) {
	r := rule{WindowMs: 1000, Threshold: 30}
	n, share := zipfHotSet(10_000, 1.1, 3000, r)
	if n < 5 || n > 20 || share < 0.3 || share > 0.6 {
		t.Fatalf("hot set at 1%% threshold = %d keys, %.1f%% of traffic", n, share*100)
	}
	// 阈值越低，热 key 越多、占比越大；阈值高到谁都达不到时为空。
	n2, share2 := zipfHotSet(10_000, 1.1, 3000, rule{WindowMs: 1000, Threshold: 10})
	if n2 <= n || share2 <= share {
		t.Fatalf("lower threshold gave %d keys / %.3f, want more than %d / %.3f", n2, share2, n, share)
	}
	if n3, _ := zipfHotSet(10_000, 1.1, 3000, rule{WindowMs: 1000, Threshold: 3000}); n3 != 0 {
		t.Fatalf("threshold equal to the total rate gave %d hot keys", n3)
	}
	t.Logf("rate 3000/s, threshold 30: %d hot keys, %.1f%% of traffic", n, share*100)
}

func TestZipfIDsDeterministic(t *testing.T) {
	a, b := zipfIDs(7, 1.1, 1000), zipfIDs(7, 1.1, 1000)
	counts := make(map[int]int)
	for range 10_000 {
		x, y := a(), b()
		if x != y {
			t.Fatal("same seed produced different sequences")
		}
		if x < 0 || x >= 1000 {
			t.Fatalf("id %d out of range", x)
		}
		counts[x]++
	}
	if counts[0] <= counts[1] || counts[1] <= counts[10] {
		t.Fatalf("not Zipf-shaped: id0=%d id1=%d id10=%d", counts[0], counts[1], counts[10])
	}
}

func TestColdIDs(t *testing.T) {
	ids := coldIDs(newRand(1), 10_000, 20)
	seen := make(map[int]bool)
	for _, id := range ids {
		if id < 9000 || id >= 10_000 || seen[id] {
			t.Fatalf("coldIDs = %v: want 20 distinct ids from the coldest 10%%", ids)
		}
		seen[id] = true
	}
}

// TestLoadGenRate：开环压测按设定速率发送，统计窗口外开始的请求不计入。
func TestLoadGenRate(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/item/") {
			http.NotFound(w, r)
			return
		}
		hits.Add(1)
		w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	rec := newRecorder(8)
	g := &loadGen{targets: []string{srv.URL}, client: newHTTPClient(8), workers: 8, rec: rec}
	ctx, cancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
	defer cancel()
	go func() {
		time.Sleep(200 * time.Millisecond) // 前 200ms 是“预热”，不记录
		rec.on.Store(true)
	}()
	sent, dropped := g.run(ctx, 1000, func() int { return 1 })

	if dropped != 0 {
		t.Fatalf("dropped %d requests at 1000/s against a local server", dropped)
	}
	if sent < 1100 || sent > 1250 {
		t.Fatalf("sent %d requests in 1.2s at 1000/s", sent)
	}
	if hits.Load() != sent {
		t.Fatalf("server saw %d requests, generator sent %d", hits.Load(), sent)
	}
	recorded := rec.ok.Load()
	if recorded < 900 || recorded > 1060 || rec.failed.Load() != 0 {
		t.Fatalf("recorded ok=%d failed=%d, want about 1000 (only the last second)", recorded, rec.failed.Load())
	}
	lat := rec.latencies()
	if int64(len(lat)) != recorded || lat[0] <= 0 || lat[0] > lat[len(lat)-1] {
		t.Fatalf("latencies not recorded or not sorted: n=%d first=%d last=%d", len(lat), lat[0], lat[len(lat)-1])
	}
}

func TestParseFlags(t *testing.T) {
	c, err := parseFlags(nil)
	if err != nil || c.scenario != "all" || c.rate != 3000 || c.runs != 3 || c.warmup != 30*time.Second {
		t.Fatalf("defaults = %+v, %v", c, err)
	}
	for _, args := range [][]string{{"-scenario", "x"}, {"-zipf-s", "1"}, {"-rate", "0"}, {"-ids", "10", "-detect-runs", "20"}} {
		if _, err := parseFlags(args); err == nil {
			t.Errorf("parseFlags(%q) accepted invalid flags", args)
		}
	}
}

func TestLoadRule(t *testing.T) {
	r, err := loadRule("rules.json")
	if err != nil || r.Threshold == 0 || r.WindowMs == 0 {
		t.Fatalf("loadRule(rules.json) = %+v, %v", r, err)
	}
}

func TestSuspicious(t *testing.T) {
	for _, tc := range []struct {
		diff, total int64
		want        bool
	}{{12, 30_000, false}, {-5, 30_000, false}, {49, 1000, false}, {250, 30_000, false}, {600, 30_000, true}, {-600, 30_000, true}} {
		if got := suspicious(tc.diff, tc.total); got != tc.want {
			t.Errorf("suspicious(%d, %d) = %v, want %v", tc.diff, tc.total, got, tc.want)
		}
	}
}

// TestWriteCompare：报告里有每组明细、热 key 数和两种命中比例，汇总取各组的中位数。
func TestWriteCompare(t *testing.T) {
	lat := []int64{1e6, 2e6, 3e6}
	groups := []groupResult{
		{on: false, round: 1, window: time.Second, ok: 3000, lat: lat, redisCmds: 3300, expected: 3300, gets: 3000},
		{on: true, round: 1, window: time.Second, ok: 3000, lat: lat, redisCmds: 1800, expected: 1797, gets: 3000,
			local: 1290, misses: 10, hotKeys: 11},
	}
	var b strings.Builder
	writeCompare(&b, groups)
	out := b.String()
	for _, want := range []string{
		"| on | 1 | 3000 | 1800 | 0.600 | 11 | 43.0% | 99.23% |", // 热 key 数、本地承担、热 key 命中率
		"| Redis 命令/秒 | 3300 | 1800 | -45.5% |",
		"| 热 key 数（窗口结束时） | – | 11 | |",
		"| 热 key 本地命中率 | – | 99.23% | |",
		"| +3 |", // 计数核对
	} {
		if !strings.Contains(out, want) {
			t.Errorf("report has no %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "+3 ⚠") { // 说明文字里本身有 ⚠，只看这一格
		t.Errorf("a 3-command difference was flagged as suspicious:\n%s", out)
	}
}

// TestWriteDetect：样本少时注明 P99 等于最大值；后台流量有丢弃时给出警告。
func TestWriteDetect(t *testing.T) {
	cfg := config{burstRate: 5000, detectBgRate: 3000}
	var b strings.Builder
	writeDetect(&b, detectResult{lat: []time.Duration{300 * time.Millisecond, 100 * time.Millisecond}, bgDropped: 7}, cfg)
	out := b.String()
	for _, want := range []string{"| 2 | 100.000 |", "P99 就是最大值", "丢弃了 7 个请求", "每次（ms，按测量顺序）：300、100"} {
		if !strings.Contains(out, want) {
			t.Errorf("detect report has no %q:\n%s", want, out)
		}
	}
}

// TestWriteCompareSkipsInvalid：有丢弃的组标为作废、不计入中位数；某种模式没有有效组时不出汇总。
func TestWriteCompareSkipsInvalid(t *testing.T) {
	fast, slow := []int64{1e6, 1e6, 1e6}, []int64{9e6, 9e6, 9e6}
	off := func(round int, lat []int64, dropped int64) groupResult {
		return groupResult{round: round, window: time.Second, ok: 3000, lat: lat, redisCmds: 3000, expected: 3000, gets: 3000, dropped: dropped}
	}
	on := groupResult{on: true, round: 1, window: time.Second, ok: 3000, lat: fast, redisCmds: 1500, expected: 1500, gets: 3000, local: 1500}

	var b strings.Builder
	writeCompare(&b, []groupResult{off(1, slow, 706), on, off(2, fast, 0)})
	out := b.String()
	for _, want := range []string{
		"作废：丢弃 706 个请求",
		"有 1 组作废，汇总只用有效的组",
		"关闭观澜 1 组，开启观澜 1 组",
		"| P50 (ms) | 1.000 | 1.000 |", // 作废组的 9ms 没有进入关闭组的中位数
	} {
		if !strings.Contains(out, want) {
			t.Errorf("report has no %q:\n%s", want, out)
		}
	}

	b.Reset()
	writeCompare(&b, []groupResult{off(1, slow, 5), on})
	if out := b.String(); !strings.Contains(out, "没有汇总") || strings.Contains(out, "**汇总") {
		t.Errorf("summary printed although every off group is invalid:\n%s", out)
	}

	failedOn := on
	failedOn.failed = 3
	if why := failedOn.invalid(); why != "失败 3 个请求" {
		t.Errorf("invalid() = %q", why)
	}
}

func TestDirtyFlags(t *testing.T) {
	for _, tc := range []struct {
		porcelain   string
		code, bench bool
	}{
		{"", false, false},
		{" M bench/report.go\n?? bench/new.go\n", false, true},
		{" M client.go\n", true, false},
		{" M docs/design.md\n M bench/main.go\n", true, true},
		{"R  old.go -> bench/new.go\n", false, true},
	} {
		code, bench := dirtyFlags(tc.porcelain)
		if code != tc.code || bench != tc.bench {
			t.Errorf("dirtyFlags(%q) = %v, %v; want %v, %v", tc.porcelain, code, bench, tc.code, tc.bench)
		}
	}
}

// TestWriteFull：缓存满场景的明细、作废标记，以及两种做法的对比汇总。
func TestWriteFull(t *testing.T) {
	cfg := config{fullCapacity: 50, fullFillers: 60, fullFillerRate: 40, burstRate: 5000, fullSurge: 15 * time.Second, fullFill: 20 * time.Second, fullRuns: 1}
	r := rule{WindowMs: 1000, Threshold: 30, ValueTTLMs: 10_000}
	lat := []int64{2e5, 3e5}
	results := []fullResult{
		{evict: true, round: 1, entries: 50, hot: true, stored: true, toHot: 300 * time.Millisecond, toStored: 309 * time.Millisecond,
			baseRedis: 500, surgeRedis: 520, surgeLat: lat, rejections: 4, evictions: 1},
		{evict: false, round: 1, entries: 50, hot: true, stored: true, toHot: 250 * time.Millisecond, toStored: 6250 * time.Millisecond,
			baseRedis: 500, surgeRedis: 1300, surgeLat: lat, rejections: 6000},
		{evict: false, round: 2, entries: 42, hot: true}, // 缓存没占满：作废
	}
	var b strings.Builder
	writeFull(&b, results, cfg, r)
	out := b.String()
	for _, want := range []string{
		"| 按热度淘汰 | 1 | 50/50 | 300 | 9.0 |",
		"| 一律拒绝 | 1 | 50/50 | 250 | 6000.0 |",
		"作废：暴涨前缓存只有 42 条，没占满",
		"按热度淘汰 1 轮，一律拒绝 1 轮",
		"| 判热 → 进入本地（中位数，ms） | 9.0 | 6000.0 |",
		"| 暴涨期间 Redis 命令/秒的增量 | 20 | 800 |",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("full report has no %q:\n%s", want, out)
		}
	}

	// 一种做法全部作废时不出汇总；暴涨期间没进入本地时如实写明。
	b.Reset()
	writeFull(&b, []fullResult{{evict: true, round: 1, entries: 50, hot: true, toHot: time.Second}}, cfg, r)
	if out := b.String(); !strings.Contains(out, "未进入（暴涨 15s 内）") || !strings.Contains(out, "没有汇总") {
		t.Errorf("unexpected report:\n%s", out)
	}
}

func TestParseFullFlags(t *testing.T) {
	if c, err := parseFlags([]string{"-scenario", "full"}); err != nil || !c.includes("full") || c.includes("compare") {
		t.Fatalf("-scenario full = %+v, %v", c, err)
	}
	if c, _ := parseFlags(nil); !c.includes("compare") || !c.includes("detect") || !c.includes("full") {
		t.Fatal("-scenario all should include every scenario")
	}
	if _, err := parseFlags([]string{"-full-capacity", "50", "-full-fillers", "50"}); err == nil {
		t.Error("accepted as many fillers as the capacity: the cache would never fill")
	}
}

func TestParseRuntimeProfiles(t *testing.T) {
	heap := "heap profile: 1: 2 [3: 4] @ heap/1048576\n...\n# runtime.MemStats\n# Alloc = 123\n# TotalAlloc = 999\n# HeapAlloc = 4567890\n# HeapSys = 1\n"
	if n, err := parseHeapAlloc(heap); err != nil || n != 4567890 {
		t.Fatalf("parseHeapAlloc = %d, %v", n, err)
	}
	if _, err := parseHeapAlloc("no stats here"); err == nil {
		t.Error("parseHeapAlloc accepted text without HeapAlloc")
	}
	if n, err := parseGoroutines("goroutine profile: total 42\n1 @ 0x1\n"); err != nil || n != 42 {
		t.Fatalf("parseGoroutines = %d, %v", n, err)
	}
	if _, err := parseGoroutines("something else"); err == nil {
		t.Error("parseGoroutines accepted an unexpected header")
	}
}

// TestWriteMemory：逐分钟一行，条目数取区间最大；条目数没超上限、堆平稳时判为通过，堆持续上涨时判为不通过。
func TestWriteMemory(t *testing.T) {
	cfg := config{memCapacity: 50, memRotate: time.Minute, memBatch: 60, memKeyRate: 40, memBgRate: 600, memDuration: 6 * time.Minute, memSample: 30 * time.Second}
	r := rule{WindowMs: 1000, Threshold: 30, HotTTLMs: 60_000}
	build := func(heapAt func(time.Duration) uint64) memResult {
		var res memResult
		for at := 30 * time.Second; at <= cfg.memDuration; at += cfg.memSample {
			entries := 50
			if at == 90*time.Second {
				entries = 49
			}
			res.samples = append(res.samples, memSample{at: at, batch: int(at / time.Minute), hotKeys: 120, entries: entries,
				heap: heapAt(at), goroutines: 30, workerWindows: int(at/time.Minute) * 60, workerHeap: 8 << 20})
		}
		return res
	}

	var b strings.Builder
	writeMemory(&b, build(func(time.Duration) uint64 { return 10 << 20 }), cfg, r)
	out := b.String()
	for _, want := range []string{
		"| 1m30s | 2 | 120 | 50 |", // 第二分钟里两次采样：49 和 50，取最大
		"本地条目数始终不超过上限：通过。采样到的最大值 50，上限 50",
		"前段到后段 +0.0%",
		"变化在 ±10% 以内，平稳",
		"没有失败或丢弃的请求",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("memory report has no %q:\n%s", want, out)
		}
	}

	// 一直在涨：中段到后段仍然上涨，判为疑似持续增长。
	b.Reset()
	writeMemory(&b, build(func(at time.Duration) uint64 { return uint64(at/time.Second) << 20 }), cfg, r) // 每秒涨 1 MB
	if out := b.String(); !strings.Contains(out, "**后半段仍在上涨，疑似持续增长**") {
		t.Errorf("a steadily growing heap was not flagged:\n%s", out)
	}

	// 台阶：第 3 分钟起多了 1.4 MB，之后平稳。前段到后段超过 10%，但中段到后段不变。
	b.Reset()
	writeMemory(&b, build(func(at time.Duration) uint64 {
		if at < 3*time.Minute {
			return 7 << 20
		}
		return 84 << 20 / 10
	}), cfg, r)
	if out := b.String(); !strings.Contains(out, "增长集中在前半段，后半段没有继续上涨") {
		t.Errorf("a one-time step was not described as such:\n%s", out)
	}
}

func TestTrimPprofHeader(t *testing.T) {
	in := "File: demo-server.exe\nBuild ID: C:\\Users\\someone\\AppData\\Local\\Temp\\x\\demo-server.exe\nType: inuse_space\nShowing nodes accounting for 1MB\n      flat  flat%\n"
	out := trimPprofHeader(in)
	if strings.Contains(out, "Users") || strings.Contains(out, "Build ID") || !strings.HasPrefix(out, "Showing nodes") {
		t.Fatalf("trimPprofHeader kept local paths or lost the table:\n%s", out)
	}
}

func TestMemoryScenarioIsOptIn(t *testing.T) {
	c, err := parseFlags(nil)
	if err != nil || c.includes("memory") {
		t.Fatalf("-scenario all should not include memory: %v", err)
	}
	if c, err := parseFlags([]string{"-scenario", "memory"}); err != nil || !c.includes("memory") || c.includes("compare") {
		t.Fatalf("-scenario memory = %+v, %v", c, err)
	}
	if _, err := parseFlags([]string{"-mem-duration", "200m"}); err == nil {
		t.Error("accepted so many batches that hot keys run into the cold ids")
	}
}
