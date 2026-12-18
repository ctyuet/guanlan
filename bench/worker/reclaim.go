package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// reclaimStats 是 Worker /debug/stats 里窗口回收用到的字段。
type reclaimStats struct {
	Detector struct {
		Windows          int     `json:"windows"`
		Sweeps           uint64  `json:"sweeps"`
		ReclaimedWindows uint64  `json:"reclaimed_windows"`
		LastSweepMs      float64 `json:"last_sweep_ms"`
		LastSweepHoldMs  float64 `json:"last_sweep_hold_ms"`
	} `json:"detector"`
}

// memPoint 是某一时刻一个 Worker 的窗口数和 GC 之后的堆。
type memPoint struct {
	windows int
	heap    uint64
}

// reclaimResult 是一个 Worker 在施压前、停止施压时和观察结束时的状态，以及观察期间的回收。
type reclaimResult struct {
	before, stopped, after memPoint
	emptiedIn              time.Duration // 停止施压后，窗口数第一次回到施压前的水平用了多久；没回到时为负
	reclaimed              uint64        // 观察期间回收的窗口数
	maxSweepMs, maxHoldMs  float64       // 观察期间单次回收的最长耗时、单个分片的最长持锁
}

// memSnapshot 让每个 Worker 先做一次 GC，再读窗口数和 GC 之后的堆。
func memSnapshot(ctx context.Context, hc *http.Client, cfg config) ([]memPoint, error) {
	out := make([]memPoint, len(cfg.debugAddrs))
	for i, addr := range cfg.debugAddrs {
		heap, err := heapAfterGC(ctx, hc, "http://"+addr)
		if err != nil {
			return nil, fmt.Errorf("worker %d: %w", i+1, err)
		}
		var st reclaimStats
		if err := getJSON(ctx, hc, "http://"+addr+"/debug/stats", &st); err != nil {
			return nil, fmt.Errorf("worker %d: %w", i+1, err)
		}
		out[i] = memPoint{windows: st.Detector.Windows, heap: heap}
	}
	return out, nil
}

// observeReclaim 在停止施压后观察 d 时长，每秒读一次每个 Worker 的回收计数，结束时再做一次 GC 读堆。
func observeReclaim(ctx context.Context, hc *http.Client, cfg config, before []memPoint, d time.Duration) ([]reclaimResult, error) {
	stopped, err := memSnapshot(ctx, hc, cfg)
	if err != nil {
		return nil, err
	}
	t0 := time.Now()
	res := make([]reclaimResult, len(cfg.debugAddrs))
	first := make([]reclaimStats, len(cfg.debugAddrs))
	for i := range res {
		res[i] = reclaimResult{before: before[i], stopped: stopped[i], emptiedIn: -1}
	}
	for tick := 0; ; tick++ {
		for i, addr := range cfg.debugAddrs {
			var st reclaimStats
			if err := getJSON(ctx, hc, "http://"+addr+"/debug/stats", &st); err != nil {
				return nil, fmt.Errorf("worker %d: %w", i+1, err)
			}
			if tick == 0 {
				first[i] = st
				continue
			}
			r := &res[i]
			r.reclaimed = st.Detector.ReclaimedWindows - first[i].Detector.ReclaimedWindows
			if st.Detector.Sweeps > first[i].Detector.Sweeps {
				r.maxSweepMs = max(r.maxSweepMs, st.Detector.LastSweepMs)
				r.maxHoldMs = max(r.maxHoldMs, st.Detector.LastSweepHoldMs)
			}
			if r.emptiedIn < 0 && st.Detector.Windows <= before[i].windows {
				r.emptiedIn = time.Since(t0)
			}
		}
		if time.Since(t0) >= d {
			break
		}
		if err := sleepCtx(ctx, time.Second); err != nil {
			return nil, err
		}
	}
	after, err := memSnapshot(ctx, hc, cfg)
	if err != nil {
		return nil, err
	}
	for i := range res {
		res[i].after = after[i]
	}
	return res, nil
}

// writeReclaim 输出停止施压之后各 Worker 回收窗口的情况。
func writeReclaim(b *strings.Builder, res []reclaimResult, d time.Duration) {
	fmt.Fprintf(b, "### 停止施压之后\n\n停止施压后观察 %s，每秒读一次 `/debug/stats`。堆是 Worker 先做一次 GC 之后的 HeapAlloc（经 `/debug/pprof/heap?gc=1`）。"+
		"回收耗时、持锁取观察期间的最大值；窗口清空指窗口数回到施压前的水平，从停止施压算起，精度 1 秒。\n\n", d)
	b.WriteString("| Worker | 施压前：窗口 / 堆 | 停止时：窗口 / 堆 | 观察结束：窗口 / 堆 | 窗口清空 | 回收的窗口 | 单次回收最长 (ms) | 单个分片持锁最长 (ms) |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|\n")
	for i, r := range res {
		emptied := fmt.Sprintf("%.0f s", r.emptiedIn.Seconds())
		if r.emptiedIn < 0 {
			emptied = "观察期内没有"
		}
		fmt.Fprintf(b, "| %d | %d / %s | %d / %s | %d / %s | %s | %d | %.1f | %.2f |\n", i+1,
			r.before.windows, mb(r.before.heap), r.stopped.windows, mb(r.stopped.heap), r.after.windows, mb(r.after.heap),
			emptied, r.reclaimed, r.maxSweepMs, r.maxHoldMs)
	}
	b.WriteString("\n")
}

func mb(n uint64) string { return fmt.Sprintf("%.1f MB", float64(n)/(1<<20)) }

// heapAfterGC 让进程先做一次 GC，再读它的 HeapAlloc（pprof 堆 profile 文本格式的末尾带有 runtime.MemStats）。
func heapAfterGC(ctx context.Context, hc *http.Client, base string) (uint64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/debug/pprof/heap?gc=1&debug=1", nil)
	if err != nil {
		return 0, err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	return parseHeapAlloc(resp.Body)
}

func parseHeapAlloc(r io.Reader) (uint64, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), "# HeapAlloc = "); ok {
			return strconv.ParseUint(strings.TrimSpace(v), 10, 64)
		}
	}
	if err := sc.Err(); err != nil {
		return 0, err
	}
	return 0, fmt.Errorf("no HeapAlloc in heap profile")
}

func getJSON(ctx context.Context, hc *http.Client, url string, v any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}
