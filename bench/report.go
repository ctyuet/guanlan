package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"time"
)

// rule 是 Worker 规则文件里的一条规则，压测器用它算出“应该被判热”的 key。
type rule struct {
	App        string `json:"app"`
	Prefix     string `json:"prefix"`
	WindowMs   uint32 `json:"window_ms"`
	Threshold  uint32 `json:"threshold"`
	HotTTLMs   uint32 `json:"hot_ttl_ms"`
	ValueTTLMs uint32 `json:"value_ttl_ms"`

	RenewThreshold uint32 `json:"renew_threshold"`
}

// renewAt 返回生效的续期阈值：没有设置时是判热阈值的一半，向上取整，和 Worker 的算法相同。
func (r rule) renewAt() uint32 {
	if r.RenewThreshold > 0 {
		return r.RenewThreshold
	}
	return r.Threshold/2 + r.Threshold%2
}

// loadRule 读取规则文件里 demo-server 用到的那条规则（app demo，前缀 item:）。
func loadRule(path string) (rule, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return rule{}, err
	}
	var rules []rule
	if err := json.Unmarshal(b, &rules); err != nil {
		return rule{}, fmt.Errorf("%s: %w", path, err)
	}
	for _, r := range rules {
		if r.App == "demo" && r.Prefix == "item:" {
			return r, nil
		}
	}
	return rule{}, fmt.Errorf("%s has no rule for app demo, prefix item:", path)
}

// zipfHotSet 按 Zipf 的概率公式，算出一个窗口内期望访问次数达到阈值的 id 个数，以及它们占总流量的比例。
// 这是“应该被判热”的集合，开启观澜后 Redis 请求量的下降比例应该接近这个比例。
func zipfHotSet(n int, s, rate float64, r rule) (count int, share float64) {
	weights := make([]float64, n)
	var sum float64
	for k := range n {
		weights[k] = math.Pow(1+float64(k), -s)
		sum += weights[k]
	}
	perWindow := rate * float64(r.WindowMs) / 1000
	for _, w := range weights {
		if p := w / sum; p*perWindow >= float64(r.Threshold) {
			count++
			share += p
		}
	}
	return count, share
}

// percentile 返回已排序的 sorted 的 p 分位数（最近秩法），p 取 0～1。
func percentile(sorted []int64, p float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(p*float64(len(sorted)))) - 1
	return sorted[min(max(i, 0), len(sorted)-1)]
}

func median(xs []float64) float64 {
	if len(xs) == 0 {
		return math.NaN()
	}
	s := slices.Clone(xs)
	slices.Sort(s)
	if n := len(s); n%2 == 1 {
		return s[n/2]
	} else {
		return (s[n/2-1] + s[n/2]) / 2
	}
}

func ms(ns int64) string { return fmt.Sprintf("%.3f", float64(ns)/1e6) }

// suspicious 判断计数核对的差值是否大到不能用握手命令和读取时差解释：超过 50 条，并且超过总数的 1%。
func suspicious(diff, total int64) bool {
	if diff < 0 {
		diff = -diff
	}
	return diff > 50 && diff*100 > total
}

func change(off, on float64) string {
	if off == 0 {
		return "–"
	}
	return fmt.Sprintf("%+.1f%%", (on-off)/off*100)
}

// writeCompare 输出对照实验的每组明细和中位数汇总。作废的组照常列出明细，但不计入汇总。
func writeCompare(b *strings.Builder, groups []groupResult) {
	b.WriteString("### Redis 请求量与接口延迟\n\n")
	b.WriteString("| 观澜 | 轮次 | 实际速率（次/秒） | Redis 命令/秒 | 每个请求的 Redis 命令 | 热 key 数 | 本地承担 | 热 key 命中率 | P50 (ms) | P90 (ms) | P99 (ms) | 最大 (ms) | 失败 / 丢弃 | 计数核对 | 结论 |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, g := range groups {
		secs := g.window.Seconds()
		hot, local, hit := "–", "–", "–"
		if g.on {
			hot = fmt.Sprint(g.hotKeys)
			local = fmt.Sprintf("%.1f%%", float64(g.local)/float64(g.gets)*100)
			hit = fmt.Sprintf("%.2f%%", g.hitRate()*100)
		}
		diff := g.redisCmds - g.expected
		check := fmt.Sprintf("%+d", diff)
		if suspicious(diff, g.redisCmds) {
			check += " ⚠"
		}
		verdict := "有效"
		if why := g.invalid(); why != "" {
			verdict = "作废：" + why
		}
		fmt.Fprintf(b, "| %s | %d | %.0f | %.0f | %.3f | %s | %s | %s | %s | %s | %s | %s | %d / %d | %s | %s |\n",
			modeName(g.on), g.round, float64(g.ok)/secs, float64(g.redisCmds)/secs, float64(g.redisCmds)/float64(g.gets), hot, local, hit,
			ms(percentile(g.lat, 0.5)), ms(percentile(g.lat, 0.9)), ms(percentile(g.lat, 0.99)), ms(percentile(g.lat, 1)),
			g.failed, g.dropped, check, verdict)
	}
	workers := 0
	for _, g := range groups {
		workers = max(workers, g.workers)
	}
	if workers > 1 {
		fmt.Fprintf(b, "\n开启观澜的组里，SDK 看到 %d 个 Worker。\n", workers)
	}
	b.WriteString("\n计数核对 = Redis 统计的命令数 − 按 demo-server 计数推算的命令数。差值来自新建连接的握手命令（每条连接 3 条），" +
		"以及两次读取计数之间相差的几毫秒，相对窗口内几万条命令可以忽略。标了 ⚠ 的组差值过大，可能有别的客户端在访问 Redis。\n\n" +
		"一组有失败或丢弃的请求（压测器没跟上设定速率，流量和其他组不同），或者计数核对差值过大，就作废，不计入汇总。\n\n")

	var offs, ons []groupResult
	rounds, invalid := 0, 0
	for _, g := range groups {
		rounds = max(rounds, g.round)
		switch {
		case g.invalid() != "":
			invalid++
		case g.on:
			ons = append(ons, g)
		default:
			offs = append(offs, g)
		}
	}
	if len(offs) == 0 || len(ons) == 0 {
		b.WriteString("**没有汇总：** 开启或关闭观澜中有一种没有有效的组，请重测。\n\n")
		return
	}
	if invalid > 0 {
		fmt.Fprintf(b, "**注意：** 有 %d 组作废，汇总只用有效的组。", invalid)
		if len(offs) < rounds || len(ons) < rounds {
			fmt.Fprintf(b, "有效组不足 %d 轮，这份数据只能参考，建议重测。", rounds)
		}
		b.WriteString("\n\n")
	}
	med := func(gs []groupResult, f func(groupResult) float64) float64 {
		var xs []float64
		for _, g := range gs {
			xs = append(xs, f(g))
		}
		return median(xs)
	}
	type metric struct {
		name   string
		f      func(groupResult) float64
		format string
	}
	metrics := []metric{
		{"Redis 命令/秒", func(g groupResult) float64 { return float64(g.redisCmds) / g.window.Seconds() }, "%.0f"},
		{"每个请求的 Redis 命令", func(g groupResult) float64 { return float64(g.redisCmds) / float64(g.gets) }, "%.3f"},
		{"P50 (ms)", func(g groupResult) float64 { return float64(percentile(g.lat, 0.5)) / 1e6 }, "%.3f"},
		{"P90 (ms)", func(g groupResult) float64 { return float64(percentile(g.lat, 0.9)) / 1e6 }, "%.3f"},
		{"P99 (ms)", func(g groupResult) float64 { return float64(percentile(g.lat, 0.99)) / 1e6 }, "%.3f"},
	}
	fmt.Fprintf(b, "**汇总（有效组的中位数：关闭观澜 %d 组，开启观澜 %d 组）**\n\n| 指标 | 关闭观澜 | 开启观澜 | 变化 |\n|---|---|---|---|\n", len(offs), len(ons))
	for _, m := range metrics {
		off, on := med(offs, m.f), med(ons, m.f)
		fmt.Fprintf(b, "| %s | "+m.format+" | "+m.format+" | %s |\n", m.name, off, on, change(off, on))
	}
	fmt.Fprintf(b, "| 热 key 数（窗口结束时） | – | %.0f | |\n", med(ons, func(g groupResult) float64 { return float64(g.hotKeys) }))
	fmt.Fprintf(b, "| 本地承担的读取 | – | %.1f%% | |\n", med(ons, func(g groupResult) float64 { return float64(g.local) / float64(g.gets) * 100 }))
	fmt.Fprintf(b, "| 热 key 本地命中率 | – | %.2f%% | |\n\n", med(ons, func(g groupResult) float64 { return g.hitRate() * 100 }))
	b.WriteString("本地承担的读取 = 本地命中数 ÷ 全部读取，决定 Redis 少处理多少请求；热 key 本地命中率 = 本地命中数 ÷ 热 key 的读取，" +
		"未命中的是本地值到期刷新、刚判热还没写入本地时的读取（singleflight 合并后等待结果的也算未命中）。\n\n")
}

// writeDetect 输出判热延迟的分位数和每次的明细。
func writeDetect(b *strings.Builder, r detectResult, cfg config) {
	b.WriteString("### 判热延迟\n\n")
	bg := "无"
	if cfg.detectBgRate > 0 {
		bg = fmt.Sprintf("Zipf %.0f 次/秒", cfg.detectBgRate)
	}
	fmt.Fprintf(b, "后台流量：%s。每次挑一个原本很冷的 id，以 %.0f 次/秒突发访问，计时从第一个请求发出到 demo-server 的 SDK 收到判热推送。\n\n", bg, cfg.burstRate)
	lat := make([]int64, len(r.lat))
	for i, d := range r.lat {
		lat[i] = int64(d)
	}
	slices.Sort(lat)
	b.WriteString("| 次数 | P50 (ms) | P90 (ms) | P99 (ms) | 最小 (ms) | 最大 (ms) | 超时（3 秒） |\n|---|---|---|---|---|---|---|\n")
	fmt.Fprintf(b, "| %d | %s | %s | %s | %s | %s | %d |\n\n", len(lat), ms(percentile(lat, 0.5)), ms(percentile(lat, 0.9)),
		ms(percentile(lat, 0.99)), ms(percentile(lat, 0)), ms(percentile(lat, 1)), r.timeouts)
	if len(lat) > 0 && len(lat) < 100 {
		fmt.Fprintf(b, "样本只有 %d 个，按最近秩法 P99 就是最大值；要得到独立于最大值的 P99，至少需要 100 次。\n\n", len(lat))
	}
	var each []string
	for _, d := range r.lat {
		each = append(each, fmt.Sprintf("%.0f", float64(d)/float64(time.Millisecond)))
	}
	fmt.Fprintf(b, "每次（ms，按测量顺序）：%s\n\n", strings.Join(each, "、"))
	if r.bgDropped > 0 {
		fmt.Fprintf(b, "注意：后台流量丢弃了 %d 个请求，压测器没有跟上设定速率。\n\n", r.bgDropped)
	}
}
