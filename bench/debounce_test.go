package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWaveAt(t *testing.T) {
	w := wave{highFor: 20 * time.Second, lowFor: 70 * time.Second, offset: 15 * time.Second}
	for _, tc := range []struct {
		t    time.Duration
		high bool
		left time.Duration
	}{
		{0, true, 5 * time.Second},                      // 起点在高的那段第 15 秒
		{5 * time.Second, false, 70 * time.Second},      // 正好切到低的那段
		{74 * time.Second, false, time.Second},          // 低的那段最后 1 秒
		{75 * time.Second, true, 20 * time.Second},      // 下一个周期
		{180 * time.Second, true, 5 * time.Second},      // 两个周期之后回到起点
		{95*time.Second + 1, false, 70*time.Second - 1}, // 刚过高的那段
	} {
		high, left := w.at(tc.t)
		if high != tc.high || left != tc.left {
			t.Errorf("at(%v) = %v, %v; want %v, %v", tc.t, high, left, tc.high, tc.left)
		}
	}
}

func TestWriteRulesVariant(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "rules.json")
	if err := os.WriteFile(src, []byte(`[
		{"app":"demo","prefix":"item:","window_ms":1000,"threshold":30,"hot_ttl_ms":60000,"value_ttl_ms":10000},
		{"app":"demo","prefix":"user:","window_ms":1000,"threshold":50,"hot_ttl_ms":60000,"value_ttl_ms":10000}]`), 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := loadRule(src)
	if err != nil {
		t.Fatal(err)
	}
	read := func(path string) []rule {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var rules []rule
		if err := json.Unmarshal(b, &rules); err != nil {
			t.Fatal(err)
		}
		return rules
	}

	off, err := writeRulesVariant(src, dir, r, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := read(off); len(got) != 2 || got[0].RenewThreshold != 30 || got[1].RenewThreshold != 0 || got[1].Threshold != 50 {
		t.Fatalf("without debounce: %+v, want renew_threshold 30 only on item:", got)
	}
	on, err := writeRulesVariant(src, dir, r, true)
	if err != nil {
		t.Fatal(err)
	}
	if got := read(on); len(got) != 2 || got[0].RenewThreshold != 0 || got[0].renewAt() != 15 {
		t.Fatalf("with debounce: %+v, want the rule unchanged", got)
	}
}

func TestParseFlagsDebounce(t *testing.T) {
	c, err := parseFlags([]string{"-scenario", "debounce"})
	if err != nil || !c.includes("debounce") || c.includes("compare") || c.debounceKeys != 20 {
		t.Fatalf("debounce: %+v, %v", c, err)
	}
	if c, _ := parseFlags(nil); c.includes("debounce") {
		t.Fatal("-scenario all should not include debounce")
	}
	for _, args := range [][]string{
		{"-scenario", "debounce", "-debounce-low", "1"},
		{"-scenario", "debounce", "-debounce-high", "1.05"},
		{"-scenario", "debounce", "-debounce-cycles", "0"},
		{"-scenario", "debounce", "-etcd", "10.0.0.5:2379"},
		{"-scenario", "debounce", "-instances", "2"},
	} {
		if _, err := parseFlags(args); err == nil {
			t.Errorf("parseFlags(%q) accepted invalid flags", args)
		}
	}

	r := rule{WindowMs: 1000, Threshold: 30, HotTTLMs: 60_000}
	if err := checkDebounce(c, r); err != nil {
		t.Fatalf("checkDebounce with the defaults: %v", err)
	}
	bad := func(f func(*config, *rule)) error {
		c, r := c, r
		f(&c, &r)
		return checkDebounce(c, r)
	}
	for name, f := range map[string]func(*config, *rule){
		"renew equals threshold": func(_ *config, r *rule) { r.RenewThreshold = 30 },
		"low near renew":         func(c *config, _ *rule) { c.debounceLow = 0.55 },
		"low shorter than ttl":   func(c *config, _ *rule) { c.debounceLowFor = 50 * time.Second },
	} {
		if bad(f) == nil {
			t.Errorf("%s: checkDebounce accepted it", name)
		}
	}
}

func TestWriteDebounce(t *testing.T) {
	cfg := config{debounceKeys: 20, debounceHigh: 1.2, debounceLow: 0.7, debounceHighFor: 20 * time.Second,
		debounceLowFor: 70 * time.Second, debounceCycles: 3, debounceRuns: 1}
	r := rule{WindowMs: 1000, Threshold: 30, HotTTLMs: 60_000}
	results := []debounceResult{
		{debounce: false, round: 1, renewAt: 30, window: 270 * time.Second, detected: 60, renewed: 10,
			gets: 100_000, local: 60_000, redisLayer: 40_000, redisCmds: 54_000, lat: []int64{1e6, 2e6}},
		{debounce: true, round: 1, renewAt: 15, window: 270 * time.Second, detected: 0, renewed: 90, renewedBelow: 80,
			gets: 100_000, local: 90_000, redisLayer: 10_000, redisCmds: 13_500, lat: []int64{1e6}, dropped: 1},
	}
	var b strings.Builder
	writeDebounce(&b, results, cfg, r)
	out := b.String()
	for _, want := range []string{
		"| 不防抖动 | 1 | 30 | 60 | 1.00 | 10 | 0 | 100000 | 60.0% | 40000 | 200 | 1.000 | 2.000 | 0 / 0 | 有效 |",
		"| 防抖动 | 1 | 15 | 0 | 0.00 | 90 | 80 | 100000 | 90.0% | 10000 | 50 | 1.000 | 1.000 | 0 / 1 | 作废：丢弃 1 个请求 |",
		"**没有汇总：**", // 防抖动唯一的一组作废了
	} {
		if !strings.Contains(out, want) {
			t.Errorf("report missing %q:\n%s", want, out)
		}
	}

	results[1].dropped = 0
	b.Reset()
	writeDebounce(&b, results, cfg, r)
	out = b.String()
	for _, want := range []string{"| 每个 key 每周期判热 | 1.00 | 0.00 |", "| 本地承担的读取 | 60.0% | 90.0% |", "| Redis 命令/秒 | 200 | 50 |"} {
		if !strings.Contains(out, want) {
			t.Errorf("summary missing %q:\n%s", want, out)
		}
	}
}
