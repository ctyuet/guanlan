package worker

import (
	"cmp"
	"context"
	"hash/maphash"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
	"github.com/ctyuet/guanlan/internal/registry"
	"github.com/ctyuet/guanlan/internal/window"
)

// numDetectorShards 是窗口表的分片数，必须是 2 的幂。
const numDetectorShards = 64

// appKey 是窗口表的键：窗口和热 key 状态都按应用隔离，不同应用的同名 key 互不影响。
type appKey struct{ app, key string }

type hotState struct {
	detectedAt time.Time // 这一轮判热的时刻，续期不改变它
	expiresAt  time.Time
	ttlMs      uint32
	valueTTLMs uint32
}

type detectorShard struct {
	mu      sync.Mutex
	windows map[appKey]*window.Window
	hot     map[appKey]hotState
	// peak 是上次重建 windows 以来回收前见过的最大窗口数。Go 的 map 删除元素后不缩小，
	// 回收后剩下的不到 peak 的 1/shrinkRatio 时，把剩下的复制到新 map，旧的表交给 GC。
	peak int
}

// shrinkRatio 和 minShrink 控制什么时候重建分片的窗口表，见 detectorShard.peak。
const (
	shrinkRatio = 4
	minShrink   = 1024
)

// Detector 汇总所有 SDK 的上报，用滑动窗口统计每个 key 的全局访问次数，
// 达到规则阈值就判热，并广播给同一应用的所有 SDK。它实现了 Handler。
//
// 判热之后，key 仍然照常被上报。热度还在，就在热 key 状态剩余的有效期不到一半时重新推送一次，
// SDK 收到后延长到期时间；热度消退后不再推送，SDK 侧到期失效。重新推送同时起到重试的作用。
type Detector struct {
	logger    *slog.Logger
	rules     atomic.Pointer[registry.RuleSet]
	broadcast func(app string, msg *guanlanpb.ServerMessage) int
	now       func() time.Time

	seed   maphash.Seed
	shards [numDetectorShards]detectorShard

	detected     atomic.Uint64 // 新判热的次数
	renewed      atomic.Uint64 // 续期推送的次数
	renewedBelow atomic.Uint64 // 续期时窗口内的次数低于判热阈值的次数，即靠续期阈值续上的次数
	counted      atomic.Uint64 // 匹配规则、计入窗口的 key 条数
	ignored      atomic.Uint64 // 没有匹配规则、直接丢弃的 key 条数

	ruleUpdates atomic.Uint64 // 规则被替换的次数，包括创建时的第一次
	ruleCount   atomic.Int64  // 当前的规则条数

	sweeps        atomic.Uint64
	reclaimed     atomic.Uint64 // 回收的窗口数
	expiredHot    atomic.Uint64 // 清理掉的过期热 key 状态数
	lastSweep     atomic.Int64  // 最近一次回收的总耗时（纳秒）
	lastSweepHold atomic.Int64  // 最近一次回收中，单个分片持锁最久的时间（纳秒）
}

// NewDetector 用给定的规则创建 Detector。logger 为 nil 时使用 slog.Default()。
func NewDetector(rules []registry.Rule, logger *slog.Logger) *Detector {
	if logger == nil {
		logger = slog.Default()
	}
	d := &Detector{logger: logger, now: time.Now, seed: maphash.MakeSeed()}
	for i := range d.shards {
		d.shards[i].windows = make(map[appKey]*window.Window)
		d.shards[i].hot = make(map[appKey]hotState)
	}
	d.SetRules(rules)
	return d
}

// SetRules 替换判热规则，下一批上报就按新规则统计。阈值和有效期立即生效；
// 窗口长度变了的 key 在下一次上报时换成新长度的窗口，之前的计数清零。
// 已经判热的 key 保持到期时间不变，续期时才用新的有效期。
func (d *Detector) SetRules(rules []registry.Rule) {
	d.rules.Store(registry.NewRuleSet(rules))
	d.ruleUpdates.Add(1)
	d.ruleCount.Store(int64(len(rules)))
}

// SetBroadcast 设置判热后的广播函数，通常是 Server.Broadcast。必须在开始服务之前调用。
func (d *Detector) SetBroadcast(f func(app string, msg *guanlanpb.ServerMessage) int) {
	d.broadcast = f
}

func (d *Detector) shard(key string) *detectorShard {
	return &d.shards[maphash.String(d.seed, key)&(numDetectorShards-1)]
}

// OnReport 把一批上报计入各 key 的窗口，新判热或需要续期的 key 汇总后一次广播出去。
// 没有匹配任何规则的 key 直接丢弃，不为它建窗口。
func (d *Detector) OnReport(app string, counts []*guanlanpb.KeyCount) {
	rules := d.rules.Load()
	now := d.now()
	var push []*guanlanpb.HotKey
	var counted uint64
	for _, kc := range counts {
		key := kc.GetKey()
		rule, ok := rules.Match(app, key)
		if !ok {
			continue
		}
		counted++
		k := appKey{app, key}
		s := d.shard(key)

		s.mu.Lock()
		w := s.windows[k]
		if w == nil || w.Size() != rule.Window() {
			w = window.New(rule.Window(), 0)
			s.windows[k] = w
		}
		sum := w.Add(now, uint64(kc.GetCount()))
		var detected, renewed bool
		// 续期阈值不高于判热阈值，没达到它的 key 既不会判热也不会续期，不必查热 key 状态。
		if sum >= uint64(rule.RenewAt()) {
			st, wasHot := s.hot[k]
			live := wasHot && now.Before(st.expiresAt)
			switch {
			case !live:
				// 没有判热或者已经过期：要达到判热阈值才重新判热。
				detected = sum >= uint64(rule.Threshold)
				st.detectedAt = now
			case st.expiresAt.Sub(now) <= rule.HotTTL()/2:
				// 仍然是热 key：剩余有效期不到一半时，达到续期阈值就续期。
				renewed = true
			}
			if detected || renewed {
				s.hot[k] = hotState{detectedAt: st.detectedAt, expiresAt: now.Add(rule.HotTTL()), ttlMs: rule.HotTTLMs, valueTTLMs: rule.ValueTTLMs}
			}
		}
		s.mu.Unlock()

		switch {
		case detected:
			d.detected.Add(1)
			d.logger.Info("hot key detected", "app", app, "key", key, "window_sum", sum, "threshold", rule.Threshold)
		case renewed:
			d.renewed.Add(1)
			if sum < uint64(rule.Threshold) {
				d.renewedBelow.Add(1)
			}
		default:
			continue
		}
		push = append(push, &guanlanpb.HotKey{Key: key, TtlMs: rule.HotTTLMs, ValueTtlMs: rule.ValueTTLMs})
	}
	d.counted.Add(counted)
	d.ignored.Add(uint64(len(counts)) - counted)

	if len(push) > 0 && d.broadcast != nil {
		for _, msg := range hotKeyBatches(push) {
			d.broadcast(app, msg)
		}
	}
}

// Sweep 回收窗口内已经没有计数的窗口，以及已经过期的热 key 状态，一次只锁一个分片。
// 返回回收的窗口数和清理的热 key 状态数。
//
// 窗口内没有计数时，删掉它不会改变任何结果：之后这个 key 再有上报，新建的窗口和留着的旧窗口
// 算出的总数相同。所以这里不需要“空闲多久才回收”的参数，窗口一滑空就可以删。
func (d *Detector) Sweep() (windows, hot int) {
	start := d.now()
	var maxHold time.Duration
	for i := range d.shards {
		s := &d.shards[i]
		s.mu.Lock()
		now := d.now()
		s.peak = max(s.peak, len(s.windows))
		for k, w := range s.windows {
			if w.Idle(now) {
				delete(s.windows, k)
				windows++
			}
		}
		if s.peak >= minShrink && len(s.windows) < s.peak/shrinkRatio {
			m := make(map[appKey]*window.Window, len(s.windows))
			maps.Copy(m, s.windows)
			s.windows, s.peak = m, len(m)
		}
		for k, st := range s.hot {
			if !now.Before(st.expiresAt) {
				delete(s.hot, k)
				hot++
			}
		}
		maxHold = max(maxHold, d.now().Sub(now))
		s.mu.Unlock()
	}
	d.sweeps.Add(1)
	d.reclaimed.Add(uint64(windows))
	d.expiredHot.Add(uint64(hot))
	d.lastSweep.Store(int64(d.now().Sub(start)))
	d.lastSweepHold.Store(int64(maxHold))
	return windows, hot
}

// RunSweeper 每隔 interval 调用一次 Sweep，直到 ctx 结束。interval <= 0 时不回收。
func (d *Detector) RunSweeper(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		return
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			d.Sweep()
		}
	}
}

// HotKeys 返回应用当前所有未过期的热 key，ttl_ms 是剩余的有效期。顺带删掉已经过期的热 key 状态。
func (d *Detector) HotKeys(app string) []*guanlanpb.HotKey {
	now := d.now()
	var out []*guanlanpb.HotKey
	for i := range d.shards {
		s := &d.shards[i]
		s.mu.Lock()
		for k, st := range s.hot {
			left := st.expiresAt.Sub(now)
			if left <= 0 {
				delete(s.hot, k)
				continue
			}
			if k.app == app {
				out = append(out, &guanlanpb.HotKey{Key: k.key, TtlMs: ceilMs(left), ValueTtlMs: st.valueTTLMs})
			}
		}
		s.mu.Unlock()
	}
	return out
}

// HotKeyInfo 描述一个热 key 的状态，供调试接口使用。
type HotKeyInfo struct {
	App        string    `json:"app"`
	Key        string    `json:"key"`
	DetectedAt time.Time `json:"detected_at"` // 这一轮判热的时刻，续期不改变它
	ExpiresAt  time.Time `json:"expires_at"`
}

// HotKeyList 返回当前未过期的热 key，app 为空时返回所有应用的，按应用、判热时刻、key 排序。
// 它只读取，不清理过期的状态。
func (d *Detector) HotKeyList(app string) []HotKeyInfo {
	now := d.now()
	out := []HotKeyInfo{}
	for i := range d.shards {
		s := &d.shards[i]
		s.mu.Lock()
		for k, st := range s.hot {
			if (app == "" || k.app == app) && now.Before(st.expiresAt) {
				out = append(out, HotKeyInfo{App: k.app, Key: k.key, DetectedAt: st.detectedAt, ExpiresAt: st.expiresAt})
			}
		}
		s.mu.Unlock()
	}
	slices.SortFunc(out, func(a, b HotKeyInfo) int {
		return cmp.Or(cmp.Compare(a.App, b.App), a.DetectedAt.Compare(b.DetectedAt), cmp.Compare(a.Key, b.Key))
	})
	return out
}

// DetectorStats 是 Detector 的计数器快照。
type DetectorStats struct {
	Windows               int    `json:"windows"`                 // 当前的窗口数
	HotKeys               int    `json:"hot_keys"`                // 当前的热 key 状态数（可能包含已过期、尚未清理的）
	Detected              uint64 `json:"detected"`                // 新判热的次数
	Renewed               uint64 `json:"renewed"`                 // 续期推送的次数
	RenewedBelowThreshold uint64 `json:"renewed_below_threshold"` // 续期时窗口内的次数低于判热阈值的次数：只按判热阈值的话这次续不上
	CountedKeys           uint64 `json:"counted_keys"`            // 匹配规则、计入窗口的 key 条数
	IgnoredKeys           uint64 `json:"ignored_keys"`            // 没有匹配规则、直接丢弃的 key 条数
	Rules                 int    `json:"rules"`                   // 当前的规则条数
	RuleUpdates           uint64 `json:"rule_updates"`            // 规则被替换的次数，包括启动时的第一次

	Sweeps           uint64  `json:"sweeps"`             // 回收的次数
	ReclaimedWindows uint64  `json:"reclaimed_windows"`  // 回收的窗口数（窗口内已经没有计数）
	ExpiredHotKeys   uint64  `json:"expired_hot_keys"`   // 回收时清理掉的过期热 key 状态数
	LastSweepMs      float64 `json:"last_sweep_ms"`      // 最近一次回收的总耗时
	LastSweepHoldMs  float64 `json:"last_sweep_hold_ms"` // 最近一次回收中，单个分片持锁最久的时间，这期间这个分片的上报要等待
}

// Stats 返回计数器快照。
func (d *Detector) Stats() DetectorStats {
	st := DetectorStats{
		Detected:              d.detected.Load(),
		Renewed:               d.renewed.Load(),
		RenewedBelowThreshold: d.renewedBelow.Load(),
		CountedKeys:           d.counted.Load(),
		IgnoredKeys:           d.ignored.Load(),
		Rules:                 int(d.ruleCount.Load()),
		RuleUpdates:           d.ruleUpdates.Load(),

		Sweeps:           d.sweeps.Load(),
		ReclaimedWindows: d.reclaimed.Load(),
		ExpiredHotKeys:   d.expiredHot.Load(),
		LastSweepMs:      float64(d.lastSweep.Load()) / 1e6,
		LastSweepHoldMs:  float64(d.lastSweepHold.Load()) / 1e6,
	}
	for i := range d.shards {
		s := &d.shards[i]
		s.mu.Lock()
		st.Windows += len(s.windows)
		st.HotKeys += len(s.hot)
		s.mu.Unlock()
	}
	return st
}

// ceilMs 把剩余时间向上取整到毫秒，不足 1ms 的也算 1ms，避免下发 0 被当成没有有效期。
func ceilMs(d time.Duration) uint32 {
	ms := (d + time.Millisecond - 1) / time.Millisecond
	return uint32(max(ms, 1))
}
