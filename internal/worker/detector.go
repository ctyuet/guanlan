package worker

import (
	"hash/maphash"
	"log/slog"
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
	expiresAt  time.Time
	ttlMs      uint32
	valueTTLMs uint32
}

type detectorShard struct {
	mu      sync.Mutex
	windows map[appKey]*window.Window
	hot     map[appKey]hotState
}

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

	detected atomic.Uint64 // 新判热的次数
	renewed  atomic.Uint64 // 续期推送的次数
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

// SetRules 替换判热规则。已有的窗口保留原来的窗口长度。
func (d *Detector) SetRules(rules []registry.Rule) {
	d.rules.Store(registry.NewRuleSet(rules))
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
	for _, kc := range counts {
		key := kc.GetKey()
		rule, ok := rules.Match(app, key)
		if !ok {
			continue
		}
		k := appKey{app, key}
		s := d.shard(key)

		s.mu.Lock()
		w := s.windows[k]
		if w == nil {
			w = window.New(rule.Window(), 0)
			s.windows[k] = w
		}
		sum := w.Add(now, uint64(kc.GetCount()))
		var detected, renewed bool
		if sum >= uint64(rule.Threshold) {
			st, wasHot := s.hot[k]
			// 新判热、已经过期，或者剩余有效期不到一半：推送并重置到期时间。
			if !wasHot || st.expiresAt.Sub(now) <= rule.HotTTL()/2 {
				s.hot[k] = hotState{expiresAt: now.Add(rule.HotTTL()), ttlMs: rule.HotTTLMs, valueTTLMs: rule.ValueTTLMs}
				detected = !wasHot || now.After(st.expiresAt)
				renewed = !detected
			}
		}
		s.mu.Unlock()

		switch {
		case detected:
			d.detected.Add(1)
			d.logger.Info("hot key detected", "app", app, "key", key, "window_sum", sum, "threshold", rule.Threshold)
		case renewed:
			d.renewed.Add(1)
		default:
			continue
		}
		push = append(push, &guanlanpb.HotKey{Key: key, TtlMs: rule.HotTTLMs, ValueTtlMs: rule.ValueTTLMs})
	}

	if len(push) > 0 && d.broadcast != nil {
		for _, msg := range hotKeyBatches(push) {
			d.broadcast(app, msg)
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

// DetectorStats 是 Detector 的计数器快照。
type DetectorStats struct {
	Windows  int    // 当前的窗口数
	HotKeys  int    // 当前的热 key 状态数（可能包含已过期、尚未清理的）
	Detected uint64 // 新判热的次数
	Renewed  uint64 // 续期推送的次数
}

// Stats 返回计数器快照。
func (d *Detector) Stats() DetectorStats {
	st := DetectorStats{Detected: d.detected.Load(), Renewed: d.renewed.Load()}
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
