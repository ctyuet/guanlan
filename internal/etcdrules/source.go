// Package etcdrules 从 etcd 读取判热规则，规则改动后推送给 Worker，不用重启。
//
// 每个应用的规则是 etcd 里的一个 key：前缀加上应用名，值是这个应用的规则数组，
// 格式和 Worker 的 -rules 文件相同，app 字段可以省略：
//
//	etcdctl put /guanlan/rules/demo '[{"prefix":"item:","window_ms":1000,"threshold":500,"hot_ttl_ms":60000,"value_ttl_ms":10000}]'
//
// 删除这个 key 就是删除这个应用的全部规则。
package etcdrules

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/ctyuet/guanlan/internal/registry"
)

// DefaultPrefix 是规则的 key 前缀。
const DefaultPrefix = "/guanlan/rules/"

// retryDelay 是连不上 etcd、或者监听中断后重新读取的间隔。
const retryDelay = time.Second

// listTimeout 是一次读取全部规则的超时，测试里改短。
var listTimeout = 3 * time.Second

// Source 是从 etcd 读取规则的 registry.RuleSource。
//
// 某个应用的值不合法（JSON 写错、字段无效）时不采用，这个应用继续使用上一份合法的规则，
// 其他应用不受影响；在 Stats 里计数，并记录最近一次的错误。
// 连不上 etcd 时不推送，Worker 继续使用手上最后一份规则。
type Source struct {
	cli    *clientv3.Client
	prefix string
	logger *slog.Logger

	mu    sync.Mutex
	stats Stats
}

// Stats 是规则来源的状态，显示在 Worker 的 /debug/stats 里。
type Stats struct {
	Prefix   string `json:"prefix"`
	Revision int64  `json:"revision"` // 最近一次读到的 etcd 版本号，0 表示还没读到过
	Apps     int    `json:"apps"`     // 当前生效的应用数
	Rules    int    `json:"rules"`    // 当前生效的规则数
	Updates  uint64 `json:"updates"`  // 推送给 Worker 的次数，包括启动时的第一次
	Rejected uint64 `json:"rejected"` // 不合法、没有采用的值的个数
	// LastRejected 是最近一次不合法的值的 key 和原因。
	LastRejected string `json:"last_rejected,omitempty"`
	LastError    string `json:"last_error,omitempty"` // 最近一次读取或监听失败的原因，恢复后清空
}

// New 返回一个读取 prefix 下规则的 Source，prefix 为空时使用 DefaultPrefix。
// cli 由调用方创建和关闭。
func New(cli *clientv3.Client, prefix string, logger *slog.Logger) *Source {
	if prefix == "" {
		prefix = DefaultPrefix
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Source{cli: cli, prefix: prefix, logger: logger, stats: Stats{Prefix: prefix}}
}

// Stats 返回当前状态。
func (s *Source) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// Watch 读到规则后先推送一次完整的规则集合，之后每当规则变化就推送新的完整集合。ctx 结束时关闭 channel。
// 一直连不上 etcd 时不推送，调用方需要自己决定等多久。
func (s *Source) Watch(ctx context.Context) <-chan []registry.Rule {
	out := make(chan []registry.Rule)
	go s.run(ctx, out)
	return out
}

func (s *Source) run(ctx context.Context, out chan<- []registry.Rule) {
	defer close(out)
	// good 是每个应用最近一次合法的规则，跨越重新读取保留：重新读取时遇到不合法的值，沿用这里的。
	good := make(map[string][]registry.Rule)
	var last []registry.Rule
	pushed := false
	push := func(rev int64) bool {
		rules := flatten(good)
		s.mu.Lock()
		s.stats.Revision = rev
		s.stats.LastError = ""
		s.mu.Unlock()
		if pushed && slices.Equal(rules, last) {
			return true
		}
		// 先更新状态再推送：Worker 收到规则后看到的状态已经是新的。
		s.mu.Lock()
		s.stats.Updates++
		s.stats.Apps, s.stats.Rules = len(good), len(rules)
		s.mu.Unlock()
		select {
		case out <- rules:
		case <-ctx.Done():
			return false
		}
		last, pushed = rules, true
		return true
	}

	for {
		rev, err := s.list(ctx, good)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			s.fail("list rules failed, keeping the current rules", err)
			if !sleep(ctx, retryDelay) {
				return
			}
			continue
		}
		if !push(rev) || !s.watch(ctx, good, rev, push) || !sleep(ctx, retryDelay) {
			return
		}
	}
}

// list 读取前缀下的全部规则，替换 good 的内容，返回这次读取的版本号。
// 读到不合法的值时，这个应用沿用 good 里原有的规则。
func (s *Source) list(ctx context.Context, good map[string][]registry.Rule) (int64, error) {
	// 带超时：etcd 不可用时客户端会一直等连接，超时后才能把失败记下来。
	gctx, cancel := context.WithTimeout(ctx, listTimeout)
	defer cancel()
	resp, err := s.cli.Get(gctx, s.prefix, clientv3.WithPrefix())
	if err != nil {
		return 0, err
	}
	next := make(map[string][]registry.Rule, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		app, rules, ok := s.parse(kv)
		if ok {
			next[app] = rules
		} else if old, had := good[app]; had {
			next[app] = old
		}
	}
	clear(good)
	for app, rules := range next {
		good[app] = rules
	}
	return resp.Header.Revision, nil
}

// watch 从 rev 之后开始监听变化，更新 good 并推送。监听中断时返回 true，由调用方重新读取；
// ctx 结束时返回 false。
func (s *Source) watch(ctx context.Context, good map[string][]registry.Rule, rev int64, push func(int64) bool) bool {
	// WithRequireLeader：连着的 etcd 节点失去 leader 时中断监听，换一个节点重新读取。
	wctx, cancel := context.WithCancel(clientv3.WithRequireLeader(ctx))
	defer cancel()
	for wr := range s.cli.Watch(wctx, s.prefix, clientv3.WithPrefix(), clientv3.WithRev(rev+1)) {
		if err := wr.Err(); err != nil {
			if ctx.Err() != nil {
				return false
			}
			s.fail("watch interrupted, listing again", err)
			return true
		}
		for _, ev := range wr.Events {
			switch ev.Type {
			case mvccpb.PUT:
				if app, rules, ok := s.parse(ev.Kv); ok {
					good[app] = rules
				}
			case mvccpb.DELETE:
				delete(good, strings.TrimPrefix(string(ev.Kv.Key), s.prefix))
			}
		}
		if !push(wr.Header.Revision) {
			return false
		}
	}
	return ctx.Err() == nil
}

// parse 解析一个 key 的规则。值不合法时记日志、计数，返回 false。
func (s *Source) parse(kv *mvccpb.KeyValue) (app string, rules []registry.Rule, ok bool) {
	key := string(kv.Key)
	app = strings.TrimPrefix(key, s.prefix)
	rules, err := registry.ParseAppRules(app, kv.Value)
	if err != nil {
		s.logger.Warn("etcd rules: invalid value, keeping the previous rules of this app", "key", key, "err", err)
		s.mu.Lock()
		s.stats.Rejected++
		s.stats.LastRejected = key + ": " + err.Error()
		s.mu.Unlock()
		return app, nil, false
	}
	return app, rules, true
}

func (s *Source) fail(msg string, err error) {
	s.logger.Warn("etcd rules: "+msg, "err", err)
	s.mu.Lock()
	s.stats.LastError = err.Error()
	s.mu.Unlock()
}

// flatten 把各应用的规则合成一个按应用、前缀排序的列表，便于比较是否变化。
func flatten(good map[string][]registry.Rule) []registry.Rule {
	var rules []registry.Rule
	for _, rs := range good {
		rules = append(rules, rs...)
	}
	slices.SortFunc(rules, func(a, b registry.Rule) int {
		return cmp.Or(cmp.Compare(a.App, b.App), cmp.Compare(a.Prefix, b.Prefix))
	})
	return rules
}

// sleep 等待 d，ctx 先结束时返回 false。
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
