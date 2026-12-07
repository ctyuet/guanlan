package etcd

import (
	"context"
	"slices"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// Discovery 监听 etcd 里注册的 Worker，实现 guanlan.Discovery。
type Discovery struct {
	cli  *clientv3.Client
	opts options
}

// NewDiscovery 返回一个监听前缀下所有 Worker 的 Discovery。可用的选项是 WithPrefix 和 WithLogger。
func NewDiscovery(cli *clientv3.Client, opts ...Option) *Discovery {
	o := defaultOptions()
	for _, opt := range opts {
		opt(&o)
	}
	return &Discovery{cli: cli, opts: o}
}

// Watch 先推送一次当前的 Worker 列表，之后每当列表变化就推送新的完整列表。ctx 结束时关闭 channel。
//
// 连不上 etcd 时不推送，SDK 继续使用上一份列表：etcd 不可用不等于 Worker 都挂了。
// 监听中断（例如 etcd 重启、历史被压缩）后重新读取完整列表，再接着监听。
func (d *Discovery) Watch(ctx context.Context) <-chan []string {
	out := make(chan []string)
	go d.run(ctx, out)
	return out
}

func (d *Discovery) run(ctx context.Context, out chan<- []string) {
	defer close(out)
	var last []string
	pushed := false
	push := func(members map[string]string) bool {
		list := addrsOf(members)
		if pushed && slices.Equal(list, last) {
			return true // 例如 Worker 重新注册，地址没变
		}
		select {
		case out <- list:
			last, pushed = list, true
			return true
		case <-ctx.Done():
			return false
		}
	}

	for {
		members, rev, err := d.list(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			d.opts.logger.Warn("etcd discovery: list workers failed, keeping the last list", "err", err)
			if !sleep(ctx, retryDelay) {
				return
			}
			continue
		}
		if !push(members) {
			return
		}
		if !d.watch(ctx, members, rev, push) {
			return
		}
		if !sleep(ctx, retryDelay) {
			return
		}
	}
}

// list 读取前缀下的全部 Worker，返回 key 到地址的映射和这次读取的版本号。
func (d *Discovery) list(ctx context.Context) (map[string]string, int64, error) {
	resp, err := d.cli.Get(ctx, d.opts.prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, 0, err
	}
	members := make(map[string]string, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		members[string(kv.Key)] = string(kv.Value)
	}
	return members, resp.Header.Revision, nil
}

// watch 从 rev 之后开始监听变化，更新 members 并推送。监听中断时返回 true，由调用方重新读取完整列表；
// ctx 结束时返回 false。
func (d *Discovery) watch(ctx context.Context, members map[string]string, rev int64, push func(map[string]string) bool) bool {
	// WithRequireLeader：连着的 etcd 节点失去 leader 时中断监听，而不是一直等下去，换一个节点重新读取。
	wctx, cancel := context.WithCancel(clientv3.WithRequireLeader(ctx))
	defer cancel()
	for wr := range d.cli.Watch(wctx, d.opts.prefix, clientv3.WithPrefix(), clientv3.WithRev(rev+1)) {
		if err := wr.Err(); err != nil {
			if ctx.Err() != nil {
				return false
			}
			d.opts.logger.Warn("etcd discovery: watch interrupted, listing again", "err", err)
			return true
		}
		for _, ev := range wr.Events {
			switch ev.Type {
			case mvccpb.PUT:
				members[string(ev.Kv.Key)] = string(ev.Kv.Value)
			case mvccpb.DELETE:
				delete(members, string(ev.Kv.Key))
			}
		}
		if !push(members) {
			return false
		}
	}
	return ctx.Err() == nil
}

// addrsOf 返回去重、排序后的地址列表。
func addrsOf(members map[string]string) []string {
	addrs := make([]string, 0, len(members))
	for _, a := range members {
		if a != "" {
			addrs = append(addrs, a)
		}
	}
	slices.Sort(addrs)
	return slices.Compact(addrs)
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
