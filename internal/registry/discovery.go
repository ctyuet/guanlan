// Package registry 提供 Worker 的节点发现（Discovery）和判热规则来源（RuleSource）。
//
// 单机部署使用这里的静态实现；分布式部署时换成基于 etcd 的实现即可。
// 上报、路由、判热和推送只依赖这两个接口，两种部署形态共用同一套代码。
package registry

import (
	"context"
	"slices"
)

// Discovery 提供 Worker 地址列表，并在列表变化时推送新值。
//
// 每次推送的都是完整列表。返回的 channel 在 ctx 结束时关闭。
type Discovery interface {
	Watch(ctx context.Context) <-chan []string
}

// StaticDiscovery 是固定的地址列表，只推送一次。
type StaticDiscovery struct {
	addrs []string
}

// NewStaticDiscovery 返回一个固定地址列表的 Discovery。空地址和重复地址会被去掉，顺序保持不变。
func NewStaticDiscovery(addrs ...string) *StaticDiscovery {
	seen := make(map[string]bool, len(addrs))
	uniq := make([]string, 0, len(addrs))
	for _, a := range addrs {
		if a == "" || seen[a] {
			continue
		}
		seen[a] = true
		uniq = append(uniq, a)
	}
	return &StaticDiscovery{addrs: uniq}
}

// Addrs 返回地址列表的副本。
func (d *StaticDiscovery) Addrs() []string {
	return slices.Clone(d.addrs)
}

// Watch 立即推送一次地址列表，ctx 结束时关闭 channel。
func (d *StaticDiscovery) Watch(ctx context.Context) <-chan []string {
	return watchOnce(ctx, slices.Clone(d.addrs))
}

// watchOnce 返回一个只推送一次 v、在 ctx 结束时关闭的 channel。
// channel 带一个缓冲，推送不会阻塞；调用方在关闭前后都能读到这个值。
func watchOnce[T any](ctx context.Context, v T) <-chan T {
	ch := make(chan T, 1)
	ch <- v
	go func() {
		<-ctx.Done()
		close(ch)
	}()
	return ch
}
