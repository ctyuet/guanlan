// Package guanlan 是观澜（Guanlan）的 Go SDK：上报访问计数、接收热 key 推送、管理热 key 的本地缓存。
//
// 一个进程通常只需要一个 Client。
package guanlan

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
	"github.com/ctyuet/guanlan/internal/registry"
)

// ServerMessage 是 Worker 推送给 SDK 的消息。
type ServerMessage = guanlanpb.ServerMessage

// Client 连接所有 Worker，负责上报访问计数和接收热 key 推送。
//
// 它与每个 Worker 各保持一条长连接，节点列表由 Discovery 提供。
type Client struct {
	opts       options
	instanceID string
	logger     *slog.Logger
	discovery  registry.Discovery

	cancel    context.CancelFunc
	done      chan struct{}
	closeOnce sync.Once

	mu    sync.Mutex
	conns map[string]*workerConn // 按 Worker 地址
}

// NewClient 创建 Client 并在后台连接 Worker。连接是异步建立的，Worker 暂时不可用不会导致失败。
func NewClient(opts ...Option) (*Client, error) {
	o := defaultOptions()
	for _, opt := range opts {
		opt(&o)
	}
	if o.app == "" {
		return nil, errors.New("guanlan: WithApp is required")
	}
	discovery := registry.NewStaticDiscovery(o.workers...)
	if len(discovery.Addrs()) == 0 {
		return nil, errors.New("guanlan: at least one worker address is required (WithWorkers)")
	}

	instanceID := newInstanceID()
	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{
		opts:       o,
		instanceID: instanceID,
		logger:     o.logger.With("component", "guanlan", "app", o.app, "instance", instanceID),
		discovery:  discovery,
		cancel:     cancel,
		done:       make(chan struct{}),
		conns:      make(map[string]*workerConn),
	}
	go c.watchWorkers(ctx)
	return c, nil
}

// InstanceID 返回本实例的标识，格式为“主机名-进程号-随机串”。
func (c *Client) InstanceID() string { return c.instanceID }

// Close 关闭所有连接并等待后台协程退出。可以重复调用。
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.cancel()
		<-c.done
	})
	return nil
}

// watchWorkers 跟随 Discovery 推送的节点列表，新建或关闭到各 Worker 的连接。
// 节点是否在列表里只由 Discovery 决定；连接断开只会触发重连，不会移除节点，
// 这样所有实例看到的节点列表始终一致。
func (c *Client) watchWorkers(ctx context.Context) {
	defer close(c.done)
	for addrs := range c.discovery.Watch(ctx) {
		c.updateWorkers(ctx, addrs)
	}
	c.updateWorkers(ctx, nil) // ctx 已结束：关闭所有连接
}

func (c *Client) updateWorkers(ctx context.Context, addrs []string) {
	want := make(map[string]bool, len(addrs))
	for _, a := range addrs {
		want[a] = true
	}

	c.mu.Lock()
	var stale []*workerConn
	for addr, wc := range c.conns {
		if !want[addr] {
			stale = append(stale, wc)
			delete(c.conns, addr)
		}
	}
	for addr := range want {
		if _, ok := c.conns[addr]; ok {
			continue
		}
		wc, err := newWorkerConn(ctx, addr, c.hello(), c.opts, c.logger, c.handleServerMessage)
		if err != nil {
			c.logger.Error("create worker connection", "worker", addr, "err", err)
			continue
		}
		c.conns[addr] = wc
	}
	c.mu.Unlock()

	for _, wc := range stale {
		wc.close()
	}
}

func (c *Client) hello() *guanlanpb.Hello {
	return &guanlanpb.Hello{App: c.opts.app, InstanceId: c.instanceID}
}

// handleServerMessage 处理 Worker 的推送。
// TODO: 根据 HotKeyBatch 和 Evict 维护热 key 集合。
func (c *Client) handleServerMessage(addr string, msg *ServerMessage) {
	if c.opts.onServer != nil {
		c.opts.onServer(addr, msg)
	}
	c.logger.Debug("message from worker", "worker", addr, "msg", msg)
}

func newInstanceID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(b[:]))
}
