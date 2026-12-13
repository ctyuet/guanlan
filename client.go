// Package guanlan 是观澜（Guanlan）的 Go SDK：上报访问计数、接收热 key 推送、管理热 key 的本地缓存。
//
// 一个进程通常只需要一个 Client；每种需要缓存的数据各建一个 Cache，共用这个 Client。
package guanlan

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
	"github.com/ctyuet/guanlan/internal/hashring"
	"github.com/ctyuet/guanlan/internal/registry"
)

// ServerMessage 是 Worker 推送给 SDK 的消息。
type ServerMessage = guanlanpb.ServerMessage

// Client 连接所有 Worker，负责上报访问计数和接收热 key 推送。
//
// 它与每个 Worker 各保持一条长连接：key 按一致性哈希归属到唯一的 Worker，
// 而热 key 推送可能来自任何一个 Worker。节点列表由 Discovery 提供。
type Client struct {
	opts       options
	instanceID string
	logger     *slog.Logger
	discovery  Discovery

	counter *counter
	hot     *hotSet
	ring    atomic.Pointer[hashring.Ring]
	// cycle 是已经结束的上报周期数，只由上报协程推进，用来判断热 key 条目里记的热度是否过时（heatAt）。
	cycle  atomic.Uint32
	caches atomic.Pointer[[]localCache] // 写时复制，收推送和清理时无锁读取

	reportBatches atomic.Uint64
	reportedKeys  atomic.Uint64
	oversizeKeys  atomic.Uint64 // 超过 MaxKeyLen、没有上报的 key 数
	droppedKeys   atomic.Uint64 // 没有可用 Worker 或与归属 Worker 断开而丢弃的 key 数，连接也会计入
	workerChanges atomic.Uint64 // 节点集合变化（哈希环重建）的次数
	workersAt     atomic.Int64  // 最近一次节点集合变化的时刻（UnixNano），0 表示还没收到过列表

	invalidations     atomic.Uint64 // 交给连接发送的失效消息数
	invalidationDrops atomic.Uint64 // 没有送到 Worker 的失效消息数：没有可用的连接、队列都满了，或者 RPC 失败
	evicts            atomic.Uint64 // 收到的失效通知数

	cancel       context.CancelFunc // 停止跟随 Discovery，并关闭所有连接
	done         chan struct{}
	reportCancel context.CancelFunc // 停止上报和过期清理
	reportDone   chan struct{}
	cleanDone    chan struct{}
	closeOnce    sync.Once

	mu       sync.Mutex
	conns    map[string]*workerConn // 按 Worker 地址
	cachesMu sync.Mutex             // 串行化 caches 的写入
}

// localCache 是 Client 对各个 Cache[V] 的统一视图：收到失效通知、清理过期条目、汇总计数时使用。
type localCache interface {
	owns(key string) bool
	invalidateKey(key string)
	purge(now time.Time)
	addStats(st *Stats)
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
	discovery, err := newDiscovery(o)
	if err != nil {
		return nil, err
	}

	instanceID := newInstanceID()
	ctx, cancel := context.WithCancel(context.Background())
	reportCtx, reportCancel := context.WithCancel(context.Background())
	c := &Client{
		opts:         o,
		instanceID:   instanceID,
		logger:       o.logger.With("component", "guanlan", "app", o.app, "instance", instanceID),
		discovery:    discovery,
		counter:      newCounter(),
		hot:          newHotSet(),
		cancel:       cancel,
		done:         make(chan struct{}),
		reportCancel: reportCancel,
		reportDone:   make(chan struct{}),
		cleanDone:    make(chan struct{}),
		conns:        make(map[string]*workerConn),
	}
	c.ring.Store(hashring.New(nil, 0))
	go c.watchWorkers(ctx)
	go c.reportLoop(reportCtx)
	go c.cleanLoop(reportCtx)
	return c, nil
}

// newDiscovery 按选项返回节点发现：WithDiscovery 传入的，或者 WithWorkers 的固定列表。
func newDiscovery(o options) (Discovery, error) {
	if o.discoverySet {
		if len(o.workers) > 0 {
			return nil, errors.New("guanlan: WithWorkers and WithDiscovery cannot be used together")
		}
		if o.discovery == nil {
			return nil, errors.New("guanlan: WithDiscovery got a nil Discovery")
		}
		return o.discovery, nil
	}
	d := registry.NewStaticDiscovery(o.workers...)
	if len(d.Addrs()) == 0 {
		return nil, errors.New("guanlan: worker addresses are required (WithWorkers or WithDiscovery)")
	}
	return d, nil
}

// InstanceID 返回本实例的标识，格式为“主机名-进程号-随机串”。
func (c *Client) InstanceID() string { return c.instanceID }

// Report 记录一次对 key 的访问。它只在内存里计数，不访问网络、不会阻塞，可以放在业务的热路径上。
// 计数每个上报周期（默认 500ms）批量发给 key 的归属 Worker。
//
// 空 key 和超过 MaxKeyLen 字节的 key 不上报。Close 之后调用不会出错，计数会被丢弃。
func (c *Client) Report(key string) {
	if key == "" {
		return
	}
	if len(key) > MaxKeyLen {
		c.oversizeKeys.Add(1)
		return
	}
	c.counter.add(key)
}

// IsHot 报告 key 当前是否是热 key：收到过 Worker 的判热推送，而且热 key 状态还没到期。
// 它只查本地内存，可以放在热路径上。IsHot 不会记录访问；需要统计热度时，另外调用 Report。
func (c *Client) IsHot(key string) bool {
	return c.hot.contains(key, time.Now())
}

// Close 发出最后一批计数，优雅关闭所有连接，并等待后台协程退出。可以重复调用。
//
// 每条连接最多等待 1 秒，让 Worker 读完剩余的消息；Worker 不可用时立即关闭。
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.reportCancel()
		<-c.reportDone
		<-c.cleanDone
		c.flush() // 最后一批：在关闭连接之前放进发送队列
		c.cancel()
		<-c.done
	})
	return nil
}

// reportLoop 每个上报周期把计数打包发出。
func (c *Client) reportLoop(ctx context.Context) {
	defer close(c.reportDone)
	t := time.NewTicker(c.opts.reportInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.flush()
		}
	}
}

// flush 换下当前周期的计数表，把热 key 的访问次数记进热 key 集合，再按哈希环分组、拆批，交给各 Worker 的连接发送。
func (c *Client) flush() {
	tables := c.counter.swap()
	cycle := c.cycle.Load() + 1 // 刚结束的这个周期的编号
	if c.hot.len() > 0 {
		c.hot.recordHeat(tables, cycle)
	}
	c.cycle.Store(cycle) // 热度写完再推进，见 heatAt
	if len(tables) == 0 {
		return
	}
	batches, dropped := buildBatches(tables, c.ring.Load().Get, maxBatchKeys)
	c.droppedKeys.Add(uint64(dropped))

	c.mu.Lock()
	defer c.mu.Unlock()
	for addr, bs := range batches {
		wc := c.conns[addr]
		for _, b := range bs {
			msg := &guanlanpb.ClientMessage{Body: &guanlanpb.ClientMessage_Report{Report: &guanlanpb.ReportBatch{Counts: b}}}
			if wc == nil {
				c.droppedKeys.Add(uint64(len(b)))
				continue
			}
			if !wc.send(msg) { // 与它断开，send 已经计入丢弃
				continue
			}
			c.reportBatches.Add(1)
			c.reportedKeys.Add(uint64(len(b)))
		}
	}
}

// watchWorkers 跟随 Discovery 推送的节点列表，新建或关闭到各 Worker 的连接，并重建哈希环。
// 节点是否在列表里只由 Discovery 决定；连接断开只会触发重连，不会移除节点，
// 这样所有实例的哈希环始终一致。Close 时关闭所有连接。
func (c *Client) watchWorkers(ctx context.Context) {
	defer close(c.done)
	defer c.closeWorkers()
	updates := c.discovery.Watch(ctx)
	for {
		select {
		case <-ctx.Done(): // 不依赖 Discovery 关闭 channel，Close 不会被它卡住
			return
		case addrs, ok := <-updates:
			if !ok {
				if ctx.Err() == nil {
					c.logger.Error("discovery closed its channel before Close; keeping the last worker list")
					<-ctx.Done()
				}
				return
			}
			if ctx.Err() != nil {
				return // 已经在关闭，不再建新连接
			}
			c.updateWorkers(addrs)
		}
	}
}

// updateWorkers 按新的节点列表新建或关闭连接，并重建哈希环。节点集合没有变化时什么也不做。
func (c *Client) updateWorkers(addrs []string) {
	ring := hashring.New(addrs, 0) // 去重、去掉空地址，结果与顺序无关
	if slices.Equal(ring.Nodes(), c.ring.Load().Nodes()) {
		return
	}
	stale := c.syncConns(ring.Nodes())
	// 连接先建好再换环，这样 flush 按新环路由时一定能找到连接。
	c.ring.Store(ring)
	c.workerChanges.Add(1)
	c.workersAt.Store(time.Now().UnixNano())
	c.logger.Info("workers changed", "workers", ring.Nodes())
	shutdownConns(stale)
}

// closeWorkers 关闭所有连接，清空哈希环。
func (c *Client) closeWorkers() {
	stale := c.syncConns(nil)
	c.ring.Store(hashring.New(nil, 0))
	shutdownConns(stale)
}

// syncConns 让连接和 want 一致：新建缺少的，从表里移除多余的并返回，由调用方关闭。
func (c *Client) syncConns(want []string) (stale []*workerConn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for addr, wc := range c.conns {
		if !slices.Contains(want, addr) {
			stale = append(stale, wc)
			delete(c.conns, addr)
		}
	}
	for _, addr := range want {
		if _, ok := c.conns[addr]; ok {
			continue
		}
		wc, err := newWorkerConn(addr, c.hello(), c.opts, c.logger, c.handleServerMessage, &c.droppedKeys, &c.invalidationDrops)
		if err != nil {
			c.logger.Error("create worker connection", "worker", addr, "err", err)
			continue
		}
		c.conns[addr] = wc
	}
	return stale
}

// shutdownConns 并行地优雅关闭连接，每条最多等 closeTimeout。
func shutdownConns(conns []*workerConn) {
	var wg sync.WaitGroup
	for _, wc := range conns {
		wg.Go(func() { wc.shutdown(closeTimeout) })
	}
	wg.Wait()
}

func (c *Client) hello() *guanlanpb.Hello {
	return &guanlanpb.Hello{App: c.opts.app, InstanceId: c.instanceID}
}

// handleServerMessage 处理 Worker 的推送。判热、续期和新连接的全量下发都是 HotKeyBatch，
// 一律按收到的 ttl 记入热 key 集合，重复推送就是续期。
func (c *Client) handleServerMessage(addr string, msg *ServerMessage) {
	hook := c.opts.eventHook
	switch body := msg.GetBody().(type) {
	case *guanlanpb.ServerMessage_Hot:
		now := time.Now()
		for _, k := range body.Hot.GetKeys() {
			fresh := c.hot.put(k.GetKey(), msDuration(k.GetTtlMs()), msDuration(k.GetValueTtlMs()), now)
			if hook != nil {
				typ := EventRenew
				if fresh {
					typ = EventHot
				}
				hook(Event{Type: typ, Key: k.GetKey(), Time: now})
			}
		}
	case *guanlanpb.ServerMessage_Evict:
		now := time.Now()
		key := body.Evict.GetKey()
		c.evicts.Add(1)
		c.invalidateLocal(key)
		if hook != nil {
			hook(Event{Type: EventEvict, Key: key, Time: now})
		}
	}
	if c.opts.onServer != nil {
		c.opts.onServer(addr, msg)
	}
}

// addCache 登记一个 Cache，之后的失效通知、过期清理和 Stats 都会覆盖到它。
func (c *Client) addCache(lc localCache) {
	c.cachesMu.Lock()
	defer c.cachesMu.Unlock()
	var next []localCache
	if old := c.caches.Load(); old != nil {
		next = append(next, *old...)
	}
	next = append(next, lc)
	c.caches.Store(&next)
}

func (c *Client) localCaches() []localCache {
	if p := c.caches.Load(); p != nil {
		return *p
	}
	return nil
}

// invalidateLocal 在所有命名空间匹配的 Cache 里删除 key 的本地副本。
func (c *Client) invalidateLocal(key string) {
	for _, lc := range c.localCaches() {
		if lc.owns(key) {
			lc.invalidateKey(key)
		}
	}
}

// sendInvalidate 把失效消息交给 key 的归属 Worker，由它广播给同一应用的所有实例。
// 与归属 Worker 断开时改发给任意一个连接正常的 Worker：每个 Worker 都连着全部实例，由谁广播效果相同。
// 不等待发送完成，尽力而为，不重试；发不出去或 RPC 失败时只计数，其他实例的旧值由 value_ttl 兜底。
//
// 超过 MaxKeyLen 的 key 不上报、不会变热，也就没有实例缓存它，不需要广播。
func (c *Client) sendInvalidate(key string) {
	if key == "" || len(key) > MaxKeyLen {
		return
	}
	owner := c.ring.Load().Get(key)

	c.mu.Lock()
	defer c.mu.Unlock()
	if wc := c.conns[owner]; wc != nil && wc.sendInvalidate(key) {
		c.invalidations.Add(1)
		return
	}
	for addr, wc := range c.conns { // map 的遍历顺序是随机的，相当于任选一个
		if addr != owner && wc.sendInvalidate(key) {
			c.invalidations.Add(1)
			return
		}
	}
	c.invalidationDrops.Add(1)
}

// cleanLoop 每个清理周期删除到期的热 key，以及各个 Cache 里过期或已经冷却的值。
// 只靠读取时的惰性删除会泄漏：冷却之后再也没人读的 key 会一直留在 map 里。
func (c *Client) cleanLoop(ctx context.Context) {
	defer close(c.cleanDone)
	t := time.NewTicker(c.opts.cleanInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			c.clean(now)
		}
	}
}

func (c *Client) clean(now time.Time) {
	var expired func(string, time.Time)
	if hook := c.opts.eventHook; hook != nil {
		expired = func(key string, at time.Time) { hook(Event{Type: EventExpire, Key: key, Time: at}) }
	}
	c.hot.purge(now, expired)
	for _, lc := range c.localCaches() { // 热 key 先清理，冷却的 key 的本地值在这一步一起删掉
		lc.purge(now)
	}
}

// Stats 返回 SDK 计数器的快照，本地缓存部分是所有 Cache 的合计。
func (c *Client) Stats() Stats {
	st := Stats{
		ReportBatches: c.reportBatches.Load(),
		ReportedKeys:  c.reportedKeys.Load(),
		DroppedKeys:   c.droppedKeys.Load(),
		OversizeKeys:  c.oversizeKeys.Load(),
		HotKeys:       c.hot.len(),
		Workers:       c.ring.Load().Len(),
		WorkerChanges: c.workerChanges.Load(),

		Invalidations:     c.invalidations.Load(),
		InvalidationDrops: c.invalidationDrops.Load(),
		Evicts:            c.evicts.Load(),
	}
	if ns := c.workersAt.Load(); ns != 0 {
		st.WorkersChangedAt = time.Unix(0, ns)
	}
	now := time.Now()
	c.mu.Lock()
	for _, wc := range c.conns {
		ws := wc.stats(now)
		st.WorkerConns = append(st.WorkerConns, ws)
		st.DroppedMessages += ws.DroppedMessages
		if ws.Connected {
			st.ConnectedWorkers++
		}
		st.LongestDownMs = max(st.LongestDownMs, ws.DownMs)
	}
	c.mu.Unlock()
	slices.SortFunc(st.WorkerConns, func(a, b WorkerStats) int { return strings.Compare(a.Addr, b.Addr) })
	for _, lc := range c.localCaches() {
		lc.addStats(&st)
	}
	return st
}

func msDuration(ms uint32) time.Duration { return time.Duration(ms) * time.Millisecond }

func newInstanceID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(b[:]))
}
