package guanlan

import (
	"fmt"
	"time"
)

// Stats 是 SDK 计数器的快照。计数器从 Client 创建起累计，只增不减；
// Workers、ConnectedWorkers、WorkersChangedAt、LongestDownMs、WorkerConns、HotKeys 和 Entries 是当前值。
// 各字段分别读取，彼此之间不保证是同一时刻的值。
type Stats struct {
	// 节点
	Workers          int       `json:"workers"`                     // 哈希环上的 Worker 数，只由 Discovery 决定
	ConnectedWorkers int       `json:"connected_workers"`           // 其中已经建好流的 Worker 数，断线重连期间会少于 Workers
	WorkerChanges    uint64    `json:"worker_changes"`              // 节点集合变化、哈希环重建的次数，包括第一次收到列表
	WorkersChangedAt time.Time `json:"workers_changed_at,omitzero"` // 最近一次重建哈希环的时刻，还没收到过列表时为零值
	// LongestDownMs 是哈希环上的 Worker 里，当前连续不可达最久的那个已经不可达了多久（毫秒），都连着时为 0。
	// 它在节点列表里、却一直连不上（Worker 假死、网络分区），归它的 key 就一直无法判热，可以用它告警。
	LongestDownMs int64         `json:"longest_down_ms"`
	WorkerConns   []WorkerStats `json:"worker_conns"` // 到每个 Worker 的连接，按地址排序

	// 上报
	ReportBatches   uint64 `json:"report_batches"`   // 交给连接发送的上报批次数
	ReportedKeys    uint64 `json:"reported_keys"`    // 这些批次里的 key 数，同一个 key 每个上报周期只算一次
	DroppedKeys     uint64 `json:"dropped_keys"`     // 没有可用 Worker，或与归属 Worker 断开（包括断开时队列里还没发出的）而没有上报的 key 数
	DroppedMessages uint64 `json:"dropped_messages"` // 因连接断开或发送队列满而丢弃的上报批次数，只统计当前的连接
	OversizeKeys    uint64 `json:"oversize_keys"`    // 超过 MaxKeyLen、没有上报的 key 数

	// 失效
	Invalidations     uint64 `json:"invalidations"`      // Invalidate 交给连接发送的失效消息数，其中 RPC 失败的同时计入 InvalidationDrops
	InvalidationDrops uint64 `json:"invalidation_drops"` // 没有送到 Worker 的失效消息数：没有连接正常的 Worker、队列都满了，或者 RPC 失败
	Evicts            uint64 `json:"evicts"`             // 收到 Worker 的失效通知数，包括自己发出、被广播回来的
	HeldStores        uint64 `json:"held_stores"`        // 失效后的禁写窗口内，回源结果没有写入本地的次数

	// 热 key
	HotKeys int `json:"hot_keys"` // 热 key 集合的条目数，包括已经到期、还没被后台协程清理的

	// 本地缓存，所有 Cache 合计
	Gets        uint64 `json:"gets"`         // GetOrLoad 调用次数
	LocalHits   uint64 `json:"local_hits"`   // 热 key 命中本地
	LocalMisses uint64 `json:"local_misses"` // 热 key 本地没有，经 singleflight 回源
	Loads       uint64 `json:"loads"`        // 实际调用回源函数的次数：非热 key 的直接回源，加上 singleflight 合并后的回源
	LoadErrors  uint64 `json:"load_errors"`  // 回源返回错误的次数
	Entries     int    `json:"entries"`      // 当前本地条目数
	Evictions   uint64 `json:"evictions"`    // 缓存满时按热度淘汰的条目数
	Rejections  uint64 `json:"rejections"`   // 缓存满、新 key 热度不够而拒绝写入的次数
	Expired     uint64 `json:"expired"`      // 因过期删除的条目数：值到期，或者 key 不再是热 key
}

// WorkerStats 是 SDK 到一个 Worker 的连接状态。不可达指流没有建好：建连接后还没连上，或者断开后还没重连上。
// 计数只统计这条连接存在期间，Worker 被移出节点列表后连接关闭，它的记录随之消失。
type WorkerStats struct {
	Addr        string    `json:"addr"`
	Connected   bool      `json:"connected"`
	DownSince   time.Time `json:"down_since,omitzero"` // 当前这次不可达的开始时刻，连接正常时为零值
	DownMs      int64     `json:"down_ms"`             // 当前这次已经连续不可达了多久（毫秒），连接正常时为 0
	DownTotalMs int64     `json:"down_total_ms"`       // 累计不可达时长（毫秒），包括当前这次
	Disconnects uint64    `json:"disconnects"`         // 建好的流又断开的次数
	// DroppedKeys 是因为与它断开而没有上报的 key 数：断开期间路由给它的，加上断开时队列里还没发出的。
	DroppedKeys     uint64 `json:"dropped_keys"`
	DroppedMessages uint64 `json:"dropped_messages"` // 因断开或发送队列满而丢弃的上报批次数
}

// EventType 是 SDK 事件的类型。
type EventType uint8

const (
	// EventHot：收到判热推送，key 之前不是热 key（不在集合里，或者已经到期）。
	EventHot EventType = iota + 1
	// EventRenew：收到推送时 key 已经是热 key，包括续期和重连后全量下发里的已有条目。
	EventRenew
	// EventExpire：热 key 到期，被后台协程移出集合，本地值随之删除。
	EventExpire
	// EventEvict：收到 Worker 的失效通知，本地值已删除。
	EventEvict
	// EventStore：热 key 的值写入了本地缓存：回源后第一次写入，或者值到期、被淘汰之后重新写入。
	// 覆盖已有的值不算。缓存满、写入被拒绝时没有这个事件。
	EventStore
)

// MarshalText 让 EventType 在 JSON 里输出为 "hot"、"renew" 这样的名字。
func (t EventType) MarshalText() ([]byte, error) { return []byte(t.String()), nil }

// UnmarshalText 是 MarshalText 的逆操作，例如压测工具解析演示服务的 /debug/events 时使用。
func (t *EventType) UnmarshalText(b []byte) error {
	for _, c := range []EventType{EventHot, EventRenew, EventExpire, EventEvict, EventStore} {
		if string(b) == c.String() {
			*t = c
			return nil
		}
	}
	return fmt.Errorf("guanlan: unknown event type %q", b)
}

func (t EventType) String() string {
	switch t {
	case EventHot:
		return "hot"
	case EventRenew:
		return "renew"
	case EventExpire:
		return "expire"
	case EventEvict:
		return "evict"
	case EventStore:
		return "store"
	}
	return fmt.Sprintf("EventType(%d)", t)
}

// Event 是 WithEventHook 收到的事件。
type Event struct {
	Type EventType `json:"type"`
	Key  string    `json:"key"`
	// Time 是事件发生的时刻。EventExpire 是热 key 的到期时刻，后台协程发现它时可能已经过去了最多一个清理周期；
	// 其他类型是 SDK 收到推送的时刻。
	Time time.Time `json:"time"`
}
