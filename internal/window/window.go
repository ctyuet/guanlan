// Package window 实现滑动窗口计数。
//
// 窗口被切成若干个等长的桶，写入落到当前时间对应的桶里，求和时只算仍在窗口内的桶。
// 和固定窗口相比，流量正好跨在两个窗口的边界上时不会被拆成两半而漏判。
package window

import "time"

// DefaultBuckets 是窗口默认切分的桶数：1 秒的窗口就是 10 个 100ms 的桶。
const DefaultBuckets = 10

// Window 是一个滑动窗口计数器。它不是并发安全的，由调用方加锁。
type Window struct {
	bucketNanos int64
	buckets     []bucket
	newest      int64 // 最近一次写入的桶编号，Idle 用它判断窗口是否已经滑空
}

type bucket struct {
	epoch int64 // 桶对应的时间段编号：时间戳除以桶长
	count uint64
}

// New 创建一个长度为 size、切成 n 个桶的窗口（n <= 0 时使用 DefaultBuckets）。
func New(size time.Duration, n int) *Window {
	if n <= 0 {
		n = DefaultBuckets
	}
	bn := int64(size) / int64(n)
	if bn <= 0 {
		bn = 1
	}
	return &Window{bucketNanos: bn, buckets: make([]bucket, n)}
}

// Add 把 n 次访问记到 now 所在的桶里，返回加上之后窗口内的总数。
func (w *Window) Add(now time.Time, n uint64) uint64 {
	e := w.epoch(now)
	b := &w.buckets[e%int64(len(w.buckets))]
	if b.epoch != e {
		b.epoch, b.count = e, 0 // 这个桶上一次用是一圈之前，旧数据已经出了窗口
	}
	b.count += n
	w.newest = max(w.newest, e)
	return w.sum(e)
}

// Idle 报告 now 时刻窗口里是否已经没有任何写入：最近一次写入的桶也已经滑出了窗口。
// 只比较一个数，比 Sum 便宜，回收空闲窗口时用它。
func (w *Window) Idle(now time.Time) bool {
	return w.newest <= w.epoch(now)-int64(len(w.buckets))
}

// Size 返回窗口长度：桶长乘以桶数。
func (w *Window) Size() time.Duration { return time.Duration(w.bucketNanos * int64(len(w.buckets))) }

// Sum 返回 now 时刻窗口内的总数。
func (w *Window) Sum(now time.Time) uint64 { return w.sum(w.epoch(now)) }

func (w *Window) epoch(now time.Time) int64 { return now.UnixNano() / w.bucketNanos }

// sum 只累加编号落在 (e-n, e] 内的桶，过期的桶即使还没被覆盖也不算。
func (w *Window) sum(e int64) uint64 {
	oldest := e - int64(len(w.buckets))
	var s uint64
	for _, b := range w.buckets {
		if b.epoch > oldest && b.epoch <= e {
			s += b.count
		}
	}
	return s
}
