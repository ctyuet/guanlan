package main

import (
	"sync"
	"time"

	"github.com/ctyuet/guanlan"
)

// eventLog 用环形缓冲区保存最近的 SDK 事件，满了覆盖最旧的。
// add 作为 WithEventHook 的回调在 SDK 的后台协程里执行，只做一次加锁写入，不会阻塞。
type eventLog struct {
	mu    sync.Mutex
	buf   []guanlan.Event
	next  int    // 下一次写入的位置
	total uint64 // 累计收到的事件数，包括已经被覆盖的
}

func newEventLog(n int) *eventLog {
	return &eventLog{buf: make([]guanlan.Event, 0, n)}
}

func (l *eventLog) add(e guanlan.Event) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.total++
	if len(l.buf) < cap(l.buf) {
		l.buf = append(l.buf, e)
		return
	}
	l.buf[l.next] = e
	l.next = (l.next + 1) % len(l.buf)
}

// eventsResponse 是 /debug/events 的响应。
type eventsResponse struct {
	Time     time.Time       `json:"time"`
	Total    uint64          `json:"total"`    // 累计收到的事件数
	Capacity int             `json:"capacity"` // 最多保留的事件数
	Events   []guanlan.Event `json:"events"`   // 按发生顺序，最旧的在前
}

// snapshot 返回保留的事件，key、typ 不为空时只返回匹配的。
func (l *eventLog) snapshot(key, typ string) eventsResponse {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := eventsResponse{Time: time.Now(), Total: l.total, Capacity: cap(l.buf), Events: []guanlan.Event{}}
	for i := range len(l.buf) {
		e := l.buf[(l.next+i)%len(l.buf)]
		if (key == "" || e.Key == key) && (typ == "" || e.Type.String() == typ) {
			out.Events = append(out.Events, e)
		}
	}
	return out
}
