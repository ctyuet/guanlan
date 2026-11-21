package window

import (
	"testing"
	"time"
)

var base = time.Unix(1_700_000_000, 0)

func at(ms int) time.Time { return base.Add(time.Duration(ms) * time.Millisecond) }

func TestAddAccumulatesWithinWindow(t *testing.T) {
	w := New(time.Second, 10)
	w.Add(at(0), 100)
	w.Add(at(450), 200)
	if got := w.Add(at(900), 300); got != 600 {
		t.Fatalf("sum = %d, want 600", got)
	}
}

func TestOldBucketsExpire(t *testing.T) {
	w := New(time.Second, 10)
	w.Add(at(0), 100)
	w.Add(at(500), 200)
	if got := w.Sum(at(1050)); got != 200 {
		t.Fatalf("at 1050ms sum = %d, want 200 (the bucket at 0ms has left the window)", got)
	}
	if got := w.Sum(at(1600)); got != 0 {
		t.Fatalf("at 1600ms sum = %d, want 0", got)
	}
}

// TestSlidesAcrossBoundary 是固定窗口会漏判的情况：900ms 和 1100ms 各来一半流量。
// 固定窗口把它们分到 [0,1000) 和 [1000,2000) 两个窗口里，各自都不到阈值；滑动窗口能看到全部。
func TestSlidesAcrossBoundary(t *testing.T) {
	w := New(time.Second, 10)
	w.Add(at(900), 300)
	if got := w.Add(at(1100), 300); got != 600 {
		t.Fatalf("sum across the 1s boundary = %d, want 600", got)
	}
}

func TestReusedBucketIsReset(t *testing.T) {
	w := New(time.Second, 10)
	w.Add(at(0), 100)
	// 2000ms 和 0ms 落在同一个桶位置上，旧值必须先清掉。
	if got := w.Add(at(2000), 5); got != 5 {
		t.Fatalf("sum = %d, want 5", got)
	}
}

func BenchmarkAdd(b *testing.B) {
	w := New(time.Second, 10)
	now := base
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		w.Add(now.Add(time.Duration(i)*time.Microsecond), 1)
	}
}
