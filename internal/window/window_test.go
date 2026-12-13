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

func TestIdle(t *testing.T) {
	w := New(time.Second, 10)
	if !w.Idle(at(0)) {
		t.Fatal("a new window is not idle")
	}
	w.Add(at(0), 1)
	w.Add(at(450), 1)
	for _, ms := range []int{450, 999, 1399} {
		if w.Idle(at(ms)) || w.Sum(at(ms)) == 0 {
			t.Fatalf("at %dms: Idle = %v, Sum = %d, want busy", ms, w.Idle(at(ms)), w.Sum(at(ms)))
		}
	}
	// 窗口是编号在 (e-10, e] 内的桶：450ms 那次写入的桶（编号 4）在 1400ms（编号 14）滑出窗口。
	if !w.Idle(at(1400)) || w.Sum(at(1400)) != 0 {
		t.Fatalf("at 1400ms: Idle = %v, Sum = %d, want idle and 0", w.Idle(at(1400)), w.Sum(at(1400)))
	}
}

func TestSize(t *testing.T) {
	for _, size := range []time.Duration{time.Second, 2500 * time.Millisecond, 60 * time.Second} {
		if got := New(size, 0).Size(); got != size {
			t.Errorf("New(%v).Size() = %v", size, got)
		}
	}
}
