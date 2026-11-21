package hashring

import (
	"fmt"
	"slices"
	"testing"
)

func keys(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("item:%d", i)
	}
	return out
}

func owners(r *Ring, ks []string) map[string]string {
	m := make(map[string]string, len(ks))
	for _, k := range ks {
		m[k] = r.Get(k)
	}
	return m
}

func TestEmptyAndSingleNode(t *testing.T) {
	if got := New(nil, 0).Get("item:1"); got != "" {
		t.Fatalf("empty ring Get = %q, want empty", got)
	}
	r := New([]string{"w1:7700"}, 0)
	for _, k := range keys(1000) {
		if got := r.Get(k); got != "w1:7700" {
			t.Fatalf("single-node ring Get(%q) = %q", k, got)
		}
	}
}

func TestNodesNormalized(t *testing.T) {
	r := New([]string{"c", "a", "", "b", "a"}, 0)
	if got := r.Nodes(); !slices.Equal(got, []string{"a", "b", "c"}) || r.Len() != 3 {
		t.Fatalf("Nodes() = %v, Len() = %d", got, r.Len())
	}
	// 结果只取决于节点集合，与传入顺序无关。
	r2 := New([]string{"b", "c", "a"}, 0)
	for _, k := range keys(1000) {
		if r.Get(k) != r2.Get(k) {
			t.Fatalf("ring depends on input order for key %q", k)
		}
	}
}

// TestStableHash 固定一组路由结果。这个测试失败说明哈希函数或虚拟节点命名变了：
// 新旧版本的 SDK 会把同一个 key 路由到不同的 Worker，需要所有实例同时升级。
func TestStableHash(t *testing.T) {
	r := New([]string{"10.0.0.1:7700", "10.0.0.2:7700", "10.0.0.3:7700"}, 0)
	want := map[string]string{
		"item:1":    "10.0.0.3:7700",
		"item:42":   "10.0.0.1:7700",
		"user:1001": "10.0.0.3:7700",
	}
	for k, w := range want {
		if got := r.Get(k); got != w {
			t.Errorf("Get(%q) = %q, want %q", k, got, w)
		}
	}

	// 只看几个 key 不够灵敏，再固定 1 万个 key 的分布：哈希或虚拟节点有任何变化，这里几乎一定会变。
	count := map[string]int{}
	for _, k := range keys(10_000) {
		count[r.Get(k)]++
	}
	wantCount := map[string]int{"10.0.0.1:7700": 3301, "10.0.0.2:7700": 3470, "10.0.0.3:7700": 3229}
	for n, w := range wantCount {
		if count[n] != w {
			t.Errorf("node %s owns %d of 10000 keys, want %d", n, count[n], w)
		}
	}
}

func TestDistribution(t *testing.T) {
	nodes := []string{"10.0.0.1:7700", "10.0.0.2:7700", "10.0.0.3:7700"}
	r := New(nodes, 0)
	ks := keys(100_000)
	count := map[string]int{}
	for _, k := range ks {
		count[r.Get(k)]++
	}
	mean := float64(len(ks)) / float64(len(nodes))
	for _, n := range nodes {
		if dev := float64(count[n])/mean - 1; dev < -0.15 || dev > 0.15 {
			t.Errorf("node %s got %d keys, %.1f%% off the mean", n, count[n], dev*100)
		}
	}
	t.Logf("distribution: %v", count)
}

func TestAddNodeMovesFewKeys(t *testing.T) {
	before := New([]string{"w1", "w2", "w3"}, 0)
	after := New([]string{"w1", "w2", "w3", "w4"}, 0)
	ks := keys(100_000)
	ob, oa := owners(before, ks), owners(after, ks)

	moved := 0
	for _, k := range ks {
		if ob[k] != oa[k] {
			moved++
			if oa[k] != "w4" {
				t.Fatalf("key %q moved from %s to %s, want only moves to the new node", k, ob[k], oa[k])
			}
		}
	}
	// 理想情况下约 1/4 的 key 迁到新节点。
	if frac := float64(moved) / float64(len(ks)); frac < 0.18 || frac > 0.32 {
		t.Fatalf("%.1f%% of keys moved, want about 25%%", frac*100)
	}
}

func TestRemoveNodeMovesOnlyItsKeys(t *testing.T) {
	before := New([]string{"w1", "w2", "w3", "w4"}, 0)
	after := New([]string{"w1", "w2", "w4"}, 0)
	ks := keys(100_000)
	ob, oa := owners(before, ks), owners(after, ks)
	for _, k := range ks {
		if ob[k] != "w3" && ob[k] != oa[k] {
			t.Fatalf("key %q moved from %s to %s although %s is still in the ring", k, ob[k], oa[k], ob[k])
		}
		if oa[k] == "w3" {
			t.Fatalf("key %q still routed to the removed node", k)
		}
	}
}

func BenchmarkGet(b *testing.B) {
	r := New([]string{"w1", "w2", "w3"}, 0)
	ks := keys(1024)
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		r.Get(ks[i&1023])
	}
}
