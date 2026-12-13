package etcdrules

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/goleak"
	"go.uber.org/zap"

	"github.com/ctyuet/guanlan/internal/registry"
)

var _ registry.RuleSource = (*Source)(nil)

var discardLogger = slog.New(slog.DiscardHandler)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func newClient(t *testing.T, endpoints string) *clientv3.Client {
	t.Helper()
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   strings.Split(endpoints, ","),
		DialTimeout: 3 * time.Second,
		Logger:      zap.NewNop(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return cli
}

// testClient 连接 GUANLAN_ETCD 指定的 etcd，没有设置时跳过测试。
// 每个测试用自己的前缀，结束时删除前缀下的所有 key。
func testClient(t *testing.T) (*clientv3.Client, string) {
	t.Helper()
	endpoints := os.Getenv("GUANLAN_ETCD")
	if endpoints == "" {
		t.Skip("GUANLAN_ETCD is not set; skipping tests that need a real etcd")
	}
	cli := newClient(t, endpoints)
	prefix := fmt.Sprintf("/guanlan-test/%s-%d/", t.Name(), time.Now().UnixNano())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if _, err := cli.Delete(ctx, prefix, clientv3.WithPrefix()); err != nil {
			t.Errorf("clean up %s: %v", prefix, err)
		}
		cli.Close()
	})
	return cli, prefix
}

func put(t *testing.T, cli *clientv3.Client, key, val string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := cli.Put(ctx, key, val); err != nil {
		t.Fatal(err)
	}
}

func del(t *testing.T, cli *clientv3.Client, key string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := cli.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
}

// watch 启动 Source.Watch，测试结束时停止并等 channel 关闭。
func watch(t *testing.T, src *Source) <-chan []registry.Rule {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ch := src.Watch(ctx)
	t.Cleanup(func() {
		cancel()
		for range ch {
		}
	})
	return ch
}

func next(t *testing.T, ch <-chan []registry.Rule) []registry.Rule {
	t.Helper()
	select {
	case rules := <-ch:
		return rules
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for rules")
		return nil
	}
}

func none(t *testing.T, ch <-chan []registry.Rule, d time.Duration) {
	t.Helper()
	select {
	case rules := <-ch:
		t.Fatalf("unexpected push %+v", rules)
	case <-time.After(d):
	}
}

// rule 返回一条阈值为 threshold 的规则的 JSON，app 字段省略。
func rule(prefix string, threshold int) string {
	return fmt.Sprintf(`{"prefix":%q,"window_ms":1000,"threshold":%d,"hot_ttl_ms":60000,"value_ttl_ms":10000}`, prefix, threshold)
}

// thresholds 把规则列表写成 "app/prefix=threshold" 的形式，便于比较。
func thresholds(rules []registry.Rule) string {
	parts := make([]string, len(rules))
	for i, r := range rules {
		parts[i] = fmt.Sprintf("%s/%s=%d", r.App, r.Prefix, r.Threshold)
	}
	return strings.Join(parts, " ")
}

func expect(t *testing.T, rules []registry.Rule, want string) {
	t.Helper()
	if got := thresholds(rules); got != want {
		t.Fatalf("rules = %q, want %q", got, want)
	}
}

// TestSourceWatch：启动时推送已有规则；新增、修改、删除应用的规则都会推送；
// 不合法的值不采用，这个应用沿用原来的规则；值没有变化时不推送。
func TestSourceWatch(t *testing.T) {
	cli, prefix := testClient(t)
	put(t, cli, prefix+"demo", "["+rule("item:", 500)+","+rule("user:", 50)+"]")
	src := New(cli, prefix, discardLogger)
	ch := watch(t, src)
	expect(t, next(t, ch), "demo/item:=500 demo/user:=50")

	put(t, cli, prefix+"shop", "["+rule("sku:", 100)+"]")
	expect(t, next(t, ch), "demo/item:=500 demo/user:=50 shop/sku:=100")

	put(t, cli, prefix+"demo", `[{"prefix":"item:","threshold":0}]`)
	none(t, ch, 300*time.Millisecond)
	if st := src.Stats(); st.Rejected != 1 || !strings.Contains(st.LastRejected, prefix+"demo") {
		t.Fatalf("stats after an invalid value: %+v", st)
	}

	put(t, cli, prefix+"demo", "["+rule("item:", 300)+"]")
	expect(t, next(t, ch), "demo/item:=300 shop/sku:=100")

	put(t, cli, prefix+"demo", "["+rule("item:", 300)+"]") // 同样的值
	none(t, ch, 300*time.Millisecond)

	del(t, cli, prefix+"shop")
	expect(t, next(t, ch), "demo/item:=300")

	put(t, cli, prefix+"demo", "[]")
	expect(t, next(t, ch), "")

	st := src.Stats()
	if st.Updates != 5 || st.Apps != 1 || st.Rules != 0 || st.Revision == 0 || st.LastError != "" {
		t.Fatalf("stats = %+v", st)
	}
}

// TestSourceListKeepsGoodRules：重新读取时（例如监听中断后），不合法的值沿用之前合法的规则，
// 之前没有合法规则的应用不生效；etcd 里已经没有的应用被删除。
func TestSourceListKeepsGoodRules(t *testing.T) {
	cli, prefix := testClient(t)
	put(t, cli, prefix+"demo", "not json")
	put(t, cli, prefix+"new", "not json")
	put(t, cli, prefix+"shop", "["+rule("sku:", 100)+"]")
	src := New(cli, prefix, discardLogger)
	good := map[string][]registry.Rule{
		"demo": {{App: "demo", Prefix: "item:", WindowMs: 1000, Threshold: 500, HotTTLMs: 60_000, ValueTTLMs: 10_000}},
		"gone": {{App: "gone", Prefix: "x:", WindowMs: 1000, Threshold: 1, HotTTLMs: 1, ValueTTLMs: 1}},
	}
	if _, err := src.list(context.Background(), good); err != nil {
		t.Fatal(err)
	}
	expect(t, flatten(good), "demo/item:=500 shop/sku:=100")
	if st := src.Stats(); st.Rejected != 2 {
		t.Fatalf("rejected = %d, want 2", st.Rejected)
	}
}

// TestSourceEtcdDown：连不上 etcd 时不推送，在 Stats 里记下错误。
func TestSourceEtcdDown(t *testing.T) {
	old := listTimeout
	listTimeout = 200 * time.Millisecond
	t.Cleanup(func() { listTimeout = old })

	cli := newClient(t, "127.0.0.1:1")
	t.Cleanup(func() { cli.Close() }) // 先注册，后执行：在 watch 停止之后关闭
	src := New(cli, "", discardLogger)
	ch := watch(t, src)
	none(t, ch, 500*time.Millisecond)
	if st := src.Stats(); st.LastError == "" || st.Revision != 0 || st.Updates != 0 || st.Prefix != DefaultPrefix {
		t.Fatalf("stats = %+v", st)
	}
}
