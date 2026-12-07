package main

import (
	"context"
	"io"
	"math/rand"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// loadGen 按固定速率向 demo-server 发 GET /item/{id}，有多个 demo-server 时按请求轮流发给它们。
//
// 这是开环压测：发送节奏只由速率决定，不等上一个请求返回。服务变慢时请求在 workers 个并发里排队，
// 排不下就记为丢弃，这一轮作废。闭环压测（固定并发、能发多快发多快）的请求量会随服务快慢变化，
// 判热阈值又是按每秒次数算的，开关观澜两组看到的流量就不一样了。
type loadGen struct {
	targets []string // demo-server 的地址，例如 http://127.0.0.1:18080
	client  *http.Client
	workers int
	rec     *recorder // 为 nil 时不记录
}

// job 是一个待发的请求：访问哪个 id，发给第几个 demo-server。
type job struct{ id, target int }

func newHTTPClient(conns int) *http.Client {
	return &http.Client{
		Timeout: 5 * time.Second,
		// 复用连接：每个请求都新建连接会很快耗尽 Windows 的临时端口。
		Transport: &http.Transport{MaxIdleConns: conns, MaxIdleConnsPerHost: conns, DisableCompression: true},
	}
}

// run 以 rate 次/秒的速率发请求，直到 ctx 结束，等所有在途请求返回后才返回。
// next 生成下一个 id，只在调度协程里串行调用，所以同一个种子得到同一个请求序列。
func (g *loadGen) run(ctx context.Context, rate float64, next func() int) (sent, dropped int64) {
	jobs := make(chan job, g.workers*4)
	var wg sync.WaitGroup
	for w := range g.workers {
		wg.Go(func() { g.worker(w, jobs) })
	}

	start := time.Now()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-tick.C:
		}
		// 按经过的时间补足应发的请求数，定时器偶尔迟到也不影响总速率。
		due := int64(rate * time.Since(start).Seconds())
		for ; sent < due; sent++ {
			select {
			case jobs <- job{id: next(), target: int(sent % int64(len(g.targets)))}:
			default:
				dropped++
			}
		}
	}
	close(jobs)
	wg.Wait()
	return sent, dropped
}

func (g *loadGen) worker(w int, jobs <-chan job) {
	for j := range jobs {
		record := g.rec != nil && g.rec.on.Load()
		t0 := nanotime()
		ok := g.get(j)
		d := nanotime() - t0
		if record {
			g.rec.add(w, d, ok)
		}
	}
}

func (g *loadGen) get(j job) bool {
	resp, err := g.client.Get(g.targets[j.target] + "/item/" + strconv.Itoa(j.id))
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// recorder 记录统计窗口内开始的请求的耗时和成败。每个 worker 写自己的切片，不加锁；
// 读取要等 loadGen.run 返回之后。
type recorder struct {
	on         atomic.Bool
	ok, failed atomic.Int64
	lat        [][]int64
}

func newRecorder(workers int) *recorder {
	return &recorder{lat: make([][]int64, workers)}
}

func (r *recorder) add(w int, d int64, ok bool) {
	if !ok {
		r.failed.Add(1)
		return
	}
	r.ok.Add(1)
	r.lat[w] = append(r.lat[w], d)
}

// latencies 返回所有成功请求的耗时（纳秒），从小到大排序。
func (r *recorder) latencies() []int64 {
	var all []int64
	for _, l := range r.lat {
		all = append(all, l...)
	}
	slices.Sort(all)
	return all
}

// zipfIDs 按 Zipf 分布生成 [0, n) 里的 id：id 0 最热，概率与 (1+id)^-s 成正比。
func zipfIDs(seed int64, s float64, n int) func() int {
	z := rand.NewZipf(rand.New(rand.NewSource(seed)), s, 1, uint64(n-1))
	return func() int { return int(z.Uint64()) }
}
