package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	guanlanpb "github.com/ctyuet/guanlan/api/proto"
	"github.com/ctyuet/guanlan/internal/hashring"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// node 是一个被测的 Worker。
type node struct {
	addr     string
	debugURL string
}

// workerStats 是 Worker /debug/stats 里用到的字段。
type workerStats struct {
	Version string `json:"version"`
	Server  struct {
		Sessions     int    `json:"sessions"`
		ReportedKeys uint64 `json:"reported_keys"`
	} `json:"server"`
	Detector struct {
		Windows     int    `json:"windows"`
		Detected    uint64 `json:"detected"`
		CountedKeys uint64 `json:"counted_keys"`
	} `json:"detector"`
	Runtime struct {
		GOMAXPROCS int     `json:"gomaxprocs"`
		NumCPU     int     `json:"num_cpu"`
		CPUSeconds float64 `json:"cpu_seconds"`
	} `json:"runtime"`
}

// snapshot 依次读取每个 Worker 的计数。
func snapshot(ctx context.Context, hc *http.Client, nodes []*node) ([]workerStats, error) {
	out := make([]workerStats, len(nodes))
	for i, n := range nodes {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, n.debugURL, nil)
		if err != nil {
			return nil, err
		}
		resp, err := hc.Do(req)
		if err != nil {
			return nil, fmt.Errorf("worker %d debug stats: %w", i+1, err)
		}
		err = json.NewDecoder(resp.Body).Decode(&out[i])
		resp.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("worker %d debug stats: %w", i+1, err)
		}
	}
	return out, nil
}

// load 是模拟的一组 SDK：每个 SDK 对每个 Worker 一条 gRPC 流，只上报归这个 Worker 的 key。
type load struct {
	cfg     config
	conns   []*grpc.ClientConn
	streams []*sender // sdks × workers 个
	total   atomic.Uint64
	failed  atomic.Pointer[error]
	cancel  context.CancelFunc
	recvWG  sync.WaitGroup
}

// sender 是一个 SDK 到一个 Worker 的流，以及归这个 Worker 的 key。
type sender struct {
	stream guanlanpb.Guanlan_ChannelClient
	keys   []*guanlanpb.KeyCount // 每个 key 一个固定的 KeyCount（count=1），发送时只取切片，不分配
	share  float64               // 这些 key 占全部 key 的比例
	pos    int
}

func newLoad(ctx context.Context, cfg config) (*load, error) {
	ring := hashring.New(cfg.workers, 0) // 和 SDK 同样的分配方式
	owned := make(map[string][]*guanlanpb.KeyCount, len(cfg.workers))
	for i := range cfg.keys {
		key := cfg.prefix + "bench-" + strconv.Itoa(i)
		w := ring.Get(key)
		owned[w] = append(owned[w], &guanlanpb.KeyCount{Key: key, Count: 1})
	}

	streamCtx, cancel := context.WithCancel(context.Background())
	l := &load{cfg: cfg, cancel: cancel}
	rnd := rand.New(rand.NewSource(1))
	for s := range cfg.sdks {
		for _, w := range cfg.workers {
			keys := owned[w]
			if len(keys) == 0 {
				continue
			}
			conn, err := grpc.NewClient(w, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				l.close()
				return nil, err
			}
			l.conns = append(l.conns, conn)
			stream, err := guanlanpb.NewGuanlanClient(conn).Channel(streamCtx)
			if err == nil {
				err = stream.Send(&guanlanpb.ClientMessage{Body: &guanlanpb.ClientMessage_Hello{
					Hello: &guanlanpb.Hello{App: cfg.app, InstanceId: fmt.Sprintf("bench-worker-%d", s)},
				}})
			}
			if err != nil {
				l.close()
				return nil, fmt.Errorf("connect %s: %w", w, err)
			}
			// Worker 会推送热 key（新连接的全量下发、判热、续期），一直读走，免得它的发送队列满了把连接断开。
			l.recvWG.Add(1)
			go func() {
				defer l.recvWG.Done()
				for {
					if _, err := stream.Recv(); err != nil {
						if !errors.Is(err, io.EOF) && streamCtx.Err() == nil {
							l.fail(fmt.Errorf("stream to %s: %w", w, err))
						}
						return
					}
				}
			}()
			// 每个 SDK 从不同的位置开始轮流上报，避免所有 SDK 同时发同一批 key。
			l.streams = append(l.streams, &sender{stream: stream, keys: keys,
				share: float64(len(keys)) / float64(cfg.keys), pos: rnd.Intn(len(keys))})
		}
	}
	if err := ctx.Err(); err != nil {
		l.close()
		return nil, err
	}
	return l, nil
}

func (l *load) fail(err error) { l.failed.CompareAndSwap(nil, &err) }

// err 返回第一条流出错的原因。
func (l *load) err() error {
	if p := l.failed.Load(); p != nil {
		return *p
	}
	return nil
}

func (l *load) sent() uint64 { return l.total.Load() }

// start 以总速率 rate（0 表示不限速）开始上报，返回的 stop 等所有发送结束。
func (l *load) start(rate float64) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for _, s := range l.streams {
		wg.Add(1)
		go func() {
			defer wg.Done()
			l.send(ctx, s, rate*s.share/float64(l.cfg.sdks))
		}()
	}
	return func() { cancel(); wg.Wait() }
}

// send 每个上报周期发出 rate×周期 条 key，分成不超过 batch 的批次；rate 为 0 时不停地发。
// Worker 处理不过来时，gRPC 的流量控制会让 Send 阻塞，实际发出的量就低于设定值。
func (l *load) send(ctx context.Context, s *sender, rate float64) {
	tick := time.NewTicker(l.cfg.interval)
	defer tick.Stop()
	var carry float64
	for ctx.Err() == nil {
		n := l.cfg.batch
		if rate > 0 {
			carry += rate * l.cfg.interval.Seconds()
			n = int(carry)
			carry -= float64(n)
		}
		for n > 0 && ctx.Err() == nil {
			m := min(n, l.cfg.batch, len(s.keys)-s.pos)
			msg := &guanlanpb.ClientMessage{Body: &guanlanpb.ClientMessage_Report{
				Report: &guanlanpb.ReportBatch{Counts: s.keys[s.pos : s.pos+m]},
			}}
			if err := s.stream.Send(msg); err != nil {
				l.fail(fmt.Errorf("send: %w", err))
				return
			}
			l.total.Add(uint64(m))
			s.pos = (s.pos + m) % len(s.keys)
			n -= m
		}
		if rate > 0 {
			select {
			case <-tick.C:
			case <-ctx.Done():
			}
		}
	}
}

func (l *load) close() {
	for _, s := range l.streams {
		_ = s.stream.CloseSend()
	}
	l.cancel()
	for _, c := range l.conns {
		c.Close()
	}
	l.recvWG.Wait()
}
