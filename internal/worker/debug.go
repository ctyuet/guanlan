package worker

import (
	"encoding/json"
	"net/http"
	"net/http/pprof"
	"runtime"
	"time"
)

// DebugStats 是 /debug/stats 的响应。
type DebugStats struct {
	Time         time.Time           `json:"time"`
	StartedAt    time.Time           `json:"started_at"`
	Version      string              `json:"version,omitempty"`
	Server       Stats               `json:"server"`
	Detector     DetectorStats       `json:"detector"`
	Registration *RegistrationStatus `json:"registration,omitempty"` // 只在注册到 etcd 时出现
	RuleSource   any                 `json:"rule_source,omitempty"`  // 只在规则来自 etcd 时出现
	Runtime      RuntimeStats        `json:"runtime"`
}

// RegistrationStatus 是 Worker 在节点发现里的注册状态。
type RegistrationStatus struct {
	Key        string          `json:"key"`
	Registered bool            `json:"registered"` // 租约当前有效
	SelfCheck  *SelfCheckStats `json:"self_check,omitempty"`
}

// DebugOptions 是调试接口的可选内容。
type DebugOptions struct {
	Version      string                    // 程序版本，例如 git describe 的结果
	Registration func() RegistrationStatus // 为 nil 表示没有注册（单机形态）
	RuleSource   func() any                // 规则来源的状态，为 nil 表示规则是固定的
}

// RuntimeStats 是 Go 运行时的 CPU、内存与协程数据。
type RuntimeStats struct {
	// GOMAXPROCS 是同时执行 Go 代码的线程数上限。Go 1.25 起在容器里按 CPU 限制自动设置，
	// 用来确认 docker-compose 里的单核限制生效了。
	GOMAXPROCS int `json:"gomaxprocs"`
	NumCPU     int `json:"num_cpu"` // 进程可以使用的 CPU 数（受 cpuset 限制）
	// CPUSeconds 是进程启动以来占用的 CPU 时间（用户态加内核态）。两次采样的差值除以经过的时间，
	// 就是这段时间平均用了几个核，压测时用来判断 Worker 是否已经跑满。取不到时为 0。
	CPUSeconds     float64 `json:"cpu_seconds"`
	Goroutines     int     `json:"goroutines"`
	HeapAllocBytes uint64  `json:"heap_alloc_bytes"` // 堆上存活对象占用的字节数
	HeapInuseBytes uint64  `json:"heap_inuse_bytes"`
	HeapObjects    uint64  `json:"heap_objects"`
	SysBytes       uint64  `json:"sys_bytes"` // 从操作系统拿到的内存总量
	NumGC          uint32  `json:"num_gc"`
}

// DebugHotKeys 是 /debug/hotkeys 的响应。
type DebugHotKeys struct {
	Time    time.Time    `json:"time"`
	Count   int          `json:"count"`
	HotKeys []HotKeyInfo `json:"hot_keys"`
}

// DebugHandler 返回 Worker 的调试接口。它应该挂在单独的端口上，不和 gRPC 端口混用。
//
//	GET /debug/stats            版本、连接数、上报量、窗口数、热 key 数、判热与续期次数、规则数与规则来源、注册与自检状态、CPU 时间与内存占用
//	GET /debug/hotkeys          当前未过期的热 key 及判热时刻；?app=demo 只返回一个应用的
//	    /debug/pprof/...        Go 运行时性能分析（net/http/pprof）
//
// 压测工具在接入 Prometheus（v1.0）之前直接读取这些数据。
func DebugHandler(srv *Server, det *Detector, opts DebugOptions) http.Handler {
	startedAt := time.Now()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /debug/stats", func(w http.ResponseWriter, r *http.Request) {
		st := DebugStats{
			Time:      time.Now(),
			StartedAt: startedAt,
			Version:   opts.Version,
			Server:    srv.Stats(),
			Detector:  det.Stats(),
			Runtime:   readRuntimeStats(),
		}
		if opts.RuleSource != nil {
			st.RuleSource = opts.RuleSource()
		}
		if opts.Registration != nil {
			reg := opts.Registration()
			st.Registration = &reg
		}
		writeJSON(w, st)
	})
	mux.HandleFunc("GET /debug/hotkeys", func(w http.ResponseWriter, r *http.Request) {
		keys := det.HotKeyList(r.URL.Query().Get("app"))
		writeJSON(w, DebugHotKeys{Time: time.Now(), Count: len(keys), HotKeys: keys})
	})
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}

func readRuntimeStats() RuntimeStats {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return RuntimeStats{
		GOMAXPROCS:     runtime.GOMAXPROCS(0),
		NumCPU:         runtime.NumCPU(),
		CPUSeconds:     processCPUSeconds(),
		Goroutines:     runtime.NumGoroutine(),
		HeapAllocBytes: m.HeapAlloc,
		HeapInuseBytes: m.HeapInuse,
		HeapObjects:    m.HeapObjects,
		SysBytes:       m.Sys,
		NumGC:          m.NumGC,
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v) // 写失败只可能是客户端断开，没有别的可做
}
