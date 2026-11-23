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
	Time      time.Time     `json:"time"`
	StartedAt time.Time     `json:"started_at"`
	Server    Stats         `json:"server"`
	Detector  DetectorStats `json:"detector"`
	Runtime   RuntimeStats  `json:"runtime"`
}

// RuntimeStats 是 Go 运行时的内存与协程数据。
type RuntimeStats struct {
	Goroutines     int    `json:"goroutines"`
	HeapAllocBytes uint64 `json:"heap_alloc_bytes"` // 堆上存活对象占用的字节数
	HeapInuseBytes uint64 `json:"heap_inuse_bytes"`
	HeapObjects    uint64 `json:"heap_objects"`
	SysBytes       uint64 `json:"sys_bytes"` // 从操作系统拿到的内存总量
	NumGC          uint32 `json:"num_gc"`
}

// DebugHotKeys 是 /debug/hotkeys 的响应。
type DebugHotKeys struct {
	Time    time.Time    `json:"time"`
	Count   int          `json:"count"`
	HotKeys []HotKeyInfo `json:"hot_keys"`
}

// DebugHandler 返回 Worker 的调试接口。它应该挂在单独的端口上，不和 gRPC 端口混用。
//
//	GET /debug/stats            连接数、上报量、窗口数、热 key 数、判热与续期次数、内存占用
//	GET /debug/hotkeys          当前未过期的热 key 及判热时刻；?app=demo 只返回一个应用的
//	    /debug/pprof/...        Go 运行时性能分析（net/http/pprof）
//
// 压测工具在接入 Prometheus（v1.0）之前直接读取这些数据。
func DebugHandler(srv *Server, det *Detector) http.Handler {
	startedAt := time.Now()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /debug/stats", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, DebugStats{
			Time:      time.Now(),
			StartedAt: startedAt,
			Server:    srv.Stats(),
			Detector:  det.Stats(),
			Runtime:   readRuntimeStats(),
		})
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
