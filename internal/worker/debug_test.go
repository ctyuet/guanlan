package worker

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// get 对调试接口发一个请求，返回状态码和响应体。
func get(t *testing.T, h http.Handler, method, target string) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, target, nil))
	return rec.Code, rec.Body.String()
}

func decode[T any](t *testing.T, body string) T {
	t.Helper()
	var v T
	if err := json.Unmarshal([]byte(body), &v); err != nil {
		t.Fatalf("decode %q: %v", body, err)
	}
	return v
}

func TestDebugStats(t *testing.T) {
	td := newTestDetector()
	srv := NewServer(Config{Logger: discardLogger, Handler: td})
	h := DebugHandler(srv, td.Detector, DebugOptions{})
	td.OnReport(report("demo", "item:1", 600, "user:1", 5))

	code, body := get(t, h, http.MethodGet, "/debug/stats")
	if code != http.StatusOK {
		t.Fatalf("status %d: %s", code, body)
	}
	st := decode[DebugStats](t, body)
	d := st.Detector
	if d.Windows != 1 || d.HotKeys != 1 || d.Detected != 1 || d.CountedKeys != 1 || d.IgnoredKeys != 1 {
		t.Fatalf("detector stats = %+v", d)
	}
	if st.Runtime.Goroutines == 0 || st.Runtime.HeapAllocBytes == 0 || st.Runtime.GOMAXPROCS == 0 || st.Runtime.NumCPU == 0 || st.Runtime.CPUSeconds <= 0 || st.StartedAt.IsZero() {
		t.Fatalf("stats = %+v", st)
	}
	for _, field := range []string{`"sessions"`, `"reported_keys"`, `"counted_keys"`, `"heap_alloc_bytes"`} {
		if !strings.Contains(body, field) {
			t.Errorf("response has no %s field: %s", field, body)
		}
	}
}

func TestDebugHotKeys(t *testing.T) {
	td := newTestDetector()
	h := DebugHandler(NewServer(Config{Logger: discardLogger}), td.Detector, DebugOptions{})
	t0 := td.now()
	td.OnReport(report("demo", "item:1", 600))
	td.OnReport(report("other", "item:9", 600))

	_, body := get(t, h, http.MethodGet, "/debug/hotkeys")
	all := decode[DebugHotKeys](t, body)
	if all.Count != 2 || len(all.HotKeys) != 2 {
		t.Fatalf("hotkeys = %+v", all)
	}
	if k := all.HotKeys[0]; k.App != "demo" || k.Key != "item:1" || !k.DetectedAt.Equal(t0) || !k.ExpiresAt.Equal(t0.Add(time.Minute)) {
		t.Fatalf("first hot key = %+v", k)
	}

	_, body = get(t, h, http.MethodGet, "/debug/hotkeys?app=other")
	if only := decode[DebugHotKeys](t, body); only.Count != 1 || only.HotKeys[0].Key != "item:9" {
		t.Fatalf("hotkeys?app=other = %+v", only)
	}

	// 没有热 key 时返回空数组而不是 null，方便压测工具直接遍历。
	_, body = get(t, h, http.MethodGet, "/debug/hotkeys?app=nobody")
	if !strings.Contains(body, `"hot_keys": []`) {
		t.Fatalf("empty result = %s, want an empty array", body)
	}
}

func TestDebugRoutes(t *testing.T) {
	h := DebugHandler(NewServer(Config{Logger: discardLogger}), newTestDetector().Detector, DebugOptions{})
	if code, _ := get(t, h, http.MethodPost, "/debug/stats"); code != http.StatusMethodNotAllowed {
		t.Errorf("POST /debug/stats = %d, want 405", code)
	}
	if code, _ := get(t, h, http.MethodGet, "/debug/pprof/"); code != http.StatusOK {
		t.Errorf("GET /debug/pprof/ = %d, want 200", code)
	}
	if code, _ := get(t, h, http.MethodGet, "/"); code != http.StatusNotFound {
		t.Errorf("GET / = %d, want 404", code)
	}
}
