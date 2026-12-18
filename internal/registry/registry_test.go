package registry

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestStaticDiscovery(t *testing.T) {
	d := NewStaticDiscovery("a:1", "", "b:2", "a:1")
	if got, want := d.Addrs(), []string{"a:1", "b:2"}; !slices.Equal(got, want) {
		t.Fatalf("Addrs() = %v, want %v", got, want)
	}

	ctx, cancel := context.WithCancel(context.Background())
	ch := d.Watch(ctx)
	if got := <-ch; !slices.Equal(got, []string{"a:1", "b:2"}) {
		t.Fatalf("first push = %v", got)
	}

	cancel()
	select {
	case v, ok := <-ch:
		if ok {
			t.Fatalf("expected closed channel, got extra push %v", v)
		}
	case <-time.After(time.Second):
		t.Fatal("channel not closed after ctx cancel")
	}
}

const validRules = `[
  {"app": "demo", "prefix": "item:", "window_ms": 1000, "threshold": 500, "hot_ttl_ms": 60000, "value_ttl_ms": 10000},
  {"app": "demo", "prefix": "item:vip:", "window_ms": 1000, "threshold": 100, "hot_ttl_ms": 60000, "value_ttl_ms": 5000},
  {"app": "other", "prefix": "item:", "window_ms": 2000, "threshold": 50, "hot_ttl_ms": 30000, "value_ttl_ms": 3000}
]`

func TestParseRules(t *testing.T) {
	rules, err := ParseRules([]byte(validRules))
	if err != nil {
		t.Fatalf("ParseRules: %v", err)
	}
	if len(rules) != 3 {
		t.Fatalf("got %d rules, want 3", len(rules))
	}
	r := rules[0]
	if r.Window() != time.Second || r.HotTTL() != time.Minute || r.ValueTTL() != 10*time.Second || r.Threshold != 500 {
		t.Fatalf("unexpected rule: %+v", r)
	}
}

func TestParseRulesErrors(t *testing.T) {
	tests := []struct {
		name, json, wantErr string
	}{
		{"unknown field", `[{"app":"a","prefix":"p","window_ms":1,"threshold":1,"hot_ttl_ms":1,"value_ttl_ms":1,"ttl":5}]`, "unknown field"},
		{"missing app", `[{"prefix":"p","window_ms":1,"threshold":1,"hot_ttl_ms":1,"value_ttl_ms":1}]`, "app is empty"},
		{"zero threshold", `[{"app":"a","prefix":"p","window_ms":1,"hot_ttl_ms":1,"value_ttl_ms":1}]`, "threshold must be > 0"},
		{"duplicate prefix", `[
			{"app":"a","prefix":"p","window_ms":1,"threshold":1,"hot_ttl_ms":1,"value_ttl_ms":1},
			{"app":"a","prefix":"p","window_ms":2,"threshold":2,"hot_ttl_ms":2,"value_ttl_ms":2}]`, "duplicate prefix"},
		{"not an array", `{"app":"a"}`, "parse rules"},
		{"renew above threshold", `[{"app":"a","prefix":"p","window_ms":1,"threshold":5,"renew_threshold":6,"hot_ttl_ms":1,"value_ttl_ms":1}]`, "renew_threshold must be <= threshold"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseRules([]byte(tt.json))
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("err = %v, want containing %q", err, tt.wantErr)
			}
		})
	}
}

// TestRuleRenewAt 检查续期阈值：没有设置时取判热阈值的一半，向上取整；设置了就用设置的值。
func TestRuleRenewAt(t *testing.T) {
	tests := []struct{ threshold, renew, want uint32 }{
		{500, 0, 250},
		{5, 0, 3},
		{1, 0, 1},
		{500, 400, 400},
		{500, 500, 500},
	}
	for _, tt := range tests {
		r := Rule{Threshold: tt.threshold, RenewThreshold: tt.renew}
		if got := r.RenewAt(); got != tt.want {
			t.Errorf("Rule{Threshold: %d, RenewThreshold: %d}.RenewAt() = %d, want %d", tt.threshold, tt.renew, got, tt.want)
		}
	}

	rules, err := ParseRules([]byte(`[{"app":"a","prefix":"p","window_ms":1,"threshold":5,"renew_threshold":2,"hot_ttl_ms":1,"value_ttl_ms":1}]`))
	if err != nil || rules[0].RenewThreshold != 2 {
		t.Fatalf("ParseRules with renew_threshold = %+v, %v", rules, err)
	}
}

func TestLoadRulesFileAndStaticRuleSource(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules.json")
	if err := os.WriteFile(path, []byte(validRules), 0o600); err != nil {
		t.Fatal(err)
	}
	rules, err := LoadRulesFile(path)
	if err != nil {
		t.Fatalf("LoadRulesFile: %v", err)
	}

	src, err := NewStaticRuleSource(rules)
	if err != nil {
		t.Fatalf("NewStaticRuleSource: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if got := <-src.Watch(ctx); !slices.Equal(got, rules) {
		t.Fatalf("Watch pushed %v, want %v", got, rules)
	}

	if _, err := NewStaticRuleSource([]Rule{{App: "a"}}); err == nil {
		t.Fatal("NewStaticRuleSource accepted an invalid rule")
	}
}

func TestParseAppRules(t *testing.T) {
	rules, err := ParseAppRules("demo", []byte(`[
		{"prefix":"item:","window_ms":1000,"threshold":500,"hot_ttl_ms":60000,"value_ttl_ms":10000},
		{"app":"demo","prefix":"user:","window_ms":1000,"threshold":50,"hot_ttl_ms":60000,"value_ttl_ms":10000}
	]`))
	if err != nil {
		t.Fatalf("ParseAppRules: %v", err)
	}
	if len(rules) != 2 || rules[0].App != "demo" || rules[1].App != "demo" || rules[1].Threshold != 50 {
		t.Fatalf("rules = %+v", rules)
	}
	if rules, err := ParseAppRules("demo", []byte(`[]`)); err != nil || len(rules) != 0 {
		t.Fatalf("empty array: %v, %v", rules, err)
	}

	for name, data := range map[string]string{
		"other app":     `[{"app":"other","prefix":"item:","window_ms":1000,"threshold":500,"hot_ttl_ms":60000,"value_ttl_ms":10000}]`,
		"unknown field": `[{"prefix":"item:","window":1000,"threshold":500,"hot_ttl_ms":60000,"value_ttl_ms":10000}]`,
		"invalid rule":  `[{"prefix":"item:","window_ms":1000,"threshold":0,"hot_ttl_ms":60000,"value_ttl_ms":10000}]`,
		"duplicate": `[{"prefix":"item:","window_ms":1000,"threshold":500,"hot_ttl_ms":60000,"value_ttl_ms":10000},
			{"prefix":"item:","window_ms":1000,"threshold":50,"hot_ttl_ms":60000,"value_ttl_ms":10000}]`,
		"not json":      `threshold=500`,
		"trailing data": `[] []`,
	} {
		if _, err := ParseAppRules("demo", []byte(data)); err == nil {
			t.Errorf("%s: ParseAppRules accepted %s", name, data)
		}
	}
	if _, err := ParseAppRules("", []byte(`[]`)); err == nil {
		t.Error("ParseAppRules accepted an empty app")
	}
}
