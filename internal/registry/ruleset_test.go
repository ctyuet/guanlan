package registry

import "testing"

func TestRuleSetLongestPrefix(t *testing.T) {
	rules, err := ParseRules([]byte(validRules))
	if err != nil {
		t.Fatal(err)
	}
	s := NewRuleSet(rules)

	tests := []struct {
		app, key   string
		wantPrefix string // 空表示不应匹配
		wantThresh uint32
	}{
		{"demo", "item:42", "item:", 500},
		{"demo", "item:vip:7", "item:vip:", 100}, // 两条都匹配，取前缀更长的
		{"demo", "user:1", "", 0},                // 没有规则
		{"other", "item:vip:7", "item:", 50},     // 规则按应用隔离
		{"unknown", "item:1", "", 0},
	}
	for _, tt := range tests {
		r, ok := s.Match(tt.app, tt.key)
		if tt.wantPrefix == "" {
			if ok {
				t.Errorf("Match(%q, %q) = %+v, want no match", tt.app, tt.key, r)
			}
			continue
		}
		if !ok || r.Prefix != tt.wantPrefix || r.Threshold != tt.wantThresh {
			t.Errorf("Match(%q, %q) = %+v, %v; want prefix %q threshold %d", tt.app, tt.key, r, ok, tt.wantPrefix, tt.wantThresh)
		}
	}
}

func TestEmptyRuleSet(t *testing.T) {
	if _, ok := NewRuleSet(nil).Match("demo", "item:1"); ok {
		t.Fatal("empty RuleSet matched a key")
	}
}
