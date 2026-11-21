package registry

import (
	"cmp"
	"slices"
	"strings"
)

// RuleSet 按应用和 key 前缀查找规则。它是不可变的，可以并发读取；规则变化时整体重建。
type RuleSet struct {
	byApp map[string][]Rule // 每个应用的规则按前缀长度从长到短排列
}

// NewRuleSet 用一组规则建立 RuleSet。规则应先经过 ValidateRules 校验。
func NewRuleSet(rules []Rule) *RuleSet {
	byApp := make(map[string][]Rule)
	for _, r := range rules {
		byApp[r.App] = append(byApp[r.App], r)
	}
	for _, rs := range byApp {
		slices.SortFunc(rs, func(a, b Rule) int { return cmp.Compare(len(b.Prefix), len(a.Prefix)) })
	}
	return &RuleSet{byApp: byApp}
}

// Match 返回 key 在应用 app 下匹配的规则：多条规则都匹配时取前缀最长的那条。
// 没有匹配的规则时返回 false，这个 key 不参与统计。
func (s *RuleSet) Match(app, key string) (Rule, bool) {
	for _, r := range s.byApp[app] {
		if strings.HasPrefix(key, r.Prefix) {
			return r, true
		}
	}
	return Rule{}, false
}
