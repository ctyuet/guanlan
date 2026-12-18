package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"
)

// Rule 是一条判热规则，按 key 前缀匹配。规则按应用隔离，不同应用的同名前缀互不影响。
// 一个 key 匹配多条规则时取前缀最长的那条；不匹配任何规则的 key 不参与统计。
type Rule struct {
	App        string `json:"app"`
	Prefix     string `json:"prefix"`
	WindowMs   uint32 `json:"window_ms"`    // 滑动窗口长度
	Threshold  uint32 `json:"threshold"`    // 窗口内访问次数达到该值即判热
	HotTTLMs   uint32 `json:"hot_ttl_ms"`   // 热 key 状态的有效期，续期时刷新
	ValueTTLMs uint32 `json:"value_ttl_ms"` // 本地值的有效期，不随续期延长
	// RenewThreshold 是续期阈值：已经判热的 key，窗口内访问次数达到该值就续期。
	// 它低于判热阈值，热度在判热阈值附近波动的 key 就不会反复判热、到期。
	// 0 表示取判热阈值的一半（向上取整）；等于判热阈值时不防抖动。
	RenewThreshold uint32 `json:"renew_threshold,omitempty"`
}

// RenewAt 返回生效的续期阈值，见 RenewThreshold。
func (r Rule) RenewAt() uint32 {
	if r.RenewThreshold > 0 {
		return r.RenewThreshold
	}
	return r.Threshold/2 + r.Threshold%2
}

// Window 返回滑动窗口长度。
func (r Rule) Window() time.Duration { return time.Duration(r.WindowMs) * time.Millisecond }

// HotTTL 返回热 key 状态的有效期。
func (r Rule) HotTTL() time.Duration { return time.Duration(r.HotTTLMs) * time.Millisecond }

// ValueTTL 返回本地值的有效期。
func (r Rule) ValueTTL() time.Duration { return time.Duration(r.ValueTTLMs) * time.Millisecond }

// Validate 检查各字段是否有效。
func (r Rule) Validate() error {
	var errs []error
	if r.App == "" {
		errs = append(errs, errors.New("app is empty"))
	}
	if r.Prefix == "" {
		errs = append(errs, errors.New("prefix is empty"))
	}
	if r.WindowMs == 0 {
		errs = append(errs, errors.New("window_ms must be > 0"))
	}
	if r.Threshold == 0 {
		errs = append(errs, errors.New("threshold must be > 0"))
	}
	if r.RenewThreshold > r.Threshold {
		errs = append(errs, errors.New("renew_threshold must be <= threshold"))
	}
	if r.HotTTLMs == 0 {
		errs = append(errs, errors.New("hot_ttl_ms must be > 0"))
	}
	if r.ValueTTLMs == 0 {
		errs = append(errs, errors.New("value_ttl_ms must be > 0"))
	}
	if len(errs) > 0 {
		return fmt.Errorf("rule app=%q prefix=%q: %w", r.App, r.Prefix, errors.Join(errs...))
	}
	return nil
}

// ValidateRules 检查每条规则是否有效，以及同一应用下是否有重复的前缀。
func ValidateRules(rules []Rule) error {
	var errs []error
	type id struct{ app, prefix string }
	seen := make(map[id]bool, len(rules))
	for i, r := range rules {
		if err := r.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("rules[%d]: %w", i, err))
			continue
		}
		k := id{r.App, r.Prefix}
		if seen[k] {
			errs = append(errs, fmt.Errorf("rules[%d]: duplicate prefix %q for app %q", i, r.Prefix, r.App))
		}
		seen[k] = true
	}
	return errors.Join(errs...)
}

// ParseRules 解析 JSON 数组形式的规则并校验。未知字段视为错误，避免拼错字段名后被静默忽略。
func ParseRules(data []byte) ([]Rule, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var rules []Rule
	if err := dec.Decode(&rules); err != nil {
		return nil, fmt.Errorf("parse rules: %w", err)
	}
	if err := ValidateRules(rules); err != nil {
		return nil, err
	}
	return rules, nil
}

// ParseAppRules 解析一个应用的规则：格式和 ParseRules 相同，app 字段可以省略，省略时填成 app；
// 写了 app 字段但和 app 不一致的视为错误。空数组表示这个应用没有规则。
func ParseAppRules(app string, data []byte) ([]Rule, error) {
	if app == "" {
		return nil, errors.New("parse rules: app is empty")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var rules []Rule
	if err := dec.Decode(&rules); err != nil {
		return nil, fmt.Errorf("parse rules: %w", err)
	}
	if dec.More() {
		return nil, errors.New("parse rules: unexpected data after the rule array")
	}
	for i := range rules {
		switch rules[i].App {
		case "":
			rules[i].App = app
		case app:
		default:
			return nil, fmt.Errorf("rules[%d]: app %q does not match %q", i, rules[i].App, app)
		}
	}
	if err := ValidateRules(rules); err != nil {
		return nil, err
	}
	return rules, nil
}

// LoadRulesFile 从文件加载规则，格式见 ParseRules。
func LoadRulesFile(path string) ([]Rule, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("load rules: %w", err)
	}
	rules, err := ParseRules(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return rules, nil
}

// RuleSource 提供判热规则，并在规则变化时推送新值。
//
// 每次推送的都是完整的规则集合。返回的 channel 在 ctx 结束时关闭。
type RuleSource interface {
	Watch(ctx context.Context) <-chan []Rule
}

// StaticRuleSource 是固定的规则集合，只推送一次。单机部署时规则来自 Worker 的启动参数。
type StaticRuleSource struct {
	rules []Rule
}

// NewStaticRuleSource 校验规则并返回一个固定规则集合的 RuleSource。
func NewStaticRuleSource(rules []Rule) (*StaticRuleSource, error) {
	if err := ValidateRules(rules); err != nil {
		return nil, err
	}
	return &StaticRuleSource{rules: slices.Clone(rules)}, nil
}

// Watch 立即推送一次规则集合，ctx 结束时关闭 channel。
func (s *StaticRuleSource) Watch(ctx context.Context) <-chan []Rule {
	return watchOnce(ctx, slices.Clone(s.rules))
}
