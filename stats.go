package main

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"unicode/utf8"

	"gopkg.in/yaml.v2"
)

const (
	minute  = 60000
	hour    = 60 * minute
	day     = 24 * hour
	expired = -1 // internal bucket index for PTTL -2
)

type interval struct {
	Label   string
	UpperMS int64
}

// The first and last entries are special. Finite upper bounds are inclusive.
var intervals = [...]interval{
	{"永久有效", -1}, {"5分钟以内", 5 * minute}, {"5分钟～1小时", hour},
	{"1～6小时", 6 * hour}, {"6～24小时", day}, {"1～3天", 3 * day},
	{"3～7天", 7 * day}, {"7～30天", 30 * day}, {"1～2个月", 60 * day},
	{"2～3个月", 90 * day}, {"3～6个月", 180 * day}, {"半年～1年", 365 * day},
	{"1～2年", 730 * day}, {"2～3年", 1095 * day}, {"3～5年", 1825 * day},
	{"5～10年", 3650 * day}, {"超过10年", 0},
}

func bucket(ttl int64) int {
	if ttl == -1 {
		return 0
	}
	if ttl < 0 {
		return expired
	}
	for i := 1; i < len(intervals)-1; i++ {
		if ttl <= intervals[i].UpperMS {
			return i
		}
	}
	return len(intervals) - 1
}

type LifecycleStats struct {
	Total   int64
	Buckets [len(intervals)]int64
}

func (s *LifecycleStats) add(i int) {
	s.Total++
	s.Buckets[i]++
}

type InventoryStats struct {
	Global         LifecycleStats
	Level1Prefixes map[string]*LifecycleStats
	Level2Prefixes map[string]*LifecycleStats
	BizPrefixes    map[string]*LifecycleStats
	Nodes          map[string]*LifecycleStats
}

func (s *InventoryStats) validate() error {
	var count int64
	for _, n := range s.Global.Buckets {
		count += n
	}
	if count != s.Global.Total {
		return errors.New("全局生命周期合计不一致")
	}
	for _, group := range []map[string]*LifecycleStats{s.Level1Prefixes, s.Level2Prefixes, s.BizPrefixes, s.Nodes} {
		var sum LifecycleStats
		for _, row := range group {
			var total int64
			for i, n := range row.Buckets {
				total += n
				sum.Buckets[i] += n
			}
			if total != row.Total {
				return errors.New("分类生命周期合计不一致")
			}
			sum.Total += total
		}
		if sum != s.Global {
			return errors.New("分组与全局生命周期合计不一致")
		}
	}
	return nil
}

type rule struct {
	Pattern string
	Name    string
	parts   []string
}

type rules []rule

func readRules(path string) (rules, error) {
	if path == "" {
		return nil, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cfg struct{ Rules rules }
	if err = yaml.UnmarshalStrict(b, &cfg); err != nil {
		return nil, fmt.Errorf("规则配置错误: %w", err)
	}
	for i := range cfg.Rules {
		r := &cfg.Rules[i]
		r.parts = strings.Split(r.Pattern, ":")
		if r.Name == overflowName || r.Name == "[分类超限]" {
			return nil, fmt.Errorf("第 %d 条规则使用了报告保留名称", i+1)
		}
		if r.Pattern == "" || strings.TrimSpace(r.Name) == "" || len(r.Name) > 256 {
			return nil, fmt.Errorf("第 %d 条分类规则缺少 pattern 或 name，或名称过长", i+1)
		}
		for _, p := range r.parts {
			if p == "" || (p != "*" && strings.Contains(p, "*")) {
				return nil, fmt.Errorf("第 %d 条规则仅支持整段通配符 *", i+1)
			}
		}
	}
	return cfg.Rules, nil
}

func (r rule) matches(parts []string) bool {
	if len(parts) != len(r.parts) {
		return false
	}
	for i, v := range r.parts {
		if v != "*" && v != parts[i] {
			return false
		}
	}
	return true
}

var dynamic = regexp.MustCompile("^(?:[+-]?[0-9]+|[0-9a-fA-F]{16,}|[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12})$")

func dynamicPart(s string) bool {
	if len(s) == 0 || len(s) > 48 || dynamic.MatchString(s) {
		return true
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.') {
			return true
		}
	}
	return false
}

// Unknown suffixes can be opaque IDs. Never fall back to displaying a raw key.
func (rs rules) classify(key string) [3]string {
	if len(key) > 1024 || !utf8.ValidString(key) || strings.ContainsAny(key, "\x00\r\n") {
		return [3]string{"[特殊键]", "[特殊键]", "[特殊键]"}
	}
	parts := strings.Split(key, ":")
	var name string
	for _, r := range rs {
		if r.matches(parts) {
			name = r.Name
			// A wildcard can match an opaque identifier that the automatic
			// recognizer cannot distinguish from a static prefix segment.
			copy(parts, r.parts)
			break
		}
	}
	if len(parts) < 2 {
		if name == "" {
			name = "[无前缀]"
		}
		return [3]string{"[无前缀]", "[无前缀]", name}
	}
	// Only a matched rule can reliably distinguish a static suffix from an opaque ID.
	if name == "" {
		parts = parts[:len(parts)-1]
	}
	for i, p := range parts {
		if dynamicPart(p) {
			parts[i] = "*"
		}
	}
	for len(parts) > 0 && parts[len(parts)-1] == "*" {
		parts = parts[:len(parts)-1]
	}
	if len(parts) == 0 {
		parts = []string{"[动态键]"}
	}
	second := parts[0]
	if len(parts) > 1 {
		second += ":" + parts[1]
	}
	if name == "" {
		if len(parts) > 8 {
			parts = parts[:8]
		}
		name = strings.Join(parts, ":")
	}
	return [3]string{parts[0], second, name}
}
