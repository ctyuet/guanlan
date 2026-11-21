// Package hashring 实现带虚拟节点的一致性哈希环，用来把每个 key 映射到唯一的 Worker。
//
// 哈希函数是确定的：不同进程、不同机器对同一组节点和同一个 key 算出的归属相同。
// 修改哈希函数或虚拟节点的命名方式，会让新旧版本的 SDK 把同一个 key 路由到不同的 Worker，
// 同一个 key 的计数被拆散，因此这类改动需要所有实例同时升级。
package hashring

import (
	"cmp"
	"slices"
	"strconv"
	"strings"
)

// DefaultReplicas 是每个节点默认的虚拟节点数。各节点分到的 key 比例，标准差约为 1/√DefaultReplicas
// （300 个时约 5%）；环上的点数是节点数 × 300，建环和查找的开销都可以忽略。
const DefaultReplicas = 300

// Ring 是不可变的哈希环，可以被多个协程并发读取。节点变化时整体重建。
type Ring struct {
	points []point // 按 hash 升序
	nodes  []string
}

type point struct {
	hash uint64
	node string
}

// New 用给定的节点建环，每个节点放 replicas 个虚拟节点（<= 0 时使用 DefaultReplicas）。
// 重复和空的节点名会被忽略；结果只取决于节点集合，与传入顺序无关。
func New(nodes []string, replicas int) *Ring {
	if replicas <= 0 {
		replicas = DefaultReplicas
	}
	uniq := slices.Clone(nodes)
	slices.Sort(uniq)
	uniq = slices.Compact(uniq)
	uniq = slices.DeleteFunc(uniq, func(n string) bool { return n == "" })

	points := make([]point, 0, len(uniq)*replicas)
	for _, n := range uniq {
		for i := range replicas {
			points = append(points, point{hash: hash(n + "#" + strconv.Itoa(i)), node: n})
		}
	}
	slices.SortFunc(points, func(a, b point) int {
		if c := cmp.Compare(a.hash, b.hash); c != 0 {
			return c
		}
		return strings.Compare(a.node, b.node) // 哈希冲突时也保证顺序确定
	})
	return &Ring{points: points, nodes: uniq}
}

// Get 返回 key 的归属节点：环上第一个哈希值不小于 key 哈希值的虚拟节点。环为空时返回空字符串。
func (r *Ring) Get(key string) string {
	if len(r.points) == 0 {
		return ""
	}
	h := hash(key)
	i, _ := slices.BinarySearchFunc(r.points, h, func(p point, h uint64) int { return cmp.Compare(p.hash, h) })
	if i == len(r.points) {
		i = 0 // 越过环尾，回到第一个节点
	}
	return r.points[i].node
}

// Nodes 返回环上的节点（已排序、去重）。
func (r *Ring) Nodes() []string { return slices.Clone(r.nodes) }

// Len 返回环上的节点数。
func (r *Ring) Len() int { return len(r.nodes) }

// hash 是 64 位 FNV-1a，再用 MurmurHash3 的 fmix64 打散。
// FNV-1a 对只差几个字符的输入（例如 addr#1、addr#2）分布不够均匀，最后的混合步骤可以弥补；
// 手写循环也避免了 hash/fnv 每次调用的内存分配。
func hash(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return h
}
