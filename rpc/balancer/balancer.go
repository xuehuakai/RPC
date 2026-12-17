// Package balancer 实现客户端负载均衡器
// 三种策略：轮询、平滑加权轮询与一致性哈希
package balancer

import (
	"cmp"
	"fmt"
	"hash/crc32"
	"math"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
)

// 支持的策略名称。
const (
	RoundRobinName      = "rr"
	SmoothWeightedName  = "swrr"
	ConsistentHashName  = "hash"
	defaultVirtualNodes = 64
)

// Node 是均衡器视角下的一个服务实例。
type Node struct {
	ID     string //实例标识
	Addr   string //实例访问地址
	Weight int    //实例权重
}

// Balancer 通过接口统一三种负载均衡策略
type Balancer interface {
	// Name 返回命令行里使用的策略名。
	Name() string
	// Order 按优先级返回全部节点。routingKey 只被一致性哈希使用；
	// 均衡器不得持有传入的 nodes 切片。
	Order(nodes []Node, routingKey string) []Node
}

// New 按策略名构造均衡器，空名称默认走轮询。
func New(name string) (Balancer, error) {
	switch name {
	case "", RoundRobinName:
		return NewRoundRobin(), nil
	case SmoothWeightedName:
		return NewSmoothWeighted(), nil
	case ConsistentHashName:
		return NewConsistentHash(defaultVirtualNodes), nil
	default:
		return nil, fmt.Errorf("balancer: unknown strategy %q (want rr, swrr or hash)", name)
	}
}

// weight 返回生效的权重，非法值一律按 1 处理。
func weight(n Node) int {
	if n.Weight <= 0 {
		return 1
	}
	return n.Weight
}

// sortedCopy 返回按 ID 排序的副本，保证选择结果可复现。
func sortedCopy(nodes []Node) []Node {
	out := slices.Clone(nodes)
	slices.SortFunc(out, func(i, j Node) int {
		return cmp.Compare(i.ID, j.ID)
	})
	return out
}

// rotate 从下标 start 开始返回节点，末尾回绕到开头。
func rotate(nodes []Node, start int) []Node {
	if len(nodes) == 0 {
		return nil
	}
	start %= len(nodes)
	out := make([]Node, 0, len(nodes))
	out = append(out, nodes[start:]...)
	out = append(out, nodes[:start]...)
	return out
}

// ---------------------------------------------------------------- 轮询

// RoundRobin 用原子游标逐个发放节点。
type RoundRobin struct {
	cursor atomic.Uint64
}

// NewRoundRobin 创建轮询均衡器。
func NewRoundRobin() *RoundRobin { return &RoundRobin{} }

// Name 实现 Balancer 接口。
func (r *RoundRobin) Name() string { return RoundRobinName }

// Order 实现 Balancer 接口。
func (r *RoundRobin) Order(nodes []Node, _ string) []Node {
	s := sortedCopy(nodes)
	if len(s) == 0 {
		return nil
	}
	start := int((r.cursor.Add(1) - 1) % uint64(len(s)))
	return rotate(s, start)
}

// ------------------------------------------------------- 平滑加权轮询（SWRR）

// SmoothWeighted 按权重分摊流量且不会突发，
// 用的是经典的 nginx 平滑加权轮询算法。
type SmoothWeighted struct {
	mu      sync.Mutex
	sig     string
	current map[string]int
}

// NewSmoothWeighted 创建平滑加权轮询均衡器。
func NewSmoothWeighted() *SmoothWeighted {
	return &SmoothWeighted{current: make(map[string]int)}
}

// Name 实现 Balancer 接口。
func (s *SmoothWeighted) Name() string { return SmoothWeightedName }

// Order 实现 Balancer 接口。
func (s *SmoothWeighted) Order(nodes []Node, _ string) []Node {
	sorted := sortedCopy(nodes)
	if len(sorted) == 0 {
		return nil
	}

	s.mu.Lock()
	// 实例集合或权重变化时重建累积状态。
	sig := ""
	for _, n := range sorted {
		sig += n.ID + ":" + strconv.Itoa(weight(n)) + ";"
	}
	if sig != s.sig {
		s.sig = sig
		s.current = make(map[string]int, len(sorted))
	}
	total := 0
	best := 0
	bestWeight := math.MinInt
	for i, n := range sorted {
		w := weight(n)
		total += w
		cur := s.current[n.ID] + w
		s.current[n.ID] = cur
		if cur > bestWeight {
			bestWeight = cur
			best = i
		}
	}
	s.current[sorted[best].ID] -= total
	s.mu.Unlock()

	return rotate(sorted, best)
}

// ------------------------------------------------------------ 一致性哈希

type ringEntry struct {
	hash uint32
	key  string // 实例 ID + "#" + 虚拟节点序号
	node Node
}

// ConsistentHash 通过 CRC32 哈希环把路由键映射到稳定的节点。 节点集合变化时会重建哈希环，因此只有发生迁移的实例的键会被重映射。
type ConsistentHash struct {
	vnodes int

	mu    sync.Mutex
	ring  []ringEntry
	nodes []Node

	fallback atomic.Uint64
}

// NewConsistentHash 创建一致性哈希均衡器。vnodes 是每个实例的虚拟节点数，
// 取值 <= 0 时使用默认值 64。
func NewConsistentHash(vnodes int) *ConsistentHash {
	if vnodes <= 0 {
		vnodes = defaultVirtualNodes
	}
	return &ConsistentHash{vnodes: vnodes}
}

// Name 实现 Balancer 接口。
func (h *ConsistentHash) Name() string { return ConsistentHashName }

// Order 实现 Balancer 接口。没有路由键时退化为轮询。
func (h *ConsistentHash) Order(nodes []Node, routingKey string) []Node {
	sorted := sortedCopy(nodes)
	if len(sorted) == 0 {
		return nil
	}
	if routingKey == "" {
		start := int((h.fallback.Add(1) - 1) % uint64(len(sorted)))
		return rotate(sorted, start)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	h.rebuildLocked(sorted)

	target := crc32.ChecksumIEEE([]byte(routingKey))
	idx := sort.Search(len(h.ring), func(i int) bool { return h.ring[i].hash >= target })
	if idx == len(h.ring) {
		idx = 0
	}

	// 顺时针遍历哈希环，每个节点只取一次。
	out := make([]Node, 0, len(sorted))
	seen := make(map[string]struct{}, len(sorted))
	for i := 0; i < len(h.ring) && len(out) < len(sorted); i++ {
		e := h.ring[(idx+i)%len(h.ring)]
		if _, ok := seen[e.node.ID]; ok {
			continue
		}
		seen[e.node.ID] = struct{}{}
		out = append(out, e.node)
	}
	return out
}

// rebuildLocked 在节点集合变化时重建哈希环。
func (h *ConsistentHash) rebuildLocked(sorted []Node) {
	// 环上保存了完整 Node。同一 ID 变更地址也必须刷新，哈希位置仍由 ID 决定。
	if slices.Equal(sorted, h.nodes) {
		return
	}

	ring := make([]ringEntry, 0, len(sorted)*h.vnodes)
	for _, n := range sorted {
		for i := 0; i < h.vnodes; i++ {
			key := n.ID + "#" + strconv.Itoa(i)
			ring = append(ring, ringEntry{hash: crc32.ChecksumIEEE([]byte(key)), key: key, node: n})
		}
	}
	// 稳定排序保证哈希碰撞时的位置可复现。
	sort.Slice(ring, func(i, j int) bool {
		if ring[i].hash != ring[j].hash {
			return ring[i].hash < ring[j].hash
		}
		return ring[i].key < ring[j].key
	})
	h.ring = ring
	h.nodes = sorted
}
