// Package breaker 实现按节点维度的三态熔断器。
//
//	CLOSED    --(连续 3 次节点故障)--> OPEN
//	OPEN      --(冷却到期，放行单次探测)--> HALF_OPEN
//	HALF_OPEN --(探测成功)--> CLOSED
//	HALF_OPEN --(探测失败)--> OPEN
//
// 状态迁移按需惰性计算，不会为每个节点单独起一个定时协程。
package breaker

import (
	"sync"
	"time"
)

// State 是熔断器状态。
type State int

const (
	// StateClosed 放行调用。
	StateClosed State = iota
	// StateOpen 在冷却期结束前拒绝调用。
	StateOpen
	// StateHalfOpen 只允许一次探测调用。
	StateHalfOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "CLOSED"
	case StateOpen:
		return "OPEN"
	case StateHalfOpen:
		return "HALF_OPEN"
	default:
		return "UNKNOWN"
	}
}

// Config 用于配置熔断器。
type Config struct {
	// ConsecutiveFailures 是可归因于节点的连续失败次数，达到即熔断。
	// 取值 <= 0 时使用默认值 3。
	ConsecutiveFailures int
	// Cooldown 是熔断状态维持多久之后才允许探测。取值 <= 0 时默认 5s。
	Cooldown time.Duration
	// Now 是可注入的时钟，供测试使用。为 nil 时使用 time.Now。
	Now func() time.Time
}

func (c Config) withDefaults() Config {
	if c.ConsecutiveFailures <= 0 {
		c.ConsecutiveFailures = 3
	}
	if c.Cooldown <= 0 {
		c.Cooldown = 5 * time.Second
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	return c
}

// Outcome 是熔断器视角下单次调用尝试的结果。
type Outcome int

const (
	// OutcomeSuccess 表示调用完成并拿到合法响应，包含正常的业务错误。
	OutcomeSuccess Outcome = iota
	// OutcomeFailure 表示可归因于节点的失败：网络错误、单次尝试超时、远端过载或响应格式错误。
	OutcomeFailure
	// OutcomeNeutral 表示这次尝试根本没到达节点，例如调用方已取消、
	// 或本地连接池被占满。它永远不计为节点故障。
	OutcomeNeutral
)

// Breaker 是单个节点的熔断器，可并发使用。
type Breaker struct {
	cfg Config

	mu       sync.Mutex
	state    State
	gen      uint64    // 世代 每次状态迁移自增，用于作废旧的许可证
	fails    int       //连续失败次数
	openTill time.Time //open状态何时到期
	probing  bool      //半开时候是否已经有探测在途中
}

// New 创建熔断器。
func New(cfg Config) *Breaker {
	return &Breaker{cfg: cfg.withDefaults()}
}

// State 返回当前状态，且不会消耗探测许可证。
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.advanceLocked()
	return b.state
}

// Available 报告此刻是否还能尝试调用，只是候选过滤用的廉价预检；
// 真正的原子决策在 Acquire 里完成。
func (b *Breaker) Available() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.advanceLocked()
	switch b.state {
	case StateClosed:
		return true
	case StateHalfOpen:
		return !b.probing
	default:
		return false
	}
}

// advanceLocked 在冷却到期后把 OPEN 推进为 HALF_OPEN。 只有open且冷却到期转half_open
func (b *Breaker) advanceLocked() {
	if b.state == StateOpen && !b.cfg.Now().Before(b.openTill) {
		b.state = StateHalfOpen //转half_open
		b.gen++
		b.probing = false
	}
}

// Permit 一张调用节点的通信证
type Permit struct {
	b   *Breaker //属于哪个熔断器
	gen uint64   //在哪个世代发放
}

// Acquire 尝试获取调用许可。HALF_OPEN 下最多只发出一个许可， 并发调用者会拿到 false，必须另选节点。
func (b *Breaker) Acquire() (Permit, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.advanceLocked() //变更状态
	switch b.state {
	case StateClosed:
		return Permit{b: b, gen: b.gen}, true
	case StateHalfOpen:
		if b.probing {
			return Permit{}, false
		}
		b.probing = true
		return Permit{b: b, gen: b.gen}, true
	default:
		return Permit{}, false
	}
}

// Success 上报一次成功调用：闭合熔断并清零失败计数；
// 来自上一世代的过期回报会被丢弃。
func (p Permit) Success() { p.finish(OutcomeSuccess) }

// Failure 上报一次节点故障：连续三次即熔断；探测失败则立即重新熔断。
func (p Permit) Failure() { p.finish(OutcomeFailure) }

// Neutral 上报一次无法归因于节点的尝试：释放半开探测名额，
// 但不改变失败计数。
func (p Permit) Neutral() { p.finish(OutcomeNeutral) }

func (p Permit) finish(o Outcome) {
	b := p.b
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if p.gen != b.gen {
		return // 旧世代调用的迟到结果，直接丢弃
	}

	switch o {
	case OutcomeSuccess:
		b.fails = 0
		b.probing = false
		if b.state != StateClosed {
			b.state = StateClosed
			b.gen++
		}
	case OutcomeFailure:
		switch b.state {
		case StateHalfOpen:
			b.reopenLocked()
		case StateClosed:
			b.fails++
			if b.fails >= b.cfg.ConsecutiveFailures {
				b.reopenLocked()
			}
		case StateOpen:
			// 已经是熔断状态，无需处理。
		}
	case OutcomeNeutral:
		if b.state == StateHalfOpen {
			b.probing = false // 释放探测名额，留给后续调用者
		}
	}
}

func (b *Breaker) reopenLocked() {
	b.state = StateOpen
	b.openTill = b.cfg.Now().Add(b.cfg.Cooldown)
	b.fails = 0
	b.probing = false
	b.gen++
}

// Failures 返回当前连续失败次数（供测试与日志使用）。
func (b *Breaker) Failures() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.fails
}

// Group 为每个键（节点地址）维护一个熔断器，节点下线时一并丢弃。
type Group struct {
	cfg Config

	mu sync.Mutex
	m  map[string]*Breaker
}

// NewGroup 创建空的熔断器分组。
func NewGroup(cfg Config) *Group {
	return &Group{cfg: cfg.withDefaults(), m: make(map[string]*Breaker)}
}

// Get 返回该键对应的熔断器，首次使用时创建。
func (g *Group) Get(key string) *Breaker {
	g.mu.Lock()
	defer g.mu.Unlock()
	if b, ok := g.m[key]; ok {
		return b
	}
	b := New(g.cfg)
	g.m[key] = b
	return b
}

// Delete 忘掉该键对应的熔断器。
func (g *Group) Delete(key string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.m, key)
}

// Retain 丢弃所有键不在 keys 中的熔断器。
func (g *Group) Retain(keys []string) {
	keep := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		keep[k] = struct{}{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for k := range g.m {
		if _, ok := keep[k]; !ok {
			delete(g.m, k)
		}
	}
}

// Len 返回当前跟踪的熔断器数量。
func (g *Group) Len() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.m)
}
