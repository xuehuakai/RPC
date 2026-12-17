// Package client 实现 RPC 客户端：多路复用连接、按节点划分的连接池、
// 心跳探测、负载均衡、有上限的重试，以及按节点的熔断器。
package client

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	rpcpb "example.com/distributed-rpc/proto"
	"example.com/distributed-rpc/rpc/balancer"
	"example.com/distributed-rpc/rpc/breaker"
	"example.com/distributed-rpc/rpc/protocol"
	"example.com/distributed-rpc/rpc/registry"
)

// Discoverer 提供服务实例列表。registry.Registry 用 etcd 实现它。
type Discoverer interface {
	// Instances 返回该服务的当前快照，未知服务返回 nil。
	Instances(service string) []registry.Endpoint
	// Subscribe 开始监听该服务，同步完成首次加载，之后每次变化都回调 onChange。
	Subscribe(service string, onChange func([]registry.Endpoint)) error
	// Unsubscribe 在最后一个关注该服务的客户端离开时停止监听。
	Unsubscribe(service string)
}

// CallOptions 是每次调用的可调参数。
type CallOptions struct {
	// Balance 选择均衡策略："rr"（默认）、"swrr" 或 "hash"。
	Balance string
	// RoutingKey 供一致性哈希使用，为空时退化为轮询。
	RoutingKey string
	// Idempotent 声明该调用可以安全重复执行。
	Idempotent bool
	// MaxRetries 是额外尝试次数。只有 0 或 1 生效，且仅对幂等调用生效。
	MaxRetries int
}

// Options 用于配置 Client。
type Options struct {
	// Discoverer 必填。
	Discoverer Discoverer
	// DefaultTimeout 是调用方 context 没有更早截止时间时的总预算。默认 2s。
	DefaultTimeout time.Duration
	// MaxConnsPerAddr 是每个服务实例的连接数上限。默认 4。
	MaxConnsPerAddr int
	// MaxInflight 是每条连接上的在途请求上限。默认 128。
	MaxInflight int
	// DialTimeout 限制单次 TCP 握手的耗时。默认 500ms。
	DialTimeout time.Duration
	// WriteTimeout 限制一次帧写入的耗时。默认 2s。
	WriteTimeout time.Duration
	// HeartbeatInterval 是心跳探测周期。默认 5s。
	HeartbeatInterval time.Duration
	// PongTimeout 限制一次心跳往返的耗时。默认 1s。
	PongTimeout time.Duration
	// IdleTimeout 用于回收没有业务流量的连接。默认 30s。
	IdleTimeout time.Duration
	// AttemptTimeout 限制可重试调用单次尝试的耗时。默认 800ms。
	AttemptTimeout time.Duration
	// RetryBackoff 是随机化重试退避的基数。默认 50ms。
	RetryBackoff time.Duration
	// Breaker 配置按节点的熔断器。
	Breaker breaker.Config
	// Logger 默认使用 slog.Default()。
	Logger *slog.Logger
}

func (o Options) withDefaults() Options {
	if o.DefaultTimeout <= 0 {
		o.DefaultTimeout = 2 * time.Second
	}
	if o.MaxConnsPerAddr <= 0 {
		o.MaxConnsPerAddr = 4
	}
	if o.MaxInflight <= 0 {
		o.MaxInflight = 128
	}
	if o.DialTimeout <= 0 {
		o.DialTimeout = 500 * time.Millisecond
	}
	if o.WriteTimeout <= 0 {
		o.WriteTimeout = 2 * time.Second
	}
	if o.HeartbeatInterval <= 0 {
		o.HeartbeatInterval = 5 * time.Second
	}
	if o.PongTimeout <= 0 {
		o.PongTimeout = time.Second
	}
	if o.IdleTimeout <= 0 {
		o.IdleTimeout = 30 * time.Second
	}
	if o.AttemptTimeout <= 0 {
		o.AttemptTimeout = 800 * time.Millisecond
	}
	if o.RetryBackoff <= 0 {
		o.RetryBackoff = 50 * time.Millisecond
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return o
}

// minRetryBudget 是再试一次所需的最小可用时间窗口。
const minRetryBudget = 20 * time.Millisecond

// Client 可并发使用。
type Client struct {
	o    Options
	log  *slog.Logger
	disc Discoverer
	brk  *breaker.Group

	mu        sync.Mutex
	pools     map[string]*connPool
	balancers map[string]balancer.Balancer
	watched   map[string]*subscription

	ctx       context.Context
	cancel    context.CancelFunc
	closed    atomic.Bool
	closeOnce sync.Once
}

type subscription struct {
	ready       chan struct{}
	err         error
	unsubscribe func()
}

// New 创建客户端。
func New(opts Options) (*Client, error) {
	if opts.Discoverer == nil {
		return nil, errors.New("client: Discoverer is required")
	}
	opts = opts.withDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	return &Client{
		ctx:       ctx,
		cancel:    cancel,
		o:         opts,
		log:       opts.Logger,
		disc:      opts.Discoverer,
		brk:       breaker.NewGroup(opts.Breaker),
		pools:     make(map[string]*connPool),
		balancers: make(map[string]balancer.Balancer),
		watched:   make(map[string]*subscription),
	}, nil
}

// Stats 是客户端计数器的一份快照。
type Stats struct {
	Dials int64
	Pools int
	Conns int
}

// Stats 返回当前计数器。
func (c *Client) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	conns := 0
	var dials int64
	for _, p := range c.pools {
		conns += p.size()
		dials += p.dials.Load()
	}
	return Stats{Dials: dials, Pools: len(c.pools), Conns: conns}
}

// Call 执行一次 RPC。req 与 resp 都是业务消息，框架只负责序列化它们。
func (c *Client) Call(ctx context.Context, service, method string, req, resp proto.Message, opts CallOptions) error {
	if c.closed.Load() {
		return ErrClientClosed
	}
	if service == "" || method == "" {
		return fmt.Errorf("%w: service and method must not be empty", ErrInvalidArgument)
	}
	// 在首次订阅之前启动总预算。Close 同时中断订阅等待、拨号和重试退避。
	callStart := time.Now()
	parent, cancel := context.WithTimeout(ctx, c.o.DefaultTimeout)
	defer cancel()
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()
	deadline, _ := parent.Deadline()
	if err := parent.Err(); err != nil {
		return err
	}
	bal, err := c.balancerFor(service, opts.Balance)
	if err != nil {
		return err
	}

	var payload []byte
	if req != nil {
		payload, err = proto.Marshal(req)
		if err != nil {
			return fmt.Errorf("rpc: marshal request: %w", err)
		}
	}

	// 用最小合法超时预检，实际写入时再检查最终的信封长度。
	request := &rpcpb.Request{Service: service, Method: method, Payload: payload, TimeoutMs: 1}
	if proto.Size(request) > protocol.MaxBodySize {
		return protocol.ErrBodyTooLarge
	}
	if err := c.ensure(parent, service); err != nil {
		return err
	}

	attempts := 1
	if opts.Idempotent && opts.MaxRetries > 0 {
		attempts = 2 // 只做一次有上限的重试，绝不更多
	}

	excluded := make(map[string]bool, 1)
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if c.closed.Load() {
			return ErrClientClosed
		}
		if attempt > 0 {
			if parent.Err() != nil {
				return parent.Err()
			}
			backoff := c.o.RetryBackoff + time.Duration(rand.Int64N(int64(c.o.RetryBackoff)+1))
			if time.Until(deadline) < backoff+minRetryBudget {
				return lastErr
			}
			timer := time.NewTimer(backoff)
			select {
			case <-timer.C:
			case <-parent.Done():
				timer.Stop()
				if c.closed.Load() {
					return ErrClientClosed
				}
				return parent.Err()
			}
		}

		attemptCtx := parent
		var cancelAttempt context.CancelFunc
		if attempts > 1 {
			// 仅首轮为下一轮预留时间。末轮可用完剩余预算，仍受单次上限约束。
			budget := c.o.AttemptTimeout
			if attempt == 0 {
				budget = min(budget, time.Until(deadline)/2)
			}
			attemptCtx, cancelAttempt = context.WithTimeout(parent, budget)
		}
		err := c.doCall(attemptCtx, parent, bal, request, resp, opts, excluded)
		if cancelAttempt != nil {
			cancelAttempt()
		}

		if err == nil {
			return nil
		}
		if c.closed.Load() {
			return ErrClientClosed
		}
		lastErr = err

		if attempt+1 >= attempts || !IsRetryable(err) || parent.Err() != nil {
			c.logCall(service, method, err, time.Since(callStart), attempt+1)
			return err
		}
		failed := addrOf(err)
		if !c.hasAlternativeNode(service, failed, excluded) {
			return err
		}
		excluded[failed] = true
		c.log.Debug("retrying idempotent call",
			"service", service, "method", method, "failed_node", failed, "err", err)
	}
	return lastErr
}

// logCall 记录一次失败的调用，带上排查所需字段：
// 节点、状态类别、耗时和尝试次数。
func (c *Client) logCall(service, method string, err error, elapsed time.Duration, attempts int) {
	c.log.Debug("rpc call failed",
		"service", service, "method", method, "node", addrOf(err),
		"code", Status(err).String(), "attempts", attempts,
		"elapsed", elapsed.Round(time.Microsecond).String(), "err", err)
}

// doCall 执行一次尝试：按顺序遍历候选节点，用第一个真正可用的节点。
func (c *Client) doCall(ctx, parent context.Context, bal balancer.Balancer, req *rpcpb.Request,
	resp proto.Message, opts CallOptions, excluded map[string]bool) error {

	nodes := c.disc.Instances(req.Service)
	if len(nodes) == 0 {
		return ErrNoAvailableNode
	}
	order := bal.Order(toBalancerNodes(nodes), opts.RoutingKey)
	if len(order) == 0 {
		return ErrNoAvailableNode
	}

	var lastErr error
	for _, node := range order {
		if c.closed.Load() {
			return ErrClientClosed
		}
		if excluded[node.Addr] {
			continue
		}
		if err := ctx.Err(); err != nil {
			if lastErr == nil {
				if perr := parent.Err(); perr != nil {
					err = perr
				}
				lastErr = &EndpointError{Err: err}
			}
			break
		}
		br := c.brk.Get(node.Addr)
		if !br.Available() {
			lastErr = &EndpointError{Addr: node.Addr, Err: ErrBreakerOpen}
			continue
		}
		permit, ok := br.Acquire()
		if !ok { // 已有另一个半开探测在途
			lastErr = &EndpointError{Addr: node.Addr, Err: ErrBreakerOpen}
			continue
		}

		pool, err := c.poolFor(req.Service, node.Addr)
		if err != nil {
			permit.Neutral()
			if errors.Is(err, ErrClientClosed) {
				return err
			}
			lastErr = &EndpointError{Addr: node.Addr, Err: err}
			continue
		}
		cn, err := pool.Get(ctx)
		if err == nil {
			// 借到连接后请求可能已送达。只能由 Call 按显式幂等策略决定是否重试。
			return c.exchange(ctx, parent, pool, cn, permit, req, resp)
		}
		lastErr = &EndpointError{Addr: node.Addr, Err: err}
		if errors.Is(err, ErrPoolBusy) || errors.Is(err, ErrPoolClosed) {
			permit.Neutral()
			continue
		}
		if ctx.Err() != nil {
			permit.Neutral()
		} else {
			permit.Failure()
		}
		return lastErr
	}
	if lastErr == nil {
		lastErr = ErrNoAvailableNode
	}
	return lastErr
}

// exchange 针对一个节点完成一次请求/响应往返，并把结果上报给该节点的熔断器。
func (c *Client) exchange(ctx, parent context.Context, pool *connPool, cn *conn, permit breaker.Permit,
	req *rpcpb.Request, resp proto.Message) error {
	defer cn.release()
	addr := pool.addr
	raw, err := cn.call(ctx, req)
	if err != nil {
		switch {
		case c.closed.Load():
			permit.Neutral()
			return ErrClientClosed
		case parent.Err() != nil:
			permit.Neutral() // 调用方取消，不能归因于节点
			return &EndpointError{Addr: addr, Err: parent.Err()}
		case errors.Is(err, ErrInvalidArgument):
			permit.Neutral()
			return err
		case ctx.Err() != nil:
			permit.Failure()
			return &EndpointError{Addr: addr, Err: ctx.Err()}
		default:
			// 连接坏掉只是通往该节点的若干连接之一的传输问题。
			// 只有一条健康连接都不剩时才归咎于节点；
			// 真正死掉的节点仍会通过失败的建连触发熔断。
			if pool.healthyCount() == 0 {
				permit.Failure()
				c.log.Warn("node unreachable, counting as node failure", "addr", addr, "err", err)
			} else {
				permit.Neutral()
				c.log.Debug("connection failed, other connections to the node are healthy",
					"addr", addr, "err", err)
			}
			return &EndpointError{Addr: addr, Err: err}
		}
	}

	res := new(rpcpb.Response)
	if err := proto.Unmarshal(raw, res); err != nil {
		permit.Failure()
		return &EndpointError{Addr: addr, Err: fmt.Errorf("%w: %v", ErrInvalidResponse, err)}
	}

	code := protocol.Code(res.Code)
	c.log.Debug("response", "addr", addr, "code", code.String())
	switch code {
	case protocol.CodeOK:
		permit.Success()
		if resp != nil {
			if err := proto.Unmarshal(res.Payload, resp); err != nil {
				return fmt.Errorf("rpc: unmarshal response: %w", err)
			}
		}
		return nil
	case protocol.CodeOverloaded:
		permit.Failure() // 节点已饱和，归因于节点
		return &EndpointError{Addr: addr, Err: &protocol.Error{Code: code, Message: res.Message}}
	default:
		// 收到格式正确的业务响应，即证明节点健康。
		permit.Success()
		return &protocol.Error{Code: code, Message: res.Message}
	}
}

// 并发首调共享一个订阅结果，某个调用超时不取消其他调用仍在等待的订阅。
func (c *Client) ensure(ctx context.Context, service string) error {
	c.mu.Lock()
	if c.closed.Load() {
		c.mu.Unlock()
		return ErrClientClosed
	}
	sub := c.watched[service]
	if sub == nil {
		sub = &subscription{ready: make(chan struct{})}
		c.watched[service] = sub
		go c.subscribe(service, sub)
	}
	c.mu.Unlock()
	select {
	case <-sub.ready:
		return sub.err
	case <-ctx.Done():
		if c.closed.Load() {
			return ErrClientClosed
		}
		return ctx.Err()
	}
}

func (c *Client) subscribe(service string, sub *subscription) {
	cb := func(eps []registry.Endpoint) { c.onInstances(service, eps) }
	var cancel func()
	var err error
	// 内置发现器支持按订阅取消。第三方实现仍使用原来的接口。
	switch d := c.disc.(type) {
	case *registry.Registry:
		cancel, err = d.Watch(c.ctx, service, cb)
	case *StaticDiscoverer:
		cancel = d.watch(service, cb)
	default:
		if err = d.Subscribe(service, cb); err == nil {
			cancel = func() { d.Unsubscribe(service) }
		}
	}
	c.mu.Lock()
	if c.closed.Load() {
		err = ErrClientClosed
	}
	if err != nil {
		delete(c.watched, service)
	} else {
		sub.unsubscribe = cancel
	}
	sub.err = err
	close(sub.ready)
	c.mu.Unlock()
	if err != nil && cancel != nil {
		cancel()
	}
}

// onInstances 响应注册中心的变化：被移除的实例会丢掉连接池和熔断状态。
func (c *Client) onInstances(service string, eps []registry.Endpoint) {
	c.log.Debug("instances changed", "service", service, "count", len(eps))
	c.reconcile()
}

// reconcile 关闭那些已不再被任何被监听服务暴露的地址的连接池。
func (c *Client) reconcile() {
	live := make(map[string]struct{})
	c.mu.Lock()
	if c.closed.Load() {
		c.mu.Unlock()
		return
	}
	for svc := range c.watched {
		for _, ep := range c.disc.Instances(svc) {
			live[ep.Addr] = struct{}{}
		}
	}
	var dead []*connPool
	for addr, p := range c.pools {
		if _, ok := live[addr]; !ok {
			dead = append(dead, p)
			delete(c.pools, addr)
		}
	}
	keys := make([]string, 0, len(live))
	for addr := range live {
		keys = append(keys, addr)
	}
	c.brk.Retain(keys)
	c.mu.Unlock()

	for _, p := range dead {
		c.log.Info("instance removed, closing its connection pool", "addr", p.addr)
		p.Close()
	}
}

func (c *Client) poolFor(service, addr string) (*connPool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed.Load() {
		return nil, ErrClientClosed
	}
	if p, ok := c.pools[addr]; ok {
		return p, nil
	}
	// 在取出候选列表和加锁之间实例可能已下线，不能用旧列表重建被清除的池。
	live := false
	for _, ep := range c.disc.Instances(service) {
		if ep.Addr == addr {
			live = true
			break
		}
	}
	if !live {
		return nil, ErrPoolClosed
	}
	p := newConnPool(addr, poolOptions{
		maxConns:          c.o.MaxConnsPerAddr,
		maxInflight:       c.o.MaxInflight,
		dialTimeout:       c.o.DialTimeout,
		writeTimeout:      c.o.WriteTimeout,
		heartbeatInterval: c.o.HeartbeatInterval,
		pongTimeout:       c.o.PongTimeout,
		idleTimeout:       c.o.IdleTimeout,
		logger:            c.log,
	})
	c.pools[addr] = p
	return p, nil
}

func (c *Client) balancerFor(service, name string) (balancer.Balancer, error) {
	key := service + "|" + name
	c.mu.Lock()
	defer c.mu.Unlock()
	if b, ok := c.balancers[key]; ok {
		return b, nil
	}
	b, err := balancer.New(name)
	if err != nil {
		return nil, err
	}
	c.balancers[key] = b
	return b, nil
}

// hasAlternativeNode 报告是否还存在其他健康候选，
// 这是能否重发幂等调用的前提条件。
func (c *Client) hasAlternativeNode(service, failed string, excluded map[string]bool) bool {
	for _, ep := range c.disc.Instances(service) {
		if ep.Addr == failed || excluded[ep.Addr] {
			continue
		}
		if c.brk.Get(ep.Addr).Available() {
			return true
		}
	}
	return false
}

// Close 停止监听、关闭所有连接池，并让未完成的调用失败。
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed.Store(true)
		pools := make([]*connPool, 0, len(c.pools))
		for _, p := range c.pools {
			pools = append(pools, p)
		}
		c.pools = make(map[string]*connPool)
		var unsubscribe []func()
		for _, sub := range c.watched {
			if sub.unsubscribe != nil {
				unsubscribe = append(unsubscribe, sub.unsubscribe)
			}
		}
		c.watched = nil
		c.mu.Unlock()
		c.cancel()

		var wg sync.WaitGroup
		for _, p := range pools {
			wg.Add(1)
			go func(p *connPool) {
				defer wg.Done()
				p.Close()
			}(p)
		}
		wg.Wait()
		for _, cancel := range unsubscribe {
			cancel()
		}
	})
	return nil
}

// toBalancerNodes 把注册中心的端点转换成均衡器节点。
func toBalancerNodes(eps []registry.Endpoint) []balancer.Node {
	out := make([]balancer.Node, len(eps))
	for i, ep := range eps {
		out[i] = balancer.Node{ID: ep.ID, Addr: ep.Addr, Weight: ep.Weight}
	}
	return out
}

// remainingMs 把剩余的尝试预算转成线上协议字段。
func remainingMs(ctx context.Context) int64 {
	dl, ok := ctx.Deadline()
	if !ok {
		return 0
	}
	ms := int64(math.Ceil(float64(time.Until(dl)) / float64(time.Millisecond)))
	if ms < 1 {
		ms = 1
	}
	return ms
}

// addrOf 取出 EndpointError 中携带的节点地址。
func addrOf(err error) string {
	var ee *EndpointError
	if errors.As(err, &ee) {
		return ee.Addr
	}
	return ""
}
