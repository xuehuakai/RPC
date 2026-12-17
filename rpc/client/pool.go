package client

import (
	"context"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// poolOptions 配置按地址划分的连接池。
type poolOptions struct {
	maxConns          int
	maxInflight       int
	dialTimeout       time.Duration
	writeTimeout      time.Duration
	heartbeatInterval time.Duration
	pongTimeout       time.Duration
	idleTimeout       time.Duration
	logger            *slog.Logger
}

// connPool 管理指向单个服务实例的连接。
type connPool struct {
	addr string
	o    poolOptions

	dialer *net.Dialer

	mu      sync.Mutex
	conns   map[*conn]struct{}
	dialing int
	closed  bool

	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
	// 每次连接集合变化都会关闭并替换 changed，
	// 这样等待在建连的调用方无需轮询就能被唤醒。
	changed chan struct{}

	dials atomic.Int64
}

func newConnPool(addr string, o poolOptions) *connPool {
	p := &connPool{
		addr:    addr,
		o:       o,
		dialer:  &net.Dialer{Timeout: o.dialTimeout},
		conns:   make(map[*conn]struct{}),
		stop:    make(chan struct{}),
		changed: make(chan struct{}),
	}
	p.wg.Add(1)
	go p.heartbeat()
	return p
}

// Get 借出一条健康连接，并已顺带预留一个请求名额。
// 调用结束后调用方必须对返回的连接调用 release。
//
// 建连和等待过程中都不持锁。若已有建连在进行，调用方会等它完成，
// 而不是直接报“连接池忙”，因此一波并发调用不会集体退化成 pool busy。
func (p *connPool) Get(ctx context.Context) (*conn, error) {
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, ErrPoolClosed
		}
		for c := range p.conns {
			if c.tryAcquire() {
				p.mu.Unlock()
				return c, nil
			}
		}
		if len(p.conns)+p.dialing < p.o.maxConns {
			p.dialing++ // 先占住名额，防止并发调用方超额建连
			p.mu.Unlock()
			nc, err := p.dial(ctx)

			p.mu.Lock()
			p.dialing--
			if err != nil {
				p.notifyLocked()
				p.mu.Unlock()
				return nil, err
			}
			if p.closed {
				p.notifyLocked()
				p.mu.Unlock()
				_ = nc.Close()
				return nil, ErrPoolClosed
			}
			c := newConn(nc, p.o.maxInflight, p.o.writeTimeout, p.remove)
			if !c.tryAcquire() {
				p.notifyLocked()
				p.mu.Unlock()
				c.close(ErrConnClosed)
				return nil, ErrConnClosed
			}
			p.conns[c] = struct{}{}
			p.notifyLocked()
			p.mu.Unlock()
			return c, nil
		}
		if p.dialing > 0 {
			wait := p.changed
			p.mu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-p.stop:
				return nil, ErrPoolClosed
			}
		}
		p.mu.Unlock()
		return nil, ErrPoolBusy
	}
}

// notifyLocked 唤醒所有等待连接集合变化的协程。
func (p *connPool) notifyLocked() {
	close(p.changed)
	p.changed = make(chan struct{})
}

// dial 在不持有连接池锁的情况下建立一条 TCP 连接。
func (p *connPool) dial(ctx context.Context) (net.Conn, error) {
	timeout := p.o.dialTimeout
	if dl, ok := ctx.Deadline(); ok {
		if remain := time.Until(dl); remain < timeout {
			timeout = remain
		}
	}
	if timeout <= 0 {
		return nil, context.DeadlineExceeded
	}
	dctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	nc, err := p.dialer.DialContext(dctx, "tcp", p.addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := nc.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	p.dials.Add(1)
	return nc, nil
}

// remove 在连接关闭时被调用，可能来自任意协程。
func (p *connPool) remove(c *conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.notifyLocked()
	p.mu.Unlock()
}

// size 返回存活连接数。
func (p *connPool) size() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.conns)
}

// healthyCount 返回池中还有多少可用连接。
// 单条连接坏掉并不能证明节点本身不健康。
func (p *connPool) healthyCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for c := range p.conns {
		if !c.retired.Load() {
			n++
		}
	}
	return n
}

// Close 停掉心跳并关闭连接池里的所有连接。
func (p *connPool) Close() {
	p.stopOnce.Do(func() {
		close(p.stop)

		p.mu.Lock()
		p.closed = true
		conns := make([]*conn, 0, len(p.conns))
		for c := range p.conns {
			c.retired.Store(true) // 原子地停止继续外借
			conns = append(conns, c)
		}
		p.mu.Unlock()

		for _, c := range conns {
			// 已借出的连接可能已把请求送达。ErrPoolClosed 只用于借连接失败。
			c.close(ErrConnClosed)
		}
	})
	p.wg.Wait()
}

// heartbeat 周期性回收空闲连接并探测存活连接。
func (p *connPool) heartbeat() {
	defer p.wg.Done()
	ticker := time.NewTicker(p.o.heartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-p.stop:
			return
		case <-ticker.C:
			p.sweep()
		}
	}
}

// sweep 逐个检查连接。探测放在独立协程里跑，
// 这样一次慢 pong 不会拖住其余连接的扫描。
func (p *connPool) sweep() {
	p.mu.Lock()
	batch := make([]*conn, 0, len(p.conns))
	var idle []*conn
	for c := range p.conns {
		// 与 Get 使用同一把锁，检查与停止出借之间不得插入新请求。
		if c.inflight.Load() == 0 && c.idleFor() > p.o.idleTimeout {
			c.retired.Store(true)
			delete(p.conns, c)
			idle = append(idle, c)
			continue
		}
		batch = append(batch, c)
	}
	p.mu.Unlock()

	for _, c := range idle {
		c.close(errIdleReclaimed)
	}
	for _, c := range batch {
		if !c.probing.CompareAndSwap(false, true) {
			continue // 同一条连接上绝不并发跑两个探测
		}
		p.wg.Add(1)
		go func(c *conn) {
			defer p.wg.Done()
			defer c.probing.Store(false)
			p.probe(c)
		}(c)
	}
}

func (p *connPool) probe(c *conn) {
	ctx, cancel := context.WithTimeout(context.Background(), p.o.pongTimeout)
	defer cancel()
	if err := c.ping(ctx); err != nil {
		if c.failProbes.Add(1) >= 2 {
			p.o.logger.Warn("connection failed two consecutive probes, closing",
				"addr", p.addr, "err", err)
			c.close(errProbeFailed)
		}
		return
	}
	c.failProbes.Store(0)
}
