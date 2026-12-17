package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	rpcpb "example.com/distributed-rpc/proto"
	"example.com/distributed-rpc/rpc/protocol"
)

// 客户端本地错误。它们永远不会与远端状态码混淆。
var (
	// ErrConnClosed 表示响应返回前连接已关闭。
	ErrConnClosed = errors.New("rpc: connection closed")
	// ErrPoolBusy 表示连接池已达上限且全部占满。
	ErrPoolBusy = errors.New("rpc: connection pool busy")
	// ErrPoolClosed 表示借用连接时连接池已关闭。
	ErrPoolClosed = errors.New("rpc: connection pool closed")
)

// requestID 是进程级 RequestID 生成器。0 为保留值，从不使用。
var requestID atomic.Uint64

// 全局唯一 线程安全地生成请求id
func nextRequestID() uint64 {
	for {
		if id := requestID.Add(1); id != 0 {
			return id
		}
	}
}

// result 承载一个响应体，或说明等待为何结束。
type result struct {
	body []byte
	err  error
}

type pendingCall struct {
	want protocol.Type
	ch   chan result
}

// conn 是一条多路复用的 TCP 连接，多个并发调用共享同一条连接：支持多路复用的rpc长连接结构体
type conn struct {
	nc     net.Conn
	writer chan struct{}

	mu      sync.Mutex
	pending map[uint64]pendingCall
	closed  bool

	closeOnce sync.Once
	done      chan struct{}

	maxInflight int32
	inflight    atomic.Int32

	lastActive atomic.Int64 // 最近一次业务活动的 Unix 纳秒时间
	probing    atomic.Bool  // 是否有心跳探测正在途中
	failProbes atomic.Int32 // 连续失败的探测次数
	retired    atomic.Bool  // 不再外借，连接池正在回收这条连接  挂在连接上的标记  不再借给新请求使用

	onClose func(*conn)
	writeTo time.Duration
}

func newConn(nc net.Conn, maxInflight int, writeTimeout time.Duration, onClose func(*conn)) *conn {
	c := &conn{
		nc:          nc,
		writer:      make(chan struct{}, 1),
		pending:     make(map[uint64]pendingCall),
		done:        make(chan struct{}),
		maxInflight: int32(maxInflight),
		onClose:     onClose,
		writeTo:     writeTimeout,
	}
	c.lastActive.Store(time.Now().UnixNano()) //初始记录活跃时间
	go c.readLoop()                           //启动后台读线程
	return c
}

// tryAcquire 预留一个请求名额。它是唯一执行“每连接在途上限”的地方，
// 所以并发借用者不会超额。
func (c *conn) tryAcquire() bool {
	if c.retired.Load() {
		return false
	}
	for {
		n := c.inflight.Load()
		if n >= c.maxInflight {
			return false
		}
		if c.inflight.CompareAndSwap(n, n+1) {
			if c.retired.Load() {
				c.inflight.Add(-1)
				return false
			}
			return true
		}
	}
}

// release 归还一个已预留的请求名额。
func (c *conn) release() { c.inflight.Add(-1) }

// touch 记录业务活动。心跳刻意不调用它。
func (c *conn) touch() { c.lastActive.Store(time.Now().UnixNano()) }

// 记录连接池已经空闲多久了  供连接池判断空闲超时或者触发心跳
func (c *conn) idleFor() time.Duration {
	return time.Since(time.Unix(0, c.lastActive.Load()))
}

// readLoop 整条连接唯一的读协程，持续从 nc 解析完整帧。
func (c *conn) readLoop() {
	for {
		hdr, body, err := protocol.ReadFrame(c.nc)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				c.close(ErrConnClosed)
			} else {
				c.close(err)
			}
			return
		}
		switch hdr.Type {
		case protocol.TypeResponse, protocol.TypePong:
			c.deliver(hdr, body)
		default:
			// 服务端绝不能反向发请求：说明数据流已损坏。
			c.close(protocol.ErrBadType)
			return
		}
	}
}

// 业务请求与探活共享 ID 空间，但只接受与各自请求匹配的帧类型。
func (c *conn) deliver(h protocol.Header, body []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p, ok := c.pending[h.RequestID]
	if !ok {
		return // 迟到的响应，直接丢弃
	}
	delete(c.pending, h.RequestID)
	r := result{body: body}
	if h.Type != p.want {
		r.err = fmt.Errorf("%w: expected %s, got %s", ErrInvalidResponse, p.want, h.Type)
	}
	p.ch <- r // 容量 1，摘除后只有当前协程能投递。
}

// 发出前进行登记
func (c *conn) register(id uint64, want protocol.Type, ch chan result) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrConnClosed
	}
	c.pending[id] = pendingCall{want: want, ch: ch}
	return nil
}

func (c *conn) forget(id uint64) {
	c.mu.Lock()
	delete(c.pending, id)
	c.mu.Unlock()
}

// close 把连接标记为死亡，让所有待回调用失败并通知连接池。
// 函数体只会被一个协程执行。
func (c *conn) close(cause error) {
	if cause == nil {
		cause = ErrConnClosed
	}
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.retired.Store(true)
		pending := c.pending
		c.pending = nil
		c.mu.Unlock()

		_ = c.nc.Close()
		for _, p := range pending {
			p.ch <- result{err: cause}
		}
		close(c.done)
		if c.onClose != nil {
			c.onClose(c)
		}
	})
}

// call 在获得写权限后再计算发给服务端的剩余预算。
func (c *conn) call(ctx context.Context, req *rpcpb.Request) ([]byte, error) {
	id := nextRequestID()
	ch := make(chan result, 1)
	if err := c.register(id, protocol.TypeResponse, ch); err != nil {
		return nil, err
	}
	err := c.write(ctx, func() ([]byte, error) {
		req.TimeoutMs = remainingMs(ctx)
		body, err := proto.Marshal(req)
		if err != nil {
			return nil, fmt.Errorf("%w: marshal request: %w", ErrInvalidArgument, err)
		}
		if len(body) > protocol.MaxBodySize {
			return nil, fmt.Errorf("%w: %w", ErrInvalidArgument, protocol.ErrBodyTooLarge)
		}
		return protocol.EncodeFrame(protocol.TypeRequest, id, body), nil
	})
	if err != nil {
		c.forget(id)
		return nil, err
	}
	c.touch()

	select {
	case r := <-ch:
		c.touch()
		return r.body, r.err
	case <-ctx.Done():
		c.forget(id) // 迟到的响应会被 deliver 丢弃
		return nil, ctx.Err()
	}
}

// writeFrame 写出一个完整的帧。调用方不得复用该字节切片。
func (c *conn) writeFrame(ctx context.Context, frame []byte) error {
	return c.write(ctx, func() ([]byte, error) { return frame, nil })
}

// 只允许一个写者，排队期间也能响应超时、取消和连接关闭。
func (c *conn) write(ctx context.Context, encode func() ([]byte, error)) error {
	select {
	case c.writer <- struct{}{}:
		defer func() { <-c.writer }()
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return ErrConnClosed
	}
	if c.retired.Load() {
		return ErrConnClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	frame, err := encode()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	deadline := time.Now().Add(c.writeTo)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	if err := c.nc.SetWriteDeadline(deadline); err != nil {
		c.close(err)
		return err
	}
	// 取消可能早于 deadline。清除超时前等回调完成，避免影响下一位写者。
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = c.nc.SetWriteDeadline(time.Now())
		close(interrupted)
	})
	err = writeAll(c.nc, frame)
	if !stop() {
		<-interrupted
	}
	if err != nil {
		// 可能只写了半帧，在释放写权限前废弃连接。
		c.close(err)
		return err
	}
	_ = c.nc.SetWriteDeadline(time.Time{})
	return nil
}

// ping 发送空体心跳帧并等待对应的 pong，不占用业务名额。
func (c *conn) ping(ctx context.Context) error {
	id := nextRequestID()
	ch := make(chan result, 1)
	if err := c.register(id, protocol.TypePong, ch); err != nil {
		return err
	}
	defer c.forget(id)

	if err := c.writeFrame(ctx, protocol.EncodeFrame(protocol.TypePing, id, nil)); err != nil {
		return err
	}
	select {
	case r := <-ch:
		return r.err
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return ErrConnClosed
	}
}

// 确保把整块字节切片写入socket
func writeAll(w io.Writer, buf []byte) error {
	for len(buf) > 0 {
		n, err := w.Write(buf)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite //防止死循环
		}
		buf = buf[n:]
	}
	return nil
}
