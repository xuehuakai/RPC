// Package server 实现 RPC 服务端：一个只负责解析帧的 gnet 事件循环、
// 一个有界的工作协程池用来执行处理器，外加一张只读的方法路由表。
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/panjf2000/gnet/v2"
	errorx "github.com/panjf2000/gnet/v2/pkg/errors"
	"google.golang.org/protobuf/proto"

	rpcpb "example.com/distributed-rpc/proto"
	"example.com/distributed-rpc/rpc/protocol"
)

// Handler 执行一个业务方法。payload 是序列化后的业务请求消息，返回的是序列化后的业务响应
type Handler func(ctx context.Context, payload []byte) ([]byte, error)

// 服务端 API 返回的错误。
var (
	// ErrAlreadyStarted 表示重复调用 Start。
	ErrAlreadyStarted = errors.New("server: already started")
	// ErrDuplicateRoute 表示同一个服务/方法被注册了两次。
	ErrDuplicateRoute = errors.New("server: duplicate route")
	// ErrInvalidRoute 表示服务名或方法名为空。
	ErrInvalidRoute = errors.New("server: invalid service or method name")
	// ErrShutdown 表示服务端已停止时仍然调用 Start。
	ErrShutdown = errors.New("server: shut down")
)

// Options 配置一个 Server。
type Options struct {
	Addr           string        // 监听地址，例如 "127.0.0.1:9001"
	Workers        int           // 业务协程数，默认 32
	QueueSize      int           // 派发队列容量，默认 1024
	Multicore      bool          // true 时每个 CPU 一个事件循环
	NumEventLoop   int           // > 0 时覆盖 Multicore
	ReadBufferCap  int           // 单次读取缓冲，默认 64 KiB
	TCPKeepAlive   time.Duration // > 0 时开启 SO_KEEPALIVE
	ReusePort      bool          // SO_REUSEPORT，仅 Linux
	DefaultTimeout time.Duration // 请求未携带预算时的处理器超时
	LogRequests    bool          // 逐请求日志，压测时关闭
	Logger         *slog.Logger  // nil 时用 slog.Default()
}

func (o Options) withDefaults() Options {
	if o.Workers <= 0 {
		o.Workers = 32
	}
	if o.QueueSize <= 0 {
		o.QueueSize = 1024
	}
	if o.ReadBufferCap <= 0 {
		o.ReadBufferCap = 64 * 1024
	}
	if o.DefaultTimeout <= 0 {
		o.DefaultTimeout = 2 * time.Second
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	return o
}

// connState 挂在每个已接受的连接上。连接关闭时它的 context 会被取消，
// 从而协作式地取消该连接上排队和正在执行的处理器调用。
type connState struct {
	ctx    context.Context
	cancel context.CancelFunc
}

type job struct {
	conn      gnet.Conn
	ctx       context.Context
	remote    string
	requestID uint64
	body      []byte
	received  time.Time
}

// Stats 是服务端计数器的一份快照。
type Stats struct {
	Connections   int64
	Requests      int64
	Responses     int64
	Overloaded    int64
	BadRequests   int64
	MethodMissing int64
	HandlerErrors int64
	Panics        int64
	SendErrors    int64
	Skipped       int64
	Expired       int64
}

type counters struct {
	connections   atomic.Int64
	requests      atomic.Int64
	responses     atomic.Int64
	overloaded    atomic.Int64
	badRequests   atomic.Int64
	methodMissing atomic.Int64
	handlerErrors atomic.Int64
	panics        atomic.Int64
	sendErrors    atomic.Int64
	skipped       atomic.Int64
	expired       atomic.Int64
}

// Server 是基于 gnet 的 RPC 服务端。
type Server struct {
	opts   Options
	logger *slog.Logger

	mu     sync.RWMutex
	routes map[routeKey]Handler

	jobs      chan job
	workersWG sync.WaitGroup

	started bool // mu 保护，只允许一个 Start 负责引擎和 worker 的完整生命周期。
	booted  chan struct{}
	done    chan struct{}
	eng     gnet.Engine // OnBoot 写入后关闭 booted。

	rootCtx    context.Context
	rootCancel context.CancelFunc

	stats counters
}

// New 创建服务端。 路由必须在start之前注册完
func New(opts Options) *Server {
	opts = opts.withDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		rootCtx:    ctx,
		rootCancel: cancel,
		opts:       opts,
		logger:     opts.Logger,
		routes:     make(map[routeKey]Handler),
		jobs:       make(chan job, opts.QueueSize),
		done:       make(chan struct{}),
		booted:     make(chan struct{}),
	}
}

// 分开保存两个字段，避免名称中含有斜杠时匹配到其他路由。
type routeKey struct{ service, method string }

// networkAddr 把 "127.0.0.1:9001" 转成 gnet 需要的 "tcp://host:port" 形式，
// 已经带 scheme 的地址原样返回。
func networkAddr(addr string) string {
	if strings.Contains(addr, "://") {
		return addr
	}
	return "tcp://" + addr
}

// Register 注册一个方法处理器，必须在 Start 之前调用；
// 之后路由表只读，因此查找无需加锁。
func (s *Server) Register(service, method string, h Handler) error {
	if service == "" || method == "" {
		return ErrInvalidRoute
	}
	if h == nil {
		return fmt.Errorf("%w: nil handler for %s/%s", ErrInvalidRoute, service, method)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return fmt.Errorf("server: cannot register %s/%s after start", service, method)
	}
	if s.rootCtx.Err() != nil {
		return ErrShutdown
	}
	key := routeKey{service, method}
	if _, dup := s.routes[key]; dup {
		return fmt.Errorf("%w: %s/%s", ErrDuplicateRoute, service, method)
	}
	s.routes[key] = h
	return nil
}

// Routes 返回已注册的方法数量。
func (s *Server) Routes() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.routes)
}

// Addr 返回配置的监听地址。
func (s *Server) Addr() string { return s.opts.Addr }

// Ready 在引擎开始接受连接后关闭。
func (s *Server) Ready() <-chan struct{} { return s.booted }

// Start 启动引擎并阻塞，直到 ctx 被取消或调用 Stop。
func (s *Server) Start(ctx context.Context) error {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return ErrAlreadyStarted
	}
	if s.rootCtx.Err() != nil {
		s.mu.Unlock()
		return ErrShutdown
	}
	s.started = true
	s.mu.Unlock()

	// Stop 只发出取消信号并等待 done。只有 Start 调用 Add 和 Wait。
	defer func() {
		s.rootCancel()
		s.workersWG.Wait()
		close(s.done)
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, s.rootCancel)
	defer stop()
	for i := 0; i < s.opts.Workers; i++ {
		s.workersWG.Add(1)
		go s.worker()
	}

	runErr := make(chan error, 1)
	// Run 返回后立即唤醒正在等待的 Engine.Stop，无需再等引擎的轮询周期。
	running, ended := context.WithCancel(context.Background())
	go func() {
		defer ended()
		runErr <- gnet.Run(&eventHandler{srv: s}, networkAddr(s.opts.Addr), s.gnetOptions()...)
	}()

	select {
	case <-s.booted:
	case err := <-runErr:
		return fmt.Errorf("server: listen on %s: %w", s.opts.Addr, err)
	}

	s.logger.Info("rpc server listening",
		"addr", s.opts.Addr, "workers", s.opts.Workers, "queue", s.opts.QueueSize, "routes", s.Routes())

	select {
	case <-s.rootCtx.Done():
		s.logger.Info("rpc server stopping", "addr", s.opts.Addr)
		if err := s.eng.Stop(running); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, errorx.ErrEngineInShutdown) {
			return err
		}
		return <-runErr
	case err := <-runErr:
		return err
	}
}

// Stop 发出停机信号。超时后 Start 继续收尾，后续 Stop 可以再次等待。
func (s *Server) Stop(ctx context.Context) error {
	s.mu.Lock()
	if s.rootCtx.Err() == nil {
		s.rootCancel()
		if !s.started {
			close(s.done)
		}
	}
	s.mu.Unlock()
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stats 返回当前计数器。
func (s *Server) Stats() Stats {
	return Stats{
		Connections:   s.stats.connections.Load(),
		Requests:      s.stats.requests.Load(),
		Responses:     s.stats.responses.Load(),
		Overloaded:    s.stats.overloaded.Load(),
		BadRequests:   s.stats.badRequests.Load(),
		MethodMissing: s.stats.methodMissing.Load(),
		Panics:        s.stats.panics.Load(),
		HandlerErrors: s.stats.handlerErrors.Load(),
		SendErrors:    s.stats.sendErrors.Load(),
		Skipped:       s.stats.skipped.Load(),
		Expired:       s.stats.expired.Load(),
	}
}

func (s *Server) gnetOptions() []gnet.Option {
	opts := []gnet.Option{
		gnet.WithMulticore(s.opts.Multicore),
		gnet.WithReadBufferCap(s.opts.ReadBufferCap),
		gnet.WithTCPNoDelay(gnet.TCPNoDelay),
		gnet.WithLogger(slogGnetLogger{s.logger}),
	}
	if s.opts.NumEventLoop > 0 {
		opts = append(opts, gnet.WithNumEventLoop(s.opts.NumEventLoop))
	}
	if s.opts.TCPKeepAlive > 0 {
		opts = append(opts, gnet.WithTCPKeepAlive(s.opts.TCPKeepAlive))
	}
	if s.opts.ReusePort {
		opts = append(opts, gnet.WithReusePort(true))
	}
	return opts
}

// ------------------------------------------------------------- 事件处理

type eventHandler struct {
	srv *Server
}

func (h *eventHandler) OnBoot(eng gnet.Engine) gnet.Action {
	h.srv.eng = eng
	close(h.srv.booted)
	return gnet.None
}

func (h *eventHandler) OnShutdown(gnet.Engine) {}

func (h *eventHandler) OnOpen(c gnet.Conn) ([]byte, gnet.Action) {
	ctx, cancel := context.WithCancel(h.srv.rootCtx)
	c.SetContext(&connState{ctx: ctx, cancel: cancel})
	h.srv.stats.connections.Add(1)
	return nil, gnet.None
}

func (h *eventHandler) OnClose(c gnet.Conn, err error) gnet.Action {
	if st, ok := c.Context().(*connState); ok {
		st.cancel()
	}
	if err != nil && !errors.Is(err, net.ErrClosed) {
		h.srv.logger.Debug("connection closed", "remote", c.RemoteAddr().String(), "err", err)
	}
	return gnet.None
}

func (h *eventHandler) OnTick() (time.Duration, gnet.Action) {
	return 0, gnet.None
}

// OnTraffic 只做拆帧、拷贝需要活过本次回调的字节，
// 然后把请求交给工作协程池，自身不阻塞。  每条连接都有一个暂存区（读缓冲 接收缓冲）
func (h *eventHandler) OnTraffic(c gnet.Conn) gnet.Action {
	st, _ := c.Context().(*connState)
	remote := c.RemoteAddr().String()

	for {
		buffered := c.InboundBuffered() //暂存区现在多少字节
		if buffered < protocol.HeaderSize {
			return gnet.None
		}
		head, err := c.Peek(protocol.HeaderSize)
		if err != nil {
			return gnet.Close
		}
		hdr, err := protocol.ParseHeader(head)
		if err != nil {
			h.srv.logger.Warn("protocol violation, closing connection",
				"remote", remote, "err", err)
			h.srv.stats.badRequests.Add(1)
			return gnet.Close
		}

		total := protocol.HeaderSize + int(hdr.BodyLength)
		if buffered < total {
			return gnet.None //不够一帧  等待帧的剩余部分
		}
		frame, err := c.Next(total) //从暂存区取走整帧 并消费
		if err != nil {
			return gnet.Close
		}

		switch hdr.Type {
		case protocol.TypePing:
			// 心跳永远不会进入业务队列。
			if err := c.AsyncWrite(protocol.EncodeFrame(protocol.TypePong, hdr.RequestID, nil), nil); err != nil {
				h.srv.stats.sendErrors.Add(1)
				return gnet.Close
			}
		case protocol.TypeRequest:
			body := make([]byte, hdr.BodyLength)
			copy(body, frame[protocol.HeaderSize:]) // frame 与读取缓冲区共享内存
			j := job{
				conn:      c,
				ctx:       st.ctx,
				remote:    remote,
				requestID: hdr.RequestID,
				body:      body,
				received:  time.Now(),
			}
			select { //投递任务不等待 队列满了直接拒绝
			case h.srv.jobs <- j:
			default:
				h.srv.stats.overloaded.Add(1) //过载计数
				h.srv.replyAsync(c, hdr.RequestID, protocol.CodeOverloaded, "server queue is full", nil)
			}
		default:
			h.srv.logger.Warn("unexpected frame type from client, closing connection",
				"remote", remote, "type", hdr.Type.String())
			return gnet.Close
		}
	}
}

// ------------------------------------------------------------------- 工作协程

func (s *Server) worker() {
	defer s.workersWG.Done()
	for {
		select {
		case <-s.rootCtx.Done():
			return
		case j := <-s.jobs:
			s.handle(j)
		}
	}
}

func (s *Server) handle(j job) {
	// 为已关闭连接排队的任务会被丢弃。
	if j.ctx.Err() != nil {
		s.stats.skipped.Add(1)
		return
	}
	s.stats.requests.Add(1)

	req := new(rpcpb.Request)
	if err := proto.Unmarshal(j.body, req); err != nil {
		s.stats.badRequests.Add(1)
		s.replyAsync(j.conn, j.requestID, protocol.CodeBadRequest, "malformed request body", nil)
		return
	}

	h := s.lookup(req.Service, req.Method)
	if h == nil {
		s.stats.methodMissing.Add(1)
		s.replyAsync(j.conn, j.requestID, protocol.CodeMethodNotFound,
			fmt.Sprintf("%s/%s is not registered", req.Service, req.Method), nil)
		return
	}

	// 请求的预算从客户端发出的那一刻起算，排队时间也要计入。
	// 入队时刻加上预算就是本地截止时刻；已经过期的请求不必再执行，
	// 否则客户端早已放弃，结果写回去也无人接收。
	deadline := j.received.Add(s.budgetOf(req))
	if time.Now().After(deadline) {
		s.stats.expired.Add(1)
		s.replyAsync(j.conn, j.requestID, protocol.CodeDeadlineExceeded, "expired while queued", nil)
		return
	}

	ctx, cancel := context.WithDeadline(j.ctx, deadline)
	defer cancel()

	out, err := s.invoke(ctx, h, req.Payload)
	if j.ctx.Err() != nil {
		return // 连接或引擎已经关闭，无需向已退出的事件循环写入。
	}
	code, msg := protocol.CodeOK, ""
	if err != nil {
		code, msg = s.statusOf(ctx, err)
		s.stats.handlerErrors.Add(1)
	}

	start := j.received
	if s.opts.LogRequests {
		s.logger.Info("rpc request",
			"request_id", j.requestID, "service", req.Service, "method", req.Method,
			"remote", j.remote, "code", code.String(),
			"elapsed", time.Since(start).Round(time.Microsecond).String())
	}
	s.replyAsync(j.conn, j.requestID, code, msg, out)
}

// budgetOf 取请求自带的预算与服务端默认值中较小者。
func (s *Server) budgetOf(req *rpcpb.Request) time.Duration {
	budget := s.opts.DefaultTimeout
	if req.TimeoutMs > 0 {
		if t := time.Duration(req.TimeoutMs) * time.Millisecond; t < budget {
			budget = t
		}
	}
	return budget
}

// invoke 隔离处理器 panic，保证工作协程继续干活。
func (s *Server) invoke(ctx context.Context, h Handler, payload []byte) (out []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			s.stats.panics.Add(1)
			s.logger.Error("handler panic", "panic", r)
			err = protocol.NewError(protocol.CodeInternal, "handler panic")
		}
	}()
	return h(ctx, payload)
}

func (s *Server) lookup(service, method string) Handler {
	return s.routes[routeKey{service, method}]
}

// statusOf 把处理器错误映射成线上状态码。
func (s *Server) statusOf(ctx context.Context, err error) (protocol.Code, string) {
	var perr *protocol.Error
	if errors.As(err, &perr) {
		return perr.Code, perr.Message
	}
	switch ctx.Err() {
	case context.DeadlineExceeded:
		return protocol.CodeDeadlineExceeded, "deadline exceeded"
	case context.Canceled:
		return protocol.CodeInternal, "call canceled"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return protocol.CodeDeadlineExceeded, "deadline exceeded"
	}
	if s.opts.LogRequests {
		s.logger.Warn("handler error", "err", err)
	}
	return protocol.CodeInternal, "internal error"
}

// replyAsync 编码框架响应并回写，不阻塞调用方。
// 发送失败会计数，并以 debug 级别输出。
func (s *Server) replyAsync(c gnet.Conn, requestID uint64, code protocol.Code, msg string, payload []byte) {
	res := &rpcpb.Response{Code: int32(code), Message: msg, Payload: payload}
	// 限制包含状态码、消息、长度前缀在内的整个信封。不能让一个大回包破坏共享连接。
	if proto.Size(res) > protocol.MaxBodySize {
		res = &rpcpb.Response{Code: int32(protocol.CodeInternal), Message: "response exceeds frame limit"}
	}
	body, err := proto.Marshal(res)
	if err != nil {
		s.stats.sendErrors.Add(1)
		s.logger.Error("marshal response", "request_id", requestID, "err", err)
		body, _ = proto.Marshal(&rpcpb.Response{Code: int32(protocol.CodeInternal), Message: "invalid response"})
	}
	if err := c.AsyncWrite(protocol.EncodeFrame(protocol.TypeResponse, requestID, body), nil); err != nil {
		s.stats.sendErrors.Add(1)
		s.logger.Debug("async write failed", "request_id", requestID, "err", err)
		return
	}
	s.stats.responses.Add(1)
}
