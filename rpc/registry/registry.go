// Package registry 实现基于 etcd 的服务注册与发现。
//
// 布局：每个实例都是服务前缀下的一个键。
//
//	键：  /rpc/services/UserService/instance-a
//	值：  {"id":"instance-a","addr":"127.0.0.1:9001","weight":1}
//
// 服务端用租约让键保活；客户端监听该前缀并维护本地快照，
// 使 RPC 调用永远不碰 etcd。
package registry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

// Config 留空时使用的默认值。
const (
	DefaultPrefix       = "/rpc/services"
	DefaultLeaseTTL     = 10 // 秒
	defaultDialTimeout  = 3 * time.Second
	defaultOpTimeout    = 3 * time.Second
	defaultWatchBackoff = 200 * time.Millisecond
	maxWatchBackoff     = 5 * time.Second
)

// Endpoint 是一个已注册的服务实例。
type Endpoint struct {
	ID     string `json:"id"`
	Addr   string `json:"addr"`
	Weight int    `json:"weight"`
}

// Validate 校验实例数据。非法注册会被客户端忽略，
// 因此它们永远不会参与负载均衡。
func (e Endpoint) Validate() error {
	if e.ID == "" {
		return errors.New("registry: empty instance id")
	}
	if _, _, err := net.SplitHostPort(e.Addr); err != nil {
		return fmt.Errorf("registry: invalid address %q: %w", e.Addr, err)
	}
	if e.Weight <= 0 {
		return fmt.Errorf("registry: invalid weight %d for %s", e.Weight, e.ID)
	}
	return nil
}

// Config 用于配置注册中心客户端。
type Config struct {
	// Endpoints 是 etcd 端点列表。默认 127.0.0.1:2379。
	Endpoints []string
	// DialTimeout 限制首次连接 etcd 的耗时。
	DialTimeout time.Duration
	// OpTimeout 限制单次 etcd 操作的耗时。
	OpTimeout time.Duration
	// LeaseTTL 是注册租约的秒数。默认 10。
	LeaseTTL int64
	// Prefix 是键前缀。默认 /rpc/services。
	Prefix string
	// Logger 默认使用 slog.Default()。
	Logger *slog.Logger
}

func (c Config) withDefaults() Config {
	if len(c.Endpoints) == 0 {
		c.Endpoints = []string{"127.0.0.1:2379"}
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = defaultDialTimeout
	}
	if c.OpTimeout <= 0 {
		c.OpTimeout = defaultOpTimeout
	}
	if c.LeaseTTL <= 0 {
		c.LeaseTTL = DefaultLeaseTTL
	}
	if c.Prefix == "" {
		c.Prefix = DefaultPrefix
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// Registry 同时充当服务端注册器和客户端发现器，可并发使用。
type Registry struct {
	cfg    Config
	log    *slog.Logger
	cli    *clientv3.Client
	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	services map[string]*serviceState

	closed atomic.Bool
}

// New 连接 etcd，但不做往返请求；连接问题会在第一次真实操作时暴露。
func New(cfg Config) (*Registry, error) {
	cfg = cfg.withDefaults()
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   cfg.Endpoints,
		DialTimeout: cfg.DialTimeout,
		Logger:      zap.NewNop(), // 有框架日志就够了
	})
	if err != nil {
		return nil, fmt.Errorf("registry: connect etcd: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Registry{
		cfg:      cfg,
		ctx:      ctx,
		cancel:   cancel,
		log:      cfg.Logger,
		cli:      cli,
		services: make(map[string]*serviceState),
	}, nil
}

// Close 释放 etcd 客户端。
func (r *Registry) Close() error {
	if !r.closed.CompareAndSwap(false, true) {
		return nil
	}
	// 一并终止 Watch、首次查询和续租重试。只关闭 Registry 不主动撤销租约。
	r.cancel()
	r.mu.Lock()
	r.services = nil
	r.mu.Unlock()
	return r.cli.Close()
}

func (r *Registry) servicePrefix(service string) string {
	return r.cfg.Prefix + "/" + service + "/"
}

func (r *Registry) instanceKey(service, id string) string {
	return r.servicePrefix(service) + id
}

// ------------------------------------------------------------ 注册

// Registration 是一个活的实例注册，Close 会撤销租约。
type Registration struct {
	r       *Registry
	service string
	ep      Endpoint

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	leaseMu sync.Mutex
	leaseID clientv3.LeaseID
}

// Register 把 ep 发布到 service 下。调用方必须已经先开始监听，
// 保证客户端不会发现一个根本没人接受的端口。
func (r *Registry) Register(ctx context.Context, service string, ep Endpoint) (*Registration, error) {
	if service == "" {
		return nil, errors.New("registry: empty service name")
	}
	if err := ep.Validate(); err != nil {
		return nil, err
	}
	if r.closed.Load() {
		return nil, errors.New("registry: closed")
	}

	regCtx, cancel := context.WithCancel(r.ctx)
	reg := &Registration{r: r, service: service, ep: ep, ctx: regCtx, cancel: cancel, done: make(chan struct{})}

	opCtx, opCancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	defer opCancel()
	stop := context.AfterFunc(regCtx, opCancel)
	defer stop()
	if err := reg.grantAndPut(opCtx); err != nil {
		cancel()
		return nil, fmt.Errorf("registry: register %s/%s: %w", service, ep.ID, err)
	}

	go reg.keepAlive()
	r.log.Info("instance registered",
		"service", service, "instance", ep.ID, "addr", ep.Addr, "weight", ep.Weight, "ttl", r.cfg.LeaseTTL)
	return reg, nil
}

// grantAndPut 申请一个新租约并把实例键写在它下面。
func (reg *Registration) grantAndPut(ctx context.Context) error {
	lease, err := reg.r.cli.Grant(ctx, reg.r.cfg.LeaseTTL)
	if err != nil {
		return err
	}
	val, err := json.Marshal(reg.ep)
	if err != nil {
		return err
	}
	_, err = reg.r.cli.Put(ctx, reg.r.instanceKey(reg.service, reg.ep.ID), string(val),
		clientv3.WithLease(lease.ID))
	if err != nil {
		return err
	}
	reg.leaseMu.Lock()
	reg.leaseID = lease.ID
	reg.leaseMu.Unlock()
	return nil
}

func (reg *Registration) currentLease() clientv3.LeaseID {
	reg.leaseMu.Lock()
	defer reg.leaseMu.Unlock()
	return reg.leaseID
}

// keepAlive 持续续租，租约丢失时按有上限的退避重新注册，
// 绝不会不休眠地空转。
func (reg *Registration) keepAlive() {
	defer close(reg.done)
	backoff := defaultWatchBackoff

	for {
		if reg.ctx.Err() != nil {
			return
		}
		ch, err := reg.r.cli.KeepAlive(reg.ctx, reg.currentLease())
		if err == nil {
			for range ch { // 一直排空，直到服务端关闭该通道
			}
			if reg.ctx.Err() != nil {
				return
			}
			reg.r.log.Warn("lease lost, re-registering", "service", reg.service, "instance", reg.ep.ID)
		} else {
			if reg.ctx.Err() != nil {
				return
			}
			reg.r.log.Error("keepalive failed", "service", reg.service, "instance", reg.ep.ID, "err", err)
		}

		for {
			if !sleepCtx(reg.ctx, backoff) {
				return
			}
			opCtx, cancel := context.WithTimeout(reg.ctx, reg.r.cfg.OpTimeout)
			err := reg.grantAndPut(opCtx)
			cancel()
			if err == nil {
				backoff = defaultWatchBackoff
				reg.r.log.Info("instance re-registered", "service", reg.service, "instance", reg.ep.ID)
				break
			}
			if reg.ctx.Err() != nil {
				return
			}
			reg.r.log.Error("re-register failed, backing off",
				"service", reg.service, "instance", reg.ep.ID, "backoff", backoff, "err", err)
			if backoff *= 2; backoff > maxWatchBackoff {
				backoff = maxWatchBackoff
			}
		}
	}
}

// Close 撤销租约，实例立刻从注册中心消失；否则该键要等租约 TTL 到期才过期。
func (reg *Registration) Close() error {
	reg.cancel()
	select {
	case <-reg.done:
	case <-time.After(2 * time.Second):
	}

	lease := reg.currentLease()
	if lease == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), reg.r.cfg.OpTimeout)
	defer cancel()
	if _, err := reg.r.cli.Revoke(ctx, lease); err != nil {
		return fmt.Errorf("registry: revoke lease: %w", err)
	}
	reg.r.log.Info("instance deregistered", "service", reg.service, "instance", reg.ep.ID)
	return nil
}

// --------------------------------------------------------------- 发现

// serviceState 保存单个服务的本地快照。
type serviceState struct {
	mu        sync.Mutex
	set       map[string]Endpoint
	snap      atomic.Pointer[[]Endpoint]
	callbacks []*subscriber
	ready     chan struct{}
	initErr   error // 在关闭 ready 前写入，等待方从 ready 读取后才访问。
	watchStop context.CancelFunc
}

type subscriber struct {
	cb      func([]Endpoint)
	legacy  bool
	removed atomic.Bool
	mu      sync.Mutex
	last    *[]Endpoint
}

// 初始回调可能与第一批 Watch 事件交叉。按订阅串行读取最新快照，避免倒序投递。
func (s *subscriber) notify(st *serviceState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if snap := st.snap.Load(); snap != nil && snap != s.last && !s.removed.Load() {
		s.last = snap
		s.cb(slices.Clone(*snap))
	}
}

func (st *serviceState) snapshot() []Endpoint {
	if p := st.snap.Load(); p != nil {
		return *p
	}
	return nil
}

// replace 整体替换快照（用于首次加载与重新同步）。
func (st *serviceState) replace(eps []Endpoint) []Endpoint {
	st.mu.Lock()
	st.resetLocked(eps)
	out := st.publishLocked()
	cbs := slices.Clone(st.callbacks)
	st.mu.Unlock()
	for _, cb := range cbs {
		cb.notify(st)
	}
	return out
}

func (st *serviceState) resetLocked(eps []Endpoint) {
	st.set = make(map[string]Endpoint, len(eps))
	for _, ep := range eps {
		st.set[ep.ID] = ep
	}
}

// apply 根据监听事件更新快照。
func (st *serviceState) apply(put []Endpoint, deleted []string) {
	st.mu.Lock()
	if st.set == nil {
		st.set = make(map[string]Endpoint)
	}
	for _, ep := range put {
		st.set[ep.ID] = ep
	}
	for _, id := range deleted {
		delete(st.set, id)
	}
	st.publishLocked()
	cbs := slices.Clone(st.callbacks)
	st.mu.Unlock()

	for _, cb := range cbs {
		cb.notify(st)
	}
}

func (st *serviceState) publishLocked() []Endpoint {
	out := make([]Endpoint, 0, len(st.set))
	for _, ep := range st.set {
		out = append(out, ep)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	st.snap.Store(&out)
	return out
}

// Instances 返回某个服务的当前快照，既不阻塞也不访问 etcd，
// 让 RPC 热路径完全留在本地。
func (r *Registry) Instances(service string) []Endpoint {
	r.mu.Lock()
	st, ok := r.services[service]
	r.mu.Unlock()
	if !ok {
		return nil
	}
	return slices.Clone(st.snapshot())
}

// Subscribe 先同步加载服务，然后开始监听。回调对每次变化触发一次，
// 同一快照不会并发回调。
func (r *Registry) Subscribe(service string, onChange func([]Endpoint)) error {
	_, err := r.subscribe(context.Background(), service, &subscriber{cb: onChange, legacy: true})
	return err
}

// Watch 等待首次快照并返回只取消本订阅的函数。ctx 控制初次等待。
func (r *Registry) Watch(ctx context.Context, service string, onChange func([]Endpoint)) (func(), error) {
	return r.subscribe(ctx, service, &subscriber{cb: onChange})
}

func (r *Registry) subscribe(ctx context.Context, service string, sub *subscriber) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if sub.cb == nil || service == "" {
		return nil, errors.New("registry: missing service or callback")
	}
	r.mu.Lock()
	if r.closed.Load() {
		r.mu.Unlock()
		return nil, errors.New("registry: closed")
	}
	st := r.services[service]
	if st == nil {
		watchCtx, stop := context.WithCancel(r.ctx)
		st = &serviceState{ready: make(chan struct{}), watchStop: stop}
		r.services[service] = st
		go r.loadAndWatch(watchCtx, service, st)
	}
	st.mu.Lock()
	st.callbacks = append(st.callbacks, sub)
	st.mu.Unlock()
	r.mu.Unlock()

	cancel := func() { r.removeSubscriber(service, sub) }
	select {
	case <-ctx.Done():
		cancel()
		return nil, ctx.Err()
	case <-st.ready:
		if st.initErr != nil {
			return nil, st.initErr
		}
	}
	sub.notify(st)
	return cancel, nil
}

// 同一服务只执行一次初始 Get。失败时先摘除本轮状态，再唤醒等待者。
func (r *Registry) loadAndWatch(ctx context.Context, service string, st *serviceState) {
	op, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
	eps, rev, err := r.fetch(op, service)
	cancel()
	if err != nil {
		r.mu.Lock()
		if r.services[service] == st {
			delete(r.services, service)
		}
		r.mu.Unlock()
		st.watchStop()
		st.initErr = fmt.Errorf("registry: resolve %s: %w", service, err)
		close(st.ready)
		return
	}
	st.mu.Lock()
	st.resetLocked(eps)
	st.publishLocked()
	st.mu.Unlock()
	close(st.ready)
	r.log.Info("service discovered", "service", service, "instances", len(eps), "revision", rev)
	r.watch(ctx, service, st, rev)
}

// Unsubscribe 与 Subscribe 配对，按后进先出移除一个旧接口的回调。
func (r *Registry) Unsubscribe(service string) {
	r.removeSubscriber(service, nil)
}

func (r *Registry) removeSubscriber(service string, target *subscriber) {
	r.mu.Lock()
	defer r.mu.Unlock()
	st := r.services[service]
	if st == nil {
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	for i := len(st.callbacks) - 1; i >= 0; i-- {
		sub := st.callbacks[i]
		if sub == target || (target == nil && sub.legacy) {
			sub.removed.Store(true)
			st.callbacks = slices.Delete(st.callbacks, i, i+1)
			if len(st.callbacks) == 0 {
				delete(r.services, service)
				st.watchStop()
			}
			return
		}
	}
}

// fetch 做一次完整的前缀读取，返回实例列表以及该快照对应的 revision。
func (r *Registry) fetch(ctx context.Context, service string) ([]Endpoint, int64, error) {
	resp, err := r.cli.Get(ctx, r.servicePrefix(service), clientv3.WithPrefix())
	if err != nil {
		return nil, 0, err
	}
	eps := make([]Endpoint, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		ep, ok := r.decodeKV(string(kv.Key), kv.Value)
		if !ok {
			continue
		}
		eps = append(eps, ep)
	}
	sort.Slice(eps, func(i, j int) bool { return eps[i].ID < eps[j].ID })
	return eps, resp.Header.Revision, nil
}

// watch 流式接收前缀变化，并在中断或 revision 被压缩后重新同步，
// 保证任何更新都不会被悄悄丢掉。
func (r *Registry) watch(ctx context.Context, service string, st *serviceState, revision int64) {
	backoff := defaultWatchBackoff
	for {
		if ctx.Err() != nil {
			return
		}
		watchCtx, cancelWatch := context.WithCancel(ctx)
		wch := r.cli.Watch(watchCtx, r.servicePrefix(service),
			clientv3.WithPrefix(), clientv3.WithRev(revision+1))

		needResync := false
		for resp := range wch {
			if err := resp.Err(); err != nil {
				r.log.Warn("watch error, will resync", "service", service, "err", err)
				needResync = true
				break
			}
			if resp.Canceled {
				needResync = true
				break
			}
			revision = resp.Header.Revision
			if len(resp.Events) == 0 {
				continue
			}
			// 一次 Watch 响应可以跨多个 revision。同一键按事件顺序保留最后的值。
			changes := make(map[string]Endpoint, len(resp.Events))
			for _, ev := range resp.Events {
				key := string(ev.Kv.Key)
				id := keyInstance(key)
				switch ev.Type {
				case clientv3.EventTypePut:
					// 非法记录与删除等效，否则旧值会一直参与负载均衡。
					ep, _ := r.decodeKV(key, ev.Kv.Value)
					changes[id] = ep
				case clientv3.EventTypeDelete:
					changes[id] = Endpoint{}
				}
			}
			var put []Endpoint
			var deleted []string
			for id, ep := range changes {
				if ep.ID == "" {
					deleted = append(deleted, id)
				} else {
					put = append(put, ep)
				}
			}
			if len(put) > 0 || len(deleted) > 0 {
				st.apply(put, deleted)
				r.log.Info("instances changed", "service", service,
					"put", len(put), "delete", len(deleted), "revision", revision)
			}
		}
		cancelWatch() // 释放已停止消费的监听协程
		if ctx.Err() != nil {
			return
		}

		// 监听中断：先重新同步，再从新的 revision 继续。
		if !needResync {
			r.log.Warn("watch stream closed, resyncing", "service", service)
		}
		if !sleepCtx(ctx, backoff) {
			return
		}
		opCtx, cancel := context.WithTimeout(ctx, r.cfg.OpTimeout)
		eps, rev, err := r.fetch(opCtx, service)
		cancel()
		if err != nil {
			r.log.Error("resync failed, keeping last snapshot",
				"service", service, "instances", len(st.snapshot()), "err", err)
			if backoff *= 2; backoff > maxWatchBackoff {
				backoff = maxWatchBackoff
			}
			continue
		}
		st.replace(eps)
		revision = rev
		backoff = defaultWatchBackoff
		r.log.Info("service resynced", "service", service, "instances", len(eps), "revision", rev)
	}
}

// decodeKV 解析并校验一个 etcd 值。
func (r *Registry) decodeKV(key string, val []byte) (Endpoint, bool) {
	var ep Endpoint
	if err := json.Unmarshal(val, &ep); err != nil {
		r.log.Warn("ignoring malformed instance record", "key", key, "err", err)
		return Endpoint{}, false
	}
	id := keyInstance(key)
	if ep.ID == "" {
		ep.ID = id
	} else if ep.ID != id {
		r.log.Warn("ignoring mismatched instance id", "key", key, "id", ep.ID)
		return Endpoint{}, false
	}
	if err := ep.Validate(); err != nil {
		r.log.Warn("ignoring invalid instance record", "key", key, "err", err)
		return Endpoint{}, false
	}
	return ep, true
}

// keyInstance 返回键的最后一段。
func keyInstance(key string) string {
	for i := len(key) - 1; i >= 0; i-- {
		if key[i] == '/' {
			return key[i+1:]
		}
	}
	return key
}

// sleepCtx 等待 d 时长，ctx 结束时返回 false。
func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// FormatKey 构造实例键，导出给测试与工具使用。
func FormatKey(prefix, service, id string) string {
	return prefix + "/" + service + "/" + id
}

// instanceNonce 每个进程抽一次，保证两个进程不会共用同一个键。
var (
	instanceNonce = func() string {
		var b [4]byte
		if _, err := rand.Read(b[:]); err != nil {
			return strconv.FormatInt(time.Now().UnixNano(), 36)
		}
		return hex.EncodeToString(b[:])
	}()
	instanceSeq atomic.Uint64
)

// InstanceID 为本进程生成唯一实例 ID：调用方给的标签、
// 每个进程随机的 nonce，再加一个单调递增计数器。
// 因此服务重启后总是注册新的键，不会和旧租约抢同一个键。
func InstanceID(base string) string {
	if base == "" {
		base = "instance"
	}
	return base + "-" + instanceNonce + "-" + strconv.FormatUint(instanceSeq.Add(1), 10)
}
