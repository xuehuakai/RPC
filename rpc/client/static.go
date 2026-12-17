package client

import (
	"slices"
	"sync"

	"example.com/distributed-rpc/rpc/registry"
)

// StaticDiscoverer 提供固定的实例列表，用于压测工具的直连地址模式，
// 以及那些不能依赖 etcd 的测试。
type StaticDiscoverer struct {
	mu       sync.RWMutex
	services map[string][]registry.Endpoint
	watchers map[string][]*staticWatcher
}

type staticWatcher struct {
	cb     func([]registry.Endpoint)
	legacy bool
}

// NewStaticDiscoverer 按“服务名到实例列表”的映射创建发现器。
func NewStaticDiscoverer(services map[string][]registry.Endpoint) *StaticDiscoverer {
	s := &StaticDiscoverer{
		services: make(map[string][]registry.Endpoint, len(services)),
		watchers: make(map[string][]*staticWatcher),
	}
	for svc, eps := range services {
		s.services[svc] = append([]registry.Endpoint(nil), eps...)
	}
	return s
}

// StaticFromAddrs 构建只含一个服务的发现器，实例权重均为 1，
// 实例 ID 即其地址。
func StaticFromAddrs(service string, addrs ...string) *StaticDiscoverer {
	eps := make([]registry.Endpoint, 0, len(addrs))
	for _, addr := range addrs {
		eps = append(eps, registry.Endpoint{ID: addr, Addr: addr, Weight: 1})
	}
	return NewStaticDiscoverer(map[string][]registry.Endpoint{service: eps})
}

// Set 替换某个服务的实例列表并通知所有监听者。
func (s *StaticDiscoverer) Set(service string, eps []registry.Endpoint) {
	copied := append([]registry.Endpoint(nil), eps...)
	s.mu.Lock()
	s.services[service] = copied
	watchers := slices.Clone(s.watchers[service])
	s.mu.Unlock()
	for _, w := range watchers {
		w.cb(slices.Clone(copied))
	}
}

// Instances 实现 Discoverer 接口。
func (s *StaticDiscoverer) Instances(service string) []registry.Endpoint {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.services[service])
}

// Subscribe 实现 Discoverer 接口，回调会立即触发一次。
func (s *StaticDiscoverer) Subscribe(service string, onChange func([]registry.Endpoint)) error {
	s.addWatcher(service, &staticWatcher{cb: onChange, legacy: true})
	return nil
}

func (s *StaticDiscoverer) watch(service string, cb func([]registry.Endpoint)) func() {
	w := &staticWatcher{cb: cb}
	s.addWatcher(service, w)
	return func() { s.removeWatcher(service, w) }
}

func (s *StaticDiscoverer) addWatcher(service string, w *staticWatcher) {
	s.mu.Lock()
	s.watchers[service] = append(s.watchers[service], w)
	eps := s.services[service]
	s.mu.Unlock()
	w.cb(slices.Clone(eps))
}

// Unsubscribe 只移除最近一次用 Subscribe 添加的回调。
func (s *StaticDiscoverer) Unsubscribe(service string) {
	s.removeWatcher(service, nil)
}

func (s *StaticDiscoverer) removeWatcher(service string, target *staticWatcher) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ws := s.watchers[service]
	for i := len(ws) - 1; i >= 0; i-- {
		if ws[i] == target || (target == nil && ws[i].legacy) {
			s.watchers[service] = slices.Delete(ws, i, i+1)
			if len(ws) == 1 {
				delete(s.watchers, service)
			}
			return
		}
	}
}
