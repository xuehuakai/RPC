package client

import (
	"errors"

	"example.com/distributed-rpc/rpc/protocol"
)

// 本地产生的错误。它们从不复用远端的状态码，所以调用方始终能区分
// “节点拒绝”和“根本没连上节点”。
var (
	// ErrNoAvailableNode 表示服务发现没有返回可用实例。
	ErrNoAvailableNode = errors.New("rpc: no available node")
	// ErrClientClosed 表示客户端已关闭。
	ErrClientClosed = errors.New("rpc: client closed")
	// ErrBreakerOpen 表示所有候选节点都处于熔断状态。
	ErrBreakerOpen = errors.New("rpc: node circuit breaker is open")
	// ErrInvalidResponse 表示响应报文无法解码。
	ErrInvalidResponse = errors.New("rpc: invalid response")
	// ErrInvalidArgument 表示调用缺少服务名或方法名。
	ErrInvalidArgument = errors.New("rpc: invalid argument")
)

// errIdleReclaimed 与 errProbeFailed 说明客户端主动丢弃连接的原因。
var (
	errIdleReclaimed = errors.New("rpc: connection reclaimed after idling")
	errProbeFailed   = errors.New("rpc: connection failed two consecutive probes")
)

// EndpointError 在传输层错误上附带节点地址。
type EndpointError struct {
	Addr string
	Err  error
}

func (e *EndpointError) Error() string {
	if e.Addr == "" {
		return "rpc: " + e.Err.Error()
	}
	return "rpc: " + e.Addr + ": " + e.Err.Error()
}

// Unwrap 暴露底层传输错误，供 errors.Is / errors.As 使用。
func (e *EndpointError) Unwrap() error { return e.Err }

// Status 把调用错误转成对应的线上状态码；nil 返回 OK，未知的本地错误返回 INTERNAL。
func Status(err error) protocol.Code {
	if err == nil {
		return protocol.CodeOK
	}
	var pe *protocol.Error
	if errors.As(err, &pe) {
		return pe.Code
	}
	return protocol.CodeInternal
}

// IsRetryable 判断 err 是否属于可恢复的传输层错误、
// 幂等调用可以再重试一次。业务错误永远不重试。
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	var pe *protocol.Error
	if errors.As(err, &pe) {
		return pe.Code == protocol.CodeOverloaded
	}
	var ee *EndpointError
	if errors.As(err, &ee) {
		switch {
		case errors.Is(ee.Err, ErrBreakerOpen),
			errors.Is(ee.Err, ErrPoolBusy),
			errors.Is(ee.Err, ErrPoolClosed):
			return false
		}
		return true
	}
	return false
}
