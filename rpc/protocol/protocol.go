// Package protocol 实现 RPC 客户端与服务端之间的“定长头 + 变长体”线格式，
// 以及框架级状态码。
//
//	+--------+---------+------+-----------+------------+
//	| 魔数   | 版本    | 类型 | 请求 ID   | 体长度     |
//	| 2 字节 | 1 字节  | 1 B  | 8 字节    | 4 字节     |
//	+--------+---------+------+-----------+------------+
//
// 所有多字节整数均为大端序。体长度从不算上头部的长度。
package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	// Magic 标识属于本框架的帧。
	Magic uint16 = 0xCAFE
	// Version 是本实现唯一支持的协议版本。
	Version byte = 1
	// HeaderSize 是帧头部的固定字节数。
	HeaderSize = 16
	// MaxBodySize 把单帧体长度限制在 1 MiB 以内。
	MaxBodySize = 1 << 20
)

// Type 是帧类型。
type Type uint8

const (
	// TypeRequest 承载序列化后的 rpc.Request。
	TypeRequest Type = 1
	// TypeResponse 承载序列化后的 rpc.Response。
	TypeResponse Type = 2
	// TypePing 是空体心跳探测。
	TypePing Type = 3
	// TypePong 以空体应答 ping。
	TypePong Type = 4
)

func (t Type) String() string {
	switch t {
	case TypeRequest:
		return "request"
	case TypeResponse:
		return "response"
	case TypePing:
		return "ping"
	case TypePong:
		return "pong"
	default:
		return fmt.Sprintf("type(%d)", uint8(t))
	}
}

// Valid 判断 t 是否为已知帧类型。
func (t Type) Valid() bool {
	return t >= TypeRequest && t <= TypePong
}

// ErrShortBuffer 表示缓冲区里还没有完整的头部。
var ErrShortBuffer = errors.New("protocol: short buffer")

// 协议级违规。任一项出现都会让连接直接作废。
var (
	ErrBadMagic      = errors.New("protocol: bad magic")
	ErrBadVersion    = errors.New("protocol: unsupported version")
	ErrBadType       = errors.New("protocol: unknown frame type")
	ErrBodyTooLarge  = errors.New("protocol: body exceeds limit")
	ErrZeroRequestID = errors.New("protocol: request id is zero")
)

// Header 是解码后的帧头固定部分。
type Header struct {
	Type       Type
	RequestID  uint64 //请求的ID
	BodyLength uint32
}

// Validate 按协议约定校验头部各字段。
func (h Header) Validate() error {
	if !h.Type.Valid() {
		return ErrBadType
	}
	if h.RequestID == 0 {
		return ErrZeroRequestID
	}
	if h.BodyLength > MaxBodySize {
		return ErrBodyTooLarge
	}
	if h.Type == TypePing || h.Type == TypePong {
		if h.BodyLength != 0 {
			return fmt.Errorf("protocol: heartbeat frame carries %d body bytes", h.BodyLength)
		}
	}
	return nil
}

// AppendTo 把编码后的头部追加到 dst，返回扩展后的切片。
func (h Header) AppendTo(dst []byte) []byte {
	var hdr [HeaderSize]byte //帧头长度固定
	binary.BigEndian.PutUint16(hdr[0:2], Magic)
	hdr[2] = Version
	hdr[3] = byte(h.Type)
	binary.BigEndian.PutUint64(hdr[4:12], h.RequestID)
	binary.BigEndian.PutUint32(hdr[12:16], h.BodyLength)
	return append(dst, hdr[:]...)
}

// ParseHeader 解码恰好 HeaderSize 个字节。
func ParseHeader(b []byte) (Header, error) {
	if len(b) < HeaderSize {
		return Header{}, ErrShortBuffer
	}
	if magic := binary.BigEndian.Uint16(b[0:2]); magic != Magic {
		return Header{}, fmt.Errorf("%w: 0x%04x", ErrBadMagic, magic)
	}
	if v := b[2]; v != Version {
		return Header{}, fmt.Errorf("%w: %d", ErrBadVersion, v)
	}
	h := Header{
		Type:       Type(b[3]),
		RequestID:  binary.BigEndian.Uint64(b[4:12]),
		BodyLength: binary.BigEndian.Uint32(b[12:16]),
	}
	if err := h.Validate(); err != nil {
		return Header{}, err
	}
	return h, nil
}

// EncodeFrame 一次分配就构造出完整的帧（头部 + 体）。
func EncodeFrame(t Type, requestID uint64, body []byte) []byte {
	frame := make([]byte, HeaderSize+len(body))
	Header{Type: t, RequestID: requestID, BodyLength: uint32(len(body))}.AppendTo(frame[:0])
	copy(frame[HeaderSize:], body)
	return frame
}

// WriteFrame 把完整帧写入 w，并处理短写。
func WriteFrame(w io.Writer, t Type, requestID uint64, body []byte) error {
	if len(body) > MaxBodySize {
		return ErrBodyTooLarge
	}
	h := Header{Type: t, RequestID: requestID, BodyLength: uint32(len(body))}
	if err := h.Validate(); err != nil {
		return err
	}
	return writeFull(w, EncodeFrame(t, requestID, body))
}

// writeFull 要么写满整个缓冲区，要么返回错误。
func writeFull(w io.Writer, buf []byte) error {
	for len(buf) > 0 {
		n, err := w.Write(buf)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		buf = buf[n:]
	}
	return nil
}

// ReadFrame 从 r 读出一个完整帧
func ReadFrame(r io.Reader) (Header, []byte, error) {
	var raw [HeaderSize]byte
	if _, err := io.ReadFull(r, raw[:]); err != nil {
		return Header{}, nil, err
	}
	h, err := ParseHeader(raw[:])
	if err != nil {
		return Header{}, nil, err
	}
	if h.BodyLength == 0 {
		return h, nil, nil
	}
	body := make([]byte, h.BodyLength)
	if _, err := io.ReadFull(r, body); err != nil {
		return Header{}, nil, err
	}
	return h, body, nil
}

// 客户端与服务端共用的状态码，随 rpc.Response.code 传输，
// 绝不与本地生成的客户端错误混用。
type Code int32

const (
	CodeOK               Code = 0
	CodeBadRequest       Code = 1
	CodeMethodNotFound   Code = 2
	CodeInternal         Code = 3
	CodeDeadlineExceeded Code = 4
	CodeOverloaded       Code = 5
	CodeBusinessError    Code = 6
)

func (c Code) String() string {
	switch c {
	case CodeOK:
		return "OK"
	case CodeBadRequest:
		return "BAD_REQUEST"
	case CodeMethodNotFound:
		return "METHOD_NOT_FOUND"
	case CodeInternal:
		return "INTERNAL"
	case CodeDeadlineExceeded:
		return "DEADLINE_EXCEEDED"
	case CodeOverloaded:
		return "OVERLOADED"
	case CodeBusinessError:
		return "BUSINESS_ERROR"
	default:
		return fmt.Sprintf("CODE(%d)", int32(c))
	}
}

// Error 是服务端返回的远端错误。处理器可以返回 *Error 来指定状态码，
// 其它任何错误一律归为 INTERNAL。
type Error struct {
	Code    Code
	Message string
}

func (e *Error) Error() string {
	if e.Message == "" {
		return "rpc: " + e.Code.String()
	}
	return "rpc: " + e.Code.String() + ": " + e.Message
}

// NewError 用给定状态码与格式化消息构造远端错误。
func NewError(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// CodeOf 取出远端错误的状态码。非 nil 但不是 *Error 的错误按 INTERNAL 处理；
// nil 映射为 OK。
func CodeOf(err error) Code {
	if err == nil {
		return CodeOK
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return CodeInternal
}
