package server

import (
	"fmt"
	"log/slog"
)

func sprintf(format string, args ...any) string {
	if len(args) == 0 {
		return format
	}
	return fmt.Sprintf(format, args...)
}

// slogGnetLogger 把 slog 适配成 gnet 所需的日志接口。
type slogGnetLogger struct {
	l *slog.Logger
}

func (s slogGnetLogger) Debugf(format string, args ...any) {
	s.l.Debug(sprintf(format, args...))
}

func (s slogGnetLogger) Infof(format string, args ...any) {
	s.l.Info(sprintf(format, args...))
}

func (s slogGnetLogger) Warnf(format string, args ...any) {
	s.l.Warn(sprintf(format, args...))
}

func (s slogGnetLogger) Errorf(format string, args ...any) {
	s.l.Error(sprintf(format, args...))
}

func (s slogGnetLogger) Fatalf(format string, args ...any) {
	s.l.Error(sprintf(format, args...))
}
