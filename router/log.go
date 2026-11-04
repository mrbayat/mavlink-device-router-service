package router

import (
	"io"
	"strconv"
	"strings"
	"sync"

	"mavlink-device-router-service/internal/presence"
)

type logger struct {
	mu sync.Mutex
	w  io.Writer
}

// WithLog sets the event writer. Without it the router stays silent.
func WithLog(w io.Writer) Option {
	return func(r *Router) { r.log.w = w }
}

// WithPresence attaches the presence hook used after policy-validated HELLO.
func WithPresence(p presence.Hook) Option {
	return func(r *Router) { r.presence = p }
}

func (l *logger) event(kv ...string) {
	if l == nil || l.w == nil || len(kv) < 2 || len(kv)%2 != 0 {
		return
	}
	var b strings.Builder
	for i := 0; i < len(kv); i += 2 {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(kv[i])
		b.WriteByte('=')
		b.WriteString(kv[i+1])
	}
	b.WriteByte('\n')
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _ = io.WriteString(l.w, b.String())
}

func formatUint(n uint32) string {
	return strconv.FormatUint(uint64(n), 10)
}
