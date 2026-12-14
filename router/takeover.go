package router

import (
	"strconv"
	"time"
)

// A new connection replaces an older one of the same identity. That is right
// for a device that reconnects over a dead link, but two machines installed
// with the same identity do it to each other without end, and from the outside
// it only looks like a link that keeps dropping. Replacing a connection that
// was still talking is the tell: a device that lost its link has been silent
// for longer than takeoverLive before it comes back.
const (
	// The clients send HEALTH every 2 s and give up after 7 s of silence.
	takeoverLive   = 5 * time.Second
	takeoverWindow = time.Minute
	takeoverLimit  = 3
)

type takeovers struct {
	since    time.Time
	count    int
	reported bool
}

// noteTakeoverLocked counts a replaced connection and reports once per window
// when the same identity keeps being taken over while it is alive.
func (r *Router) noteTakeoverLocked(old *endpoint, now time.Time) {
	if now.Sub(time.Unix(0, old.lastSeen.Load())) > takeoverLive {
		return
	}
	id := old.ident.ID
	t := r.takeovers[id]
	if t == nil || now.Sub(t.since) > takeoverWindow {
		t = &takeovers{since: now}
		r.takeovers[id] = t
	}
	t.count++
	if t.count < takeoverLimit || t.reported {
		return
	}
	t.reported = true
	r.log.event("event", "duplicate_identity", "id", id, "role", old.ident.Role,
		"takeovers", strconv.Itoa(t.count),
		"window_seconds", strconv.Itoa(int(now.Sub(t.since)/time.Second)+1),
		"hint", strconv.Quote("more than one machine is connecting with this identity"))
}
