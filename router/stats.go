package router

import (
	"fmt"

	"mavlink-device-router-service/mtls"
)

// Stats is a concurrent-safe snapshot of router counters.
type Stats struct {
	Connections int
	DMLinks     int
	GCS         int
	Sessions    int
	Drops       uint64
}

// Stats returns live connections, open sessions, and cumulative drops.
func (r *Router) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	var dmLinks, gcs int
	for _, ep := range r.conns {
		switch ep.ident.Role {
		case mtls.RoleDMLink:
			dmLinks++
		case mtls.RoleGCS:
			gcs++
		}
	}
	return Stats{
		Connections: len(r.conns),
		DMLinks:     dmLinks,
		GCS:         gcs,
		Sessions:    len(r.sessions),
		Drops:       r.drops,
	}
}

// FormatStatus renders the operator status line.
func FormatStatus(s Stats) string {
	return fmt.Sprintf("event=status service=router connections=%d sessions=%d drops=%d\n", s.Connections, s.Sessions, s.Drops)
}

func (r *Router) addDrop() {
	r.mu.Lock()
	r.drops++
	r.mu.Unlock()
}
