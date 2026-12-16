// Package placement selects a node for a stateless service from proc membership.
package placement

import (
	"errors"
	"sync"

	"braid.services/proc"
)

// ErrNoTarget means no eligible member matches the service and track.
var ErrNoTarget = errors.New("placement: no eligible target")

// A Picker routes one service from one caller zone. A Picker is safe for
// concurrent use and must not be copied.
type Picker struct {
	members   func() []proc.Member
	service   string
	localZone string

	mu   sync.Mutex
	next map[string]int // round-robin position per track
}

// New returns a picker for service. An empty localZone disables zone preference.
// Each pick calls members (normally [proc.Node.Members]) for a local snapshot.
// It must be safe to call concurrently and return members in consistent order.
func New(members func() []proc.Member, service, localZone string) *Picker {
	return &Picker{
		members:   members,
		service:   service,
		localZone: localZone,
		next:      make(map[string]int),
	}
}

// Pick rotates among eligible members in the local zone, or all eligible
// members if none are local. It returns [ErrNoTarget] rather than changing tracks.
//
// A member's "service" and "track" must match the nonempty service and track
// exactly. If set, "ready" must be "true" and "draining" must be "false".
// The returned member's metadata is shared and must not be modified.
func (p *Picker) Pick(track string) (proc.Member, error) {
	if p.members == nil || p.service == "" || track == "" {
		return proc.Member{}, ErrNoTarget
	}

	var local, fallback []proc.Member
	for _, m := range p.members() {
		labels := m.Metadata
		if m.Name == "" || labels["service"] != p.service || labels["track"] != track {
			continue
		}
		if ready, ok := labels["ready"]; ok && ready != "true" {
			continue
		}
		if draining, ok := labels["draining"]; ok && draining != "false" {
			continue
		}
		if p.localZone != "" && labels["zone"] == p.localZone {
			local = append(local, m)
		} else {
			fallback = append(fallback, m)
		}
	}

	targets := local
	if len(targets) == 0 {
		targets = fallback
	}
	if len(targets) == 0 {
		return proc.Member{}, ErrNoTarget
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	i := p.next[track] % len(targets)
	p.next[track] = i + 1
	return targets[i], nil
}
