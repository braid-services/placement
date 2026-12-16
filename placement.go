// Package placement selects a node for a stateless service from proc membership.
package placement

import (
	"errors"
	"math/rand/v2"
	"sync"

	"braid.services/proc"
)

// ErrNoTarget means no eligible member matches the service and track.
var ErrNoTarget = errors.New("placement: no eligible target")

// A Policy chooses among eligible members. Its zero value is [RoundRobin].
type Policy struct {
	powerOfTwo bool
}

// RoundRobin rotates through members in snapshot order, independently per track.
func RoundRobin() Policy { return Policy{} }

// PowerOfTwo samples two distinct members uniformly and chooses the one with
// fewer outstanding [Picker.Acquire] calls on this picker. Ties are random.
// A sole eligible member is always chosen.
func PowerOfTwo() Policy { return Policy{powerOfTwo: true} }

// A Picker routes one service from one caller zone. A Picker is safe for
// concurrent use and must not be copied.
type Picker struct {
	members   func() []proc.Member
	service   string
	localZone string

	mu       sync.Mutex
	next     map[string]int      // round-robin position per track
	inFlight map[proc.NodeID]int // outstanding calls for PowerOfTwo
}

// New returns a picker for service. An empty localZone disables zone preference.
// The last policy supplied wins. The default is [RoundRobin].
// Each selection calls members (normally [proc.Node.Members]) for a local snapshot.
// It must be safe to call concurrently and return one member per node name
// in consistent order.
func New(members func() []proc.Member, service, localZone string, policies ...Policy) *Picker {
	p := &Picker{members: members, service: service, localZone: localZone}
	if len(policies) > 0 && policies[len(policies)-1].powerOfTwo {
		p.inFlight = make(map[proc.NodeID]int)
	} else {
		p.next = make(map[string]int)
	}
	return p
}

// Pick chooses an eligible local member, or any eligible member if none are
// local. It returns [ErrNoTarget] rather than changing tracks. With [PowerOfTwo],
// Pick observes outstanding calls but does not add one. Use [Picker.Acquire]
// for calls whose duration should count towards load.
//
// A member's "service" and "track" must match the nonempty service and track
// exactly. If set, "ready" must be "true" and "draining" must be "false".
// The returned member's metadata is shared and must not be modified.
func (p *Picker) Pick(track string) (proc.Member, error) {
	target, _, err := p.pick(track, false)
	return target, err
}

// Acquire selects a member as [Picker.Pick] does and, with [PowerOfTwo],
// counts the call against that node's name and incarnation until done runs.
// On success, defer done() even if the call may fail or be canceled. Calling
// done more than once has no effect. With [RoundRobin], done is a no-op.
// On error, done is nil.
func (p *Picker) Acquire(track string) (target proc.Member, done func(), err error) {
	return p.pick(track, true)
}

func (p *Picker) pick(track string, reserve bool) (proc.Member, func(), error) {
	targets := p.targets(track)
	if len(targets) == 0 {
		return proc.Member{}, nil, ErrNoTarget
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.next != nil {
		i := p.next[track] % len(targets)
		p.next[track] = i + 1
		return targets[i], func() {}, nil
	}

	target := p.lessLoaded(targets, rand.IntN)
	if !reserve {
		return target, nil, nil
	}
	id := nodeID(target)
	p.inFlight[id]++
	return target, sync.OnceFunc(func() { p.release(id) }), nil
}

func (p *Picker) targets(track string) []proc.Member {
	if p.members == nil || p.service == "" || track == "" {
		return nil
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

	if len(local) > 0 {
		return local
	}
	return fallback
}

func nodeID(m proc.Member) proc.NodeID {
	return proc.NodeID{Name: m.Name, Incarnation: m.Incarnation}
}

// lessLoaded runs under p.mu. The uniformly chosen first member wins ties.
func (p *Picker) lessLoaded(targets []proc.Member, draw func(int) int) proc.Member {
	n := len(targets)
	if n == 1 {
		return targets[0]
	}
	i := draw(n)
	j := draw(n - 1)
	if j >= i {
		j++ // skip i
	}
	a, b := targets[i], targets[j]
	if p.inFlight[nodeID(b)] < p.inFlight[nodeID(a)] {
		return b
	}
	return a
}

func (p *Picker) release(id proc.NodeID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.inFlight[id]--
	if p.inFlight[id] == 0 {
		delete(p.inFlight, id)
	}
}
