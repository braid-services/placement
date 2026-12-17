// Package placement selects a node for a stateless service from proc membership.
package placement

import (
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"

	"braid.services/proc"
)

// ErrNoTarget means no eligible member matches the service and any of the
// tracks asked for.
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

func (pol Policy) apply(p *Picker) { p.powerOfTwo = pol.powerOfTwo }

// An Option configures a picker made by [New]: a [Policy] or [Cached].
type Option interface{ apply(*Picker) }

// Changes counts the changes to a node's members, so that pickers made with
// [Cached] scan the members once per change. Give [Changes.Hooks] to the
// node. The zero value is ready to use. A Changes must not be copied.
type Changes struct {
	n      atomic.Uint64
	hooked atomic.Bool
}

// Hooks returns the hooks that count the node's member changes, for
// [proc.Config].Hooks. proc runs them once [proc.Node.Members] shows the
// change. A source other than a node runs either hook itself, after each
// change to what it returns.
func (c *Changes) Hooks() proc.Hooks {
	c.hooked.Store(true)
	changed := func(proc.Member) { c.n.Add(1) }
	return proc.Hooks{OnMemberUp: changed, OnMemberDown: changed}
}

type cached struct{ changes *Changes }

func (c cached) apply(p *Picker) { p.changes = c.changes }

// Cached has a picker keep the eligible members of each track and read the
// members again only once changes has counted a change. A pick then costs
// the same whatever the size of the cluster. changes must count the changes
// of the picker's own source: [New] panics if its [Changes.Hooks] were never
// asked for, since such a picker would never see a change. A nil changes
// caches nothing.
func Cached(changes *Changes) Option { return cached{changes} }

// A Picker routes one service from one caller zone. A Picker is safe for
// concurrent use and must not be copied.
type Picker struct {
	members    func() []proc.Member
	service    string
	localZone  string
	powerOfTwo bool
	changes    *Changes // nil: scan the members in every pick

	scanning sync.Mutex // one scan per change
	scanned  atomic.Pointer[scan]

	mu       sync.Mutex
	next     map[string]int      // round-robin position per track
	inFlight map[proc.NodeID]int // outstanding calls for PowerOfTwo
}

// scan is the tracks of the service with a member to choose, as of change
// number at.
type scan struct {
	at     uint64
	tracks []group
}

// group is the members of one track that may take work.
type group struct {
	track         string
	local, remote []proc.Member
}

// on returns the members to choose among on track: the local ones if there
// are any, else all of them. A service's tracks are few, so a search through
// them beats a map.
func on(tracks []group, track string) []proc.Member {
	for i := range tracks {
		if tracks[i].track != track {
			continue
		}
		if len(tracks[i].local) > 0 {
			return tracks[i].local
		}
		return tracks[i].remote
	}
	return nil
}

// New returns a picker for service. An empty localZone disables zone preference.
// The last policy supplied wins. The default is [RoundRobin].
// Each selection calls members (normally [proc.Node.Members]) for a local
// snapshot, or with [Cached] the first selection after each change does.
// It must be safe to call concurrently and return one member per node name
// in consistent order.
func New(members func() []proc.Member, service, localZone string, options ...Option) *Picker {
	p := &Picker{members: members, service: service, localZone: localZone}
	for _, o := range options {
		o.apply(p)
	}
	if p.changes != nil && !p.changes.hooked.Load() {
		panic("placement: Cached with a Changes whose Hooks no node was given")
	}
	if p.powerOfTwo {
		p.inFlight = make(map[proc.NodeID]int)
	} else {
		p.next = make(map[string]int)
	}
	return p
}

// Pick chooses an eligible member on track: a local one, or any eligible one
// if none are local. If track has no eligible member, Pick tries each of
// fallbacks in order, all on the same snapshot. It returns [ErrNoTarget] if
// none of them has one, so without fallbacks it never changes tracks. Any
// eligible member on an earlier track wins over a local one on a later track.
// The returned member's "track" says which was chosen.
//
// With [PowerOfTwo], Pick observes outstanding calls but does not add one.
// Use [Picker.Acquire] for calls whose duration should count towards load.
//
// A member's "service" and "track" must match the nonempty service and track
// exactly. If set, "ready" must be "true" and "draining" must be "false".
// The returned member's metadata is shared and must not be modified.
func (p *Picker) Pick(track string, fallbacks ...string) (proc.Member, error) {
	target, _, err := p.pick(track, fallbacks, false)
	return target, err
}

// Acquire selects a member as [Picker.Pick] does and, with [PowerOfTwo],
// counts the call against that node's name and incarnation until done runs.
// On success, defer done() even if the call may fail or be canceled. Calling
// done more than once has no effect. With [RoundRobin], done is a no-op.
// On error, done is nil.
func (p *Picker) Acquire(track string, fallbacks ...string) (target proc.Member, done func(), err error) {
	return p.pick(track, fallbacks, true)
}

func (p *Picker) pick(track string, fallbacks []string, reserve bool) (proc.Member, func(), error) {
	targets, track := p.targets(track, fallbacks)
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

// targets returns the members to choose among and their track: the first of
// track and fallbacks with an eligible member in one snapshot.
func (p *Picker) targets(track string, fallbacks []string) ([]proc.Member, string) {
	if p.members == nil || p.service == "" || track == "" && len(fallbacks) == 0 {
		return nil, ""
	}
	var tracks []group
	if p.changes == nil {
		// Only the tracks asked for, on the stack if there are few.
		var few [2]group
		tracks = append(few[:0], group{track: track})
		for _, track := range fallbacks {
			tracks = append(tracks, group{track: track})
		}
		tracks = p.scan(tracks, false)
	} else {
		tracks = p.cached()
	}
	if targets := on(tracks, track); len(targets) > 0 {
		return targets, track
	}
	for _, track := range fallbacks {
		if targets := on(tracks, track); len(targets) > 0 {
			return targets, track
		}
	}
	return nil, ""
}

// cached returns the last scan, or a new one if the members have changed
// since. Its slices are shared between picks and never modified.
func (p *Picker) cached() []group {
	if s := p.scanned.Load(); s != nil && s.at == p.changes.n.Load() {
		return s.tracks
	}
	p.scanning.Lock()
	defer p.scanning.Unlock()
	// Count before reading: a change that lands in between is scanned, then
	// scanned again by the next pick, and never missed.
	at := p.changes.n.Load()
	if s := p.scanned.Load(); s != nil && s.at == at {
		return s.tracks
	}
	s := &scan{at: at, tracks: p.scan(nil, true)}
	p.scanned.Store(s)
	return s.tracks
}

// scan reads the members and adds those that may take work for the service
// to the group of their track. With every set it adds a group for each track
// it meets, and otherwise leaves out the members of a track not in tracks.
func (p *Picker) scan(tracks []group, every bool) []group {
	for _, m := range p.members() {
		labels := m.Metadata
		if m.Name == "" || labels["service"] != p.service {
			continue
		}
		track := labels["track"]
		if track == "" {
			continue
		}
		if ready, ok := labels["ready"]; ok && ready != "true" {
			continue
		}
		if draining, ok := labels["draining"]; ok && draining != "false" {
			continue
		}
		i := 0
		for i < len(tracks) && tracks[i].track != track {
			i++
		}
		if i == len(tracks) {
			if !every {
				continue
			}
			tracks = append(tracks, group{track: track})
		}
		if p.localZone != "" && labels["zone"] == p.localZone {
			tracks[i].local = append(tracks[i].local, m)
		} else {
			tracks[i].remote = append(tracks[i].remote, m)
		}
	}
	return tracks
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
