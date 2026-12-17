package placement_test

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"

	"braid.services/placement"
	"braid.services/proc"
)

// cluster is n members read as proc.Node.Members reads its own: under a
// read lock, sorted by name into a fresh slice. A quarter run billing, a
// fifth of those as the canary, over three zones.
type cluster struct {
	mu      sync.RWMutex
	members map[string]proc.Member
}

func newCluster(n int) *cluster {
	c := &cluster{members: make(map[string]proc.Member, n)}
	for i := range n {
		service, track := "other", "stable"
		if i%4 == 0 {
			service = "billing"
			if i%20 == 0 {
				track = "canary"
			}
		}
		name := fmt.Sprintf("node-%03d", i)
		c.members[name] = proc.Member{Name: name, Incarnation: 1, Metadata: map[string]string{
			"service": service, "track": track, "zone": fmt.Sprintf("zone-%d", i%3), "ready": "true", "version": "2.1.0",
		}}
	}
	return c
}

func (c *cluster) read() []proc.Member {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return slices.SortedFunc(maps.Values(c.members), func(a, b proc.Member) int { return cmp.Compare(a.Name, b.Name) })
}

func BenchmarkAcquire(b *testing.B) {
	for _, nodes := range []int{5, 20, 100, 500} {
		for _, policy := range []struct {
			name string
			placement.Policy
		}{{"round-robin", placement.RoundRobin()}, {"power-of-two", placement.PowerOfTwo()}} {
			for _, cached := range []bool{false, true} {
				c := newCluster(nodes)
				var changes placement.Changes
				options := []placement.Option{policy.Policy}
				name := fmt.Sprintf("nodes=%d/%s/scanned", nodes, policy.name)
				if cached {
					changes.Hooks()
					options = append(options, placement.Cached(&changes))
					name = fmt.Sprintf("nodes=%d/%s/cached", nodes, policy.name)
				}
				p := placement.New(c.read, "billing", "zone-0", options...)
				acquire := func() {
					_, done, err := p.Acquire("stable")
					if err != nil {
						b.Fatal(err)
					}
					done()
				}
				b.Run(name, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						acquire()
					}
				})
				b.Run(name+"/parallel", func(b *testing.B) {
					b.ReportAllocs()
					b.RunParallel(func(pb *testing.PB) {
						for pb.Next() {
							acquire()
						}
					})
				})
			}
		}
	}
}
