package placement

import (
	"maps"
	"sync"
	"testing"

	"braid.services/proc"
)

func TestPowerOfTwoSampling(t *testing.T) {
	members := []proc.Member{{Name: "a"}, {Name: "b"}, {Name: "c"}, {Name: "d"}}
	p := &Picker{inFlight: map[proc.NodeID]int{
		{Name: "b"}: 1, {Name: "c"}: 1, {Name: "d"}: 2,
	}}

	// Enumerate all draws instead of testing probabilities with a random seed.
	wins := make(map[string]int)
	for i := range 4 {
		for j := range 3 {
			got := p.lessLoaded(members, func(n int) int {
				switch n {
				case 4:
					return i
				case 3:
					return j
				default:
					t.Fatalf("unexpected draw bound: %d", n)
					return 0
				}
			})
			wins[got.Name]++
		}
	}

	// a wins every pair it appears in. b and c each beat d and split their tie.
	want := map[string]int{"a": 6, "b": 3, "c": 3}
	if !maps.Equal(wins, want) {
		t.Fatalf("wins = %v, want %v", wins, want)
	}
}

func TestConcurrentAcquire(t *testing.T) {
	labels := map[string]string{"service": "billing", "track": "stable"}
	members := []proc.Member{
		{Name: "a", Incarnation: 1, Metadata: labels},
		{Name: "b", Incarnation: 2, Metadata: labels},
	}
	p := New(func() []proc.Member { return members }, "billing", "", PowerOfTwo())

	// Hold all calls open. With two candidates the counts must stay within one.
	var done [100]func()
	var wg sync.WaitGroup
	for i := range done {
		wg.Go(func() {
			_, release, err := p.Acquire("stable")
			if err != nil {
				t.Error(err)
			}
			done[i] = release
		})
	}
	wg.Wait()
	want := map[proc.NodeID]int{
		{Name: "a", Incarnation: 1}: len(done) / 2,
		{Name: "b", Incarnation: 2}: len(done) / 2,
	}
	if !maps.Equal(p.inFlight, want) {
		t.Fatalf("outstanding calls = %v, want %v", p.inFlight, want)
	}

	// Even after withdrawal, concurrent duplicate completions release exactly once.
	members = nil
	for _, release := range done {
		wg.Go(release)
		wg.Go(release)
	}
	wg.Wait()
	if len(p.inFlight) != 0 {
		t.Fatalf("retained counts after release: %v", p.inFlight)
	}
}
