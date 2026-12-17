package placement_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"braid.services/placement"
	"braid.services/proc"
	"braid.services/proc/proctest"
)

// source is members a test edits, read as a node's are: a fresh slice for
// each snapshot. changed counts the change, as a node's hooks would.
type source struct {
	mu        sync.Mutex
	members   []proc.Member
	snapshots atomic.Int64
	changes   placement.Changes
}

func (s *source) read() []proc.Member {
	s.snapshots.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]proc.Member(nil), s.members...)
}

func (s *source) set(members ...proc.Member) {
	s.mu.Lock()
	s.members = members
	s.mu.Unlock()
}

func (s *source) changed() { s.changes.Hooks().OnMemberUp(proc.Member{}) }

func TestCached(t *testing.T) {
	stable := billing("stable-a", "stable", "a")
	canary := billing("canary-b", "canary", "b")
	s := &source{}
	s.set(stable)
	s.changed()
	p := placement.New(s.read, "billing", "a", placement.Cached(&s.changes))
	pick := func(want string, snapshots int64, tracks ...string) {
		t.Helper()
		got, err := p.Pick(tracks[0], tracks[1:]...)
		if err != nil || got.Name != want || s.snapshots.Load() != snapshots {
			t.Fatalf("Pick(%q) = %q, %v, after %d snapshots; want %q after %d",
				tracks, got.Name, err, s.snapshots.Load(), want, snapshots)
		}
	}

	// One snapshot serves every pick until a change, a track with nobody
	// on it included.
	for range 3 {
		pick("stable-a", 1, "stable")
		pick("stable-a", 1, "canary", "stable")
		if _, err := p.Pick("canary"); !errors.Is(err, placement.ErrNoTarget) || s.snapshots.Load() != 1 {
			t.Fatalf("Pick(canary) = %v after %d snapshots; want ErrNoTarget after 1", err, s.snapshots.Load())
		}
	}

	// A change that is not counted is not seen. Once counted, it is read once.
	s.set(stable, canary)
	pick("stable-a", 1, "canary", "stable")
	s.changed()
	pick("canary-b", 2, "canary", "stable")
	pick("canary-b", 2, "canary")

	// Each hook counts: a label that changes is a member up, one that
	// leaves a member down.
	draining := billing("canary-b", "canary", "b")
	draining.Metadata["draining"] = "true"
	s.set(stable, draining)
	s.changes.Hooks().OnMemberUp(draining)
	pick("stable-a", 3, "canary", "stable")
	s.set(billing("stable-b", "stable", "b"))
	s.changes.Hooks().OnMemberDown(stable)
	pick("stable-b", 4, "stable")

	// Several changes before a pick cost it one snapshot.
	s.set(stable)
	s.changed()
	s.changed()
	pick("stable-a", 5, "stable")
}

// A change that lands while the members are read is read again by the next
// pick, whichever side of it the snapshot fell on.
func TestCachedChangeDuringScan(t *testing.T) {
	old, renewed := billing("old", "stable", "a"), billing("new", "stable", "a")
	for _, before := range []bool{true, false} {
		s := &source{}
		s.changed()
		var calls int
		p := placement.New(func() []proc.Member {
			calls++
			if calls > 1 {
				return []proc.Member{renewed}
			}
			// The first scan has counted the changes already.
			s.changed()
			if before {
				return []proc.Member{renewed}
			}
			return []proc.Member{old}
		}, "billing", "a", placement.Cached(&s.changes))

		first, err := p.Pick("stable")
		if want := map[bool]string{true: "new", false: "old"}[before]; err != nil || first.Name != want {
			t.Fatalf("change before the snapshot %t: first pick = %q, %v; want %q", before, first.Name, err, want)
		}
		for range 2 {
			if got, err := p.Pick("stable"); err != nil || got.Name != "new" || calls != 2 {
				t.Fatalf("change before the snapshot %t: next pick = %q, %v, after %d snapshots; want new after 2",
					before, got.Name, err, calls)
			}
		}
	}
}

func TestCachedConcurrent(t *testing.T) {
	const picks = 100
	s := &source{}
	s.set(billing("a", "stable", "a"), billing("b", "stable", "a"))
	s.changed()
	for _, policy := range []placement.Policy{placement.RoundRobin(), placement.PowerOfTwo()} {
		p := placement.New(s.read, "billing", "a", policy, placement.Cached(&s.changes))
		for round := range 3 {
			before := s.snapshots.Load()
			s.changed()
			var wg sync.WaitGroup
			var failed atomic.Int64
			for range picks {
				wg.Go(func() {
					_, done, err := p.Acquire("stable")
					if err != nil {
						failed.Add(1)
						return
					}
					done()
				})
			}
			wg.Wait()
			if got := s.snapshots.Load() - before; got != 1 || failed.Load() != 0 {
				t.Fatalf("round %d: %d picks at once took %d snapshots and %d failed; want one snapshot", round, picks, got, failed.Load())
			}
		}
	}

	// Picks race with changes: each sees members as of some change.
	p := placement.New(s.read, "billing", "a", placement.Cached(&s.changes))
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range picks {
			s.set(billing("a", "stable", "a"), billing([]string{"b", "c"}[i%2], "stable", "a"))
			s.changed()
		}
	})
	for range 4 {
		wg.Go(func() {
			for range picks {
				if _, err := p.Pick("stable"); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	s.set(billing("last", "stable", "a"))
	s.changed()
	if got, err := p.Pick("stable"); err != nil || got.Name != "last" {
		t.Fatalf("after the last change: got %q, %v; want last", got.Name, err)
	}
}

func TestCachedOptions(t *testing.T) {
	members := []proc.Member{billing("a", "stable", "a")}
	read := func() []proc.Member { return members }

	// A Changes that nothing can count would hide every change.
	func() {
		defer func() {
			if recover() == nil {
				t.Error("New with a Changes whose Hooks were never asked for did not panic")
			}
		}()
		placement.New(read, "billing", "a", placement.Cached(new(placement.Changes)))
	}()

	// Without a Changes, every pick reads the members.
	p := placement.New(read, "billing", "a", placement.Cached(nil))
	members = []proc.Member{billing("b", "stable", "a")}
	if got, err := p.Pick("stable"); err != nil || got.Name != "b" {
		t.Fatalf("Cached(nil): got %q, %v; want b", got.Name, err)
	}

	// A policy and Cached go in either order.
	var changes placement.Changes
	changes.Hooks()
	members = []proc.Member{billing("a", "stable", "a"), billing("b", "stable", "a")}
	p = placement.New(read, "billing", "a", placement.Cached(&changes), placement.PowerOfTwo())
	first, _ := acquire(t, p, "stable")
	second, _ := acquire(t, p, "stable")
	if first.Name == second.Name {
		t.Fatalf("PowerOfTwo after Cached: both calls went to %q", first.Name)
	}
}

// registry is a Membership that reports what a test sends it.
type registry chan proc.MemberEvent

func (r registry) Watch(ctx context.Context) (<-chan proc.MemberEvent, error) {
	out := make(chan proc.MemberEvent)
	go func() {
		defer close(out)
		for {
			select {
			case ev := <-r:
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

// A node that runs the hooks has its pickers see each change as soon as the
// node reports it, and read the members only then.
func TestCachedNode(t *testing.T) {
	reg := make(registry)
	heard := make(chan struct{}, 1)
	tell := func(proc.Member) { heard <- struct{}{} }
	var changes placement.Changes
	c := proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(_ string, cfg *proc.Config) {
		cfg.Membership = reg
		// After placement's own, so that what tell reports is counted.
		cfg.Hooks = []proc.Hooks{changes.Hooks(), {OnMemberUp: tell, OnMemberDown: tell}}
	})}, "web")
	node := c.Node("web")
	var snapshots int
	p := placement.New(func() []proc.Member { snapshots++; return node.Members() }, "billing", "a", placement.Cached(&changes))

	report := func(m proc.Member, up bool) {
		t.Helper()
		select {
		case reg <- proc.MemberEvent{Member: m, Up: up}:
		case <-time.After(10 * time.Second):
			t.Fatal("the node does not read its membership")
		}
		select {
		case <-heard:
		case <-time.After(10 * time.Second):
			t.Fatalf("no hook ran for %v, up %t", m, up)
		}
	}
	pick := func(want string) {
		t.Helper()
		for range 2 {
			before := snapshots
			got, err := p.Pick("canary", "stable")
			if want == "" && errors.Is(err, placement.ErrNoTarget) {
				continue
			}
			if err != nil || got.Name != want {
				t.Fatalf("Pick(canary, stable) = %q, %v; want %q", got.Name, err, want)
			}
			if before > 0 && snapshots > before+1 {
				t.Fatalf("a pick took %d snapshots", snapshots-before)
			}
		}
	}

	pick("")
	stable, canary := billing("east-1", "stable", "a"), billing("west-2", "canary", "b")
	report(stable, true)
	pick("east-1")
	report(canary, true)
	pick("west-2")
	draining := billing("west-2", "canary", "b")
	draining.Metadata["draining"] = "true"
	report(draining, true)
	pick("east-1")
	report(canary, true)
	pick("west-2")
	report(canary, false)
	pick("east-1")
	report(stable, false)
	pick("")
	if snapshots != 7 {
		t.Fatalf("7 scans, one before any member and one for each of 6 changes, took %d snapshots", snapshots)
	}
}
