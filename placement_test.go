package placement_test

import (
	"errors"
	"maps"
	"sync"
	"sync/atomic"
	"testing"

	"braid.services/placement"
	"braid.services/proc"
)

func billing(name, track, zone string) proc.Member {
	return proc.Member{Name: name, Metadata: map[string]string{
		"service": "billing",
		"track":   track,
		"zone":    zone,
	}}
}

func TestPick(t *testing.T) {
	members := []proc.Member{
		{Name: "accounts", Metadata: map[string]string{"service": "accounts", "track": "canary", "zone": "a"}},
		billing("canary-b", "canary", "b"),
		billing("canary-c", "canary", "c"),
		billing("stable-a1", "stable", "a"),
		billing("stable-a2", "stable", "a"),
		billing("stable-b", "stable", "b"),
		{Name: "unplaced", Metadata: map[string]string{"service": "billing", "track": "stable"}},
	}
	source := func() []proc.Member { return members }
	p := placement.New(source, "billing", "a")
	for _, tt := range []struct{ track, want string }{
		{"stable", "stable-a1"},
		{"canary", "canary-b"},
		{"stable", "stable-a2"},
		{"canary", "canary-c"},
		{"stable", "stable-a1"},
		{"canary", "canary-b"},
	} {
		got, err := p.Pick(tt.track)
		if err != nil || got.Name != tt.want {
			t.Fatalf("Pick(%q) = %q, %v; want %q", tt.track, got.Name, err, tt.want)
		}
	}

	// Without a known local match, even a member with no zone participates.
	for _, zone := range []string{"", "d"} {
		p := placement.New(source, "billing", zone)
		for _, want := range []string{"stable-a1", "stable-a2", "stable-b", "unplaced"} {
			got, err := p.Pick("stable")
			if err != nil || got.Name != want {
				t.Fatalf("zone %q: Pick(stable) = %q, %v; want %q", zone, got.Name, err, want)
			}
		}
	}
}

func TestNoMembership(t *testing.T) {
	node, err := proc.NewNode(proc.Config{Name: "checkout"})
	if err != nil {
		t.Fatal(err)
	}
	p := placement.New(node.Members, "billing", "a")
	if _, err := p.Pick("stable"); !errors.Is(err, placement.ErrNoTarget) {
		t.Errorf("Pick without membership: %v, want ErrNoTarget", err)
	}
	if err := node.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestNoTarget(t *testing.T) {
	members := []proc.Member{
		{Name: "bare"},
		{Name: "missing-service", Metadata: map[string]string{"track": "canary"}},
		{Name: "missing-track", Metadata: map[string]string{"service": "billing"}},
		billing("", "canary", "a"),
		billing("stable", "stable", "a"),
	}
	source := func() []proc.Member { return members }
	for _, tt := range []struct{ service, track string }{
		{"billing", "canary"},
		{"billing", ""},
		{"", "canary"},
		{"billing", "Stable"},
		{"other", "stable"},
	} {
		p := placement.New(source, tt.service, "a")
		if got, err := p.Pick(tt.track); !errors.Is(err, placement.ErrNoTarget) || got.Name != "" {
			t.Errorf("service %q: Pick(%q) = %q, %v; want ErrNoTarget", tt.service, tt.track, got.Name, err)
		}
	}
}

func TestFallback(t *testing.T) {
	canary := billing("canary-b", "canary", "b")
	members := []proc.Member{canary, billing("stable-a1", "stable", "a"), billing("stable-a2", "stable", "a")}
	var snapshots int
	p := placement.New(func() []proc.Member { snapshots++; return members }, "billing", "a")
	pick := func(want string, tracks ...string) {
		t.Helper()
		before := snapshots
		got, err := p.Pick(tracks[0], tracks[1:]...)
		if err != nil || got.Name != want || snapshots != before+1 {
			t.Fatalf("Pick(%q) = %q, %v, in %d snapshots; want %q in one", tracks, got.Name, err, snapshots-before, want)
		}
	}

	// A remote canary wins over the local members of a later track.
	pick("canary-b", "canary", "stable")
	pick("canary-b", "beta", "canary", "stable")

	// Tracks with nobody eligible are passed over, and so are empty ones.
	// What falls back to stable shares its rotation.
	draining := billing("canary-b", "canary", "b")
	draining.Metadata["draining"] = "true"
	for _, canary := range [][]proc.Member{{draining}, nil} {
		members = append(canary, members[len(members)-2:]...)
		pick("stable-a1", "canary", "stable")
		pick("stable-a2", "stable")
		pick("stable-a1", "", "beta", "stable", "canary")
		pick("stable-a2", "canary", "stable", "stable")
	}
	// The member says which track was chosen.
	if got, err := p.Pick("canary", "stable"); err != nil || got.Metadata["track"] != "stable" {
		t.Fatalf("Pick(canary, stable) is on %q, %v; want stable", got.Metadata["track"], err)
	}

	for _, tracks := range [][]string{{"canary"}, {"canary", "beta"}, {"", ""}} {
		if got, err := p.Pick(tracks[0], tracks[1:]...); !errors.Is(err, placement.ErrNoTarget) || got.Name != "" {
			t.Errorf("Pick(%q) = %q, %v; want ErrNoTarget", tracks, got.Name, err)
		}
	}
}

func TestAcquireFallback(t *testing.T) {
	members := []proc.Member{billing("a", "stable", "a"), billing("b", "stable", "a")}
	p := placement.New(func() []proc.Member { return members }, "billing", "a", placement.PowerOfTwo())

	// A call that fell back counts against the node that took it.
	first, done := acquire(t, p, "canary", "stable")
	if got, err := p.Pick("stable"); err != nil || got.Name == first.Name {
		t.Fatalf("Pick(stable) = %q, %v; want the other of %q", got.Name, err, first.Name)
	}
	done()
	if got, done, err := p.Acquire("canary", "beta"); !errors.Is(err, placement.ErrNoTarget) || done != nil || got.Name != "" {
		t.Fatalf("no track: got %q, done nil = %t, err = %v; want no target", got.Name, done == nil, err)
	}
}

func TestMembershipChanges(t *testing.T) {
	local := billing("local", "canary", "a")
	remote := billing("remote", "canary", "b")
	members := []proc.Member{local, remote}
	p := placement.New(func() []proc.Member { return members }, "billing", "a")

	check := func(want proc.Member) {
		t.Helper()
		got, err := p.Pick("canary")
		if err != nil || got.Name != want.Name || got.Incarnation != want.Incarnation || !maps.Equal(got.Metadata, want.Metadata) {
			t.Fatalf("Pick(canary) = %v, %v; want %v", got, err, want)
		}
	}
	check(local)
	for _, label := range []struct{ key, value string }{
		{"draining", "true"},
		{"ready", "false"},
		{"draining", "invalid"},
		{"ready", "invalid"},
	} {
		excluded := billing("local", "canary", "a")
		excluded.Metadata[label.key] = label.value
		members = []proc.Member{excluded, remote}
		check(remote)

		members = []proc.Member{excluded}
		if _, err := p.Pick("canary"); !errors.Is(err, placement.ErrNoTarget) {
			t.Fatalf("only member has %s=%s: %v, want ErrNoTarget", label.key, label.value, err)
		}
	}

	restarted := billing("local", "canary", "a")
	restarted.Incarnation = 2
	restarted.Metadata["version"] = "2.1.0"
	restarted.Metadata["ready"] = "true"
	restarted.Metadata["draining"] = "false"
	members = []proc.Member{restarted, remote}
	check(restarted)
}

func acquire(t *testing.T, p *placement.Picker, track string, fallbacks ...string) (proc.Member, func()) {
	t.Helper()
	got, done, err := p.Acquire(track, fallbacks...)
	if err != nil || done == nil {
		t.Fatalf("Acquire(%q): err = %v, done nil = %t", track, err, done == nil)
	}
	t.Cleanup(done)
	return got, done
}

func TestAcquireRoundRobin(t *testing.T) {
	members := []proc.Member{billing("a", "stable", "a"), billing("b", "stable", "a")}
	p := placement.New(func() []proc.Member { return members }, "billing", "a", placement.RoundRobin())
	first, done := acquire(t, p, "stable")
	done()
	second, err := p.Pick("stable")
	if err != nil || first.Name != "a" || second.Name != "b" {
		t.Fatalf("Acquire then Pick = %q, %q, %v; want a then b", first.Name, second.Name, err)
	}
}

func TestPowerOfTwoEligibility(t *testing.T) {
	local := billing("local", "canary", "a")
	stable := billing("stable", "stable", "a")
	remote := billing("remote", "canary", "b")
	members := []proc.Member{local, stable, remote}
	p := placement.New(func() []proc.Member { return members }, "billing", "a", placement.PowerOfTwo())

	// A busy local canary still wins over an idle remote or another track.
	for range 2 {
		if got, _ := acquire(t, p, "canary"); got.Name != "local" {
			t.Fatalf("Acquire(canary) = %q, want local", got.Name)
		}
	}
	draining := billing("local", "canary", "a")
	draining.Metadata["draining"] = "true"
	members = []proc.Member{draining, stable, remote}
	if got, _ := acquire(t, p, "canary"); got.Name != "remote" {
		t.Fatalf("while draining: got %q, want remote", got.Name)
	}
	members = []proc.Member{draining, stable}
	if got, done, err := p.Acquire("canary"); !errors.Is(err, placement.ErrNoTarget) || done != nil || got.Name != "" {
		t.Fatalf("no canary: got %q, done nil = %t, err = %v; want no target", got.Name, done == nil, err)
	}
}

func TestPowerOfTwoLoad(t *testing.T) {
	members := []proc.Member{billing("a", "stable", "a"), billing("b", "stable", "a")}
	p := placement.New(func() []proc.Member { return members }, "billing", "a", placement.PowerOfTwo())
	first, done := acquire(t, p, "stable")
	second, _ := acquire(t, p, "stable")
	if first.Name == second.Name {
		t.Fatalf("both calls went to %q", first.Name)
	}
	done()

	// Pick observes the outstanding call without adding one of its own.
	for range 4 {
		if got, err := p.Pick("stable"); err != nil || got.Name != first.Name {
			t.Fatalf("Pick after release = %q, %v; want %q", got.Name, err, first.Name)
		}
	}
}

func TestPowerOfTwoRestart(t *testing.T) {
	a := billing("a", "stable", "a")
	a.Incarnation = 1
	b := billing("b", "stable", "a")
	members := []proc.Member{a}
	p := placement.New(func() []proc.Member { return members }, "billing", "a", placement.PowerOfTwo())
	acquire(t, p, "stable")
	acquire(t, p, "stable")
	members = []proc.Member{b}
	acquire(t, p, "stable")

	// The same incarnation returns with two outstanding calls; a new one has none.
	members = []proc.Member{a, b}
	if got, err := p.Pick("stable"); err != nil || got.Name != "b" {
		t.Fatalf("before restart: got %v, %v; want b", got, err)
	}
	a.Incarnation++
	members = []proc.Member{a, b}
	if got, err := p.Pick("stable"); err != nil || got.Name != "a" || got.Incarnation != 2 {
		t.Fatalf("after restart: got %v, %v; want a incarnation 2", got, err)
	}
}

func TestConcurrentPick(t *testing.T) {
	const picks = 100
	local := []proc.Member{billing("a", "stable", "a"), billing("b", "stable", "a")}
	p := placement.New(func() []proc.Member { return local }, "billing", "a")
	counts := concurrentPicks(t, p, picks)
	if counts["a"] != picks/2 || counts["b"] != picks/2 {
		t.Fatalf("fixed membership: %v, want an even split", counts)
	}

	// Every other snapshot loses both local nodes. The order in which
	// concurrent picks advance the cursor is unspecified.
	remote := []proc.Member{billing("c", "stable", "b")}
	var calls atomic.Int64
	p = placement.New(func() []proc.Member {
		if calls.Add(1)%2 == 0 {
			return remote
		}
		return local
	}, "billing", "a")
	counts = concurrentPicks(t, p, picks)
	if counts["a"]+counts["b"] != picks/2 || counts["c"] != picks/2 || calls.Load() != picks {
		t.Fatalf("changing membership: %v, %d snapshots; want half remote and one snapshot per pick", counts, calls.Load())
	}
}

func concurrentPicks(t *testing.T, p *placement.Picker, n int) map[string]int {
	t.Helper()
	names := make([]string, n)
	var wg sync.WaitGroup
	for i := range names {
		wg.Go(func() {
			got, err := p.Pick("stable")
			if err != nil {
				t.Error(err)
			}
			names[i] = got.Name
		})
	}
	wg.Wait()
	counts := make(map[string]int)
	for _, name := range names {
		counts[name]++
	}
	return counts
}
