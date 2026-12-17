<p align="center"><img src="https://raw.githubusercontent.com/braid-services/.github/main/braid.svg" alt="" width="100%"></p>

# placement

[![CI](https://github.com/braid-services/placement/actions/workflows/ci.yml/badge.svg)](https://github.com/braid-services/placement/actions/workflows/ci.yml)
[![Coverage: 100%](https://img.shields.io/badge/coverage-100%25-brightgreen)](https://github.com/braid-services/placement/actions/workflows/ci.yml)

Choosing a replica for [braid.services/proc](https://github.com/braid-services/proc):
a picker reads a node's members, keeps those that publish the service and
the track asked for, prefers the caller's zone, and balances calls among
the rest. **Track is a requirement, zone a preference**: if the only
canary is in another zone, it wins over a local stable node. With no
eligible member, the caller gets `placement.ErrNoTarget`.

```sh
go get braid.services/placement
```

Go 1.27.1 or later, as for proc.

**Pre-1.0.** Until 1.0 a minor release may change the API and the labels;
[CHANGES.md](CHANGES.md) says what changed and how to move.

## Example

Three billing replicas, two stable and one canary, and a caller in zone
`eu-west-1a` that picks one for each request:

```go
package main

import (
	"fmt"
	"log"

	"braid.services/placement"
	"braid.services/proc"
)

func main() {
	// In a program, pass node.Members: each node publishes its labels in its
	// membership metadata.
	members := func() []proc.Member {
		return []proc.Member{
			{Name: "billing-1", Metadata: map[string]string{"service": "billing", "track": "stable", "zone": "eu-west-1a"}},
			{Name: "billing-2", Metadata: map[string]string{"service": "billing", "track": "stable", "zone": "eu-west-1b"}},
			{Name: "billing-3", Metadata: map[string]string{"service": "billing", "track": "canary", "zone": "eu-west-1b"}},
		}
	}

	// A caller in zone eu-west-1a picks a billing node for each request.
	billing := placement.New(members, "billing", "eu-west-1a")
	for _, track := range []string{"stable", "canary"} {
		target, err := billing.Pick(track)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(track, target.Name)
	}
	_, err := billing.Pick("beta")
	fmt.Println("beta:", err)
}
```

It prints `stable billing-1`, `canary billing-3` and
`beta: placement: no eligible target`. A stable pick stays in the caller's
zone, while the canary is in another and wins all the same. The program
then calls the member it picked by its name:
`proc.Named[*pb.Payment](target.Name, "payments")`. Create a picker
once and share it across requests, and pass the method `node.Members`,
not a snapshot of it.

## Labels

Each node publishes string labels in `proc.Member.Metadata`, for example:

```text
service=billing  track=canary  zone=eu-west-1b  version=2.1.0
```

1. Only named members whose `service` and `track` match exactly are candidates.
   Both labels and both inputs must be nonempty. There is no default track.
   Fallback tracks are tried in order, each by these same rules.
   `version` is informational; placement does not check compatibility or
   distinguish builds advertised on the same track.
2. Publish `ready=false` during startup, then `ready=true` when the service
   can accept work. Publish `draining=true` to stop new picks. Both labels
   are optional. If present, only `ready=true` and `draining=false` permit
   traffic. Malformed values exclude the member.
3. Prefer eligible members whose `zone` matches the caller's nonempty zone.
   Otherwise use **all** eligible members, including those with no zone.
   An empty caller zone disables the preference.
4. Apply the balancing policy within that set. Even a busy local canary
   wins over an idle remote canary or a local stable node.

For a nonempty service and track the picker scans one snapshot per call,
or one per change [when cached](#caching-the-members).
It starts no watch, makes no network calls and does not probe or retry.
A custom source must support concurrent calls and return consistently ordered,
read-only snapshots with one member per node name. Do not edit the returned
member's metadata: proc shares those maps.

Without configured membership, `node.Members()` is empty. A snapshot can
be stale; selection guarantees neither readiness nor delivery. The caller
handles proc errors.

## Balancing calls

The default, `placement.RoundRobin()`, rotates in snapshot order (node name
for proc), independently per picker and track. Use `Pick` for one-way sends.
With a changing pool, a member may repeat or be skipped.

For overlapping calls, `placement.PowerOfTwo()` samples two distinct eligible
replicas uniformly and picks the one with fewer outstanding calls. Ties are
random. If only one replica qualifies, it wins regardless of load.

```go
// Share this picker across calls.
billing := placement.New(node.Members, "billing", "eu-west-1a", placement.PowerOfTwo())

pay := func(ctx context.Context, track string, req *pb.Payment) (*pb.Receipt, error) {
    target, done, err := billing.Acquire(track)
    if err != nil {
        return nil, err
    }
    defer done()

    payments := proc.Named[*pb.Payment](target.Name, "payments")
    return payments.Call[*pb.Receipt](ctx, node, req)
}
```

`Acquire` selects and counts the call in one step. Always run `done` when the
call returns, including on error or cancellation. Repeated calls to `done`
have no effect. `Pick` sees the counts but never adds to them. With round-robin,
`Acquire` shares the same rotation as `Pick` and returns a no-op `done` on success.

Load is local to this picker, keyed by node name and incarnation. It measures
neither server health nor other clients' traffic. A replica that fails fast
can look idle. If membership omits incarnations, a replacement with the same
name inherits the old count until those calls finish.

## Falling back to another track

Not in a release yet: see [CHANGES.md](CHANGES.md).

A canary that crashes or drains leaves its customers with `ErrNoTarget`
until someone moves them. To serve them from stable meanwhile, name it after
the track:

```go
target, err := billing.Pick(track, "stable")
```

`Pick` and `Acquire` take any number of fallbacks and try them in order on
one snapshot. They use the first track with an eligible member. A remote
canary still wins over a local stable node. `ErrNoTarget` means no listed
track has one. Empty names match nothing.

`target.Metadata["track"]` says which track was chosen. Count the picks
that fell back: a wrong `track` label looks the same as a missing canary.
Fall back only if both releases can serve the request. Calls that fall
back share the rotation and the load counts of the track that takes them.

## Caching the members

Not in a release yet: see [CHANGES.md](CHANGES.md).

Each pick reads `node.Members()` and filters it, so its cost grows with the
cluster. To scan once per membership change instead, count the changes with
the node's hooks and pass the count to the picker:

```go
var changes placement.Changes
node, err := proc.NewNode(proc.Config{
    Name:       "checkout",
    Membership: cluster,
    Hooks:      []proc.Hooks{changes.Hooks()},
})
if err != nil {
    return err
}
billing := placement.New(node.Members, "billing", "eu-west-1a", placement.Cached(&changes))
```

One `Changes` serves every picker on the node. proc runs the hooks once
`Members` shows a change, so the next pick sees it, as an uncached pick
would. A label that changes counts too. `New` panics if `Changes.Hooks` was
never called: that picker would keep its first scan forever.

Round-robin `Acquire` on an Apple M3 Max, a quarter of the nodes running
the service:

| Nodes | Scanned | Cached |
|---|---|---|
| 5 | 0.39 µs, 8 allocations | 23 ns, none |
| 20 | 1.4 µs, 13 allocations | 24 ns, none |
| 100 | 8.2 µs, 20 allocations | 24 ns, none |
| 500 | 50 µs, 26 allocations | 23 ns, none |

With `PowerOfTwo` a cached `Acquire` takes 100 to 130 ns and three
allocations, for `done`. Run `go test -bench Acquire` for your machine.
Picks still share one lock per picker, so many goroutines picking at once
wait on each other.

A source other than a node must run `changes.Hooks().OnMemberUp` after each
change to what it returns. Otherwise its cached pickers keep the old members.

## Rolling out a canary

- Choose a track once per operation, not a node or a fresh random percentage
  per call. For example, evaluate a rollout flag with a stable customer or
  tenant ID as its subject, then pass the resulting `"stable"` or `"canary"`
  to `Pick` or `Acquire`. Placement does not assign cohorts or promote releases.
- Add `"stable"` as a fallback if a failed canary should cost its customers
  nothing. Leave it out if they must not reach stable, for example after a
  one-way data migration.
- Give stable and canary distinct node names. `proc.Named` addresses a name,
  not a particular incarnation. A newer incarnation with the same name fences
  the older one. Only mix compatible proc wire and application versions.
- To retire a node, stop routing new work, allow for membership propagation,
  drain in-flight work, call `node.Stop`, then withdraw the registration.
  Withdrawing first can cut links. A draining label alone cannot prevent
  work from stale clients; enforce admission at the service too.

## How it is checked

The tests build member snapshots in memory and check each rule above:
the track required and the zone preferred, `ready` and `draining`,
fallbacks, round-robin's rotation, and that `PowerOfTwo`, over every draw
of two distinct replicas, takes the less loaded. Picks and
acquires run concurrently under the race detector, and a cached picker
is checked against a membership that changes while it scans. The
[examples](example_test.go) run with `go test -run '^Example' -v`, with no
cluster, etcd or flag server. CI runs the tests under the race detector,
and fails below 100% coverage.

## Documentation

- The guide on braid.services:
  [choosing a replica](https://braid.services/docs/placement).
- [pkg.go.dev/braid.services/placement](https://pkg.go.dev/braid.services/placement):
  the API, each identifier with its contract, and runnable examples.
- [CHANGES.md](CHANGES.md): what changed, release by release.

## License

MIT: see [LICENSE](LICENSE).
