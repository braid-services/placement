# Changes

## v0.7.0 (2026-12-21)

Calls that pass a single track still work. Check method signatures and
slices of policies before upgrading.

Requires Go 1.27.5 and [proc v0.7.0](https://github.com/braid-services/proc/releases/tag/v0.7.0).
`Receive` now reports an exit before queued mail. To finish queued work,
ask the process to stop with a message rather than calling `Exit`.

```sh
go get braid.services/placement@v0.7.0
```

### Added

- `Pick` and `Acquire` take fallback tracks after the track: `Pick("canary",
  "stable")` chooses a stable replica while no canary is eligible. The
  returned member's `track` label says which was chosen. Calls with one
  track build and behave as before. A method value or an interface that
  spells out the old signatures needs the new parameter.
- `Cached` has a picker scan the members once per membership change rather
  than once per pick. Give `Changes.Hooks` to the node's `Config` and pass
  `placement.Cached(&changes)` to `New`. A round-robin pick then takes about
  24 ns and allocates nothing, whatever the size of the cluster.

### Changed

- `New` takes `...Option` where it took `...Policy`. A `Policy` is an
  `Option`, so `New(members, service, zone, placement.PowerOfTwo())` builds
  as before. A `[]placement.Policy` spread into `New` must become a
  `[]placement.Option`.

## v0.6.0 (2026-12-16)

First release. Pick a replica of a stateless service from the node's local
membership view. A matching service and track are required, but a matching
zone is only preferred. No network calls or retries are made.

Requires [proc v0.6.0](https://github.com/braid-services/proc/releases/tag/v0.6.0).
Its wire is compatible with v0.5.0, but `proc.Info` now contains a slice.
Compare individual fields and use `proc.PID` rather than `proc.Info` as a map key.

```sh
go get braid.services/placement@v0.6.0
```

### Added

- `New` builds a picker from `node.Members`. `Pick` rotates among eligible
  replicas on each track and returns `ErrNoTarget` if none qualify.
- `PowerOfTwo` samples two eligible replicas and picks the one with fewer
  calls in flight on this picker. Use `Acquire` to count the call and
  `defer done()` on success to release it, even when the call fails.
