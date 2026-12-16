# Changes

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
